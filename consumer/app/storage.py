"""Чтение и запись состояния склада в Cassandra."""

import logging
from datetime import datetime, timezone

from cassandra import ConsistencyLevel
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import UNSET_VALUE, BatchStatement, BatchType, dict_factory

from app import config
from app.models import Event, Order, Plan, StorageError, ZoneStock

logger = logging.getLogger("storage")


class WarehouseStorage:
    def __init__(self) -> None:
        # п.8: уровни согласованности. Запись — QUORUM. Чтение — тоже QUORUM: consumer считает новое состояние
        # из прочитанного, а при R + W > RF чтение всегда видит последнюю подтверждённую запись
        self._read_cl = ConsistencyLevel.name_to_value[config.CASSANDRA_READ_CONSISTENCY]
        self._write_cl = ConsistencyLevel.name_to_value[config.CASSANDRA_WRITE_CONSISTENCY]

        profile = ExecutionProfile(
            # запрос уходит сразу на ноду-реплику нужной партиции; упавшие ноды драйвер пропускает
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=config.CASSANDRA_LOCAL_DC)),
            consistency_level=self._read_cl,
            request_timeout=10,
            row_factory=dict_factory,
        )
        self._cluster = Cluster(config.CASSANDRA_HOSTS, execution_profiles={EXEC_PROFILE_DEFAULT: profile})
        self._session = self._cluster.connect(config.CASSANDRA_KEYSPACE)
        logger.info(
            "Cassandra connected: hosts=%s keyspace=%s read=%s write=%s",
            config.CASSANDRA_HOSTS, config.CASSANDRA_KEYSPACE,
            config.CASSANDRA_READ_CONSISTENCY, config.CASSANDRA_WRITE_CONSISTENCY,
        )

        prepare = self._session.prepare
        self._select_processed = prepare("SELECT event_id FROM processed_events WHERE event_id = ?")
        self._select_zones = prepare(
            "SELECT zone_id, available_quantity, reserved_quantity, last_event_ts "
            "FROM inventory_by_product_zone WHERE product_id = ?"
        )
        self._select_order = prepare("SELECT product_id, zone_id, quantity, status FROM orders_by_id WHERE order_id = ?")

        self._upsert_product_zone = prepare(
            "INSERT INTO inventory_by_product_zone "
            "(product_id, zone_id, available_quantity, reserved_quantity, last_event_ts, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?)"
        )
        self._upsert_zone = prepare(
            "INSERT INTO inventory_by_zone (zone_id, product_id, available_quantity, reserved_quantity, updated_at) "
            "VALUES (?, ?, ?, ?, ?)"
        )
        self._upsert_product = prepare(
            "INSERT INTO inventory_by_product (product_id, total_available, total_reserved, updated_at) "
            "VALUES (?, ?, ?, ?)"
        )
        self._insert_history = prepare(
            "INSERT INTO events_by_product (product_id, event_ts, event_id, zone_id, event_type, "
            "available_delta, reserved_delta, order_id, schema_version, supplier_id) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        self._insert_order_item = prepare(
            "INSERT INTO orders_by_id (order_id, product_id, zone_id, quantity) VALUES (?, ?, ?, ?)"
        )
        self._set_order_created = prepare("UPDATE orders_by_id SET status = ?, created_at = ? WHERE order_id = ?")
        self._set_order_completed = prepare("UPDATE orders_by_id SET status = ?, completed_at = ? WHERE order_id = ?")
        self._insert_processed = prepare(
            "INSERT INTO processed_events (event_id, event_type, event_ts, processed_at, kafka_partition, kafka_offset) "
            "VALUES (?, ?, ?, ?, ?, ?)"
        )

    def is_processed(self, event_id: str) -> bool:
        return self._execute(self._select_processed, (event_id,)).one() is not None

    def load_zones(self, product_id: str) -> dict[str, ZoneStock]:
        """Остатки товара по всем зонам — одна партиция inventory_by_product_zone."""
        rows = self._execute(self._select_zones, (product_id,))
        return {
            row["zone_id"]: ZoneStock(row["available_quantity"], row["reserved_quantity"], _as_utc(row["last_event_ts"]))
            for row in rows
        }

    def load_order(self, order_id: str) -> Order | None:
        rows = list(self._execute(self._select_order, (order_id,)))
        if not rows:
            return None
        items = {(row["product_id"], row["zone_id"]): row["quantity"] for row in rows}
        return Order(order_id, rows[0]["status"], items)

    def apply(self, event: Event, plan: Plan, partition: int, offset: int) -> None:
        """п.5: записывает всё, что изменило событие, одним logged batch — либо применятся все записи, либо ни одна.

        Значения в batch абсолютные (новый остаток, а не «+10»), поэтому повтор того же batch состояние не меняет.
        """
        now = datetime.now(timezone.utc)
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=self._write_cl)

        for zone in plan.zones:
            batch.add(self._upsert_product_zone,
                      (zone.product_id, zone.zone_id, zone.available, zone.reserved, event.timestamp, now))
            batch.add(self._upsert_zone, (zone.zone_id, zone.product_id, zone.available, zone.reserved, now))
            batch.add(self._insert_history, (
                zone.product_id, event.timestamp, event.event_id, zone.zone_id, event.event_type,
                zone.available_delta, zone.reserved_delta,
                # пустое значение не пишем вовсе: запись null в Cassandra создаёт tombstone
                _or_unset(event.order_id), event.schema_version, _or_unset(event.supplier_id),
            ))
        for total in plan.totals:
            batch.add(self._upsert_product, (total.product_id, total.total_available, total.total_reserved, now))

        order = plan.order
        if order is not None and order.status == "CREATED":
            for (product_id, zone_id), quantity in order.items.items():
                batch.add(self._insert_order_item, (order.order_id, product_id, zone_id, quantity))
            batch.add(self._set_order_created, (order.status, event.timestamp, order.order_id))
        elif order is not None:
            batch.add(self._set_order_completed, (order.status, event.timestamp, order.order_id))

        # п.4: отметка «обработано» — в том же batch: она появляется тогда и только тогда, когда изменилось состояние
        batch.add(self._insert_processed,
                  (event.event_id, event.event_type, event.timestamp, now, partition, offset))
        self._execute(batch)

    def is_available(self) -> bool:
        """Для /health: Cassandra отвечает на чтение с тем же уровнем согласованности, что и рабочие запросы."""
        try:
            self._session.execute(self._select_processed, ("health-check",), timeout=3)
            return True
        except Exception as exc:
            logger.warning("Cassandra health check failed: %s", exc)
            return False

    def close(self) -> None:
        self._cluster.shutdown()

    def _execute(self, statement, parameters=None):
        try:
            return self._session.execute(statement, parameters)
        except Exception as exc:  # Unavailable, WriteTimeout, NoHostAvailable, ... — у драйвера нет общего предка
            raise StorageError(f"{type(exc).__name__}: {exc}") from exc


def _as_utc(value: datetime | None) -> datetime | None:
    # драйвер возвращает timestamp как datetime в UTC без часового пояса
    return value.replace(tzinfo=timezone.utc) if value is not None else None


def _or_unset(value):
    return value if value is not None else UNSET_VALUE
