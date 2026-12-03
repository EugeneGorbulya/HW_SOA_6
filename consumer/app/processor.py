"""Бизнес-логика: событие + текущее состояние склада → что записать в Cassandra."""

import logging
from dataclasses import replace
from datetime import datetime

from app.events import validate
from app.models import BusinessError, Event, Order, Plan, ProductTotal, ZoneChange, ZoneStock
from app.storage import WarehouseStorage

logger = logging.getLogger("processor")

APPLIED = "applied"
DUPLICATE = "duplicate"
STALE = "stale"


class Inventory:
    """Рабочая копия остатков на время обработки одного события.

    Зоны товара читаются из Cassandra при первом обращении. Копия запоминает, какие строки (товар, зона)
    событие изменило и какими они были до него.
    """

    def __init__(self, storage: WarehouseStorage) -> None:
        self._storage = storage
        self._products: dict[str, dict[str, ZoneStock]] = {}
        self._before: dict[tuple[str, str], ZoneStock] = {}

    def zones(self, product_id: str) -> dict[str, ZoneStock]:
        if product_id not in self._products:
            self._products[product_id] = self._storage.load_zones(product_id)
        return self._products[product_id]

    def zone(self, product_id: str, zone_id: str) -> ZoneStock:
        """Строка (товар, зона), которую событие будет менять. Если её ещё нет — нулевой остаток."""
        stock = self.zones(product_id).setdefault(zone_id, ZoneStock())
        self._before.setdefault((product_id, zone_id), replace(stock))
        return stock

    def is_stale(self, event_ts: datetime) -> bool:
        """п.6: событие старше последнего, применённого хотя бы к одной из строк, которые оно меняет."""
        return any(
            before.last_event_ts is not None and event_ts < before.last_event_ts for before in self._before.values()
        )

    def changes(self) -> list[ZoneChange]:
        result = []
        for (product_id, zone_id), before in self._before.items():
            after = self._products[product_id][zone_id]
            result.append(ZoneChange(
                product_id, zone_id, after.available, after.reserved,
                available_delta=after.available - before.available,
                reserved_delta=after.reserved - before.reserved,
            ))
        return result

    def totals(self) -> list[ProductTotal]:
        """Остаток товара в целом — сумма по всем его зонам, а не только по изменённым."""
        return [
            ProductTotal(
                product_id,
                total_available=sum(stock.available for stock in zones.values()),
                total_reserved=sum(stock.reserved for stock in zones.values()),
            )
            for product_id, zones in self._products.items()
        ]


class EventProcessor:
    def __init__(self, storage: WarehouseStorage) -> None:
        self._storage = storage
        self._handlers = {
            "PRODUCT_RECEIVED": self._received,
            "PRODUCT_SHIPPED": self._shipped,
            "PRODUCT_MOVED": self._moved,
            "PRODUCT_RESERVED": self._reserved,
            "PRODUCT_RELEASED": self._released,
            "INVENTORY_COUNTED": self._counted,
            "ORDER_CREATED": self._order_created,
            "ORDER_COMPLETED": self._order_completed,
        }

    def process(self, event: Event, partition: int, offset: int) -> str:
        """Обрабатывает одно событие. Возвращает APPLIED, DUPLICATE или STALE; ProcessingError — событие в DLQ."""
        validate(event)

        # п.4: событие с таким event_id уже применено — повторная доставка, пропускаем
        if self._storage.is_processed(event.event_id):
            return DUPLICATE

        inventory = Inventory(self._storage)
        order, error = None, None
        try:
            order = self._handlers[event.event_type](event, inventory)
        except BusinessError as exc:
            error = exc

        # п.6: опоздавшее событие игнорируется. Проверка идёт раньше бизнес-ошибки: устаревшей отгрузке
        # незачем попадать в DLQ из-за того, что товара с тех пор стало меньше
        if inventory.is_stale(event.timestamp):
            return STALE
        if error is not None:
            raise error

        plan = Plan(inventory.changes(), inventory.totals(), order)
        # п.5: остатки в трёх таблицах, история, заказ и отметка «обработано» — одним logged batch
        self._storage.apply(event, plan, partition, offset)
        return APPLIED

    # Обработчики меняют рабочую копию остатков. Обработчики заказов ещё и возвращают заказ в новом статусе

    def _received(self, event: Event, inventory: Inventory) -> None:
        inventory.zone(event.product_id, event.zone_id).available += event.quantity

    def _shipped(self, event: Event, inventory: Inventory) -> None:
        stock = inventory.zone(event.product_id, event.zone_id)
        _take_available(stock, event.quantity, event.product_id, event.zone_id)

    def _moved(self, event: Event, inventory: Inventory) -> None:
        source = inventory.zone(event.product_id, event.from_zone_id)
        target = inventory.zone(event.product_id, event.to_zone_id)
        _take_available(source, event.quantity, event.product_id, event.from_zone_id)
        target.available += event.quantity

    def _reserved(self, event: Event, inventory: Inventory) -> None:
        stock = inventory.zone(event.product_id, event.zone_id)
        _take_available(stock, event.quantity, event.product_id, event.zone_id)
        stock.reserved += event.quantity

    def _released(self, event: Event, inventory: Inventory) -> None:
        stock = inventory.zone(event.product_id, event.zone_id)
        _take_reserved(stock, event.quantity, event.product_id, event.zone_id)
        stock.available += event.quantity

    def _counted(self, event: Event, inventory: Inventory) -> None:
        inventory.zone(event.product_id, event.zone_id).available = event.counted_quantity

    def _order_created(self, event: Event, inventory: Inventory) -> Order:
        if self._storage.load_order(event.order_id) is not None:
            raise BusinessError("ORDER_ALREADY_EXISTS", f"Order {event.order_id} already exists")

        # каждая позиция резервируется так же, как PRODUCT_RESERVED
        reserved: dict[tuple[str, str], int] = {}
        for item in event.items:
            for zone_id, quantity in _pick_zones(item, inventory):
                stock = inventory.zone(item.product_id, zone_id)
                _take_available(stock, quantity, item.product_id, zone_id)
                stock.reserved += quantity
                reserved[(item.product_id, zone_id)] = reserved.get((item.product_id, zone_id), 0) + quantity
        return Order(event.order_id, "CREATED", reserved)

    def _order_completed(self, event: Event, inventory: Inventory) -> Order:
        order = self._storage.load_order(event.order_id)
        if order is None:
            raise BusinessError("ORDER_NOT_FOUND", f"Order {event.order_id} not found")
        if order.status != "CREATED":
            raise BusinessError("INVALID_ORDER_STATUS", f"Order {event.order_id} is already {order.status}")

        # отгрузка зарезервированного: уменьшается только reserved, из available товар вычли при резервировании
        for (product_id, zone_id), quantity in order.items.items():
            _take_reserved(inventory.zone(product_id, zone_id), quantity, product_id, zone_id)
        return Order(order.order_id, "COMPLETED", order.items)


def _take_available(stock: ZoneStock, quantity: int, product_id: str, zone_id: str) -> None:
    if stock.available < quantity:
        raise BusinessError(
            "INSUFFICIENT_STOCK",
            f"Insufficient stock: {product_id} in {zone_id} has available={stock.available}, requested {quantity}",
        )
    stock.available -= quantity


def _take_reserved(stock: ZoneStock, quantity: int, product_id: str, zone_id: str) -> None:
    if stock.reserved < quantity:
        raise BusinessError(
            "INSUFFICIENT_RESERVED",
            f"Insufficient reserve: {product_id} in {zone_id} has reserved={stock.reserved}, requested {quantity}",
        )
    stock.reserved -= quantity


def _pick_zones(item, inventory: Inventory) -> list[tuple[str, int]]:
    """Из каких зон резервировать позицию заказа. Зона указана — из неё. Не указана — берём зоны товара
    по порядку zone_id, пока не наберём количество: при одном и том же состоянии выбор всегда одинаковый."""
    if item.zone_id:
        return [(item.zone_id, item.quantity)]

    picked, left = [], item.quantity
    zones = inventory.zones(item.product_id)
    for zone_id in sorted(zones):
        take = min(zones[zone_id].available, left)
        if take > 0:
            picked.append((zone_id, take))
            left -= take
    if left > 0:
        total = sum(stock.available for stock in zones.values())
        raise BusinessError(
            "INSUFFICIENT_STOCK",
            f"Insufficient stock: {item.product_id} has available={total} in all zones, requested {item.quantity}",
        )
    return picked
