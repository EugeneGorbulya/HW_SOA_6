"""E2E-сценарии из задания. Сценарий 6 (остановка ноды Cassandra) выполняется вручную — см. README."""

from uuid import uuid4

import requests

from conftest import CONSUMER_URL, SCHEMA_REGISTRY_URL, find_in_dlq, metric_sum, product_total, zone_stock


def test_scenario_1_basic_warehouse_cycle(cassandra, send, sku):
    send(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=100)
    assert zone_stock(cassandra, sku, "ZONE-A") == (100, 0)
    assert product_total(cassandra, sku) == (100, 0)

    send(event_type="PRODUCT_RESERVED", product_id=sku, zone_id="ZONE-A", quantity=30)
    assert zone_stock(cassandra, sku, "ZONE-A") == (70, 30)

    send(event_type="PRODUCT_MOVED", product_id=sku, from_zone_id="ZONE-A", to_zone_id="ZONE-B", quantity=20)
    assert zone_stock(cassandra, sku, "ZONE-A") == (50, 30)
    assert zone_stock(cassandra, sku, "ZONE-B") == (20, 0)

    send(event_type="PRODUCT_SHIPPED", product_id=sku, zone_id="ZONE-A", quantity=10)
    assert zone_stock(cassandra, sku, "ZONE-A") == (40, 30)

    # позиция без зоны, как в задании: consumer сам берёт товар из ZONE-A
    order_id = f"ORD-{uuid4().hex[:8]}"
    send(event_type="ORDER_CREATED", order_id=order_id, items=[{"product_id": sku, "quantity": 15}])
    assert zone_stock(cassandra, sku, "ZONE-A") == (25, 45)
    order = cassandra.execute("SELECT * FROM orders_by_id WHERE order_id = %s", (order_id,)).all()
    assert [(row["product_id"], row["zone_id"], row["quantity"], row["status"]) for row in order] == [
        (sku, "ZONE-A", 15, "CREATED")
    ]

    send(event_type="ORDER_COMPLETED", order_id=order_id)
    assert zone_stock(cassandra, sku, "ZONE-A") == (25, 30)  # reserved −15, available не изменился
    assert product_total(cassandra, sku) == (45, 30)
    status = cassandra.execute("SELECT status FROM orders_by_id WHERE order_id = %s", (order_id,)).one()["status"]
    assert status == "COMPLETED"


def test_released_and_counted(cassandra, send, sku):
    send(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=50)
    send(event_type="PRODUCT_RESERVED", product_id=sku, zone_id="ZONE-A", quantity=20)
    send(event_type="PRODUCT_RELEASED", product_id=sku, zone_id="ZONE-A", quantity=5)
    assert zone_stock(cassandra, sku, "ZONE-A") == (35, 15)

    send(event_type="INVENTORY_COUNTED", product_id=sku, zone_id="ZONE-A", counted_quantity=33)
    assert zone_stock(cassandra, sku, "ZONE-A") == (33, 15)  # available = counted_quantity, reserved не трогается
    assert product_total(cassandra, sku) == (33, 15)


def test_scenario_2_idempotency(cassandra, send, sku):
    event = dict(event_id=str(uuid4()), event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=50)
    skipped_before = metric_sum("events_skipped_total")

    send(**event)
    assert zone_stock(cassandra, sku, "ZONE-A") == (50, 0)

    send(**event)  # то же событие, тот же event_id
    assert zone_stock(cassandra, sku, "ZONE-A") == (50, 0)
    assert product_total(cassandra, sku) == (50, 0)
    assert metric_sum("events_skipped_total") >= skipped_before + 1
    history = cassandra.execute("SELECT event_id FROM events_by_product WHERE product_id = %s", (sku,)).all()
    assert len(history) == 1


def test_scenario_3_tables_are_consistent(cassandra, send, sku):
    send(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=100)

    assert zone_stock(cassandra, sku, "ZONE-A") == (100, 0)
    assert product_total(cassandra, sku) == (100, 0)
    by_zone = cassandra.execute(
        "SELECT available_quantity FROM inventory_by_zone WHERE zone_id = %s AND product_id = %s", ("ZONE-A", sku)
    ).one()
    assert by_zone["available_quantity"] == 100


def test_scenario_4_out_of_order(cassandra, send, sku):
    send(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=100,
         timestamp="2026-04-01T12:00:00Z")
    send(event_type="PRODUCT_SHIPPED", product_id=sku, zone_id="ZONE-A", quantity=20,
         timestamp="2026-04-01T12:05:00Z")
    assert zone_stock(cassandra, sku, "ZONE-A") == (80, 0)

    # пришло позже, но старше последнего применённого события — игнорируется
    send(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=50,
         timestamp="2026-04-01T12:02:00Z")
    assert zone_stock(cassandra, sku, "ZONE-A") == (80, 0)
    assert product_total(cassandra, sku) == (80, 0)


def test_scenario_5_dead_letter_queue(cassandra, send, sku):
    send(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=10)

    invalid = send(event_type="PRODUCT_SHIPPED", product_id=sku, zone_id="ZONE-A", quantity=-5)
    record = find_in_dlq(invalid["event_id"])
    assert record is not None, "invalid event is not in warehouse-events-dlq"
    assert record["error_code"] == "VALIDATION_ERROR"
    assert record["error_reason"] == "Invalid quantity: -5 (must be positive)"
    assert record["original_event"]["quantity"] == -5
    assert record["original_event"]["product_id"] == sku
    assert record["kafka_metadata"] == {
        "topic": "warehouse-events", "partition": invalid["partition"], "offset": invalid["offset"],
    }
    assert record["failed_at"].endswith("Z")
    assert zone_stock(cassandra, sku, "ZONE-A") == (10, 0)

    # consumer не упал: следующее валидное событие обработано
    send(event_type="PRODUCT_SHIPPED", product_id=sku, zone_id="ZONE-A", quantity=4)
    assert zone_stock(cassandra, sku, "ZONE-A") == (6, 0)
    assert requests.get(f"{CONSUMER_URL}/health", timeout=10).status_code == 200


def test_insufficient_stock_goes_to_dlq(cassandra, send, sku):
    send(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=10)
    shipped = send(event_type="PRODUCT_SHIPPED", product_id=sku, zone_id="ZONE-A", quantity=11)

    record = find_in_dlq(shipped["event_id"])
    assert record is not None and record["error_code"] == "INSUFFICIENT_STOCK"
    assert zone_stock(cassandra, sku, "ZONE-A") == (10, 0)


def test_scenario_7_health_and_metrics(send, sku):
    health = requests.get(f"{CONSUMER_URL}/health", timeout=10)
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "kafka": "connected", "cassandra": "available"}

    processed_before = metric_sum("events_processed_total")
    order_id = f"ORD-{uuid4().hex[:8]}"
    events = [
        dict(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=100),
        dict(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-B", quantity=40),
        dict(event_type="PRODUCT_RESERVED", product_id=sku, zone_id="ZONE-A", quantity=10),
        dict(event_type="PRODUCT_RELEASED", product_id=sku, zone_id="ZONE-A", quantity=5),
        dict(event_type="PRODUCT_MOVED", product_id=sku, from_zone_id="ZONE-A", to_zone_id="ZONE-B", quantity=10),
        dict(event_type="PRODUCT_SHIPPED", product_id=sku, zone_id="ZONE-B", quantity=5),
        dict(event_type="INVENTORY_COUNTED", product_id=sku, zone_id="ZONE-B", counted_quantity=44),
        dict(event_type="ORDER_CREATED", order_id=order_id, items=[{"product_id": sku, "zone_id": "ZONE-A", "quantity": 7}]),
        dict(event_type="ORDER_COMPLETED", order_id=order_id),
        dict(event_type="PRODUCT_SHIPPED", product_id=sku, zone_id="ZONE-A", quantity=1),
    ]
    for event in events:
        send(**event)

    assert metric_sum("events_processed_total") >= processed_before + 10

    metrics = requests.get(f"{CONSUMER_URL}/metrics", timeout=10).text
    for partition in range(3):
        assert f'consumer_lag{{partition="{partition}"}}' in metrics
    for event_type in {event["event_type"] for event in events}:
        assert f'events_processed_total{{event_type="{event_type}"}}' in metrics
    assert "event_processing_duration_seconds_bucket" in metrics
    assert "cassandra_write_errors_total" in metrics


def test_scenario_8_schema_evolution(cassandra, send, sku):
    v1 = send(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=10)
    v2 = send(event_type="PRODUCT_RECEIVED", product_id=sku, zone_id="ZONE-A", quantity=5, supplier_id="SUP-001")
    assert (v1["schema_version"], v2["schema_version"]) == (1, 2)

    # оба события обработаны
    assert zone_stock(cassandra, sku, "ZONE-A") == (15, 0)

    rows = cassandra.execute(
        "SELECT event_id, schema_version, supplier_id FROM events_by_product WHERE product_id = %s", (sku,)
    ).all()
    history = {row["event_id"]: (row["schema_version"], row["supplier_id"]) for row in rows}
    assert history == {v1["event_id"]: (1, None), v2["event_id"]: (2, "SUP-001")}

    subject = f"{SCHEMA_REGISTRY_URL}/subjects/warehouse-events-value"
    assert requests.get(f"{subject}/versions", timeout=10).json() == [1, 2]
    compatibility = requests.get(f"{SCHEMA_REGISTRY_URL}/config/warehouse-events-value", timeout=10).json()
    assert compatibility["compatibilityLevel"] == "BACKWARD"
