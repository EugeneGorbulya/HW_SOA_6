import json
import os
import time
from uuid import uuid4

import pytest
import requests
from cassandra import ConsistencyLevel
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy
from cassandra.query import dict_factory
from confluent_kafka import Consumer, TopicPartition

PRODUCER_URL = os.getenv("PRODUCER_URL", "http://localhost:8000")
CONSUMER_URL = os.getenv("CONSUMER_URL", "http://localhost:8001")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOSTS", "localhost").split(",")

TOPIC = "warehouse-events"
DLQ_TOPIC = "warehouse-events-dlq"
GROUP_ID = "warehouse-state-consumer"


@pytest.fixture(scope="session")
def cassandra():
    profile = ExecutionProfile(
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="dc1"),
        consistency_level=ConsistencyLevel.QUORUM,
        row_factory=dict_factory,
    )
    cluster = Cluster(CASSANDRA_HOSTS, execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    yield cluster.connect("warehouse")
    cluster.shutdown()


@pytest.fixture(scope="session")
def offsets():
    """Клиент Kafka, которым тесты смотрят закоммиченные offset'ы группы consumer. В группу он не входит."""
    client = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "group.id": GROUP_ID})
    yield client
    client.close()


@pytest.fixture
def sku():
    """Свой товар на каждый тест: тесты не мешают друг другу и их можно запускать сколько угодно раз."""
    return f"SKU-T-{uuid4().hex[:8]}"


@pytest.fixture
def send(offsets):
    """Отправляет событие через WMS Service и ждёт, пока consumer закоммитит его offset."""

    def _send(**event) -> dict:
        response = requests.post(f"{PRODUCER_URL}/events", json=event, timeout=30)
        assert response.status_code == 201, response.text
        sent = response.json()

        partition = TopicPartition(TOPIC, sent["partition"])
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if offsets.committed([partition], timeout=10)[0].offset > sent["offset"]:
                return sent
            time.sleep(0.1)
        raise AssertionError(f"consumer did not commit offset {sent['offset']} of partition {sent['partition']} in 30 s")

    return _send


def zone_stock(cassandra, product_id: str, zone_id: str) -> tuple[int, int] | None:
    """(available, reserved) из inventory_by_product_zone."""
    row = cassandra.execute(
        "SELECT available_quantity, reserved_quantity FROM inventory_by_product_zone "
        "WHERE product_id = %s AND zone_id = %s",
        (product_id, zone_id),
    ).one()
    return (row["available_quantity"], row["reserved_quantity"]) if row else None


def product_total(cassandra, product_id: str) -> tuple[int, int] | None:
    """(total_available, total_reserved) из inventory_by_product."""
    row = cassandra.execute(
        "SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id = %s", (product_id,)
    ).one()
    return (row["total_available"], row["total_reserved"]) if row else None


def find_in_dlq(event_id: str, timeout: float = 30) -> dict | None:
    """Читает warehouse-events-dlq с начала и ищет запись об этом событии."""
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": f"tests-{uuid4().hex}",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([DLQ_TOPIC])
    try:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            message = consumer.poll(1.0)
            if message is None or message.error():
                continue
            record = json.loads(message.value())
            if record["original_event"].get("event_id") == event_id:
                return record
        return None
    finally:
        consumer.close()


def metric_sum(name: str) -> float:
    """Сумма значений метрики по всем меткам из /metrics consumer."""
    text = requests.get(f"{CONSUMER_URL}/metrics", timeout=10).text
    return sum(
        float(line.rsplit(" ", 1)[1])
        for line in text.splitlines()
        if line.startswith(name + "{") or line.startswith(name + " ")
    )
