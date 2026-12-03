import logging
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from app import config

logger = logging.getLogger("publisher")


class InvalidEventError(Exception):
    """Событие не проходит Avro-схему."""


class PublishError(Exception):
    """Kafka не подтвердила запись."""


class EventPublisher:
    def __init__(self) -> None:
        registry = SchemaRegistryClient({"url": config.SCHEMA_REGISTRY_URL})
        # TopicNameStrategy: все версии схемы события лежат в одном subject
        subject = f"{config.KAFKA_TOPIC}-value"
        schemas = {
            version: Path(config.SCHEMAS_DIR, f"warehouse_event_v{version}.avsc").read_text() for version in (1, 2)
        }

        # п.10: стратегия совместимости BACKWARD — новая схема обязана уметь читать данные, записанные предыдущей
        registry.set_compatibility(subject_name=subject, level="BACKWARD")
        schema_id = registry.register_schema(subject, Schema(schemas[1], "AVRO"))
        logger.info("schema V1 registered: subject=%s id=%d", subject, schema_id)

        # Проверяем V2 против уже зарегистрированной V1. Несовместимую схему Registry и сам не примет (HTTP 409),
        # но так причина отказа видна в логе до попытки регистрации
        if not registry.test_compatibility(subject, Schema(schemas[2], "AVRO")):
            raise RuntimeError("schema V2 is not BACKWARD compatible with V1")
        schema_id = registry.register_schema(subject, Schema(schemas[2], "AVRO"))
        logger.info("schema V2 is BACKWARD compatible, registered: subject=%s id=%d", subject, schema_id)

        # Формат Confluent: 1 байт magic + 4 байта id схемы + Avro. По id consumer узнаёт версию события
        self._serializers = {
            version: AvroSerializer(registry, schema, conf={"auto.register.schemas": False})
            for version, schema in schemas.items()
        }
        self._context = SerializationContext(config.KAFKA_TOPIC, MessageField.VALUE)

        self._producer = Producer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            # повторы внутри клиента не создают дублей и не меняют порядок
            "enable.idempotence": True,
            # через столько клиент перестаёт пытаться и сообщает об ошибке
            "message.timeout.ms": 10000,
        })

    def publish(self, record: dict, schema_version: int, key: str) -> tuple[int, int]:
        """Публикует событие и ждёт подтверждения брокера. Возвращает (partition, offset)."""
        try:
            value = self._serializers[schema_version](record, self._context)
        except Exception as exc:  # сериализатор заворачивает ошибки схемы в разные типы исключений
            raise InvalidEventError(str(exc)) from exc

        report = {}

        def on_delivery(err, msg):
            report["err"], report["msg"] = err, msg

        try:
            self._producer.produce(config.KAFKA_TOPIC, key=key.encode(), value=value, on_delivery=on_delivery)
        except BufferError as exc:
            raise PublishError(str(exc)) from exc
        # delivery report придёт всегда: либо успех, либо ошибка по message.timeout.ms
        while not report:
            self._producer.poll(0.05)
        if report["err"] is not None:
            raise PublishError(str(report["err"]))

        message = report["msg"]
        logger.info(
            "published event_id=%s event_type=%s schema=V%d partition=%d offset=%d",
            record["event_id"], record["event_type"], schema_version, message.partition(), message.offset(),
        )
        return message.partition(), message.offset()

    def close(self) -> None:
        self._producer.flush(5)
