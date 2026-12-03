"""Чтение warehouse-events из Kafka: at-least-once, DLQ, метрика consumer_lag."""

import base64
import logging
import threading
import time

from confluent_kafka import Consumer, KafkaException, Message, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from app import config, metrics
from app.dlq import DeadLetterQueue
from app.events import parse
from app.models import Event, ProcessingError, StorageError
from app.processor import APPLIED, EventProcessor

logger = logging.getLogger("consumer")


class WarehouseConsumer:
    """Поток, который читает события и по одному передаёт их в EventProcessor.

    Его можно остановить и запустить снова (POST /consumer/stop, /consumer/start), не останавливая сервис:
    метрики продолжают отдаваться, и видно, как растёт consumer_lag.
    """

    def __init__(self, processor: EventProcessor, dlq: DeadLetterQueue) -> None:
        self._processor = processor
        self._dlq = dlq
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

        self._registry = SchemaRegistryClient({"url": config.SCHEMA_REGISTRY_URL})
        self._subject = f"{config.KAFKA_TOPIC}-value"
        # Без reader-схемы: событие читается той схемой, которой записано (её id — в самом сообщении)
        self._deserializer = AvroDeserializer(self._registry)
        self._context = SerializationContext(config.KAFKA_TOPIC, MessageField.VALUE)
        self._version_by_schema_id: dict[int, int] = {}

    @property
    def running(self) -> bool:
        return self._thread is not None and self._thread.is_alive()

    def start(self) -> bool:
        if self.running:
            return False
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="kafka-consumer", daemon=True)
        self._thread.start()
        return True

    def stop(self) -> bool:
        if not self.running:
            return False
        self._stop.set()
        self._thread.join(timeout=30)
        return True

    def _run(self) -> None:
        consumer = Consumer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": config.KAFKA_GROUP_ID,
            # п.1: offset коммитим сами и только после обработки события
            "enable.auto.commit": False,
            # у группы ещё нет закоммиченного offset (первый запуск) — читаем топик с начала
            "auto.offset.reset": "earliest",
            # упавший без прощания consumer Kafka исключит из группы через 10 с (по умолчанию 45 с):
            # после аварийного рестарта партиции возвращаются быстрее
            "session.timeout.ms": 10000,
        })
        consumer.subscribe([config.KAFKA_TOPIC], on_assign=self._on_assign)
        logger.info("consumer started: topic=%s group=%s", config.KAFKA_TOPIC, config.KAFKA_GROUP_ID)
        try:
            while not self._stop.is_set():
                message = consumer.poll(1.0)
                if message is None:
                    continue
                if message.error():
                    logger.error("Kafka error: %s", message.error())
                    continue
                try:
                    self._handle(message)
                    # at-least-once: синхронный commit после того, как событие записано в Cassandra
                    # (или в DLQ). Упадём до этой строки — после рестарта событие придёт ещё раз
                    consumer.commit(message=message, asynchronous=False)
                except Exception:
                    # Не удалось ни обработать, ни отправить в DLQ, ни закоммитить. Offset не сдвигаем:
                    # возвращаемся к этому же сообщению и пробуем ещё раз
                    logger.exception(
                        "message not handled, will retry: partition=%d offset=%d", message.partition(), message.offset()
                    )
                    consumer.seek(TopicPartition(message.topic(), message.partition(), message.offset()))
                    self._stop.wait(1)
        finally:
            consumer.close()
            logger.info("consumer stopped")

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        for partition in consumer.committed(partitions, timeout=10):
            position = partition.offset if partition.offset >= 0 else "the beginning (no committed offset)"
            logger.info("partition %d assigned, reading from offset %s", partition.partition, position)

    def _handle(self, message: Message) -> None:
        """Обрабатывает одно сообщение. Любая ошибка обработки заканчивается записью в DLQ, а не падением цикла."""
        started = time.perf_counter()
        # что положить в DLQ, если сообщение не удалось даже десериализовать
        original = {"raw_base64": base64.b64encode(message.value() or b"").decode()}
        try:
            record, schema_version = self._decode(message)
            original = record
            event = parse(record, schema_version)
            outcome = self._process(event, message)
        except ProcessingError as exc:
            self._dlq.send(message, original, exc)
            metrics.EVENTS_DLQ.labels(error_code=exc.code).inc()
            logger.warning(
                "event sent to DLQ: event_id=%s event_type=%s partition=%d offset=%d error_code=%s reason=%s",
                original.get("event_id"), original.get("event_type"), message.partition(), message.offset(),
                exc.code, exc,
            )
        else:
            if outcome == APPLIED:
                metrics.EVENTS_PROCESSED.labels(event_type=event.event_type).inc()
            else:
                metrics.EVENTS_SKIPPED.labels(reason=outcome).inc()
            logger.info(
                "event processed: event_id=%s event_type=%s partition=%d offset=%d schema=V%d result=%s",
                event.event_id, event.event_type, message.partition(), message.offset(), event.schema_version, outcome,
            )
        finally:
            metrics.EVENT_PROCESSING_DURATION.observe(time.perf_counter() - started)

    def _decode(self, message: Message) -> tuple[dict, int]:
        """Возвращает событие и версию схемы, которой оно записано."""
        value = message.value()
        # формат Confluent: байт 0 — magic (0), байты 1–4 — id схемы в Schema Registry, дальше Avro
        if value is None or len(value) < 5 or value[0] != 0:
            raise ProcessingError("DESERIALIZATION_ERROR", "Message is not in Confluent Avro format")
        schema_id = int.from_bytes(value[1:5], "big")
        try:
            schema_version = self._schema_version(schema_id)
            record = self._deserializer(value, self._context)
        except Exception as exc:
            raise ProcessingError("DESERIALIZATION_ERROR", f"Cannot deserialize message: {exc}") from exc
        if schema_version is None:
            raise ProcessingError("DESERIALIZATION_ERROR", f"Schema id {schema_id} is not a version of {self._subject}")
        return record, schema_version

    def _schema_version(self, schema_id: int) -> int | None:
        """п.10: номер версии схемы в subject по id схемы из сообщения."""
        if schema_id not in self._version_by_schema_id:
            for version in self._registry.get_versions(self._subject):
                registered = self._registry.get_version(self._subject, version)
                self._version_by_schema_id[registered.schema_id] = version
        return self._version_by_schema_id.get(schema_id)

    def _process(self, event: Event, message: Message) -> str:
        """Ошибка Cassandra может быть временной — пробуем несколько раз. Не помогло — событие уходит в DLQ."""
        for attempt in range(1, config.CASSANDRA_MAX_ATTEMPTS + 1):
            try:
                return self._processor.process(event, message.partition(), message.offset())
            except StorageError as exc:
                # считаем каждую неудачную попытку сохранить событие, в том числе если отказало
                # чтение состояния перед записью: событие в Cassandra не записано в обоих случаях
                metrics.CASSANDRA_WRITE_ERRORS.inc()
                logger.warning(
                    "Cassandra error on event_id=%s, attempt %d/%d: %s",
                    event.event_id, attempt, config.CASSANDRA_MAX_ATTEMPTS, exc,
                )
                if attempt == config.CASSANDRA_MAX_ATTEMPTS:
                    raise ProcessingError("CASSANDRA_ERROR", str(exc)) from exc
                time.sleep(config.CASSANDRA_RETRY_DELAY_MS * attempt / 1000)


class LagMonitor:
    """п.9: раз в несколько секунд считает consumer_lag по каждой партиции.

    Работает в своём потоке и со своим клиентом Kafka, независимо от цикла обработки:
    когда consumer остановлен или занят, метрика продолжает обновляться.
    """

    def __init__(self) -> None:
        self.kafka_connected = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="lag-monitor", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=10)

    def _run(self) -> None:
        # Тот же group.id нужен, чтобы спросить у Kafka offset'ы группы. На топик клиент не подписывается,
        # поэтому в группу не входит и партиции у рабочего consumer не отбирает
        client = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS, "group.id": config.KAFKA_GROUP_ID})
        try:
            while not self._stop.is_set():
                try:
                    self._measure(client)
                    self.kafka_connected = True
                except KafkaException as exc:
                    self.kafka_connected = False
                    logger.warning("cannot measure consumer lag: %s", exc)
                self._stop.wait(config.LAG_REFRESH_SECONDS)
        finally:
            client.close()

    def _measure(self, client: Consumer) -> None:
        topic = client.list_topics(config.KAFKA_TOPIC, timeout=5).topics[config.KAFKA_TOPIC]
        partitions = [TopicPartition(config.KAFKA_TOPIC, partition) for partition in topic.partitions]
        for committed in client.committed(partitions, timeout=5):
            earliest, latest = client.get_watermark_offsets(committed, timeout=5, cached=False)
            # группа ещё ничего не коммитила — она начнёт с начала партиции
            position = committed.offset if committed.offset >= 0 else earliest
            metrics.CONSUMER_LAG.labels(partition=str(committed.partition)).set(latest - position)
