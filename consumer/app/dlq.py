"""п.7: Dead Letter Queue — topic для событий, которые не удалось обработать."""

import json
import logging
from datetime import datetime, timezone

from confluent_kafka import Message, Producer

from app import config
from app.models import ProcessingError

logger = logging.getLogger("dlq")


class DeadLetterQueue:
    def __init__(self) -> None:
        self._producer = Producer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "acks": "all",
            "enable.idempotence": True,
            "message.timeout.ms": 10000,
        })

    def send(self, message: Message, original_event: dict, error: ProcessingError) -> None:
        """Публикует событие с причиной ошибки в DLQ и ждёт подтверждения брокера.

        Offset исходного сообщения коммитится только после этого, поэтому событие не может потеряться
        между основным топиком и DLQ.
        """
        payload = {
            "original_event": original_event,
            "error_reason": str(error),
            "error_code": error.code,
            "failed_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
            "kafka_metadata": {
                "topic": message.topic(),
                "partition": message.partition(),
                "offset": message.offset(),
            },
        }
        report = {}

        def on_delivery(err, msg):
            report["err"] = err

        self._producer.produce(
            config.KAFKA_DLQ_TOPIC,
            key=message.key(),
            value=json.dumps(payload, ensure_ascii=False, default=_to_json).encode(),
            on_delivery=on_delivery,
        )
        # delivery report придёт всегда: либо успех, либо ошибка по message.timeout.ms
        while not report:
            self._producer.poll(0.05)
        if report["err"] is not None:
            raise RuntimeError(f"DLQ publish failed: {report['err']}")

    def close(self) -> None:
        self._producer.flush(5)


def _to_json(value):
    if isinstance(value, datetime):
        return value.isoformat().replace("+00:00", "Z")
    raise TypeError(f"{type(value).__name__} is not JSON serializable")
