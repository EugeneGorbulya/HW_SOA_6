import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request

from app import config
from app.generator import EventGenerator
from app.publisher import EventPublisher, InvalidEventError, PublishError
from app.schemas import EventIn, EventOut

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
# клиент Schema Registry пишет строку на каждый HTTP-запрос
logging.getLogger("httpx2").setLevel(logging.WARNING)
logger = logging.getLogger("wms-service")


@asynccontextmanager
async def lifespan(app: FastAPI):
    publisher = EventPublisher()
    generator = EventGenerator(publisher) if config.GENERATOR_ENABLED else None
    app.state.publisher = publisher
    if generator:
        generator.start()
    logger.info(
        "Kafka at %s, topic=%s, generator=%s (%g events/s)",
        config.KAFKA_BOOTSTRAP_SERVERS, config.KAFKA_TOPIC, "on" if generator else "off",
        config.GENERATOR_EVENTS_PER_SECOND,
    )
    yield
    if generator:
        generator.stop()
    publisher.close()


app = FastAPI(title="WMS Service (producer)", version="1.0.0", lifespan=lifespan)


# Обычный def: FastAPI выполняет его в пуле потоков, ожидание подтверждения от Kafka не блокирует event loop
@app.post("/events", status_code=201, response_model=EventOut)
def publish_event(event: EventIn, request: Request) -> EventOut:
    """Публикует событие склада в Kafka. Отвечает после подтверждения записи брокером."""
    try:
        partition, offset = request.app.state.publisher.publish(
            event.to_record(), event.schema_version, key=event.partition_key()
        )
    except InvalidEventError as exc:
        raise HTTPException(status_code=422, detail=f"event does not match Avro schema: {exc}")
    except PublishError as exc:
        raise HTTPException(status_code=503, detail=f"Kafka is unavailable: {exc}")
    return EventOut(event_id=event.event_id, schema_version=event.schema_version, partition=partition, offset=offset)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}
