import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from app.consumer import LagMonitor, WarehouseConsumer
from app.dlq import DeadLetterQueue
from app.processor import EventProcessor
from app.storage import WarehouseStorage

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
# драйвер Cassandra пишет предупреждение на каждую попытку переподключиться к остановленной ноде,
# клиент Schema Registry — строку на каждый HTTP-запрос
logging.getLogger("cassandra").setLevel(logging.ERROR)
logging.getLogger("httpx2").setLevel(logging.WARNING)


@asynccontextmanager
async def lifespan(app: FastAPI):
    storage = WarehouseStorage()
    dlq = DeadLetterQueue()
    consumer = WarehouseConsumer(EventProcessor(storage), dlq)
    lag_monitor = LagMonitor()
    app.state.storage = storage
    app.state.consumer = consumer
    app.state.lag_monitor = lag_monitor
    consumer.start()
    lag_monitor.start()
    yield
    consumer.stop()
    lag_monitor.stop()
    dlq.close()
    storage.close()


app = FastAPI(title="Warehouse Consumer Service", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health(request: Request) -> JSONResponse:
    """п.9: 200, если consumer подключён к Kafka и Cassandra доступна, иначе 503."""
    state = request.app.state
    if not state.consumer.running:
        kafka = "consumer stopped"
    elif not state.lag_monitor.kafka_connected:
        kafka = "disconnected"
    else:
        kafka = "connected"
    cassandra = "available" if state.storage.is_available() else "unavailable"

    healthy = kafka == "connected" and cassandra == "available"
    return JSONResponse(
        status_code=200 if healthy else 503,
        content={"status": "ok" if healthy else "unavailable", "kafka": kafka, "cassandra": cassandra},
    )


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


# Остановка и запуск чтения из Kafka без остановки сервиса — для сценария «consumer остановлен, lag растёт»
@app.post("/consumer/stop")
def stop_consumer(request: Request) -> dict:
    request.app.state.consumer.stop()
    return {"consumer": "stopped"}


@app.post("/consumer/start")
def start_consumer(request: Request) -> dict:
    request.app.state.consumer.start()
    return {"consumer": "running"}
