"""п.9: метрики consumer в формате Prometheus."""

from prometheus_client import Counter, Gauge, Histogram

CONSUMER_LAG = Gauge(
    "consumer_lag",
    "Отставание consumer от конца топика: latest offset минус committed offset",
    ["partition"],
)
EVENTS_PROCESSED = Counter(
    "events_processed_total",
    "События, применённые к состоянию склада",
    ["event_type"],
)
EVENT_PROCESSING_DURATION = Histogram(
    "event_processing_duration_seconds",
    "Время обработки одного события: от получения из Kafka до записи в Cassandra или отправки в DLQ",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
CASSANDRA_WRITE_ERRORS = Counter(
    "cassandra_write_errors_total",
    "Неудачные попытки записать событие в Cassandra",
)
# Сверх задания: куда делись события, которые не были применены
EVENTS_SKIPPED = Counter(
    "events_skipped_total",
    "Пропущенные события: duplicate — повторная доставка, stale — пришло позже более нового",
    ["reason"],
)
EVENTS_DLQ = Counter(
    "events_dlq_total",
    "События, отправленные в DLQ",
    ["error_code"],
)
