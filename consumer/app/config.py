import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "warehouse-events")
KAFKA_DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "warehouse-events-dlq")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "warehouse-state-consumer")

CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOSTS", "localhost").split(",")
CASSANDRA_KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "warehouse")
CASSANDRA_LOCAL_DC = os.getenv("CASSANDRA_LOCAL_DC", "dc1")
# п.8: уровни согласованности. QUORUM при RF = 3 — ответ двух нод из трёх
CASSANDRA_WRITE_CONSISTENCY = os.getenv("CASSANDRA_WRITE_CONSISTENCY", "QUORUM")
CASSANDRA_READ_CONSISTENCY = os.getenv("CASSANDRA_READ_CONSISTENCY", "QUORUM")
# Сколько раз пробовать обработать событие при ошибке Cassandra, прежде чем отправить его в DLQ
CASSANDRA_MAX_ATTEMPTS = int(os.getenv("CASSANDRA_MAX_ATTEMPTS", "3"))
CASSANDRA_RETRY_DELAY_MS = int(os.getenv("CASSANDRA_RETRY_DELAY_MS", "500"))

# Как часто пересчитывать метрику consumer_lag
LAG_REFRESH_SECONDS = float(os.getenv("LAG_REFRESH_SECONDS", "2"))
