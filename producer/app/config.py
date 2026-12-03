import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "warehouse-events")
SCHEMAS_DIR = os.getenv("SCHEMAS_DIR", "/app/schemas")

# Генератор синтетических складских операций: товары GEN-*, зоны GEN-ZONE-*
GENERATOR_ENABLED = os.getenv("GENERATOR_ENABLED", "true").lower() == "true"
GENERATOR_EVENTS_PER_SECOND = float(os.getenv("GENERATOR_EVENTS_PER_SECOND", "2"))
