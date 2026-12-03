.PHONY: up down ps logs test cqlsh ring groups schema dlq stop-consumer start-consumer

up:
	docker compose up --build -d

down:
	docker compose down -v

ps:
	docker compose ps -a

logs:
	docker compose logs -f --no-log-prefix consumer

# E2E-сценарии 1–5, 7, 8 из задания. Если система не поднята — поднимет нужные сервисы сама
test:
	docker compose build tests
	docker compose run --rm tests

cqlsh:
	docker exec -it cassandra-1 cqlsh -k warehouse

# п.8: состояние нод кластера (UN — Up/Normal, DN — Down/Normal)
ring:
	docker exec cassandra-1 nodetool status

# п.1: закоммиченные offset'ы и lag группы consumer по партициям
groups:
	docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
		--describe --group warehouse-state-consumer

# п.10: версии схемы в Schema Registry
schema:
	@curl -s http://localhost:8081/subjects/warehouse-events-value/versions; echo
	@curl -s http://localhost:8081/config/warehouse-events-value; echo

# п.7: содержимое DLQ
dlq:
	docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
		--topic warehouse-events-dlq --from-beginning --timeout-ms 5000

# п.9: остановить и запустить чтение из Kafka, не останавливая сервис (метрики продолжают отдаваться)
stop-consumer:
	@curl -s -X POST http://localhost:8001/consumer/stop; echo

start-consumer:
	@curl -s -X POST http://localhost:8001/consumer/start; echo
