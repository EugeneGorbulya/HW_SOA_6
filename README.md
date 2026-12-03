# ДЗ №6 — Smart Warehouse: Event-Driven State Management with Cassandra

Event-driven система управления складом. Python 3.12, FastAPI, confluent-kafka (Avro + Schema Registry), Kafka 4.1 (KRaft),
Cassandra 5.0 (3 ноды), Prometheus 3.5, Grafana 12.3.

![Архитектура](docs/architecture.svg)

- **WMS Service (producer)** — принимает события склада по HTTP и сам генерирует синтетические операции;
  публикует их в topic `warehouse-events` в формате Avro.
- **Kafka + Schema Registry** — topic `warehouse-events` (3 партиции) и `warehouse-events-dlq`; в Schema Registry
  две версии схемы события.
- **Consumer Service** — читает события, отбрасывает дубли и опоздавшие, считает новое состояние склада и пишет его
  в Cassandra одним BATCH. События, которые обработать нельзя, отправляет в DLQ. Отдаёт `/metrics` и `/health`.
- **Cassandra** — кластер из 3 нод, keyspace `warehouse` с `replication_factor = 3`.
- **Prometheus + Grafana** — метрики consumer, дашборд и алерт на consumer lag.

## Запуск

```bash
docker compose up --build
```

Ручных шагов нет. Порядок старта задан через `depends_on` с healthcheck: `kafka` → `kafka-init` (создаёт топики
и завершается) и `schema-registry`; `cassandra-1` → `cassandra-2` → `cassandra-3` → `cassandra-migrations`
(применяет `cassandra/migrations/*.cql` и завершается); затем `producer`, `consumer`; `prometheus`, `grafana`.

Старт занимает около 4 минут: ноды Cassandra входят в кольцо по одной, каждая примерно за 70 секунд. После старта
генератор шлёт 2 события в секунду по товарам `GEN-*` в зонах `GEN-ZONE-*` — дашборд живой сразу. События, отправленные
вручную, с ними не пересекаются. Генератор отключается переменной `GENERATOR_ENABLED=false`.

| Что | Где |
|---|---|
| WMS Service: `POST /events` (Swagger UI — `/docs`) | http://localhost:8000 |
| Consumer Service: `GET /health`, `GET /metrics`, `POST /consumer/stop`, `POST /consumer/start` | http://localhost:8001 |
| Grafana, дашборд «Smart Warehouse — consumer» (открывается без логина; редактирование — `admin` / `admin`) | http://localhost:3000 |
| Prometheus; состояние алертов — `/alerts` | http://localhost:9090 |
| Schema Registry | http://localhost:8081 |
| Cassandra CQL (нода `cassandra-1`) | `localhost:9042` |

E2E-сценарии 1–5, 7 и 8 из задания — одной командой; образ тестов собирается при первом запуске:

```bash
docker compose run --rm tests
```

Остановить и удалить данные:

```bash
docker compose down -v
```

## Структура

```
schemas/warehouse_event_v1.avsc       Avro-схема события, версия 1
schemas/warehouse_event_v2.avsc       версия 2: добавлено supplier_id
docker-compose.yml                    вся система
producer/                             WMS Service
  app/main.py                         FastAPI: POST /events, GET /health
  app/schemas.py                      модель входящего события (pydantic), выбор версии схемы и ключа партиции
  app/publisher.py                    регистрация схем V1 и V2, сериализация Avro, публикация в Kafka
  app/generator.py                    генератор синтетических складских операций
consumer/                             Consumer Service
  app/main.py                         FastAPI: /health, /metrics, остановка и запуск чтения
  app/consumer.py                     цикл чтения Kafka: commit после обработки, DLQ, расчёт consumer_lag
  app/events.py                       разбор события по версии схемы, проверка полей
  app/processor.py                    бизнес-логика: дубли, порядок, расчёт новых остатков
  app/storage.py                      запросы к Cassandra, logged batch, уровни согласованности
  app/dlq.py                          публикация в warehouse-events-dlq
  app/metrics.py                      метрики Prometheus
  app/models.py                       внутренние структуры и типы ошибок
cassandra/migrations/                 V1__init.cql (keyspace и таблицы), V2__add_supplier_id.cql
cassandra/migrate.sh                  применяет миграции по порядку
prometheus/                           prometheus.yml, alerts.yml
grafana/                              datasource и дашборд
tests/                                E2E-сценарии (pytest)
docs/                                 схема архитектуры (.puml, .svg), снимок дашборда
```

## Соответствие пунктам

| Пункт | Где сделано |
|---|---|
| 1. Consumer, at-least-once | `consumer/app/consumer.py`: группа `warehouse-state-consumer`, `enable.auto.commit=false`, синхронный commit после обработки |
| 2. Модель данных | `cassandra/migrations/V1__init.cql`, раздел «п.2» ниже |
| 3. Обработка событий | `consumer/app/processor.py`: по обработчику на каждый из 8 типов событий |
| 4. Идемпотентность | таблица `processed_events`, проверка в `EventProcessor.process` |
| 5. Консистентность таблиц | `WarehouseStorage.apply`: один logged BATCH на событие |
| 6. События вне порядка | `last_event_ts` в `inventory_by_product_zone`, `Inventory.is_stale` |
| 7. DLQ | `consumer/app/dlq.py`, topic `warehouse-events-dlq` |
| 8. Кластер Cassandra | `docker-compose.yml`: `cassandra-1..3`; keyspace с `NetworkTopologyStrategy`, RF = 3; запись и чтение `QUORUM` |
| 9. Мониторинг | `consumer/app/metrics.py`, `/health`, `prometheus/`, `grafana/` |
| 10. Schema Evolution | `schemas/*.avsc`, `producer/app/publisher.py`, `consumer/app/events.py`, `V2__add_supplier_id.cql` |

## Как отправить событие

```bash
send() { curl -s -X POST localhost:8000/events -H 'Content-Type: application/json' -d "$1"; echo; }
cql()  { docker exec cassandra-1 cqlsh -e "$1"; }

send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
# {"event_id":"592b20d3-…","schema_version":1,"partition":1,"offset":53}
```

`event_id` и `timestamp` можно не передавать: producer подставит UUID и текущее время. Чтобы отправить дубль,
передайте тот же `event_id`; чтобы отправить событие «из прошлого» — свой `timestamp` (ISO 8601).

| Событие | Поля |
|---|---|
| `PRODUCT_RECEIVED` | `product_id`, `zone_id`, `quantity`; в схеме V2 ещё `supplier_id` |
| `PRODUCT_SHIPPED`, `PRODUCT_RESERVED`, `PRODUCT_RELEASED` | `product_id`, `zone_id`, `quantity` |
| `PRODUCT_MOVED` | `product_id`, `from_zone_id`, `to_zone_id`, `quantity` |
| `INVENTORY_COUNTED` | `product_id`, `zone_id`, `counted_quantity` |
| `ORDER_CREATED` | `order_id`, `items`: `[{"product_id", "quantity", "zone_id"}]`, `zone_id` необязателен |
| `ORDER_COMPLETED` | `order_id` |

Producer проверяет только форму события. Бизнес-правила (количество больше нуля, хватает ли остатка) проверяет consumer:
иначе невалидное событие не дошло бы до него и до DLQ.

## п.1. Kafka consumer

- Topic `warehouse-events`, consumer group `warehouse-state-consumer`.
- `enable.auto.commit = false`. Offset коммитится синхронно и только после того, как событие записано в Cassandra
  (или в DLQ). Если сервис упадёт между записью и commit, после рестарта событие придёт ещё раз и будет отброшено
  как дубль (п.4) — это и есть at-least-once.
- При старте consumer пишет в лог, с какого offset продолжает каждую партицию:
  `partition 1 assigned, reading from offset 264`. Проверено: после `docker compose stop consumer` и `start` offset'ы
  в логе совпадают с `CURRENT-OFFSET` из `make groups`; после `docker compose kill consumer` — тоже, партиции
  возвращаются через 10 секунд (`session.timeout.ms`).
- Каждое событие — строка в логе:
  `event processed: event_id=… event_type=PRODUCT_RECEIVED partition=1 offset=53 schema=V1 result=applied`.
  `result` — `applied`, `duplicate` (п.4) или `stale` (п.6).
- Ключ сообщения — `product_id`: события одного товара лежат в одной партиции и читаются в том порядке, в каком
  отправлены. У событий заказа ключ — `order_id`.

## п.2. Модель данных Cassandra

Таблицы спроектированы от запросов: одна таблица — один сценарий чтения, запрос всегда попадает в одну партицию.
JOIN нет, данные об остатках повторяются в трёх таблицах.

| Таблица | Запрос | Partition key | Clustering key |
|---|---|---|---|
| `inventory_by_product_zone` | остаток товара в зоне; все зоны товара | `product_id` | `zone_id` |
| `inventory_by_product` | остаток товара в целом | `product_id` | — |
| `inventory_by_zone` | все товары в зоне | `zone_id` | `product_id` |
| `orders_by_id` | заказ и его позиции | `order_id` | `product_id`, `zone_id` |
| `events_by_product` | история событий товара, новые сверху | `product_id` | `event_ts DESC`, `event_id`, `zone_id` |
| `processed_events` | обработано ли событие | `event_id` | — |

```sql
SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?;
SELECT * FROM inventory_by_product WHERE product_id = ?;
SELECT * FROM inventory_by_zone WHERE zone_id = ?;
SELECT * FROM orders_by_id WHERE order_id = ?;
SELECT * FROM events_by_product WHERE product_id = ?;
```

Почему ключи такие:

- **`inventory_by_product_zone`**: partition key `product_id` — все зоны товара лежат в одной партиции. Consumer читает
  их одним запросом, меняет нужные и тут же считает сумму для `inventory_by_product`. Clustering key `zone_id`
  делает строку (товар, зона) уникальной и даёт точечный поиск. Здесь же `last_event_ts` для п.6.
- **`inventory_by_product`**: одна строка на товар с готовой суммой `total_available`, `total_reserved`. Сумму считает
  consumer при записи; при чтении агрегировать нечего.
- **`inventory_by_zone`**: те же остатки, но ключи наоборот. Без этой таблицы запрос «что лежит в зоне» потребовал
  бы обхода всех партиций (`ALLOW FILTERING`).
- **`orders_by_id`**: партиция — заказ, строка — позиция (товар, зона, количество). Статус и даты объявлены `STATIC`:
  значение одно на весь заказ. `ORDER_COMPLETED` несёт только `order_id` — позиции consumer берёт отсюда.
- **`events_by_product`**: история для аудита. Строка — изменение одной строки остатков одним событием
  (`available_delta`, `reserved_delta`); перемещение даёт две строки. `CLUSTERING ORDER BY (event_ts DESC)` — последние
  события читаются первыми. Сюда же пишется `supplier_id` (п.10).
- **`processed_events`**: поиск по `event_id` — чтение одной партиции. TTL 7 дней равен сроку хранения сообщений
  в Kafka: позже дубль прийти уже не может.

## п.3. Обработка событий

| Событие | Изменение состояния |
|---|---|
| `PRODUCT_RECEIVED` | `available += quantity` в зоне |
| `PRODUCT_SHIPPED` | `available -= quantity` в зоне |
| `PRODUCT_MOVED` | `available -= quantity` в зоне-источнике, `+= quantity` в зоне-получателе |
| `PRODUCT_RESERVED` | `available -= quantity`, `reserved += quantity` |
| `PRODUCT_RELEASED` | `reserved -= quantity`, `available += quantity` |
| `INVENTORY_COUNTED` | `available = counted_quantity` |
| `ORDER_CREATED` | заказ со статусом `CREATED`; каждая позиция резервируется как `PRODUCT_RESERVED` |
| `ORDER_COMPLETED` | заказ → `COMPLETED`; по каждой позиции `reserved -= quantity`, `available` не меняется |

Consumer читает текущие остатки товара, применяет событие и записывает новые значения — не «+10», а итоговое
число. Поэтому результат зависит только от события и состояния до него, а повторная запись того же batch ничего
не меняет. Состояние хранится только в Cassandra: в памяти сервиса между событиями ничего нет, рестарт его не теряет.

Позиция заказа может не содержать `zone_id` (так в сценарии 1 из задания). Тогда consumer резервирует товар
в зонах по порядку `zone_id`, пока не наберёт количество, и записывает выбранные зоны в `orders_by_id`.

Остаток и резерв не могут стать отрицательными: такое событие уходит в DLQ с кодом `INSUFFICIENT_STOCK`
или `INSUFFICIENT_RESERVED`.

## п.4. Идемпотентность

Перед обработкой consumer ищет `event_id` в `processed_events`. Нашёл — событие пропускается
(`result=duplicate`, метрика `events_skipped_total{reason="duplicate"}`), offset коммитится.

Отметка в `processed_events` пишется в том же batch, что и новые остатки (п.5). Она появляется тогда и только тогда,
когда событие изменило состояние: не бывает «состояние изменено, а отметки нет».

## п.5. Консистентность денормализованных таблиц

Одно событие — один **logged BATCH** (`WarehouseStorage.apply`) с уровнем `QUORUM`. В него входят:

- новые остатки в `inventory_by_product_zone`, `inventory_by_zone` и сумма в `inventory_by_product`;
- строки истории в `events_by_product`;
- заказ в `orders_by_id` (для `ORDER_*`);
- отметка в `processed_events`.

Logged batch сначала записывается в batchlog на нескольких нодах, потом применяется. Если координатор упадёт
посередине, другая нода доведёт batch до конца — частичного обновления таблиц не остаётся.

## п.6. События вне порядка

Подход — **timestamp с проверкой**. В строке `inventory_by_product_zone` хранится `last_event_ts` — время последнего
события, применённого к этому товару в этой зоне. Событие применяется, только если его `timestamp` не старше
`last_event_ts` каждой строки, которую оно меняет (у перемещения их две, у заказа — по числу позиций). Опоздавшее
событие игнорируется целиком: `result=stale`, метрика `events_skipped_total{reason="stale"}`, offset коммитится.

Проверка на опоздание идёт раньше бизнес-проверок: устаревшей отгрузке незачем попадать в DLQ из-за того, что товара
с тех пор стало меньше.

## п.7. Dead Letter Queue

Событие, которое обработать нельзя, публикуется в `warehouse-events-dlq` (JSON), после чего offset коммитится и consumer
читает дальше. Цикл обработки из-за такого события не падает.

```json
{
  "original_event": {"event_id": "fa15e5f0-…", "event_type": "PRODUCT_SHIPPED", "timestamp": "2026-12-03T06:38:44.345000Z",
                     "product_id": "SKU-005", "zone_id": "ZONE-A", "from_zone_id": null, "to_zone_id": null,
                     "quantity": -5, "counted_quantity": null, "order_id": null, "items": []},
  "error_reason": "Invalid quantity: -5 (must be positive)",
  "error_code": "VALIDATION_ERROR",
  "failed_at": "2026-12-03T06:38:44Z",
  "kafka_metadata": {"topic": "warehouse-events", "partition": 0, "offset": 162}
}
```

| `error_code` | Когда |
|---|---|
| `VALIDATION_ERROR` | нет обязательного поля, количество не положительное, перемещение в ту же зону |
| `INSUFFICIENT_STOCK`, `INSUFFICIENT_RESERVED` | не хватает доступного остатка или резерва |
| `ORDER_NOT_FOUND`, `ORDER_ALREADY_EXISTS`, `INVALID_ORDER_STATUS` | событие заказа не подходит к его состоянию |
| `DESERIALIZATION_ERROR` | сообщение не в формате Avro; в `original_event` — исходные байты в base64 |
| `UNSUPPORTED_SCHEMA_VERSION` | версия схемы, которую consumer ещё не умеет разбирать |
| `CASSANDRA_ERROR` | Cassandra не ответила за 3 попытки |

Гарантированный сценарий — `PRODUCT_SHIPPED` с `quantity = -5` (сценарий 5 ниже). Посмотреть DLQ: `make dlq`.

## п.8. Кластер Cassandra

- Три ноды `cassandra-1`, `cassandra-2`, `cassandra-3` в одном кластере `warehouse`, датацентр `dc1`.
  Имена контейнеров фиксированы, команды из задания работают как есть: `docker exec cassandra-1 nodetool status`,
  `docker stop cassandra-2`.
- Keyspace: `NetworkTopologyStrategy`, `'dc1': 3` — копия каждой строки на всех трёх нодах.
- **Запись — `QUORUM`**: подтверждают 2 ноды из 3.
- **Чтение — `QUORUM`**. Consumer считает новое состояние из прочитанного и по чтению решает, дубль событие
  или нет. При R + W > RF (2 + 2 > 3) хотя бы одна из ответивших нод видела последнюю подтверждённую запись, поэтому
  чтение не вернёт устаревший остаток. С `ONE` чтение быстрее, но может попасть на отставшую ноду (например, только
  что вернувшуюся в кластер): consumer посчитал бы остаток от старого значения или не увидел бы отметку об
  обработке и применил событие второй раз. Для отчётов и дашбордов, где секунда отставания не важна, подошёл бы `ONE`.
- При одной остановленной ноде `QUORUM` достижим — система работает без ошибок. При двух — нет: `/health` отдаёт 503,
  растёт `cassandra_write_errors_total`, события после трёх попыток уходят в DLQ с `CASSANDRA_ERROR`.

Разница уровней при остановленной ноде (сценарий 6):

| Уровень | Нужно ответов | 3 ноды живы | 1 нода остановлена |
|---|---|---|---|
| `ONE` | 1 | работает | работает |
| `QUORUM` | 2 | работает | работает |
| `ALL` | 3 | работает | `Cannot achieve consistency level ALL` (нужно 3 реплики, живых 2) |

## п.9. Мониторинг

Метрики на `http://localhost:8001/metrics`:

| Метрика | Тип | Что показывает |
|---|---|---|
| `consumer_lag{partition}` | Gauge | latest offset − committed offset по каждой партиции |
| `events_processed_total{event_type}` | Counter | события, применённые к состоянию |
| `event_processing_duration_seconds` | Histogram | время обработки одного события |
| `cassandra_write_errors_total` | Counter | неудачные попытки записать событие в Cassandra |
| `events_skipped_total{reason}` | Counter | пропущенные события: `duplicate`, `stale` (сверх задания) |
| `events_dlq_total{error_code}` | Counter | события, отправленные в DLQ (сверх задания) |

`consumer_lag` считает отдельный поток со своим клиентом Kafka, раз в 2 секунды. Он не зависит от цикла обработки:
если consumer остановлен или занят, метрика продолжает обновляться.

`GET /health` отдаёт 200, если consumer читает Kafka и Cassandra отвечает на запрос с уровнем `QUORUM`; иначе 503:

```json
{"status": "unavailable", "kafka": "consumer stopped", "cassandra": "available"}
```

Prometheus опрашивает consumer раз в 5 секунд. Алерты (`prometheus/alerts.yml`, состояние —
http://localhost:9090/alerts):

- `ConsumerLagHigh` — `sum(consumer_lag) > 50` дольше 15 секунд;
- `ConsumerDown` — сервис не отвечает на `/metrics` дольше 15 секунд.

Дашборд Grafana: consumer lag по партициям (пунктир — порог алерта), throughput по типам событий, ошибки записи
в Cassandra, время обработки (p50, p95), DLQ и пропущенные события, состояние алерта.

![Дашборд](docs/dashboard.jpg)

**Как остановить consumer для сценария 7.** Метрику `consumer_lag` отдаёт сам Consumer Service. Если остановить его
контейнер, отдавать её будет некому, и рост lag на графике не увидеть. Поэтому чтение из Kafka останавливается
отдельно от сервиса: `POST /consumer/stop` (`make stop-consumer`) закрывает Kafka-consumer, сервис и метрики
продолжают работать. `POST /consumer/start` запускает чтение с закоммиченного offset. Если остановить контейнер
целиком, сработает `ConsumerDown`, а lag можно посмотреть со стороны Kafka: `make groups`.

## п.10. Schema Evolution

- Subject `warehouse-events-value`, стратегия совместимости **BACKWARD**: новая схема обязана читать данные,
  записанные предыдущей. Поэтому новое поле добавляется только со значением по умолчанию.
- V1 — `schemas/warehouse_event_v1.avsc`. V2 — `schemas/warehouse_event_v2.avsc`: добавлено
  `{"name": "supplier_id", "type": ["null", "string"], "default": null}`.
- Producer при старте задаёт subject совместимость `BACKWARD`, регистрирует V1, проверяет V2 через
  `POST /compatibility/…` и регистрирует V2. Несовместимую схему Schema Registry не примет.
- Версию события выбирает producer: событие с `supplier_id` сериализуется схемой V2, без него — V1
  (можно задать явно полем `schema_version`). Оба вида идут в один topic.
- В каждом сообщении записан id схемы (байты 1–4). Consumer по нему узнаёт номер версии и вызывает свой разбор:
  `parse_v1` ставит `supplier_id = None`, `parse_v2` берёт его из события (`consumer/app/events.py`, словарь `PARSERS`).
- Миграция `V2__add_supplier_id.cql` добавляет колонку `supplier_id` в `events_by_product`. У строк от событий V1 она
  пустая (`null`), у V2 — заполнена. В той же таблице колонка `schema_version`.

**Как добавить новую версию события (V3):**

1. Создать `schemas/warehouse_event_v3.avsc`. Новые поля — только с `default`; менять тип существующих полей
   и добавлять обязательные нельзя.
2. Проверить совместимость до выкладки:
   ```bash
   jq -n --rawfile schema schemas/warehouse_event_v3.avsc '{schema: $schema}' | curl -s -X POST \
     -H 'Content-Type: application/vnd.schemaregistry.v1+json' -d @- \
     http://localhost:8081/compatibility/subjects/warehouse-events-value/versions/latest
   # {"is_compatible":true}
   ```
3. Если поле нужно хранить — добавить миграцию `cassandra/migrations/V3__….cql` с `ALTER TABLE … ADD IF NOT EXISTS`.
4. Consumer: поле в `Event` (`models.py`), функция `parse_v3` и строка в `PARSERS` (`events.py`), запись поля
   в `storage.py`.
5. Выкатить consumer. При BACKWARD сначала обновляются читатели: новый consumer понимает и старые, и новые события.
6. Producer: добавить версию 3 в `publisher.py` (регистрация и сериализатор) и поле в `EventIn` (`schemas.py`).
   Выкатить producer — только теперь в топике появятся события V3.

## E2E-сценарии

Хелперы `send` и `cql` — из раздела «Как отправить событие». Сценарии 1–5, 7, 8 автоматизированы в
`tests/test_scenarios.py`.

**Сценарий 1 — базовый цикл (п.1–3)**

```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'"   # available=100
cql "SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-001'"                             # total_available=100
send '{"event_type":"PRODUCT_RESERVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":30}'          # 70 / 30
send '{"event_type":"PRODUCT_MOVED","product_id":"SKU-001","from_zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":20}'  # A: 50, B: 20
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":10}'           # A: 40
send '{"event_type":"ORDER_CREATED","order_id":"ORD-001","items":[{"product_id":"SKU-001","quantity":15}]}'  # reserved 30 → 45
send '{"event_type":"ORDER_COMPLETED","order_id":"ORD-001"}'                                              # reserved 45 → 30
cql "SELECT zone_id, available_quantity, reserved_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001'"
cql "SELECT * FROM warehouse.orders_by_id WHERE order_id='ORD-001'"
```

**Сценарий 2 — идемпотентность (п.4)**

```bash
send '{"event_id":"evt-002","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
send '{"event_id":"evt-002","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
cql "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-002' AND zone_id='ZONE-A'"  # 50, не 100
docker compose logs consumer | grep evt-002    # result=applied, затем result=duplicate
```

**Сценарий 3 — консистентность таблиц (п.5)**

```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-003","zone_id":"ZONE-A","quantity":100}'
cql "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-003' AND zone_id='ZONE-A'"   # available=100
cql "SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-003'"                             # total_available=100
cql "SELECT * FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A'"                                    # есть SKU-003, available=100
```

**Сценарий 4 — события вне порядка (п.6)**

```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":100,"timestamp":"2026-04-01T12:00:00Z"}'
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":20,"timestamp":"2026-04-01T12:05:00Z"}'
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":50,"timestamp":"2026-04-01T12:02:00Z"}'
cql "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-004' AND zone_id='ZONE-A'"  # 80
docker compose logs consumer | grep result=stale
```

**Сценарий 5 — DLQ (п.7)**

```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":10}'
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":-5}'
make dlq                                                # событие с "error_reason": "Invalid quantity: -5 (must be positive)"
curl -s localhost:8001/health                           # consumer работает
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":4}'
cql "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-005' AND zone_id='ZONE-A'"  # 6
```

**Сценарий 6 — отказ ноды Cassandra (п.8)**

```bash
docker exec cassandra-1 nodetool status                 # три ноды UN
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":200}'
docker stop cassandra-2
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":50}'
Q="SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-006' AND zone_id='ZONE-A'"
cql "CONSISTENCY ONE; $Q"                               # 150
cql "CONSISTENCY QUORUM; $Q"                            # 150
cql "CONSISTENCY ALL; $Q"                               # Cannot achieve consistency level ALL
curl -s localhost:8001/metrics | grep cassandra_write_errors_total   # 0
docker start cassandra-2
docker exec cassandra-1 nodetool status                 # через 10–20 секунд снова три ноды UN
```

**Сценарий 7 — мониторинг и consumer lag (п.9)**

```bash
curl -i localhost:8001/health                           # 200
curl -s localhost:8001/metrics | grep -E '^(consumer_lag|events_processed_total)'
make stop-consumer                                      # lag растёт: генератор шлёт 2 события в секунду
# через ~1 минуту: http://localhost:9090/alerts — ConsumerLagHigh FIRING, на дашборде панель «Алерт» красная
make start-consumer                                     # lag падает до 0, алерт гаснет
```

**Сценарий 8 — Schema Evolution (п.10)**

```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-008","zone_id":"ZONE-A","quantity":10}'                           # schema_version 1
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-008","zone_id":"ZONE-A","quantity":5,"supplier_id":"SUP-001"}'    # schema_version 2
cql "SELECT event_type, schema_version, supplier_id, available_delta FROM warehouse.events_by_product WHERE product_id='SKU-008'"
#  PRODUCT_RECEIVED | 2 | SUP-001 | 5
#  PRODUCT_RECEIVED | 1 |    null | 10
make schema                                             # [1,2] и {"compatibilityLevel":"BACKWARD"}
curl -s localhost:8081/subjects/warehouse-events-value/versions/2 | jq -r .schema | jq '.fields[-1]'
```

## Принятые решения

- **Один экземпляр consumer.** Обработка — «прочитать остаток, посчитать, записать» без блокировок. Два consumer,
  одновременно меняющие один товар, могли бы затереть запись друг друга. Для масштабирования понадобились бы
  lightweight transactions (`IF last_event_ts = ?`) или ключ партиции, покрывающий все строки события.
- **Ошибка Cassandra → 3 попытки → DLQ.** По заданию ошибка обработки не должна блокировать consumer. Цена: при потере
  кворума события уходят в DLQ и состояние отстаёт, пока их не отправят заново. Альтернатива — не коммитить offset
  и ждать Cassandra: порядок сохраняется, но consumer стоит.
- **Проверка порядка — по строке (товар, зона).** Событие с тем же `timestamp`, что у последнего применённого, устаревшим
  не считается: два разных события могут случиться в одну миллисекунду, а дубль отсекается по `event_id`.
- **Вместимость зон не проверяется:** в событиях нет справочника зон, ни один пункт задания его не требует.
- **`events_by_product` растёт без ограничения** в пределах партиции товара. При большом потоке в partition key
  добавляют период: `(product_id, month)`.
- **Kafka — один брокер.** Отказоустойчивость в этом задании показывается на Cassandra.
- **Миграции — `cqlsh` и `IF NOT EXISTS`.** Каждый запрос можно выполнять повторно, поэтому таблица версий не нужна.
