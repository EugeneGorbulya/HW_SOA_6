-- п.8: NetworkTopologyStrategy, в датацентре dc1 три реплики — копия каждой строки лежит на всех трёх нодах
CREATE KEYSPACE IF NOT EXISTS warehouse
    WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

-- Остатки товара по зонам.
--   SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?;  -- остаток в конкретной зоне
--   SELECT * FROM inventory_by_product_zone WHERE product_id = ?;                  -- все зоны товара
-- partition key = product_id: все зоны товара лежат в одной партиции, consumer читает их одним запросом.
-- clustering key = zone_id: строка внутри партиции, по ней точечный поиск.
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id         text,
    zone_id            text,
    available_quantity int,
    reserved_quantity  int,
    last_event_ts      timestamp,  -- время последнего применённого события; по нему отбрасываются опоздавшие (п.6)
    updated_at         timestamp,
    PRIMARY KEY ((product_id), zone_id)
);

-- Остаток товара в целом, уже просуммированный по зонам.
--   SELECT * FROM inventory_by_product WHERE product_id = ?;
-- Одна строка на товар: сумму считает consumer при записи, при чтении ничего агрегировать не нужно.
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id      text PRIMARY KEY,
    total_available int,
    total_reserved  int,
    updated_at      timestamp
);

-- Что лежит в зоне.
--   SELECT * FROM inventory_by_zone WHERE zone_id = ?;
-- Те же данные, что в inventory_by_product_zone, но ключи наоборот: partition key = zone_id, clustering key = product_id.
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id            text,
    product_id         text,
    available_quantity int,
    reserved_quantity  int,
    updated_at         timestamp,
    PRIMARY KEY ((zone_id), product_id)
);

-- Заказ и его позиции.
--   SELECT * FROM orders_by_id WHERE order_id = ?;
-- partition key = order_id: заказ целиком в одной партиции. Позиция — строка (product_id, zone_id).
-- Статус и даты — STATIC: одно значение на весь заказ, а не на каждую позицию.
CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    order_id     text,
    product_id   text,
    zone_id      text,
    quantity     int,
    status       text STATIC,
    created_at   timestamp STATIC,
    completed_at timestamp STATIC,
    PRIMARY KEY ((order_id), product_id, zone_id)
);

-- История применённых событий по товару (аудит), новые сверху.
--   SELECT * FROM events_by_product WHERE product_id = ?;
--   SELECT * FROM events_by_product WHERE product_id = ? AND event_ts >= ?;
-- Строка — изменение одной строки остатков одним событием: перемещение даёт две строки (-N в одной зоне, +N в другой).
CREATE TABLE IF NOT EXISTS warehouse.events_by_product (
    product_id      text,
    event_ts        timestamp,
    event_id        text,
    zone_id         text,
    event_type      text,
    available_delta int,
    reserved_delta  int,
    order_id        text,
    schema_version  int,
    PRIMARY KEY ((product_id), event_ts, event_id, zone_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC, zone_id ASC);

-- Обработанные события (п.4): перед обработкой consumer ищет здесь event_id.
--   SELECT event_id FROM processed_events WHERE event_id = ?;
-- TTL 7 дней = срок хранения сообщений в Kafka: позже дубль прийти уже не может, строку можно забыть.
CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id        text PRIMARY KEY,
    event_type      text,
    event_ts        timestamp,
    processed_at    timestamp,
    kafka_partition int,
    kafka_offset    bigint
) WITH default_time_to_live = 604800;
