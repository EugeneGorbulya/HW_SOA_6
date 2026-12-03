# Миграции Cassandra внутри образа (без bind-mount); cqlsh берём из образа сервера
FROM cassandra:5.0
COPY migrations/ /migrations/
COPY --chmod=755 migrate.sh /migrate.sh
ENTRYPOINT ["/migrate.sh"]
