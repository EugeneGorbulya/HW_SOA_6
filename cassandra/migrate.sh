#!/bin/sh
# Применяет миграции по порядку имён. Все запросы — CREATE/ALTER ... IF NOT EXISTS, поэтому повторный запуск безопасен.
set -e
for file in /migrations/*.cql; do
    echo "applying $(basename "$file")"
    cqlsh "$CASSANDRA_HOST" --request-timeout=60 -f "$file"
done
echo "Cassandra migrations applied"
