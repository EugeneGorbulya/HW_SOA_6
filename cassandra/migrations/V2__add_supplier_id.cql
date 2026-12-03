-- п.10: поле supplier_id из схемы события V2. У строк от событий V1 колонка остаётся пустой (null)
ALTER TABLE warehouse.events_by_product ADD IF NOT EXISTS supplier_id text;
