"""Разбор события по версии схемы (п.10) и проверка его полей."""

from app.models import Event, OrderItem, ProcessingError, ValidationError

REQUIRED_FIELDS = {
    "PRODUCT_RECEIVED": ("product_id", "zone_id", "quantity"),
    "PRODUCT_SHIPPED": ("product_id", "zone_id", "quantity"),
    "PRODUCT_MOVED": ("product_id", "from_zone_id", "to_zone_id", "quantity"),
    "PRODUCT_RESERVED": ("product_id", "zone_id", "quantity"),
    "PRODUCT_RELEASED": ("product_id", "zone_id", "quantity"),
    "INVENTORY_COUNTED": ("product_id", "zone_id", "counted_quantity"),
    "ORDER_CREATED": ("order_id", "items"),
    "ORDER_COMPLETED": ("order_id",),
}


def parse_v1(record: dict) -> Event:
    """Схема V1: поля supplier_id в событии нет — во внутреннем виде оно получает значение по умолчанию None."""
    return _build(record, schema_version=1, supplier_id=None)


def parse_v2(record: dict) -> Event:
    """Схема V2: supplier_id есть в событии (может быть null)."""
    return _build(record, schema_version=2, supplier_id=record["supplier_id"])


# Явная развилка по версии схемы. Новая версия события = новая функция parse_vN и строка здесь
PARSERS = {1: parse_v1, 2: parse_v2}


def parse(record: dict, schema_version: int) -> Event:
    parser = PARSERS.get(schema_version)
    if parser is None:
        raise ProcessingError("UNSUPPORTED_SCHEMA_VERSION", f"Consumer does not support schema version {schema_version}")
    return parser(record)


def _build(record: dict, schema_version: int, supplier_id: str | None) -> Event:
    return Event(
        event_id=record["event_id"],
        event_type=record["event_type"],
        timestamp=record["timestamp"],
        schema_version=schema_version,
        product_id=record["product_id"],
        zone_id=record["zone_id"],
        from_zone_id=record["from_zone_id"],
        to_zone_id=record["to_zone_id"],
        quantity=record["quantity"],
        counted_quantity=record["counted_quantity"],
        order_id=record["order_id"],
        items=tuple(OrderItem(item["product_id"], item["zone_id"], item["quantity"]) for item in record["items"]),
        supplier_id=supplier_id,
    )


def validate(event: Event) -> None:
    """Проверяет поля события. Нарушение — ValidationError, событие уходит в DLQ."""
    if not event.event_id:
        raise ValidationError("Missing required field: event_id")
    for field in REQUIRED_FIELDS[event.event_type]:
        if getattr(event, field) in (None, "", ()):
            raise ValidationError(f"Missing required field: {field} for {event.event_type}")

    if event.quantity is not None and event.quantity <= 0:
        raise ValidationError(f"Invalid quantity: {event.quantity} (must be positive)")
    if event.counted_quantity is not None and event.counted_quantity < 0:
        raise ValidationError(f"Invalid counted_quantity: {event.counted_quantity} (must not be negative)")
    if event.event_type == "PRODUCT_MOVED" and event.from_zone_id == event.to_zone_id:
        raise ValidationError(f"Invalid move: from_zone_id and to_zone_id are the same ({event.to_zone_id})")

    for item in event.items:
        if not item.product_id:
            raise ValidationError("Invalid order item: product_id is empty")
        if item.quantity <= 0:
            raise ValidationError(f"Invalid quantity: {item.quantity} (must be positive) in order item {item.product_id}")
