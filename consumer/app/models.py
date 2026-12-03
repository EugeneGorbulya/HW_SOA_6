from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class OrderItem:
    product_id: str
    zone_id: str | None
    quantity: int


@dataclass(frozen=True)
class Event:
    """Событие во внутреннем виде — одинаковом для всех версий схемы."""

    event_id: str
    event_type: str
    timestamp: datetime
    schema_version: int
    product_id: str | None
    zone_id: str | None
    from_zone_id: str | None
    to_zone_id: str | None
    quantity: int | None
    counted_quantity: int | None
    order_id: str | None
    items: tuple[OrderItem, ...]
    supplier_id: str | None


@dataclass
class ZoneStock:
    """Остаток товара в одной зоне — строка inventory_by_product_zone."""

    available: int = 0
    reserved: int = 0
    last_event_ts: datetime | None = None


@dataclass(frozen=True)
class Order:
    order_id: str
    status: str
    items: dict[tuple[str, str], int]  # (товар, зона) → количество


@dataclass(frozen=True)
class ZoneChange:
    """Новое состояние строки (товар, зона) и насколько событие её изменило."""

    product_id: str
    zone_id: str
    available: int
    reserved: int
    available_delta: int
    reserved_delta: int


@dataclass(frozen=True)
class ProductTotal:
    product_id: str
    total_available: int
    total_reserved: int


@dataclass(frozen=True)
class Plan:
    """Всё, что событие меняет в Cassandra. Записывается одним BATCH."""

    zones: list[ZoneChange]
    totals: list[ProductTotal]
    order: Order | None = None  # заказ в новом статусе — для событий ORDER_*


class ProcessingError(Exception):
    """Событие обработать нельзя — оно уходит в DLQ с этим кодом и текстом."""

    def __init__(self, code: str, reason: str) -> None:
        super().__init__(reason)
        self.code = code


class ValidationError(ProcessingError):
    """В самом событии ошибка: нет обязательного поля, неположительное количество."""

    def __init__(self, reason: str) -> None:
        super().__init__("VALIDATION_ERROR", reason)


class BusinessError(ProcessingError):
    """Событие корректно, но не применимо к текущему состоянию склада: не хватает остатка, нет такого заказа."""


class StorageError(Exception):
    """Cassandra не выполнила запрос."""
