from datetime import datetime, timezone
from enum import Enum
from typing import Literal
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class EventType(str, Enum):
    PRODUCT_RECEIVED = "PRODUCT_RECEIVED"
    PRODUCT_SHIPPED = "PRODUCT_SHIPPED"
    PRODUCT_MOVED = "PRODUCT_MOVED"
    PRODUCT_RESERVED = "PRODUCT_RESERVED"
    PRODUCT_RELEASED = "PRODUCT_RELEASED"
    INVENTORY_COUNTED = "INVENTORY_COUNTED"
    ORDER_CREATED = "ORDER_CREATED"
    ORDER_COMPLETED = "ORDER_COMPLETED"


class OrderItemIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    product_id: str
    zone_id: str | None = None
    quantity: int


class EventIn(BaseModel):
    """Событие склада. Здесь проверяется только форма: бизнес-правила (quantity > 0, хватает ли остатка)
    проверяет consumer — иначе невалидное событие не дошло бы до него и до DLQ."""

    model_config = ConfigDict(extra="forbid")

    # можно не передавать; передать тот же event_id второй раз — способ отправить дубль
    event_id: str = Field(default_factory=lambda: str(uuid4()), min_length=1)
    event_type: EventType
    timestamp: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    # версия схемы события; если не задана — 2 для события с supplier_id, иначе 1
    schema_version: Literal[1, 2] | None = None

    product_id: str | None = None
    zone_id: str | None = None
    from_zone_id: str | None = None
    to_zone_id: str | None = None
    quantity: int | None = None
    counted_quantity: int | None = None
    order_id: str | None = None
    items: list[OrderItemIn] = []
    supplier_id: str | None = None

    @field_validator("timestamp")
    @classmethod
    def to_utc(cls, value: datetime) -> datetime:
        # время без часового пояса считаем UTC
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    @model_validator(mode="after")
    def resolve_schema_version(self):
        if self.schema_version is None:
            self.schema_version = 2 if self.supplier_id is not None else 1
        if self.schema_version == 1 and self.supplier_id is not None:
            raise ValueError("supplier_id есть только в схеме V2: уберите его или передайте schema_version=2")
        return self

    def to_record(self) -> dict:
        """Запись в том виде, в каком её ждёт Avro-схема своей версии."""
        record = {
            "event_id": self.event_id,
            "event_type": self.event_type.value,
            "timestamp": self.timestamp,
            "product_id": self.product_id,
            "zone_id": self.zone_id,
            "from_zone_id": self.from_zone_id,
            "to_zone_id": self.to_zone_id,
            "quantity": self.quantity,
            "counted_quantity": self.counted_quantity,
            "order_id": self.order_id,
            "items": [item.model_dump() for item in self.items],
        }
        if self.schema_version == 2:
            record["supplier_id"] = self.supplier_id
        return record

    def partition_key(self) -> str:
        """События одного товара попадают в одну партицию, порядок между ними сохраняется.
        У событий заказа товара в корне нет — ключом служит order_id."""
        return self.product_id or self.order_id or self.event_id


class EventOut(BaseModel):
    event_id: str
    schema_version: int
    partition: int
    offset: int
