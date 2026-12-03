import logging
import random
import threading
from collections import defaultdict
from uuid import uuid4

from app import config
from app.publisher import EventPublisher, PublishError
from app.schemas import EventIn, EventType, OrderItemIn

logger = logging.getLogger("generator")

PRODUCTS = [f"GEN-{number:03d}" for number in range(1, 7)]
ZONES = ["GEN-ZONE-1", "GEN-ZONE-2", "GEN-ZONE-3"]
SUPPLIERS = ["SUP-001", "SUP-002", "SUP-003"]


class EventGenerator:
    """Фоновый поток: имитирует работу склада — приёмки, отгрузки, перемещения, резервы, заказы.

    Генератор помнит, сколько товара он сам положил в каждую зону, и не отгружает и не резервирует больше этого,
    поэтому его события проходят проверки consumer. Товары и зоны у него свои (GEN-*), чтобы не мешать
    событиям, отправленным вручную.
    """

    def __init__(self, publisher: EventPublisher) -> None:
        self._publisher = publisher
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="generator", daemon=True)
        # (товар, зона) → сколько доступно и сколько зарезервировано событиями PRODUCT_RESERVED
        self._stock = defaultdict(lambda: {"available": 0, "reserved": 0})
        # открытые заказы: order_id → товар
        self._orders: dict[str, str] = {}

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)

    def _run(self) -> None:
        delay = 1 / config.GENERATOR_EVENTS_PER_SECOND
        while not self._stop.wait(delay):
            product = random.choice(PRODUCTS)
            event, apply = self._next_event(product)
            try:
                # ключ — товар, в том числе у событий заказа: все события товара идут в одну партицию по порядку
                self._publisher.publish(event.to_record(), event.schema_version, key=product)
            except PublishError as exc:
                logger.warning("generator: publish failed, event dropped: %s", exc)
                continue
            apply()  # состояние генератора меняется только после подтверждённой публикации

    def _next_event(self, product: str):
        """Выбирает операцию, возможную при текущих остатках. Возвращает событие и функцию,
        которая отражает его в состоянии генератора."""
        zone = random.choice(ZONES)
        stock = self._stock[(product, zone)]
        orders = [order_id for order_id, order_product in self._orders.items() if order_product == product]

        actions = [self._received]
        if stock["available"] > 0:
            actions += [self._shipped, self._moved, self._reserved, self._counted, self._order_created]
        if stock["reserved"] > 0:
            actions.append(self._released)
        if orders:
            actions.append(self._order_completed)
        return random.choice(actions)(product, zone, stock, orders)

    def _received(self, product, zone, stock, orders):
        quantity = random.randint(20, 60)
        # половина приёмок — новой версией схемы, с поставщиком (п.10)
        supplier = random.choice(SUPPLIERS) if random.random() < 0.5 else None
        event = EventIn(event_type=EventType.PRODUCT_RECEIVED, product_id=product, zone_id=zone, quantity=quantity,
                        supplier_id=supplier)

        def apply():
            stock["available"] += quantity

        return event, apply

    def _shipped(self, product, zone, stock, orders):
        quantity = random.randint(1, stock["available"])
        event = EventIn(event_type=EventType.PRODUCT_SHIPPED, product_id=product, zone_id=zone, quantity=quantity)

        def apply():
            stock["available"] -= quantity

        return event, apply

    def _moved(self, product, zone, stock, orders):
        quantity = random.randint(1, stock["available"])
        target_zone = random.choice([other for other in ZONES if other != zone])
        target = self._stock[(product, target_zone)]
        event = EventIn(event_type=EventType.PRODUCT_MOVED, product_id=product, from_zone_id=zone,
                        to_zone_id=target_zone, quantity=quantity)

        def apply():
            stock["available"] -= quantity
            target["available"] += quantity

        return event, apply

    def _reserved(self, product, zone, stock, orders):
        quantity = random.randint(1, stock["available"])
        event = EventIn(event_type=EventType.PRODUCT_RESERVED, product_id=product, zone_id=zone, quantity=quantity)

        def apply():
            stock["available"] -= quantity
            stock["reserved"] += quantity

        return event, apply

    def _released(self, product, zone, stock, orders):
        quantity = random.randint(1, stock["reserved"])
        event = EventIn(event_type=EventType.PRODUCT_RELEASED, product_id=product, zone_id=zone, quantity=quantity)

        def apply():
            stock["reserved"] -= quantity
            stock["available"] += quantity

        return event, apply

    def _counted(self, product, zone, stock, orders):
        # инвентаризация нашла небольшое расхождение
        counted = max(0, stock["available"] + random.randint(-3, 3))
        event = EventIn(event_type=EventType.INVENTORY_COUNTED, product_id=product, zone_id=zone,
                        counted_quantity=counted)

        def apply():
            stock["available"] = counted

        return event, apply

    def _order_created(self, product, zone, stock, orders):
        quantity = random.randint(1, stock["available"])
        order_id = f"GEN-ORD-{uuid4().hex[:8]}"
        event = EventIn(event_type=EventType.ORDER_CREATED, order_id=order_id,
                        items=[OrderItemIn(product_id=product, zone_id=zone, quantity=quantity)])

        def apply():
            stock["available"] -= quantity
            self._orders[order_id] = product

        return event, apply

    def _order_completed(self, product, zone, stock, orders):
        order_id = random.choice(orders)
        event = EventIn(event_type=EventType.ORDER_COMPLETED, order_id=order_id)

        def apply():
            del self._orders[order_id]

        return event, apply
