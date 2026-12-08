import logging
import os
import random
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient, topic_record_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.concurrency import run_in_threadpool
from pydantic import AwareDatetime, BaseModel, Field

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')
logger = logging.getLogger('wms')

TOPIC = 'warehouse-events'
SCHEMAS = Path(__file__).resolve().parents[2] / 'schemas'
RECORDS = {
    'PRODUCT_RECEIVED': ('ProductReceived', ['product_id', 'zone_id', 'quantity']),
    'PRODUCT_SHIPPED': ('ProductShipped', ['product_id', 'zone_id', 'quantity']),
    'PRODUCT_MOVED': ('ProductMoved', ['product_id', 'from_zone_id', 'to_zone_id', 'quantity']),
    'PRODUCT_RESERVED': ('ProductReserved', ['product_id', 'zone_id', 'quantity']),
    'PRODUCT_RELEASED': ('ProductReleased', ['product_id', 'zone_id', 'quantity']),
    'INVENTORY_COUNTED': ('InventoryCounted', ['product_id', 'zone_id', 'counted_quantity']),
    'ORDER_CREATED': ('OrderCreated', ['order_id', 'items']),
    'ORDER_COMPLETED': ('OrderCompleted', ['order_id']),
}


class OrderItem(BaseModel):
    product_id: str = Field(min_length=1, max_length=64)
    zone_id: str = Field(min_length=1, max_length=64)
    quantity: int


class WarehouseEventIn(BaseModel):
    event_type: Literal[tuple(RECORDS)]
    event_id: uuid.UUID | None = None
    timestamp: AwareDatetime | None = None
    schema_version: int | None = Field(default=None, ge=1)
    product_id: str | None = Field(default=None, min_length=1, max_length=64)
    zone_id: str | None = Field(default=None, min_length=1, max_length=64)
    from_zone_id: str | None = Field(default=None, min_length=1, max_length=64)
    to_zone_id: str | None = Field(default=None, min_length=1, max_length=64)
    quantity: int | None = None
    counted_quantity: int | None = None
    order_id: str | None = Field(default=None, min_length=1, max_length=64)
    items: list[OrderItem] | None = Field(default=None, max_length=100)
    supplier_id: str | None = Field(default=None, max_length=64)


class Publisher:
    def __init__(self):
        registry = SchemaRegistryClient({'url': os.environ['SCHEMA_REGISTRY_URL']})
        conf = {'auto.register.schemas': False, 'use.latest.version': False, 'subject.name.strategy': topic_record_subject_name_strategy}
        self.serializers = {
            (file.name.split('.')[0], int(file.name.split('.')[1][1:])): AvroSerializer(registry, file.read_text(encoding='utf-8'), conf=conf)
            for file in SCHEMAS.glob('*.avsc')
        }
        self.producer = Producer({
            'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP_SERVERS'],
            'acks': 'all',
            'enable.idempotence': True,
        })

    def send(self, record: str, version: int, key: str, value: dict) -> tuple[int, int]:
        payload = self.serializers[(record, version)](value, SerializationContext(TOPIC, MessageField.VALUE))
        result = {}
        self.producer.produce(TOPIC, key=key.encode(), value=payload,
                              on_delivery=lambda error, message: result.update(error=error, message=message))
        self.producer.flush(10)
        if result.get('error') or 'message' not in result:
            raise HTTPException(status_code=503, detail=f'Kafka did not accept the event: {result.get("error")}')
        return result['message'].partition(), result['message'].offset()


def build(event: WarehouseEventIn, versions: set[tuple[str, int]]) -> tuple[str, int, str, dict]:
    record, fields = RECORDS[event.event_type]
    missing = [name for name in fields if getattr(event, name) is None]
    if missing:
        raise HTTPException(status_code=400, detail=f'{event.event_type} requires fields: {", ".join(missing)}')
    version = event.schema_version or (2 if event.event_type == 'PRODUCT_RECEIVED' and event.supplier_id is not None else 1)
    if (record, version) not in versions:
        raise HTTPException(status_code=400, detail=f'{record} has no schema version {version}')
    value = {
        'event_id': str(event.event_id or uuid.uuid4()),
        'timestamp': event.timestamp or datetime.now(timezone.utc),
        **{name: getattr(event, name) for name in fields},
    }
    if value.get('items') is not None:
        value['items'] = [item.model_dump() for item in event.items]
    if version >= 2:
        value['supplier_id'] = event.supplier_id
    return record, version, event.order_id if 'order_id' in fields else event.product_id, value


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.publisher = Publisher()
    yield
    app.state.publisher.producer.flush(10)


app = FastAPI(title='WMS Service', lifespan=lifespan)


@app.post('/events', status_code=201)
async def publish(request: Request, event: WarehouseEventIn) -> dict:
    record, version, key, value = build(event, set(request.app.state.publisher.serializers))
    partition, offset = await run_in_threadpool(request.app.state.publisher.send, record, version, key, value)
    logger.info('published event_id=%s event_type=%s schema_version=%d partition=%d offset=%d',
                value['event_id'], event.event_type, version, partition, offset)
    return {'event_id': value['event_id'], 'event_type': event.event_type, 'schema_version': version,
            'partition': partition, 'offset': offset}


@app.post('/generate', status_code=201)
async def generate(request: Request, count: int = Query(default=100, ge=1, le=100000)) -> dict:
    publisher: Publisher = request.app.state.publisher
    rng = random.Random()
    run = uuid.uuid4().hex[:6]

    def produce_all() -> None:
        for number in range(count):
            product_id = f'SKU-GEN-{run}-{number % 20:02d}'
            event_type, record, extra = rng.choice([
                ('PRODUCT_RECEIVED', 'ProductReceived', {'zone_id': 'ZONE-A', 'quantity': rng.randint(10, 50)}),
                ('PRODUCT_RECEIVED', 'ProductReceived', {'zone_id': 'ZONE-B', 'quantity': rng.randint(10, 50)}),
                ('INVENTORY_COUNTED', 'InventoryCounted', {'zone_id': 'ZONE-A', 'counted_quantity': rng.randint(20, 80)}),
            ])
            value = {'event_id': str(uuid.uuid4()), 'timestamp': datetime.now(timezone.utc), 'product_id': product_id, **extra}
            payload = publisher.serializers[(record, 1)](value, SerializationContext(TOPIC, MessageField.VALUE))
            publisher.producer.produce(TOPIC, key=product_id.encode(), value=payload)
            publisher.producer.poll(0)
        publisher.producer.flush(30)

    await run_in_threadpool(produce_all)
    logger.info('generated %d events', count)
    return {'generated': count}
