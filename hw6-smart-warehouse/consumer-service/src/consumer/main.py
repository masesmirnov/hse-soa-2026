import base64
import itertools
import json
import logging
import random
import threading
import time
import uuid
from collections.abc import Callable
from datetime import datetime, timezone

import httpx2
from cassandra import OperationTimedOut, ReadTimeout, Unavailable, WriteTimeout
from cassandra.cluster import NoHostAvailable
from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient, SchemaRegistryError
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .config import RETRY_MAX_DELAY_SECONDS, settings
from .database import connect
from .observability import CASSANDRA_WRITE_ERRORS, CONSUMER_LAG, EVENTS_PROCESSED, PROCESSING_DURATION, State, serve
from .schemas import SchemaVersions
from .store import ProcessingError, WarehouseStore

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')
logger = logging.getLogger('consumer')

EVENT_TYPES = {
    'ProductReceived': 'PRODUCT_RECEIVED',
    'ProductShipped': 'PRODUCT_SHIPPED',
    'ProductMoved': 'PRODUCT_MOVED',
    'ProductReserved': 'PRODUCT_RESERVED',
    'ProductReleased': 'PRODUCT_RELEASED',
    'InventoryCounted': 'INVENTORY_COUNTED',
    'OrderCreated': 'ORDER_CREATED',
    'OrderCompleted': 'ORDER_COMPLETED',
}
CASSANDRA_ERRORS = (Unavailable, ReadTimeout, WriteTimeout, OperationTimedOut, NoHostAvailable)


def to_json(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    raise TypeError(type(value).__name__)


class WarehouseConsumer:
    def __init__(self, state: State):
        self.state = state
        session = connect(settings, settings.cassandra_keyspace)
        self.store = WarehouseStore(session)
        state.cassandra_check = self._cassandra_alive
        registry = SchemaRegistryClient({
            'url': settings.schema_registry_url,
            'timeout': 5,
            'max.retries': 0,
        })
        self.deserializer = AvroDeserializer(registry)
        self.versions = SchemaVersions(registry, settings.topic)
        self.consumer = Consumer({
            'bootstrap.servers': settings.kafka_bootstrap_servers,
            'group.id': settings.group_id,
            'enable.auto.commit': False,
            'auto.offset.reset': 'earliest',
            'error_cb': self._on_kafka_error,
        })
        self.dlq = Producer({'bootstrap.servers': settings.kafka_bootstrap_servers, 'acks': 'all', 'enable.idempotence': True,
                             'delivery.timeout.ms': 10000})

    def _cassandra_alive(self) -> bool:
        try:
            self.store.is_processed(uuid.UUID(int=0))
            return True
        except Exception:
            return False

    def _on_kafka_error(self, error: KafkaError) -> None:
        logger.warning('kafka error: %s', error)
        if error.code() in (KafkaError._ALL_BROKERS_DOWN, KafkaError._TRANSPORT):
            self.state.kafka_connected = False

    def run(self) -> None:
        threading.Thread(target=self._watch_lag, daemon=True).start()
        self.consumer.subscribe([settings.topic])
        while True:
            message = self.consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                logger.warning('kafka message error: %s', message.error())
                continue
            self._handle(message)
            try:
                self.consumer.commit(message=message, asynchronous=False)
            except KafkaException as error:
                logger.warning('offset %d of partition %d not committed, the event will be read again: %s',
                               message.offset(), message.partition(), error)

    def _watch_lag(self) -> None:
        watcher = Consumer({'bootstrap.servers': settings.kafka_bootstrap_servers, 'group.id': settings.group_id,
                            'enable.auto.commit': False})
        while True:
            try:
                metadata = watcher.list_topics(settings.topic, timeout=5)
                partitions = [TopicPartition(settings.topic, number) for number in metadata.topics[settings.topic].partitions]
                for partition in watcher.committed(partitions, timeout=5):
                    low, high = watcher.get_watermark_offsets(partition, timeout=5, cached=False)
                    committed = partition.offset if partition.offset >= 0 else low
                    CONSUMER_LAG.labels(str(partition.partition)).set(max(high - committed, 0))
                self.state.kafka_connected = True
            except Exception as error:
                self.state.kafka_connected = False
                logger.warning('could not refresh consumer lag: %s', error)
            time.sleep(5)

    def _handle(self, message: Message) -> None:
        started = time.perf_counter()
        event, event_type, version = None, 'UNKNOWN', None
        try:
            record, version = self._retry(message, lambda: self.versions.resolve(message.value()))
            event_type = EVENT_TYPES[record]
            event = self._retry(message, lambda: self.deserializer(message.value(), SerializationContext(settings.topic, MessageField.VALUE)))
            outcome = self._apply(message, event_type, event, version)
            EVENTS_PROCESSED.labels(event_type).inc()
            logger.info(
                'processed event_id=%s event_type=%s schema_version=%d partition=%d offset=%d outcome=%s',
                event['event_id'], event_type, version, message.partition(), message.offset(), outcome,
            )
        except ProcessingError as error:
            self._dead_letter(message, event, event_type, version, error.code, error.reason)
        except Exception as error:
            logger.exception('event at partition %d offset %d cannot be processed', message.partition(), message.offset())
            self._dead_letter(message, event, event_type, version, 'PROCESSING_ERROR', f'{type(error).__name__}: {error}')
        finally:
            PROCESSING_DURATION.observe(time.perf_counter() - started)

    def _apply(self, message: Message, event_type: str, event: dict, version: int) -> str:
        written_at = datetime.fromtimestamp(message.timestamp()[1] / 1000, timezone.utc)
        outcome, batch = self._retry(message, lambda: self.store.prepare(event_type, event, version, written_at))
        if batch is not None:
            self._retry(message, lambda: self.store.session.execute(batch))
        return outcome

    def _retry[T](self, message: Message, call: Callable[[], T]) -> T:
        delay = 0.5
        started = time.perf_counter()
        for attempt in itertools.count(1):
            try:
                result = call()
            except (*CASSANDRA_ERRORS, httpx2.TransportError, SchemaRegistryError) as error:
                if isinstance(error, SchemaRegistryError) and error.http_status_code < 500:
                    raise
                if isinstance(error, CASSANDRA_ERRORS):
                    CASSANDRA_WRITE_ERRORS.inc()
                last_error = f'{type(error).__name__}: {error}'
                if attempt == 1:
                    logger.error('partition %d offset %d waits for an unavailable dependency, retrying until it is back: %s',
                                 message.partition(), message.offset(), last_error)
                time.sleep(random.uniform(0, delay))
                delay = min(delay * 2, RETRY_MAX_DELAY_SECONDS)
            else:
                if attempt > 1:
                    logger.warning('partition %d offset %d succeeded after %d attempts in %.1f s, last error: %s',
                                   message.partition(), message.offset(), attempt, time.perf_counter() - started, last_error)
                return result

    def _dead_letter(self, message: Message, event, event_type: str, version, code: str, reason: str) -> None:
        letter = {
            'original_event': event if event is not None else {'raw_base64': base64.b64encode(message.value() or b'').decode()},
            'event_type': event_type,
            'schema_version': version,
            'error_reason': reason,
            'error_code': code,
            'failed_at': datetime.now(timezone.utc).isoformat(),
            'kafka_metadata': {'topic': message.topic(), 'partition': message.partition(), 'offset': message.offset()},
        }
        payload = json.dumps(letter, ensure_ascii=False, default=to_json).encode()
        started = time.perf_counter()
        failures = []
        self.dlq.produce(settings.dlq_topic, key=message.key(), value=payload,
                         on_delivery=lambda error, _: error and failures.append(error))
        self.dlq.flush()
        if failures:
            raise SystemExit(f'dead letter for partition {message.partition()} offset {message.offset()} not delivered '
                             f'in {time.perf_counter() - started:.1f} s: {failures[0]}, the event will be read again after restart')
        logger.warning(
            'sent to %s: event_id=%s event_type=%s partition=%d offset=%d error_code=%s reason=%s',
            settings.dlq_topic, event['event_id'] if event else None, event_type, message.partition(), message.offset(), code, reason,
        )


def main() -> None:
    state = State()
    serve(state, settings.http_port)
    WarehouseConsumer(state).run()


if __name__ == '__main__':
    main()
