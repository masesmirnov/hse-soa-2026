import json
import logging
import random
import time
from datetime import datetime

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from fastavro import parse_schema
from fastavro.validation import validate

from .config import Settings

logger = logging.getLogger('producer.publisher')


class PublishError(Exception):
    pass


class Publisher:
    def __init__(self, settings: Settings):
        self.topic = settings.topic
        self.attempts = settings.publish_attempts
        self.base_delay = settings.publish_base_delay_ms / 1000
        registry = SchemaRegistryClient({'url': settings.schema_registry_url})
        registered = registry.get_latest_version(f'{self.topic}-value')
        self.schema = parse_schema(json.loads(registered.schema.schema_str))
        logger.info('using schema %s-value version %d, id %d', self.topic, registered.version, registered.schema_id)
        self.serializer = AvroSerializer(
            registry,
            registered.schema.schema_str,
            conf={'auto.register.schemas': False, 'use.latest.version': True},
        )
        self.producer = Producer({
            'bootstrap.servers': settings.kafka_bootstrap_servers,
            'acks': 'all',
            'enable.idempotence': True,
            'delivery.timeout.ms': 3000,
        })

    def validate(self, event: dict) -> None:
        validate(event, self.schema, raise_errors=True)

    def publish(self, events: list[dict]) -> list[tuple[int, int]]:
        for event in events:
            self.validate(event)
        started = time.perf_counter()
        pending = list(range(len(events)))
        positions: list[tuple[int, int] | None] = [None] * len(events)
        for attempt in range(1, self.attempts + 1):
            failed = {}
            for index in pending:
                event = events[index]

                def on_delivery(error, message, index=index, event=event):
                    if error is not None:
                        failed[index] = error
                        return
                    positions[index] = (message.partition(), message.offset())
                    logger.info(
                        'published event_id=%s event_type=%s timestamp=%s partition=%d offset=%d',
                        event['event_id'], event['event_type'], event['timestamp'].isoformat(),
                        message.partition(), message.offset(),
                    )

                value = self.serializer(event, SerializationContext(self.topic, MessageField.VALUE))
                self.producer.produce(self.topic, key=event['user_id'].encode(), value=value, on_delivery=on_delivery)
                self.producer.poll(0)
            self.producer.flush()
            if not failed:
                return positions
            pending = list(failed)
            if attempt < self.attempts:
                time.sleep(random.uniform(0, self.base_delay * 2 ** (attempt - 1)))
        raise PublishError(f'{len(pending)} events were not delivered after {self.attempts} attempts '
                           f'in {time.perf_counter() - started:.1f} s: {failed[pending[-1]]}')


def to_record(event_id, user_id: str, movie_id: str, event_type: str, timestamp: datetime,
              device_type: str, session_id: str, progress_seconds: int | None) -> dict:
    return {
        'event_id': str(event_id),
        'user_id': user_id,
        'movie_id': movie_id,
        'event_type': event_type,
        'timestamp': timestamp,
        'device_type': device_type,
        'session_id': session_id,
        'progress_seconds': progress_seconds,
    }
