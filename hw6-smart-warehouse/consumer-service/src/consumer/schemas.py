import struct

from confluent_kafka.schema_registry import SchemaRegistryClient


class SchemaVersions:
    def __init__(self, registry: SchemaRegistryClient, topic: str):
        self.registry = registry
        self.prefix = f'{topic}-warehouse.events.'
        self.cache: dict[int, tuple[str, int]] = {}

    def resolve(self, value: bytes) -> tuple[str, int]:
        magic, schema_id = struct.unpack('>bI', value[:5])
        if magic != 0:
            raise ValueError('message is not in Confluent wire format')
        if schema_id not in self.cache:
            subject, version = next(
                (item.subject, item.version) for item in self.registry.get_schema_versions(schema_id) if item.subject.startswith(self.prefix)
            )
            self.cache[schema_id] = (subject.removeprefix(self.prefix), version)
        return self.cache[schema_id]
