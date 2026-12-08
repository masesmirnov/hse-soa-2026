import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str
    schema_registry_url: str
    topic: str
    dlq_topic: str
    group_id: str
    cassandra_hosts: list[str]
    cassandra_keyspace: str
    cassandra_datacenter: str
    cassandra_replication_factor: int
    http_port: int


settings = Settings(
    kafka_bootstrap_servers=os.environ['KAFKA_BOOTSTRAP_SERVERS'],
    schema_registry_url=os.environ['SCHEMA_REGISTRY_URL'],
    topic='warehouse-events',
    dlq_topic='warehouse-events-dlq',
    group_id='warehouse-state-consumer',
    cassandra_hosts=os.environ['CASSANDRA_HOSTS'].split(','),
    cassandra_keyspace='warehouse',
    cassandra_datacenter='datacenter1',
    cassandra_replication_factor=3,
    http_port=8000,
)

RETRY_MAX_DELAY_SECONDS = 30
