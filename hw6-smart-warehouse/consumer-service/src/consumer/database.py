from cassandra import ConsistencyLevel
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile, Session
from cassandra.policies import DCAwareRoundRobinPolicy, FallthroughRetryPolicy, TokenAwarePolicy

from .config import Settings


def connect(settings: Settings, keyspace: str | None = None) -> Session:
    balancing = TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=settings.cassandra_datacenter))
    cluster = Cluster(
        settings.cassandra_hosts,
        protocol_version=5,
        execution_profiles={
            EXEC_PROFILE_DEFAULT: ExecutionProfile(
                load_balancing_policy=balancing,
                consistency_level=ConsistencyLevel.QUORUM,
                retry_policy=FallthroughRetryPolicy(),
                request_timeout=5,
            ),
        },
    )
    return cluster.connect(keyspace)
