import logging
from pathlib import Path

from .config import settings
from .database import connect

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s %(message)s')
logger = logging.getLogger('consumer.migrate')

MIGRATIONS = Path(__file__).resolve().parents[2] / 'migrations'


def main() -> None:
    session = connect(settings)
    keyspace = settings.cassandra_keyspace
    session.execute(
        f"CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH replication = "
        f"{{'class': 'NetworkTopologyStrategy', '{settings.cassandra_datacenter}': {settings.cassandra_replication_factor}}}"
    )
    session.set_keyspace(keyspace)
    session.execute('CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY, applied_at timestamp)')
    applied = {row.version for row in session.execute('SELECT version FROM schema_migrations')}
    for file in sorted(MIGRATIONS.glob('V*.cql'), key=lambda path: int(path.name[1:].split('__')[0])):
        version = file.name.split('__')[0]
        if version in applied:
            continue
        for statement in filter(None, (part.strip() for part in file.read_text(encoding='utf-8').split(';'))):
            session.execute(statement)
        session.execute('INSERT INTO schema_migrations (version, applied_at) VALUES (%s, toTimestamp(now()))', (version,))
        logger.info('applied %s', file.name)
    logger.info('keyspace %s is up to date', keyspace)
    session.cluster.shutdown()


if __name__ == '__main__':
    main()
