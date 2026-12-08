import json
import os
import urllib.request
from pathlib import Path

REGISTRY = os.environ['SCHEMA_REGISTRY_URL']
TOPIC = 'warehouse-events'
SCHEMAS = Path(__file__).parent


def call(method: str, path: str, body: dict | None = None) -> dict:
    request = urllib.request.Request(
        f'{REGISTRY}{path}',
        data=json.dumps(body).encode() if body is not None else None,
        method=method,
        headers={'Content-Type': 'application/vnd.schemaregistry.v1+json'},
    )
    with urllib.request.urlopen(request) as response:
        return json.loads(response.read())


def register(file: Path) -> None:
    schema = json.loads(file.read_text(encoding='utf-8'))
    subject = f'{TOPIC}-{schema["namespace"]}.{schema["name"]}'
    body = {'schema': json.dumps(schema), 'schemaType': 'AVRO'}
    call('PUT', f'/config/{subject}', {'compatibility': 'BACKWARD'})
    versions = call('GET', f'/subjects/{subject}/versions') if subject in call('GET', '/subjects') else []
    if versions:
        check = call('POST', f'/compatibility/subjects/{subject}/versions/latest', body)
        if not check['is_compatible']:
            raise SystemExit(f'{file.name} is not backward compatible with {subject}')
        print(f'{file.name}: backward compatible with {subject} version {max(versions)}')
    schema_id = call('POST', f'/subjects/{subject}/versions', body)['id']
    version = call('POST', f'/subjects/{subject}', body)['version']
    print(f'{subject}: version {version}, schema id {schema_id}')


for file in sorted(SCHEMAS.glob('*.v*.avsc'), key=lambda file: (int(file.name.split('.')[1][1:]), file.name)):
    register(file)
