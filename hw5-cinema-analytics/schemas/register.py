import json
import os
import urllib.request
from pathlib import Path

REGISTRY = os.environ['SCHEMA_REGISTRY_URL']
SUBJECT = os.environ['SCHEMA_SUBJECT']
SCHEMA = Path(__file__).with_name('movie_event.avsc').read_text(encoding='utf-8')


def call(method: str, path: str, body: dict) -> dict:
    request = urllib.request.Request(
        f'{REGISTRY}{path}',
        data=json.dumps(body).encode(),
        method=method,
        headers={'Content-Type': 'application/vnd.schemaregistry.v1+json'},
    )
    with urllib.request.urlopen(request) as response:
        return json.loads(response.read())


call('PUT', f'/config/{SUBJECT}', {'compatibility': 'BACKWARD'})
registered = call('POST', f'/subjects/{SUBJECT}/versions', {'schema': SCHEMA, 'schemaType': 'AVRO'})
version = call('POST', f'/subjects/{SUBJECT}', {'schema': SCHEMA, 'schemaType': 'AVRO'})
print(f'{SUBJECT}: schema id {registered["id"]}, version {version["version"]}, compatibility BACKWARD')
