import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

CONSUMER_LAG = Gauge('consumer_lag', 'Latest offset minus committed offset of the consumer group', ['partition'])
EVENTS_PROCESSED = Counter('events_processed_total', 'Events processed by the consumer', ['event_type'])
PROCESSING_DURATION = Histogram('event_processing_duration_seconds', 'Time to process one event')
CASSANDRA_WRITE_ERRORS = Counter('cassandra_write_errors_total', 'Failed writes to Cassandra')


class State:
    def __init__(self):
        self.kafka_connected = False
        self.cassandra_check = lambda: False


def serve(state: State, port: int) -> None:
    class Handler(BaseHTTPRequestHandler):
        def _reply(self, status: int, body: bytes, content_type: str = 'application/json') -> None:
            self.send_response(status)
            self.send_header('Content-Type', content_type)
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == '/metrics':
                self._reply(200, generate_latest(), CONTENT_TYPE_LATEST)
            elif self.path == '/health':
                kafka, cassandra = state.kafka_connected, state.cassandra_check()
                body = f'{{"kafka": {str(kafka).lower()}, "cassandra": {str(cassandra).lower()}}}'.encode()
                self._reply(200 if kafka and cassandra else 503, body)
            else:
                self._reply(404, b'{"error": "not found"}')

        def log_message(self, format, *args):
            pass

    threading.Thread(target=ThreadingHTTPServer(('0.0.0.0', port), Handler).serve_forever, daemon=True).start()
