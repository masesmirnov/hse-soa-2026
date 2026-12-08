import json
import logging
from datetime import date, datetime, timezone

import boto3
from botocore.exceptions import ClientError

from .config import Settings
from .storage import MetricsStorage

logger = logging.getLogger('aggregator.exporter')


class Exporter:
    def __init__(self, settings: Settings, storage: MetricsStorage):
        self.bucket = settings.s3_bucket
        self.storage = storage
        self.s3 = boto3.client(
            's3',
            endpoint_url=settings.s3_endpoint,
            aws_access_key_id=settings.s3_access_key,
            aws_secret_access_key=settings.s3_secret_key,
            region_name='us-east-1',
        )

    def _ensure_bucket(self) -> None:
        try:
            self.s3.head_bucket(Bucket=self.bucket)
        except ClientError:
            self.s3.create_bucket(Bucket=self.bucket)

    def export(self, day: date) -> str:
        metrics, top = self.storage.load(day)
        document = {
            'date': day.isoformat(),
            'exported_at': datetime.now(timezone.utc).isoformat(),
            'metrics': [{'name': name, 'value': value, 'computed_at': computed_at.isoformat()} for name, value, computed_at in metrics],
            'top_movies': [
                {'rank': rank, 'movie_id': movie_id, 'views': views, 'computed_at': computed_at.isoformat()}
                for rank, movie_id, views, computed_at in top
            ],
        }
        key = f'daily/{day.isoformat()}/aggregates.json'
        self._ensure_bucket()
        self.s3.put_object(
            Bucket=self.bucket,
            Key=key,
            Body=json.dumps(document, ensure_ascii=False, indent=2).encode(),
            ContentType='application/json',
        )
        location = f's3://{self.bucket}/{key}'
        logger.info('exported %d metrics and %d top movies for %s to %s', len(metrics), len(top), day, location)
        return location
