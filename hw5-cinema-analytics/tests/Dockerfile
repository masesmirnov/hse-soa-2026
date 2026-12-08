FROM python:3.15-slim
WORKDIR /tests
RUN pip install --no-cache-dir pytest==9.2.0 httpx==0.29.0 clickhouse-connect==1.14.0
COPY test_pipeline.py .
CMD ["pytest", "-v", "test_pipeline.py"]
