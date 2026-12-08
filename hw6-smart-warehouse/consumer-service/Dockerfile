FROM python:3.15-slim
WORKDIR /app
COPY consumer-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY migrations migrations
COPY consumer-service/src src
ENV PYTHONPATH=/app/src
EXPOSE 8000
CMD ["python", "-m", "consumer.main"]
