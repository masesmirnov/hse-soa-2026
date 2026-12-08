FROM python:3.15-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src src
ENV PYTHONPATH=/app/src
EXPOSE 8000
HEALTHCHECK --interval=5s --retries=30 CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8000/health')"
CMD ["uvicorn", "producer.app:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
