FROM python:3.15-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src src
ENV PYTHONPATH=/app/src
EXPOSE 8001
HEALTHCHECK --interval=5s --retries=30 CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8001/health')"
CMD ["uvicorn", "aggregator.app:app", "--host", "0.0.0.0", "--port", "8001", "--no-access-log"]
