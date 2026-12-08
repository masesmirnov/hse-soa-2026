FROM python:3.15-slim
WORKDIR /app
COPY wms-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY schemas schemas
COPY wms-service/src src
ENV PYTHONPATH=/app/src
EXPOSE 8080
CMD ["uvicorn", "wms.app:app", "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]
