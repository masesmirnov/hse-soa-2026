FROM openapitools/openapi-generator-cli:v7.28.0 AS codegen
COPY openapi/marketplace.yaml /spec/marketplace.yaml
RUN docker-entrypoint.sh generate -i /spec/marketplace.yaml -g python-fastapi -o /generated --package-name marketplace_api

FROM scratch AS generated
COPY --from=codegen /generated/src/marketplace_api /marketplace_api

FROM python:3.15-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=codegen /generated/src/marketplace_api src/marketplace_api
COPY openapi openapi
COPY src src
ENV PYTHONPATH=/app/src
EXPOSE 8080
CMD ["uvicorn", "marketplace.server:app", "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]
