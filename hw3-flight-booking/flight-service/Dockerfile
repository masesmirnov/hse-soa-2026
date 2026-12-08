FROM python:3.15-slim AS codegen
RUN pip install --no-cache-dir grpcio-tools==1.86.0
COPY proto /proto
RUN mkdir /generated && python -m grpc_tools.protoc -I /proto --python_out=/generated --pyi_out=/generated --grpc_python_out=/generated /proto/flight/v1/flight_service.proto

FROM scratch AS generated
COPY --from=codegen /generated /

FROM python:3.15-slim
WORKDIR /app
COPY flight-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=codegen /generated src
COPY flight-service/src src
ENV PYTHONPATH=/app/src
EXPOSE 50051
CMD ["python", "-m", "flight_service.server"]
