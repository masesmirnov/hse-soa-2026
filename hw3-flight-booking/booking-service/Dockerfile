FROM python:3.15-slim AS codegen
RUN pip install --no-cache-dir grpcio-tools==1.86.0
COPY proto /proto
RUN mkdir /generated && python -m grpc_tools.protoc -I /proto --python_out=/generated --pyi_out=/generated --grpc_python_out=/generated /proto/flight/v1/flight_service.proto

FROM scratch AS generated
COPY --from=codegen /generated /

FROM python:3.15-slim
WORKDIR /app
COPY booking-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY --from=codegen /generated src
COPY booking-service/src src
ENV PYTHONPATH=/app/src
EXPOSE 8080
CMD ["uvicorn", "booking_service.api:app", "--host", "0.0.0.0", "--port", "8080"]
