FROM python:3.12-slim

WORKDIR /app

COPY . /app

RUN apt-get update && apt-get install -y build-essential


RUN pip install grpcio-tools

RUN pip install protobuf

RUN python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. message.proto

RUN pip install --no-cache-dir -r requirements.txt

CMD ["python", "producer.py"]

