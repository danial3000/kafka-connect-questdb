import requests
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry.protobuf import ProtobufSerializer
from confluent_kafka.schema_registry import SchemaRegistryClient
from message_pb2 import TestMessage
from google.protobuf.timestamp_pb2 import Timestamp
from datetime import datetime
import time

BOOTSTRAP_SERVERS = "kafka:9092"
SCHEMA_REGISTRY_URL = "http://schema-registry:8081"
TOPIC = "test"

schema_registry_conf = {'url': SCHEMA_REGISTRY_URL}
schema_registry_client = None  # این را بعدا مقداردهی می‌کنیم

def wait_for_schema_registry(url, timeout=600, interval=5):
    print(f"Waiting for Schema Registry at {url} ...")
    start = time.time()
    while time.time() - start < timeout:
        try:
            r = requests.get(url)
            if r.status_code == 200:
                print("Schema Registry is available!")
                return True
        except requests.exceptions.RequestException:
            pass
        print("Schema Registry not available yet, waiting...")
        time.sleep(interval)
    raise TimeoutError(f"Schema Registry not available after {timeout} seconds")

def wait_for_kafka(bootstrap_servers, timeout=600, interval=5):
    from confluent_kafka.admin import AdminClient
    print(f"Waiting for Kafka at {bootstrap_servers} ...")
    client = AdminClient({'bootstrap.servers': bootstrap_servers})
    start = time.time()
    while time.time() - start < timeout:
        try:
            cluster_metadata = client.list_topics(timeout=5)
            if cluster_metadata.topics:
                print("Kafka is available!")
                return True
        except Exception:
            pass
        print("Kafka not available yet, waiting...")
        time.sleep(interval)
    raise TimeoutError(f"Kafka not available after {timeout} seconds")

def protobuf_to_dict(obj, ctx):
    return obj

def generate_sample_message(i):
    msg = TestMessage()
    msg.id = i
    msg.value = float(i) * 1.1
    now = datetime.utcnow()
    ts = Timestamp()
    ts.FromDatetime(now)
    msg.ts.CopyFrom(ts)
    return msg

def main():
    # ابتدا منتظر می‌مانیم Kafka و Schema Registry آماده شوند
    wait_for_kafka(BOOTSTRAP_SERVERS)
    wait_for_schema_registry(SCHEMA_REGISTRY_URL)

    global schema_registry_client
    schema_registry_client = SchemaRegistryClient(schema_registry_conf)
    
    protobuf_serializer = ProtobufSerializer(TestMessage, schema_registry_client, {"use.deprecated.format": False})

    producer_conf = {
        'bootstrap.servers': BOOTSTRAP_SERVERS,
        'key.serializer': None,
        'value.serializer': protobuf_serializer
    }

    producer = SerializingProducer(producer_conf)

    for i in range(1, 10):
        msg = generate_sample_message(i)
        producer.produce(topic=TOPIC, value=msg)
        producer.flush()
        print(f"Sent message {i}")
        time.sleep(0.5)

if __name__ == "__main__":
    main()

