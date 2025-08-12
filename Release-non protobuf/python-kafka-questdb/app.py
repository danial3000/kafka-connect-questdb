import json
import time
from kafka import KafkaProducer
from datetime import datetime

BOOTSTRAP_SERVERS = ["kafka:9092"]
TOPIC = "test"

def make_producer():
    print("waiting")
    time.sleep(10)
    for i in range(10):
        try:
            return KafkaProducer(
            bootstrap_servers=BOOTSTRAP_SERVERS,

            value_serializer=lambda v: json.dumps(v).encode("utf-8"),

            key_serializer=lambda k: k.encode("utf-8") if isinstance(k, str) else None,
            linger_ms=5,
            acks="all",
            retries=5
            )
        except Exception as e:
            time.sleep(2)
    raise RuntimeError("Could not connect to Kafka after retries")

def send_one(producer, value, key=None):
    future = producer.send(TOPIC, value=value, key=key)
    try:
        record_metadata = future.get(timeout=10)
        print(f"Sent to {record_metadata.topic} partition {record_metadata.partition} offset {record_metadata.offset}")
    except Exception as e:
        print("Send failed:", e)

def generate_sample_message(i):
    return {
        "id": i,
        "value": f"hello-{i}",
        "ts": datetime.utcnow().isoformat()
    }

def main():
    producer = make_producer()
    try:
        print("Starting producer... Ctrl-C to stop")
        for i in range(1, 6):
            msg = generate_sample_message(i)
            send_one(producer, msg)
            time.sleep(0.5)
            print("added")
    except KeyboardInterrupt:
        print("Interrupted by user")
    finally:
        print("Flushing and closing producer...")
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()
