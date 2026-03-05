import json
import time
import random
from uuid import uuid4
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks=1,
)


def on_send_success(record_metadata):
    print(
        f"Message sent to topic: {record_metadata.topic}, offset: {record_metadata.offset}"
    )


def on_send_error(excp):
    print(f"Message delivery failed: {excp}")


def generate_telemetry():
    clock_speed = random.randint(1200, 2100)
    temp = random.uniform(40.0, 105.0)
    ram_used = random.randint(4, 32)

    base_fps = (clock_speed / 10) - (temp / 2) + random.uniform(-5, 5)

    return {
        "device_id": str(uuid4()),
        "timestamp": time.time(),
        "gpu_clock_mhz": clock_speed,
        "gpu_temp_c": round(temp, 2),
        "ram_gb": ram_used,
        "fps": round(base_fps, 1),
    }


print("Starting producer...")

try:
    while True:
        data = generate_telemetry()
        producer.send("metrics.telemetry", data).add_callback(
            on_send_success
        ).add_errback(on_send_error)
        time.sleep(0.1)
except KeyboardInterrupt:
    print("Stopping producer...")
finally:
    producer.flush()
    producer.close()
