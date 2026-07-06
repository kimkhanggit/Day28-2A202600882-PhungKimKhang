import hashlib
import json
import os
import time
from typing import Any

import redis
import requests
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from kafka import KafkaConsumer


KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:29092")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333").rstrip("/")
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379")
COLLECTION = os.environ.get("QDRANT_COLLECTION", "documents")
VECTOR_SIZE = int(os.environ.get("VECTOR_SIZE", "384"))


def wait_for_http(url: str, timeout_seconds: int = 120) -> None:
    deadline = time.time() + timeout_seconds
    while time.time() < deadline:
        try:
            response = requests.get(url, timeout=2)
            if response.status_code < 500:
                return
        except requests.RequestException:
            time.sleep(2)
    raise RuntimeError(f"Timed out waiting for {url}")


def wait_for_kafka(timeout_seconds: int = 120) -> None:
    deadline = time.time() + timeout_seconds
    last_error: Exception | None = None
    while time.time() < deadline:
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                consumer_timeout_ms=1000,
            )
            consumer.close()
            return
        except Exception as exc:
            last_error = exc
            time.sleep(2)
    raise RuntimeError(f"Timed out waiting for Kafka: {last_error}")


def ensure_topic() -> None:
    admin = KafkaAdminClient(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        client_id="lab28-pipeline-admin",
    )
    try:
        admin.create_topics([NewTopic(name="data.raw", num_partitions=1, replication_factor=1)])
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def ensure_collection() -> None:
    wait_for_http(f"{QDRANT_URL}/healthz")
    response = requests.put(
        f"{QDRANT_URL}/collections/{COLLECTION}",
        json={"vectors": {"size": VECTOR_SIZE, "distance": "Cosine"}},
        timeout=10,
    )
    if response.status_code == 409:
        return
    response.raise_for_status()


def embed(text: str) -> list[float]:
    digest = hashlib.sha256(text.encode("utf-8")).digest()
    values = []
    for index in range(VECTOR_SIZE):
        byte = digest[index % len(digest)]
        values.append((byte / 255.0) * 2.0 - 1.0)
    return values


def point_id(record: dict[str, Any]) -> int:
    raw_id = str(record.get("id", record.get("text", time.time())))
    return int(hashlib.sha256(raw_id.encode("utf-8")).hexdigest()[:15], 16)


def upsert_record(record: dict[str, Any], redis_client: redis.Redis) -> None:
    record_id = str(record.get("id", f"doc_{int(time.time() * 1000)}"))
    text = str(record.get("text", ""))
    payload = {
        "id": record_id,
        "text": text,
        "timestamp": record.get("timestamp", time.time()),
        "processed": True,
    }

    qdrant_response = requests.put(
        f"{QDRANT_URL}/collections/{COLLECTION}/points",
        json={
            "points": [
                {
                    "id": point_id(payload),
                    "vector": embed(text),
                    "payload": payload,
                }
            ]
        },
        timeout=10,
    )
    qdrant_response.raise_for_status()
    redis_client.set(f"feature:{record_id}", json.dumps(payload))
    print(f"Processed {record_id}", flush=True)


def seed_demo_data(redis_client: redis.Redis) -> None:
    for record in [
        {"id": "doc_001", "text": "AI platform integration test", "timestamp": time.time()},
        {"id": "doc_002", "text": "Kafka to Prefect to vector store pipeline", "timestamp": time.time()},
    ]:
        upsert_record(record, redis_client)


def main() -> None:
    wait_for_kafka()
    ensure_topic()
    ensure_collection()
    redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    redis_client.ping()
    seed_demo_data(redis_client)

    consumer = KafkaConsumer(
        "data.raw",
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="lab28-pipeline-worker",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )
    print("Pipeline worker ready", flush=True)
    for message in consumer:
        upsert_record(message.value, redis_client)


if __name__ == "__main__":
    main()
