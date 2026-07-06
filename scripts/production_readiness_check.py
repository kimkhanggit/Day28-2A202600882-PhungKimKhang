# scripts/production_readiness_check.py
import requests, redis, subprocess

results = {}

def check(name, fn):
    try:
        fn()
        results[name] = "PASS"
        print(f"  [PASS] {name}")
    except Exception as e:
        results[name] = f"FAIL: {e}"
        print(f"  [FAIL] {name}: {e}")

print("\n=== RELIABILITY ===")
check("Health check endpoint", lambda:
    requests.get("http://localhost:8000/health").raise_for_status())
check("API Gateway responds", lambda:
    requests.get("http://localhost:8000/docs").raise_for_status())

print("\n=== OBSERVABILITY ===")
check("Prometheus up", lambda:
    requests.get("http://localhost:9090/-/healthy").raise_for_status())
check("Grafana up", lambda:
    requests.get("http://localhost:3000/api/health").raise_for_status())
check("Metrics endpoint exposed", lambda:
    requests.get("http://localhost:8000/metrics").raise_for_status())

print("\n=== SECURITY ===")
def check_unauthorized():
    r = requests.get("http://localhost:8000/admin")
    assert r.status_code in [401, 403, 404]

check("Unauthorized request rejected", check_unauthorized)

print("\n=== VECTOR STORE ===")
check("Qdrant healthy", lambda:
    requests.get("http://localhost:6333/healthz").raise_for_status())

def check_collection_exists():
    r = requests.get("http://localhost:6333/collections/documents")
    r.raise_for_status()

check("Collection exists", check_collection_exists)

def check_collection_has_points():
    r = requests.get("http://localhost:6333/collections/documents")
    r.raise_for_status()
    assert r.json()["result"]["points_count"] > 0

check("Collection has vectors", check_collection_has_points)

print("\n=== FEATURE STORE ===")
check("Redis reachable", lambda:
    redis.Redis(host="localhost", port=6379).ping())

def check_features_exist():
    keys = redis.Redis(host="localhost", port=6379).keys("feature:*")
    assert len(keys) > 0

check("Redis has online features", check_features_exist)

print("\n=== KAFKA ===")
def check_kafka_topics():
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", "kafka", "kafka-topics", "--list",
         "--bootstrap-server", "localhost:9092"],
        capture_output=True, text=True
    )
    result.check_returncode()
    assert "data.raw" in result.stdout

check("Kafka topics exist", check_kafka_topics)

# Tổng kết
passed = sum(1 for v in results.values() if v == "PASS")
total = len(results)
score = (passed / total) * 100
print(f"\n{'='*40}")
print(f"Production Readiness Score: {passed}/{total} = {score:.0f}%")
print(f"Target: >80% — Status: {'READY' if score >= 80 else 'NOT READY'}")
