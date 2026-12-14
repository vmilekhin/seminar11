import time
import requests

BASE = "http://127.0.0.1:8000"


def wait_ready(doc_id, timeout=120):
    t0 = time.time()
    while time.time() - t0 < timeout:
        r = requests.get(f"{BASE}/documents/{doc_id}").json()
        if r["status"] == "ready":
            return r
        if r["status"] == "error":
            raise RuntimeError(r)
        time.sleep(2)
    raise TimeoutError(doc_id)


docs = [
    {"title": "PostgreSQL", "text": "PostgreSQL — объектно-реляционная СУБД."},
    {"title": "RabbitMQ", "text": "RabbitMQ — брокер сообщений AMQP."},
    {"title": "Qdrant", "text": "Qdrant — векторная база данных для поиска."},
]
ids = [requests.post(f"{BASE}/documents", json=d).json()["id"] for d in docs]
for i in ids:
    print(wait_ready(i))

r1 = requests.get(f"{BASE}/search", params={"q": "векторный поиск", "k": 3}).json()
print("approx:", r1, "cached:", r1["cached"])
r2 = requests.get(f"{BASE}/search", params={"q": "векторный поиск", "k": 3}).json()
print("approx repeat:", r2["cached"])
assert r2["cached"] is True

r3 = requests.get(f"{BASE}/search", params={"q": "векторный поиск", "k": 3, "exact": "true"}).json()
print("exact:", r3)
print("PASS")
