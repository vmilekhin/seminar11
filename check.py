from common import *

errors = []

def check(name, func):
    try:
        result = func()
        print(f"[OK] {name}: {result}")
    except Exception as exc:
        print(f"[ERROR] {name}: {exc}")
        errors.append(name)

def check_pg():
    with db() as conn:
        return conn.execute("SELECT version()").fetchone()[0]

def check_rabbit():
    conn = rabbit()
    try:
        return conn.is_open
    finally:
        conn.close()

def check_ml():
    vector = embed("Проверка модели")
    assert len(vector) == VECTOR_SIZE
    return f"Vector size: {len(vector)}"

check("PostgreSQL", check_pg)
check("Redis", lambda: cache.ping())
check("S3", lambda: s3.list_buckets()["Buckets"])
check("RabbitMQ", check_rabbit)
check("Qdrant", lambda: qdrant.get_collections())
check("ML", check_ml)

if not errors:
    check("Storage initialization", init_storage)

if errors:
    print("FAILED:", errors)
    raise SystemExit(1)

print("ALL COMPONENTS READY")
