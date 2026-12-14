# Seminar 11 — интеграция хранения с AI/ML

FastAPI + PostgreSQL + S3 + RabbitMQ + Qdrant + Redis + SentenceTransformer.

## Цепочка
POST /documents → S3 PUT → PostgreSQL INSERT (pending) → RabbitMQ publish →
worker: GET S3 → embed → Qdrant upsert → status=ready, revision+1 →
GET /search?q=&exact=&k= → Qdrant (exact/HNSW) + Redis cache (TTL 60).

## Стенд (WSL2 Ubuntu)
- PostgreSQL 18.7, Redis 8.0.5, RabbitMQ 4.0.5, Qdrant 1.20.3
- S3: moto_server (MinIO archived, 410 Gone)
- ML: sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2 (384, cosine)

## Запуск
1. `sudo apt install -y postgresql redis-server rabbitmq-server`
2. `pip install fastapi uvicorn 'psycopg[binary]' redis boto3 pika qdrant-client sentence-transformers requests 'moto[server]'`
3. Создать роль/базу/схему: `schema.sql`
4. Запустить `moto_server -H 127.0.0.1 -p 9000 &`
5. Запустить Qdrant: `./qdrant-bin/qdrant &` (с env `QDRANT__...`)
6. `source env.sh && python check.py` → `ALL COMPONENTS READY`
7. `python worker.py &`
8. `python -m uvicorn app:app --host 127.0.0.1 --port 8000 &`
9. `python test.py` → `PASS`

## Файлы
- `common.py` — клиенты PG/Redis/S3/RabbitMQ/Qdrant/ML, `init_storage()`
- `check.py` — проверка компонентов
- `app.py` — FastAPI (`POST /documents`, `GET /documents/{id}`, `GET /search`)
- `worker.py` — consumer RabbitMQ + upsert Qdrant
- `test.py` — сквозной тест
- `env.example` — шаблон окружения (секреты не в Git)
- `docs/ОТЧЁТ.md` — отчёт

## Ограничения
- MinIO archived (410 Gone) → moto_server; на AlmaLinux — реальный S3/MinIO.
- WSL2: процессы вместо systemd, без firewalld.
- CPU-модель; длинные тексты обрезаются токенизатором.

## Ветка mongo-experiment

PostgreSQL заменён на MongoDB:
- коллекция `documents`, `_id = str(uuid.uuid4())` (Qdrant принимает UUID);
- индексы: `uniq_object_key`, `idx_status`, `idx_revision`;
- `INSERT ... RETURNING id` → `insert_one` → `inserted_id`;
- `SELECT ... FOR UPDATE` → `find_one_and_update({_id, status: {$ne: 'ready'}}, {$set: {status: 'processing'}})` — оптимистичный захват;
- `status`: добавлен `processing` (промежуточный);
- `revision+1` → `$inc: {revision: 1}`;
- `CHECK` → валидация на уровне приложения;
- `UNIQUE(object_key)` → unique index.

Запуск: `pip install pymongo`, `mongod --dbpath ~/mongo-data --bind_ip 127.0.0.1 --port 27017 --fork --logpath ~/mongo.log`,
`MONGO_URL=mongodb://127.0.0.1:27017`, `MONGO_DB=seminar11`.
