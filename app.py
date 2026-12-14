import json
import uuid

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from common import db, s3, qdrant, cache, embed, rabbit, S3_BUCKET, COLLECTION, QUEUE, VECTOR_SIZE

app = FastAPI(title="Seminar 11 — Integration")


class DocumentIn(BaseModel):
    title: str = Field(min_length=1, max_length=500)
    text: str = Field(min_length=1, max_length=100_000)


@app.post("/documents", status_code=202)
def create_document(doc: DocumentIn):
    object_key = f"{uuid.uuid4()}.txt"
    s3.put_object(Bucket=S3_BUCKET, Key=object_key, Body=doc.text.encode("utf-8"))
    with db() as conn:
        row = conn.execute(
            "INSERT INTO documents (title, object_key) VALUES (%s, %s) RETURNING id",
            (doc.title, object_key),
        ).fetchone()
        conn.commit()
    doc_id = row[0]
    connection = rabbit()
    try:
        ch = connection.channel()
        ch.queue_declare(queue=QUEUE, durable=True)
        ch.basic_publish(
            exchange="", routing_key=QUEUE,
            body=json.dumps({"id": doc_id}).encode(),
            properties=__import__("pika").BasicProperties(delivery_mode=2),
        )
    finally:
        connection.close()
    return {"id": doc_id, "status": "pending"}


@app.get("/documents/{doc_id}")
def get_document(doc_id: int):
    with db() as conn:
        row = conn.execute(
            "SELECT id, title, status, error_message, revision FROM documents WHERE id = %s",
            (doc_id,),
        ).fetchone()
    if not row:
        raise HTTPException(404, "Not found")
    return {"id": row[0], "title": row[1], "status": row[2],
            "error_message": row[3], "revision": row[4]}


@app.get("/search")
def search(q: str, exact: bool = False, k: int = Query(5, ge=1, le=50)):
    with db() as conn:
        rows = conn.execute(
            "SELECT id, title, revision, status FROM documents WHERE status = 'ready'"
        ).fetchall()
    if not rows:
        return {"results": [], "cached": False}
    rev = max(r[2] for r in rows)
    key = f"seminar11:search:{rev}:{q}:{exact}:{k}:{VECTOR_SIZE}"
    cached = cache.get(key)
    if cached:
        return {"results": json.loads(cached), "cached": True}
    vector = embed(q)
    if exact:
        hits = []
        for doc_id, title, _rev, _status in rows:
            point = qdrant.retrieve(COLLECTION, ids=[doc_id], with_vectors=True)
            if not point:
                continue
            score = sum(a * b for a, b in zip(vector, point[0].vector))
            hits.append({"id": doc_id, "title": title, "score": score})
        hits.sort(key=lambda x: x["score"], reverse=True)
        results = hits[:k]
    else:
        resp = qdrant.query_points(collection_name=COLLECTION, query=vector, limit=k)
        hits = resp.points
        by_id = {r[0]: r[1] for r in rows}
        results = [{"id": h.id, "title": by_id.get(h.id, ""), "score": h.score} for h in hits]
    cache.setex(key, 60, json.dumps(results))
    return {"results": results, "cached": False}
