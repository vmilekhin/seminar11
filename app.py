import json
import uuid
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from common import documents, s3, qdrant, cache, embed, rabbit, S3_BUCKET, COLLECTION, QUEUE, VECTOR_SIZE

app = FastAPI(title="Seminar 11 — Integration (MongoDB)")


class DocumentIn(BaseModel):
    title: str = Field(min_length=1, max_length=500)
    text: str = Field(min_length=1, max_length=100_000)


@app.post("/documents", status_code=202)
def create_document(doc: DocumentIn):
    doc_id = str(uuid.uuid4())
    object_key = f"{uuid.uuid4()}.txt"
    s3.put_object(Bucket=S3_BUCKET, Key=object_key, Body=doc.text.encode("utf-8"))
    now = datetime.now(timezone.utc)
    documents.insert_one({
        "_id": doc_id,
        "title": doc.title,
        "object_key": object_key,
        "status": "pending",
        "error_message": None,
        "created_at": now,
        "indexed_at": None,
        "revision": 0,
    })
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
def get_document(doc_id: str):
    d = documents.find_one({"_id": doc_id})
    if not d:
        raise HTTPException(404, "Not found")
    return {
        "id": d["_id"],
        "title": d["title"],
        "status": d["status"],
        "error_message": d.get("error_message"),
        "revision": d.get("revision", 0),
    }


@app.get("/search")
def search(q: str, exact: bool = False, k: int = Query(5, ge=1, le=50)):
    ready = list(documents.find({"status": "ready"}, {"title": 1, "revision": 1}))
    if not ready:
        return {"results": [], "cached": False}
    rev = max(d.get("revision", 0) for d in ready)
    key = f"seminar11:search:{rev}:{q}:{exact}:{k}:{VECTOR_SIZE}"
    cached = cache.get(key)
    if cached:
        return {"results": json.loads(cached), "cached": True}
    vector = embed(q)
    ready_ids = {d["_id"] for d in ready}
    by_id = {d["_id"]: d.get("title", "") for d in ready}
    if exact:
        hits = []
        for d in ready:
            doc_id = d["_id"]
            point = qdrant.retrieve(COLLECTION, ids=[doc_id], with_vectors=True)
            if not point:
                continue
            score = sum(a * b for a, b in zip(vector, point[0].vector))
            hits.append({"id": doc_id, "title": d.get("title", ""), "score": score})
        hits.sort(key=lambda x: x["score"], reverse=True)
        results = hits[:k]
    else:
        resp = qdrant.query_points(collection_name=COLLECTION, query=vector, limit=k)
        results = [
            {"id": str(h.id), "title": by_id.get(str(h.id), ""), "score": h.score}
            for h in resp.points
            if str(h.id) in ready_ids
        ]
    cache.setex(key, 60, json.dumps(results))
    return {"results": results, "cached": False}
