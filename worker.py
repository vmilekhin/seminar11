import json
from datetime import datetime, timezone

from pymongo import ReturnDocument
from qdrant_client import models

from common import documents, s3, qdrant, embed, rabbit, S3_BUCKET, COLLECTION, QUEUE


def process(doc_id: str):
    d = documents.find_one_and_update(
        {"_id": doc_id, "status": {"$ne": "ready"}},
        {"$set": {"status": "processing", "error_message": None}},
        return_document=ReturnDocument.AFTER,
    )
    if not d:
        return
    try:
        object_key = d["object_key"]
        body = s3.get_object(Bucket=S3_BUCKET, Key=object_key)["Body"].read()
        text = body.decode("utf-8")
        vector = embed(text)
        qdrant.upsert(
            collection_name=COLLECTION,
            points=[models.PointStruct(
                id=doc_id,
                vector=vector,
                payload={"title": d.get("title", ""), "object_key": object_key},
            )],
        )
        documents.update_one(
            {"_id": doc_id},
            {"$set": {"status": "ready", "indexed_at": datetime.now(timezone.utc)},
             "$inc": {"revision": 1}},
        )
    except Exception as exc:
        documents.update_one(
            {"_id": doc_id},
            {"$set": {"status": "error", "error_message": str(exc)}},
        )
        raise


def main():
    connection = rabbit()
    ch = connection.channel()
    ch.queue_declare(queue=QUEUE, durable=True)
    ch.basic_qos(prefetch_count=1)

    def callback(ch_, method, properties, body):
        try:
            data = json.loads(body)
            process(str(data["id"]))
            ch_.basic_ack(method.delivery_tag)
        except Exception as exc:
            print("worker error:", exc, flush=True)
            ch_.basic_nack(method.delivery_tag, requeue=False)

    ch.basic_consume(queue=QUEUE, on_message_callback=callback)
    print("worker started", flush=True)
    ch.start_consuming()


if __name__ == "__main__":
    main()
