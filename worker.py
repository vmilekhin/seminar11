import json

from common import db, s3, qdrant, embed, rabbit, S3_BUCKET, COLLECTION, QUEUE
from qdrant_client import models


def process(doc_id: int):
    with db() as conn:
        row = conn.execute(
            "SELECT id, object_key, status FROM documents WHERE id = %s FOR UPDATE",
            (doc_id,),
        ).fetchone()
        if not row:
            return
        _id, object_key, status = row
        if status == "ready":
            return
        body = s3.get_object(Bucket=S3_BUCKET, Key=object_key)["Body"].read()
        text = body.decode("utf-8")
        vector = embed(text)
        qdrant.upsert(
            collection_name=COLLECTION,
            points=[models.PointStruct(id=doc_id, vector=vector, payload={"title": object_key})],
        )
        conn.execute(
            "UPDATE documents SET status='ready', indexed_at=now(), revision=revision+1 WHERE id=%s",
            (doc_id,),
        )
        conn.commit()


def main():
    connection = rabbit()
    ch = connection.channel()
    ch.queue_declare(queue=QUEUE, durable=True)
    ch.basic_qos(prefetch_count=1)

    def callback(ch_, method, properties, body):
        try:
            data = json.loads(body)
            process(int(data["id"]))
            ch_.basic_ack(method.delivery_tag)
        except Exception as exc:
            print("worker error:", exc, flush=True)
            ch_.basic_nack(method.delivery_tag, requeue=False)

    ch.basic_consume(queue=QUEUE, on_message_callback=callback)
    print("worker started", flush=True)
    ch.start_consuming()


if __name__ == "__main__":
    main()
