import os
import psycopg
import redis
import boto3
import pika

from botocore.config import Config
from qdrant_client import QdrantClient, models
from sentence_transformers import SentenceTransformer

PG_DSN = os.environ["PG_DSN"]
REDIS_URL = os.environ["REDIS_URL"]
S3_URL = os.environ["S3_URL"]
S3_BUCKET = os.environ["S3_BUCKET"]
RABBIT_URL = os.environ["RABBIT_URL"]
QDRANT_URL = os.environ["QDRANT_URL"]
MODEL_NAME = os.environ["MODEL_NAME"]

COLLECTION = "seminar11_documents"
QUEUE = "seminar11_indexing"
VECTOR_SIZE = 384

cache = redis.Redis.from_url(REDIS_URL, decode_responses=True, socket_timeout=5)

s3 = boto3.client(
    "s3", endpoint_url=S3_URL,
    aws_access_key_id=os.environ["S3_ACCESS"],
    aws_secret_access_key=os.environ["S3_SECRET"],
    config=Config(signature_version="s3v4", connect_timeout=5, read_timeout=10,
                  s3={"addressing_style": "path"}),
)

qdrant = QdrantClient(url=QDRANT_URL, timeout=10)

_model = None

def db():
    return psycopg.connect(PG_DSN, connect_timeout=5)

def rabbit():
    return pika.BlockingConnection(pika.URLParameters(RABBIT_URL))

def get_model():
    global _model
    if _model is None:
        print("Loading ML model...", flush=True)
        _model = SentenceTransformer(MODEL_NAME, device="cpu")
    return _model

def embed(text):
    return get_model().encode(text, normalize_embeddings=True).tolist()

def init_storage():
    buckets = s3.list_buckets()["Buckets"]
    if S3_BUCKET not in [b["Name"] for b in buckets]:
        s3.create_bucket(Bucket=S3_BUCKET)
    if not qdrant.collection_exists(COLLECTION):
        qdrant.create_collection(
            collection_name=COLLECTION,
            vectors_config=models.VectorParams(size=VECTOR_SIZE, distance=models.Distance.COSINE),
        )
    connection = rabbit()
    try:
        channel = connection.channel()
        channel.queue_declare(queue=QUEUE, durable=True)
    finally:
        connection.close()
