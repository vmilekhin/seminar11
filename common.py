import os
from datetime import datetime, timezone

import redis
import boto3
import pika
from pymongo import MongoClient, ASCENDING, DESCENDING
from pymongo.errors import DuplicateKeyError

from botocore.config import Config
from qdrant_client import QdrantClient, models
from sentence_transformers import SentenceTransformer

MONGO_URL = os.environ["MONGO_URL"]
MONGO_DB = os.environ.get("MONGO_DB", "seminar11")

REDIS_URL = os.environ["REDIS_URL"]
S3_URL = os.environ["S3_URL"]
S3_BUCKET = os.environ["S3_BUCKET"]
RABBIT_URL = os.environ["RABBIT_URL"]
QDRANT_URL = os.environ["QDRANT_URL"]
MODEL_NAME = os.environ["MODEL_NAME"]

COLLECTION = "seminar11_documents"
QUEUE = "seminar11_indexing"
VECTOR_SIZE = 384

_mongo = MongoClient(MONGO_URL, serverSelectionTimeoutMS=5000)
mongo_db = _mongo[MONGO_DB]
documents = mongo_db["documents"]

documents.create_index([("object_key", ASCENDING)], unique=True, name="uniq_object_key")
documents.create_index([("status", ASCENDING)], name="idx_status")
documents.create_index([("revision", DESCENDING)], name="idx_revision")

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


def get_model():
    global _model
    if _model is None:
        print("Loading ML model...", flush=True)
        _model = SentenceTransformer(MODEL_NAME, device="cpu")
    return _model


def embed(text):
    return get_model().encode(text, normalize_embeddings=True).tolist()


def rabbit():
    return pika.BlockingConnection(pika.URLParameters(RABBIT_URL))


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
