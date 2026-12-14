from common import documents, mongo_db

documents.create_index([("object_key", 1)], unique=True, name="uniq_object_key")
documents.create_index([("status", 1)], name="idx_status")
documents.create_index([("revision", -1)], name="idx_revision")

print("MongoDB indexes ready:", list(documents.index_information().keys()))
