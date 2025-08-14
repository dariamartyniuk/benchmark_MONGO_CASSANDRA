# db/mongodb_client.py
from datetime import datetime

from pymongo import MongoClient, WriteConcern


class MongoDBClient:
    def __init__(self, uri="mongodb://root:example@localhost:27017", db_name="testdb"):
        self.client = MongoClient(uri)
        self.db = self.client[db_name]
        self.col = self.db.get_collection("benchmark", write_concern=WriteConcern(w="majority"))
        print(self.col.write_concern.document)

    def insert(self, doc):
        self.col.insert_one(doc)

    def find_by_id(self, id_):
        return self.col.find_one({"id": id_})

    def update(self, id_, updates):
        return self.col.update_one({"id": id_}, {"$set": updates})

    def filter_by_nested_field(self, field_path, value):
        """Фільтрація по nested полю з підтримкою dot notation"""
        try:
            # Підтримуємо dot notation для nested полів
            query = {field_path: value}
            results = list(self.col.find(query))
            return results
        except Exception as e:
            print(f"[MongoDB] Filter error for {field_path}={value}: {e}")
            return []

    def create_index(self, field_paths):
        """
        field_paths: list of string paths, e.g. ["payload.device.os", "createdAt"]
        Creates indexes for nested fields.
        """
        for field_path in field_paths:
            try:
                # Створюємо індекс для конкретного поля
                self.col.create_index(field_path)
                print(f"[MongoDB] Index created for {field_path}")
            except Exception as e:
                print(f"[MongoDB] Error creating index for {field_path}: {e}")

    def aggregate(self, pipeline):
        return list(self.col.aggregate(pipeline))

    def query_by_type_and_date(self, event_type, start_date_str):
        """
        event_type: string, e.g. 'click'
        start_date_str: ISO string, e.g. '2024-01-01T00:00:00Z'
        """
        start_date = datetime.fromisoformat(start_date_str.replace("Z", "+00:00"))
        query = {
            "eventType": event_type,
            "createdAt": {"$gte": start_date}
        }
        return list(self.col.find(query))

    def clear(self):
        result = self.col.delete_many({})
        print(f"[MongoDB] Cleared {result.deleted_count} documents")

