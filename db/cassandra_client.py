# db/cassandra_client.py
from bson import ObjectId
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
import uuid
from datetime import datetime, timezone


class CassandraClient:
    def __init__(self, contact_points=["127.0.0.1"], keyspace="benchmark"):
        self.cluster = Cluster(contact_points)
        self.session = self.cluster.connect()
        self.session.default_consistency_level = ConsistencyLevel.LOCAL_QUORUM
        self.keyspace = keyspace
        self.session.set_keyspace(self.keyspace)
        print(f"[Cassandra] Default consistency level: {self.session.default_consistency_level}")

    def insert(self, doc):
        query = """
        INSERT INTO events (id, created_at, event_type, payload_device_os, payload_metrics_count)
        VALUES (%s, %s, %s, %s, %s)
        """
        self.session.execute(query, (
            uuid.UUID(doc["id"]),  # ← 🛠️ конвертація до UUID
            doc.get("createdAt"),
            doc.get("eventType"),
            doc.get("payload_device_os", None),
            doc.get("payload_metrics_count", None),
        ))

    def find_by_id(self, id_):
        query = "SELECT * FROM events WHERE id = %s"
        # Конвертуємо строку ID в UUID об'єкт
        uuid_id = uuid.UUID(id_) if isinstance(id_, str) else id_
        return self.session.execute(query, [uuid_id]).one()

    def update(self, id_, updates):
        # Cassandra doesn't support partial updates on JSON — simulate full update of relevant fields
        query = "UPDATE events SET payload_metrics_count = %s WHERE id = %s"
        # Конвертуємо строку ID в UUID об'єкт
        uuid_id = uuid.UUID(id_) if isinstance(id_, str) else id_
        self.session.execute(query, (updates.get("payload.metrics.count", 0), uuid_id))

    def filter_by_nested_field(self, field_path, value):
        # Simulate by using flattened field (e.g. payload_device_os)
        query = "SELECT * FROM events WHERE payload_device_os = %s ALLOW FILTERING"
        return self.session.execute(query, [value]).all()

    def create_index(self, fields):
        # In Cassandra, indexes are created only one at a time and manually
        for field in fields:
            self.session.execute(f"CREATE INDEX IF NOT EXISTS ON events ({field})")

    def aggregate(self, pipeline):
        # Cassandra does not support built-in aggregation without external tools like Spark
        # Simulate count by eventType
        query = "SELECT event_type FROM events"
        rows = self.session.execute(query)
        result = {}
        for row in rows:
            et = row.event_type
            result[et] = result.get(et, 0) + 1
        return [{"_id": k, "count": v} for k, v in result.items()]

    def query_by_type_and_date(self, event_type, start_date):
        query = """
        SELECT * FROM events WHERE event_type = %s AND created_at >= %s ALLOW FILTERING
        """
        return self.session.execute(query, (event_type, start_date)).all()

    def run_schema_flexibility_test(client):
        try:
            client.insert({
                "id": ObjectId(),
                "createdAt": datetime.now(timezone.utc),
                "eventType": "test",
                "payload_device_os": "Android",
                "payload_metrics_count": 42
            })
            print("[Schema Test] Inserted record with static structure (Cassandra)")
        except Exception as e:
            print(f"[Schema Test] Failed with error: {e}")

    def clear(self):
        self.session.execute("TRUNCATE benchmark.events;")
