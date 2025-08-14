# data/generator.py
import random

from bson import ObjectId
from faker import Faker
import uuid
from datetime import datetime, timezone

fake = Faker()

def generate_record(size='medium', nested=False):
    base = {
        "_id": ObjectId(),  # MongoDB унікальний ID
        "id": str(uuid.uuid4()),
        "eventType": random.choice(["click", "view", "purchase"]),
        "createdAt": datetime.utcnow().isoformat() + "Z",
    }

    payload = {}

    if size == "small":
        payload = {"val": random.randint(1, 100)}
    elif size == "medium":
        payload = {
            "device": {"os": random.choice(["iOS", "Android"])},
            "metrics": {"count": random.randint(1, 100)},
        }
    elif size == "large":
        payload = {
            "device": {"os": random.choice(["iOS", "Android"]), "version": "15.4.1"},
            "metrics": {
                "count": random.randint(1, 100),
                "duration": random.uniform(0, 10),
                "coordinates": [random.uniform(-180, 180) for _ in range(50)],
            },
            "user": {"id": str(uuid.uuid4()), "tags": ["a", "b", "c"] * 10},
        }

    if nested:
        base["payload"] = payload
    else:
        # Flatten keys
        for k1, v1 in payload.items():
            if isinstance(v1, dict):
                for k2, v2 in v1.items():
                    base[f"payload_{k1}_{k2}"] = v2
            else:
                base[f"payload_{k1}"] = v1

    return base


def generate_bulk(n=1000, size='medium', nested=False):
    return [generate_record(size=size, nested=nested) for _ in range(n)]
