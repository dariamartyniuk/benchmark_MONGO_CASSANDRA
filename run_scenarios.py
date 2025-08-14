from data.LatencyTracker import LatencyTracker
from db.mongodb_client import MongoDBClient
from db.cassandra_client import CassandraClient
from data.generator import generate_bulk, generate_record
from scenarios import key_lookup
import time

CONFIGURATIONS = [
    {"name": "Default (50/50)", "read": 50, "write": 50, "update": 0},
    {"name": "Read-heavy", "read": 90, "write": 10, "update": 0},
    {"name": "Write-heavy", "read": 10, "write": 90, "update": 0},
    {"name": "Update-heavy", "read": 20, "write": 20, "update": 70},
    {"name": "Realistic mix", "read": 60, "write": 25, "update": 15},
]


def run_profile(client, config_name, ops_count, read_pct, write_pct, update_pct, ids, is_cassandra):
    print(f"\n--- Running profile: {config_name} ---")

    read_tracker = LatencyTracker()
    write_tracker = LatencyTracker()
    update_tracker = LatencyTracker()

    start = time.time()
    for i in range(ops_count):
        p = i % 100
        if p < read_pct:
            read_tracker.record(client.find_by_id, ids[i % len(ids)])
        elif p < read_pct + write_pct:
            write_tracker.record(client.insert, generate_record(flat=is_cassandra))
        else:
            update_tracker.record(client.update, ids[i % len(ids)], {"payload.metrics.count": 999})

    duration = time.time() - start
    print(f"[{config_name}] {ops_count} ops in {duration:.2f}s ({ops_count / duration:.2f} ops/sec)")
    print(f"  • Read    - {read_tracker.summary()}")
    print(f"  • Write   - {write_tracker.summary()}")
    print(f"  • Update  - {update_tracker.summary()}")


def run_all_scenarios(client, label):
    print(f"\n=== Running benchmarks for {label} ===")
    print(f"\n{'='*50}")
    print(f"3. PRIMARY KEY LOOKUP TEST")
    print(f"{'='*50}")
    key_lookup.run_key_lookup_benchmark(client)


if __name__ == "__main__":
    print("Starting database benchmark...")
    print("="*60)

    print("\nTesting MongoDB...")
    run_all_scenarios(MongoDBClient(), "MongoDB")

    print("\n" + "="*60)

    print("\nTesting Cassandra...")
    run_all_scenarios(CassandraClient(), "Cassandra")

    print("\nBenchmark completed!")
