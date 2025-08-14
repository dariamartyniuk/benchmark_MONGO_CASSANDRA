import time
import random
from concurrent.futures import ThreadPoolExecutor
from data.LatencyTracker import LatencyTracker
from data.generator import generate_record, generate_bulk
from db.cassandra_client import CassandraClient

WORKLOAD_PROFILES = [
    {"name": "Analytics (Read-heavy)", "description": "Типовий для аналітичних додатків, лог-аналізу", "read": 85, "write": 10, "update": 5, "concurrent_users": 4},
    {"name": "E-commerce (Balanced)", "description": "Інтернет-магазин з рівновагою читання/запису", "read": 60, "write": 25, "update": 15, "concurrent_users": 8},
    {"name": "IoT/Logging (Write-heavy)", "description": "Системи збору даних, логування подій", "read": 5, "write": 90, "update": 5, "concurrent_users": 12},
    {"name": "Social Media (Update-heavy)", "description": "Соціальні мережі з частішими оновленнями", "read": 40, "write": 20, "update": 40, "concurrent_users": 6},
    {"name": "Real-time Gaming", "description": "Ігри з високою частотою оновлень", "read": 30, "write": 30, "update": 40, "concurrent_users": 16},
]

class WorkloadProfileTester:
    def __init__(self, client, test_data_size=10000):
        self.client = client
        self.is_cassandra = isinstance(client, CassandraClient)
        self.test_data_size = test_data_size
        self.test_ids = []
        
    def prepare_test_data(self):
        print(f"[Workload] Preparing {self.test_data_size} test records...")
        test_data = generate_bulk(n=self.test_data_size, size="medium", nested=not self.is_cassandra)
        inserted_count = 0
        for record in test_data:
            try:
                self.client.insert(record)
                self.test_ids.append(record["id"])
                inserted_count += 1
            except Exception as e:
                print(f"[Workload] Error inserting test data: {e}")
        print(f"[Workload] Prepared {inserted_count}/{self.test_data_size} test records")
        if inserted_count == 0:
            raise Exception("No test data was inserted successfully")
        if inserted_count < self.test_data_size * 0.9:
            print(f"[Workload] Warning: Only {inserted_count}/{self.test_data_size} records inserted")
    
    def run_single_operation(self, operation_type, tracker):
        try:
            if operation_type == "read":
                random_id = random.choice(self.test_ids)
                result = tracker.record(self.client.find_by_id, random_id)
                return result is not None
            elif operation_type == "write":
                new_record = generate_record(size="medium", nested=not self.is_cassandra)
                tracker.record(self.client.insert, new_record)
                return True
            elif operation_type == "update":
                random_id = random.choice(self.test_ids)
                update_data = {"payload.metrics.count": random.randint(1, 1000)}
                if self.is_cassandra:
                    update_data = {"payload_metrics_count": random.randint(1, 1000)}
                tracker.record(self.client.update, random_id, update_data)
                return True
        except Exception as e:
            print(f"[Workload] Operation error ({operation_type}): {e}")
            return False
    
    def run_workload_profile(self, profile, duration_seconds=60):
        print(f"\n--- Running Workload Profile: {profile['name']} ---")
        print(f"Description: {profile['description']}")
        print(f"Read: {profile['read']}% | Write: {profile['write']}% | Update: {profile['update']}%")
        print(f"Concurrent users: {profile['concurrent_users']}")
        print(f"Duration: {duration_seconds}s")

        read_tracker = LatencyTracker()
        write_tracker = LatencyTracker()
        update_tracker = LatencyTracker()

        total_ops = {"read": 0, "write": 0, "update": 0}
        errors = {"read": 0, "write": 0, "update": 0}
        
        def worker_thread():
            thread_read_tracker = LatencyTracker()
            thread_write_tracker = LatencyTracker()
            thread_update_tracker = LatencyTracker()
            thread_stats = {"read": 0, "write": 0, "update": 0, "errors": 0}
            start_time = time.time()
            end_time = start_time + duration_seconds
            while time.time() < end_time:
                rand = random.randint(1, 100)
                if rand <= profile["read"]:
                    success = self.run_single_operation("read", thread_read_tracker)
                    thread_stats["read"] += 1 if success else 0
                    thread_stats["errors"] += 0 if success else 1
                elif rand <= profile["read"] + profile["write"]:
                    success = self.run_single_operation("write", thread_write_tracker)
                    thread_stats["write"] += 1 if success else 0
                    thread_stats["errors"] += 0 if success else 1
                else:
                    success = self.run_single_operation("update", thread_update_tracker)
                    thread_stats["update"] += 1 if success else 0
                    thread_stats["errors"] += 0 if success else 1
                time.sleep(random.uniform(0.001, 0.01))
            return {
                "read_tracker": thread_read_tracker,
                "write_tracker": thread_write_tracker,
                "update_tracker": thread_update_tracker,
                "stats": thread_stats
            }

        start_time = time.time()
        with ThreadPoolExecutor(max_workers=profile["concurrent_users"]) as executor:
            futures = [executor.submit(worker_thread) for _ in range(profile["concurrent_users"])]
            results = [future.result() for future in futures]
        total_duration = time.time() - start_time

        for result in results:
            read_tracker.times.extend(result["read_tracker"].times)
            write_tracker.times.extend(result["write_tracker"].times)
            update_tracker.times.extend(result["update_tracker"].times)
            for op_type in ["read", "write", "update"]:
                total_ops[op_type] += result["stats"][op_type]
            errors["read"] += result["stats"]["errors"]
        
        self._print_workload_results(profile, total_ops, errors, total_duration, read_tracker, write_tracker, update_tracker)
        
        return {
            "profile": profile,
            "total_ops": total_ops,
            "errors": errors,
            "duration": total_duration,
            "trackers": {"read": read_tracker, "write": write_tracker, "update": update_tracker}
        }
    
    def _print_workload_results(self, profile, total_ops, errors, duration, read_tracker, write_tracker, update_tracker):
        total_operations = sum(total_ops.values())
        total_errors = sum(errors.values())
        print(f"\n=== RESULTS: {profile['name']} ===")
        print(f"Total operations: {total_operations}")
        print(f"Total errors: {total_errors}")
        print(f"Duration: {duration:.2f}s")
        print(f"Overall throughput: {total_operations/duration:.2f} ops/sec")
        print(f"\nBreakdown by operation type:")
        for op_type in ["read", "write", "update"]:
            if total_ops[op_type] > 0:
                tracker = read_tracker if op_type == "read" else write_tracker if op_type == "write" else update_tracker
                summary = tracker.summary()
                print(f"  {op_type.upper():6}: {total_ops[op_type]:6d} ops | Avg: {summary['avg']*1000:6.2f}ms | Max: {summary['max']*1000:6.2f}ms | Errors: {errors[op_type]}")
    
    def run_all_profiles(self, duration_seconds=60):
        print(f"\n=== WORKLOAD PROFILE BENCHMARK ===")
        self.prepare_test_data()
        results = []
        for profile in WORKLOAD_PROFILES:
            try:
                result = self.run_workload_profile(profile, duration_seconds)
                results.append(result)
            except Exception as e:
                print(f"[Workload] Error running profile {profile['name']}: {e}")
        self._print_summary_table(results)
        return results
    
    def _print_summary_table(self, results):
        print(f"\n=== WORKLOAD PROFILES SUMMARY ===")
        print(f"{'Profile':<25} | {'Total Ops':<10} | {'Throughput':<12} | {'Read Avg':<10} | {'Write Avg':<10} | {'Update Avg':<10}")
        print("-" * 90)
        for result in results:
            profile = result["profile"]
            total_ops = sum(result["total_ops"].values())
            throughput = total_ops / result["duration"]
            read_avg = result["trackers"]["read"].summary()["avg"] * 1000
            write_avg = result["trackers"]["write"].summary()["avg"] * 1000
            update_avg = result["trackers"]["update"].summary()["avg"] * 1000
            print(f"{profile['name']:<25} | {total_ops:<10} | {throughput:<12.2f} | {read_avg:<10.2f} | {write_avg:<10.2f} | {update_avg:<10.2f}")


def run_workload_benchmark(client):
    tester = WorkloadProfileTester(client)
    return tester.run_all_profiles() 