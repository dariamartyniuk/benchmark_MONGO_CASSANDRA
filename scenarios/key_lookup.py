import time
import random
from concurrent.futures import ThreadPoolExecutor
from data.LatencyTracker import LatencyTracker
from data.generator import generate_bulk
from db.cassandra_client import CassandraClient

random.seed(42)

LOOKUP_VARIANTS = [
    {"label": "Single Thread", "threads": 1},
    {"label": "Low Concurrency (4)", "threads": 4},
    {"label": "Medium Concurrency (8)", "threads": 8},
    {"label": "High Concurrency (16)", "threads": 16},
    {"label": "Very High Concurrency (32)", "threads": 32},
]

class KeyLookupTester:
    def __init__(self, client, test_data_size=100000):
        self.client = client
        self.is_cassandra = isinstance(client, CassandraClient)
        self.test_data_size = test_data_size
        self.test_ids = []
        
    def prepare_test_data(self):
        print(f"[Key Lookup] Preparing {self.test_data_size} test records...")
        test_data = generate_bulk(n=self.test_data_size, size="medium", nested=not self.is_cassandra)
        
        inserted_count = 0
        for record in test_data:
            try:
                self.client.insert(record)
                self.test_ids.append(record["id"])
                inserted_count += 1
            except Exception as e:
                print(f"[Key Lookup] Error inserting test data: {e}")
        
        print(f"[Key Lookup] Prepared {inserted_count}/{self.test_data_size} test records")
        
        if inserted_count == 0:
            raise Exception("No test data was inserted successfully")
        
        if inserted_count < self.test_data_size * 0.9:
            print(f"[Key Lookup] Warning: Only {inserted_count}/{self.test_data_size} records inserted")
    
    def run_lookup_worker(self, worker_id, num_operations, tracker):
        worker_tracker = LatencyTracker()
        hits = 0
        errors = 0
        
        for i in range(num_operations):
            try:
                random_id = random.choice(self.test_ids)
                start_time = time.time()
                result = self.client.find_by_id(random_id)
                duration = time.time() - start_time
                worker_tracker.times.append(duration)
                if result is not None:
                    hits += 1
                else:
                    errors += 1
            except Exception as e:
                errors += 1
                print(f"[Key Lookup] Worker {worker_id} error: {e}")
        
        tracker.times.extend(worker_tracker.times)
        
        return {
            "hits": hits,
            "errors": errors,
            "operations": num_operations
        }
    
    def run_lookup_test(self, variant, operations_per_thread=1000):
        threads = variant["threads"]
        total_operations = threads * operations_per_thread
        
        print(f"\n--- Key Lookup Test: {variant['label']} ---")
        print(f"Threads: {threads}")
        print(f"Operations per thread: {operations_per_thread}")
        print(f"Total operations: {total_operations}")
        
        tracker = LatencyTracker()
        
        start_time = time.time()
        
        with ThreadPoolExecutor(max_workers=threads) as executor:
            futures = []
            for i in range(threads):
                future = executor.submit(
                    self.run_lookup_worker, 
                    i, 
                    operations_per_thread, 
                    tracker
                )
                futures.append(future)
            
            total_hits = 0
            total_errors = 0
            
            for future in futures:
                result = future.result()
                total_hits += result["hits"]
                total_errors += result["errors"]
        
        duration = time.time() - start_time
        throughput = total_operations / duration
        
        summary = tracker.summary()
        
        print(f"\n=== RESULTS: {variant['label']} ===")
        print(f"Total operations: {total_operations}")
        print(f"Successful hits: {total_hits}")
        print(f"Errors: {total_errors}")
        print(f"Duration: {duration:.2f}s")
        print(f"Throughput: {throughput:.2f} ops/sec")
        print(f"Latency statistics:")
        print(f"  • Average: {summary['avg']*1000:.2f}ms")
        print(f"  • Median: {summary['median']*1000:.2f}ms")
        print(f"  • P95: {summary['p95']*1000:.2f}ms")
        print(f"  • P99: {summary['p99']*1000:.2f}ms")
        print(f"  • Min: {summary['min']*1000:.2f}ms")
        print(f"  • Max: {summary['max']*1000:.2f}ms")
        print(f"  • Std Dev: {summary['std_dev']*1000:.2f}ms")
        
        return {
            "variant": variant,
            "total_operations": total_operations,
            "hits": total_hits,
            "errors": total_errors,
            "duration": duration,
            "throughput": throughput,
            "latency_stats": summary
        }
    
    def run_all_lookup_tests(self):
        print(f"\n=== PRIMARY KEY LOOKUP BENCHMARK ===")
        
        self.prepare_test_data()
        
        results = []
        for variant in LOOKUP_VARIANTS:
            try:
                result = self.run_lookup_test(variant)
                results.append(result)
            except Exception as e:
                print(f"[Key Lookup] Error running variant {variant['label']}: {e}")
        
        self._print_summary_table(results)
        
        return results
    
    def _print_summary_table(self, results):
        print(f"\n=== PRIMARY KEY LOOKUP SUMMARY ===")
        print(f"{'Concurrency':<20} | {'Throughput':<12} | {'Avg Latency':<12} | {'P95 Latency':<12} | {'P99 Latency':<12} | {'Errors':<8}")
        print("-" * 90)
        
        for result in results:
            variant = result["variant"]
            throughput = result["throughput"]
            avg_latency = result["latency_stats"]["avg"] * 1000
            p95_latency = result["latency_stats"]["p95"] * 1000
            p99_latency = result["latency_stats"]["p99"] * 1000
            errors = result["errors"]
            
            print(f"{variant['label']:<20} | {throughput:<12.2f} | {avg_latency:<12.2f} | {p95_latency:<12.2f} | {p99_latency:<12.2f} | {errors:<8}")


def run_key_lookup_benchmark(client):
    tester = KeyLookupTester(client)
    return tester.run_all_lookup_tests()
