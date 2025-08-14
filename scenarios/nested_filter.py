import time
import random
from concurrent.futures import ThreadPoolExecutor
from data.LatencyTracker import LatencyTracker
from data.generator import generate_bulk
from db.cassandra_client import CassandraClient

random.seed(42)

FILTER_VARIANTS = [
    {"name": "Device OS Filter", "description": "Фільтрація по операційній системі пристрою", "mongodb_path": "payload.device.os", "cassandra_field": "payload_device_os", "test_values": ["iOS", "Android"], "expected_distribution": 0.5},
    {"name": "Metrics Count Filter", "description": "Фільтрація по кількості метрик", "mongodb_path": "payload.metrics.count", "cassandra_field": "payload_metrics_count", "test_values": [25, 50, 75], "expected_distribution": 0.3},
    {"name": "Event Type Filter", "description": "Фільтрація по типу події", "mongodb_path": "eventType", "cassandra_field": "event_type", "test_values": ["click", "view", "purchase"], "expected_distribution": 0.33},
]

class NestedFilterTester:
    def __init__(self, client, test_data_size=100000):
        self.client = client
        self.is_cassandra = isinstance(client, CassandraClient)
        self.test_data_size = test_data_size
        self.test_data = []
        
    def prepare_test_data(self):
        print(f"[Nested Filter] Preparing {self.test_data_size} test records...")
        self.test_data = generate_bulk(n=self.test_data_size, size="large", nested=not self.is_cassandra)
        inserted_count = 0
        for record in self.test_data:
            try:
                self.client.insert(record)
                inserted_count += 1
            except Exception as e:
                print(f"[Nested Filter] Error inserting test data: {e}")
        print(f"[Nested Filter] Prepared {inserted_count}/{self.test_data_size} test records")
        if inserted_count == 0:
            raise Exception("No test data was inserted successfully")
        if inserted_count < self.test_data_size * 0.9:
            print(f"[Nested Filter] Warning: Only {inserted_count}/{self.test_data_size} records inserted")
    
    def run_filter_test(self, variant, test_value, use_index=False, iterations=1000):
        print(f"\n--- Testing: {variant['name']} = '{test_value}' (Index: {use_index}) ---")
        if use_index:
            try:
                if self.is_cassandra:
                    self.client.create_index([variant['cassandra_field']])
                else:
                    self.client.create_index([variant['mongodb_path']])
                print(f"[Nested Filter] Index created for {variant['cassandra_field' if self.is_cassandra else 'mongodb_path']}")
            except Exception as e:
                print(f"[Nested Filter] Error creating index: {e}")
        tracker = LatencyTracker()
        total_results = 0
        for i in range(iterations):
            try:
                start_time = time.time()
                if self.is_cassandra:
                    results = self.client.filter_by_nested_field(variant['cassandra_field'], test_value)
                else:
                    results = self.client.filter_by_nested_field(variant['mongodb_path'], test_value)
                duration = time.time() - start_time
                tracker.times.append(duration)
                total_results += len(results) if results else 0
            except Exception as e:
                print(f"[Nested Filter] Query error: {e}")
        summary = tracker.summary()
        avg_results = total_results / iterations if iterations > 0 else 0
        print(f"Results:")
        print(f"  • Total queries: {iterations}")
        print(f"  • Average results per query: {avg_results:.2f}")
        print(f"  • Total results: {total_results}")
        print(f"  • Average latency: {summary['avg']*1000:.2f}ms")
        print(f"  • P95 latency: {summary['p95']*1000:.2f}ms")
        print(f"  • P99 latency: {summary['p99']*1000:.2f}ms")
        print(f"  • Throughput: {iterations/summary['avg']:.2f} queries/sec")
        return {
            "variant": variant,
            "test_value": test_value,
            "use_index": use_index,
            "iterations": iterations,
            "total_results": total_results,
            "avg_results_per_query": avg_results,
            "latency_stats": summary,
            "throughput": iterations/summary['avg'] if summary['avg'] > 0 else 0
        }
    
    def run_comprehensive_filter_test(self):
        print(f"\n=== NESTED FIELD FILTER BENCHMARK ===")
        self.prepare_test_data()
        all_results = []
        for variant in FILTER_VARIANTS:
            print(f"\n{'='*60}")
            print(f"Testing: {variant['name']}")
            print(f"Description: {variant['description']}")
            print(f"{'='*60}")
            for test_value in variant['test_values']:
                result_no_index = self.run_filter_test(variant, test_value, use_index=False)
                all_results.append(result_no_index)
                result_with_index = self.run_filter_test(variant, test_value, use_index=True)
                all_results.append(result_with_index)
                if result_no_index['latency_stats']['avg'] > 0:
                    improvement = (result_no_index['latency_stats']['avg'] - result_with_index['latency_stats']['avg']) / result_no_index['latency_stats']['avg'] * 100
                    print(f"\n📊 Index Performance Impact for '{test_value}':")
                    print(f"  • Without index: {result_no_index['latency_stats']['avg']*1000:.2f}ms")
                    print(f"  • With index: {result_with_index['latency_stats']['avg']*1000:.2f}ms")
                    print(f"  • Improvement: {improvement:.1f}%")
        self._print_summary_table(all_results)
        return all_results
    
    def _print_summary_table(self, results):
        print(f"\n=== NESTED FILTER SUMMARY ===")
        print(f"{'Filter':<20} | {'Value':<10} | {'Index':<6} | {'Avg Latency':<12} | {'P95 Latency':<12} | {'Throughput':<12} | {'Avg Results':<12}")
        print("-" * 100)
        for result in results:
            variant = result["variant"]
            test_value = result["test_value"]
            use_index = "Yes" if result["use_index"] else "No"
            avg_latency = result["latency_stats"]["avg"] * 1000
            p95_latency = result["latency_stats"]["p95"] * 1000
            throughput = result["throughput"]
            avg_results = result["avg_results_per_query"]
            print(f"{variant['name']:<20} | {str(test_value):<10} | {use_index:<6} | {avg_latency:<12.2f} | {p95_latency:<12.2f} | {throughput:<12.2f} | {avg_results:<12.2f}")
    
    def run_cassandra_complexity_analysis(self):
        if not self.is_cassandra:
            return
        print(f"\n=== CASSANDRA NESTED QUERY COMPLEXITY ANALYSIS ===")
        print("Cassandra має обмежену підтримку nested запитів:")
        print("1. Немає нативної підтримки JSON nested полів")
        print("2. Потрібна денормалізація або Materialized Views")
        print("3. Обмежена гнучкість порівняно з MongoDB")
        print("4. Потрібне планування схеми на основі запитів")
        print(f"\nРекомендації для Cassandra:")
        print("- Використовувати flattened поля (payload_device_os)")
        print("- Створювати Materialized Views для складних запитів")
        print("- Планувати схему на основі access patterns")
        print("- Розглядати денормалізацію для часто використовуваних запитів")


def run_nested_filter_benchmark(client):
    tester = NestedFilterTester(client)
    results = tester.run_comprehensive_filter_test()
    if isinstance(client, CassandraClient):
        tester.run_cassandra_complexity_analysis()
    return results
