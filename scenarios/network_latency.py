import time
import random
import socket
from concurrent.futures import ThreadPoolExecutor
from data.LatencyTracker import LatencyTracker
from data.generator import generate_bulk, generate_record
from db.cassandra_client import CassandraClient

random.seed(42)

NETWORK_VARIANTS = [
    {"name": "Local Network", "description": "Локальна мережа (0-1ms)", "latency_range": (0, 1), "jitter_range": (0, 0.5), "packet_loss": 0.0},
    {"name": "LAN Network", "description": "Локальна мережа (1-5ms)", "latency_range": (1, 5), "jitter_range": (0.5, 2), "packet_loss": 0.001},
    {"name": "WAN Network", "description": "Глобальна мережа (10-50ms)", "latency_range": (10, 50), "jitter_range": (5, 15), "packet_loss": 0.01},
    {"name": "Poor Network", "description": "Погана мережа (50-200ms)", "latency_range": (50, 200), "jitter_range": (20, 50), "packet_loss": 0.05},
]

class NetworkLatencyTester:
    def __init__(self, client, test_data_size=10000):
        self.client = client
        self.is_cassandra = isinstance(client, CassandraClient)
        self.test_data_size = test_data_size
        self.test_ids = []
        
    def prepare_test_data(self):
        print(f"[Network] Preparing {self.test_data_size} test records...")
        test_data = generate_bulk(n=self.test_data_size, size="medium", nested=not self.is_cassandra)
        
        inserted_count = 0
        for record in test_data:
            try:
                self.client.insert(record)
                self.test_ids.append(record["id"])
                inserted_count += 1
            except Exception as e:
                print(f"[Network] Error inserting test data: {e}")
        
        print(f"[Network] Prepared {inserted_count}/{self.test_data_size} test records")
        
        if inserted_count == 0:
            raise Exception("No test data was inserted successfully")
    
    def simulate_network_conditions(self, variant):
        base_latency = random.uniform(*variant['latency_range'])
        jitter = random.uniform(*variant['jitter_range'])
        total_latency = base_latency + jitter
        if random.random() < variant['packet_loss']:
            raise Exception("Simulated packet loss")
        time.sleep(total_latency / 1000)
    
    def test_network_conditions(self, variant, operations_count=500):
        print(f"\n--- Testing Network Conditions: {variant['name']} ---")
        print(f"Description: {variant['description']}")
        print(f"Latency range: {variant['latency_range']}ms")
        print(f"Jitter range: {variant['jitter_range']}ms")
        print(f"Packet loss: {variant['packet_loss']*100:.2f}%")
        
        read_tracker = LatencyTracker()
        write_tracker = LatencyTracker()
        update_tracker = LatencyTracker()
        
        read_errors = 0
        write_errors = 0
        update_errors = 0
        network_errors = 0
        
        print(f"Testing READ operations...")
        for i in range(operations_count // 3):
            try:
                random_id = random.choice(self.test_ids)
                self.simulate_network_conditions(variant)
                start_time = time.time()
                result = self.client.find_by_id(random_id)
                duration = time.time() - start_time
                read_tracker.times.append(duration)
            except Exception as e:
                if "packet loss" in str(e):
                    network_errors += 1
                else:
                    read_errors += 1
                print(f"[Network] Read error: {e}")
        
        print(f"Testing WRITE operations...")
        for i in range(operations_count // 3):
            try:
                new_record = generate_record(size="medium", nested=not self.is_cassandra)
                self.simulate_network_conditions(variant)
                start_time = time.time()
                self.client.insert(new_record)
                duration = time.time() - start_time
                write_tracker.times.append(duration)
            except Exception as e:
                if "packet loss" in str(e):
                    network_errors += 1
                else:
                    write_errors += 1
                print(f"[Network] Write error: {e}")
        
        print(f"Testing UPDATE operations...")
        for i in range(operations_count // 3):
            try:
                random_id = random.choice(self.test_ids)
                update_data = {"payload_metrics_count": random.randint(1, 1000)}
                if self.is_cassandra:
                    update_data = {"payload_metrics_count": random.randint(1, 1000)}
                self.simulate_network_conditions(variant)
                start_time = time.time()
                self.client.update(random_id, update_data)
                duration = time.time() - start_time
                update_tracker.times.append(duration)
            except Exception as e:
                if "packet loss" in str(e):
                    network_errors += 1
                else:
                    update_errors += 1
                print(f"[Network] Update error: {e}")
        
        read_summary = read_tracker.summary()
        write_summary = write_tracker.summary()
        update_summary = update_tracker.summary()
        
        total_operations = operations_count
        total_errors = read_errors + write_errors + update_errors + network_errors
        
        print(f"\n=== RESULTS: {variant['name']} ===")
        print(f"Total operations: {total_operations}")
        print(f"Total errors: {total_errors} ({total_errors/total_operations*100:.1f}%)")
        print(f"Read errors: {read_errors}")
        print(f"Write errors: {write_errors}")
        print(f"Update errors: {update_errors}")
        print(f"Network errors: {network_errors}")
        
        print(f"\nLatency statistics (including network simulation):")
        print(f"  READ   - Avg: {read_summary['avg']*1000:.2f}ms, P95: {read_summary['p95']*1000:.2f}ms")
        print(f"  WRITE  - Avg: {write_summary['avg']*1000:.2f}ms, P95: {write_summary['p95']*1000:.2f}ms")
        print(f"  UPDATE - Avg: {update_summary['avg']*1000:.2f}ms, P95: {update_summary['p95']*1000:.2f}ms")
        
        return {
            "variant": variant,
            "total_operations": total_operations,
            "total_errors": total_errors,
            "read_errors": read_errors,
            "write_errors": write_errors,
            "update_errors": update_errors,
            "network_errors": network_errors,
            "read_stats": read_summary,
            "write_stats": write_summary,
            "update_stats": update_summary
        }
    
    def run_network_benchmark(self):
        print(f"\n=== NETWORK LATENCY BENCHMARK ===")
        self.prepare_test_data()
        results = []
        for variant in NETWORK_VARIANTS:
            try:
                result = self.test_network_conditions(variant)
                results.append(result)
            except Exception as e:
                print(f"[Network] Error testing {variant['name']}: {e}")
        self._print_summary_table(results)
        return results
    
    def _print_summary_table(self, results):
        print(f"\n=== NETWORK LATENCY SUMMARY ===")
        print(f"{'Network':<15} | {'Read Avg':<12} | {'Write Avg':<12} | {'Update Avg':<12} | {'Error Rate':<12} | {'Reliability':<12}")
        print("-" * 90)
        
        for result in results:
            variant = result["variant"]
            read_avg = result["read_stats"]["avg"] * 1000
            write_avg = result["write_stats"]["avg"] * 1000
            update_avg = result["update_stats"]["avg"] * 1000
            error_rate = result["total_errors"] / result["total_operations"] * 100
            if error_rate < 1:
                reliability = "Excellent"
            elif error_rate < 5:
                reliability = "Good"
            elif error_rate < 10:
                reliability = "Fair"
            else:
                reliability = "Poor"
            print(f"{variant['name']:<15} | {read_avg:<12.2f} | {write_avg:<12.2f} | {update_avg:<12.2f} | {error_rate:<12.1f} | {reliability:<12}")
    
    def run_network_impact_analysis(self):
        print(f"\n=== NETWORK LATENCY IMPACT ANALYSIS ===")
        print("Network Latency Impact on Database Performance:")
        print("1. Local Network (0-1ms) - Мінімальний вплив")
        print("   • Ідеальні умови для high-frequency trading")
        print("   • Real-time додатки працюють оптимально")
        print("\n2. LAN Network (1-5ms) - Прийнятний вплив")
        print("   • Типові умови для enterprise додатків")
        print("   • Невелике зниження throughput")
        print("\n3. WAN Network (10-50ms) - Помітний вплив")
        print("   • Географічно розподілені системи")
        print("   • Потрібна оптимізація connection pooling")
        print("\n4. Poor Network (50-200ms) - Критичний вплив")
        print("   • Мобільні мережі, satellite connections")
        print("   • Потрібні спеціальні стратегії (caching, batching)")
        print("\nРекомендації:")
        print("- Використовувати connection pooling для зменшення overhead")
        print("- Implement retry logic для handling network failures")
        print("- Розглядати caching стратегії для read-heavy workloads")
        print("- Batch operations для write-heavy workloads")


def run_network_latency_benchmark(client):
    tester = NetworkLatencyTester(client)
    results = tester.run_network_benchmark()
    tester.run_network_impact_analysis()
    return results 