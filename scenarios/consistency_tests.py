import time
import random
from concurrent.futures import ThreadPoolExecutor
from data.LatencyTracker import LatencyTracker
from data.generator import generate_bulk, generate_record
from db.cassandra_client import CassandraClient
from cassandra import ConsistencyLevel
from pymongo import WriteConcern, ReadPreference

# Встановлюємо seed для відтворюваності
random.seed(42)

# Конфігурації для тестування consistency levels
CASSANDRA_CONSISTENCY_VARIANTS = [
    {
        "name": "ONE",
        "description": "Найшвидший, найменша гарантія",
        "write_level": ConsistencyLevel.ONE,
        "read_level": ConsistencyLevel.ONE,
        "expected_performance": "high",
        "expected_consistency": "low"
    },
    {
        "name": "QUORUM",
        "description": "Баланс між швидкістю та консистентністю",
        "write_level": ConsistencyLevel.QUORUM,
        "read_level": ConsistencyLevel.QUORUM,
        "expected_performance": "medium",
        "expected_consistency": "medium"
    },
    {
        "name": "ALL",
        "description": "Найповільніший, найвища гарантія",
        "write_level": ConsistencyLevel.ALL,
        "read_level": ConsistencyLevel.ALL,
        "expected_performance": "low",
        "expected_consistency": "high"
    }
]

MONGODB_CONSISTENCY_VARIANTS = [
    {
        "name": "Unacknowledged",
        "description": "Найшвидший, без підтвердження",
        "write_concern": WriteConcern(w=0),
        "read_preference": ReadPreference.NEAREST,
        "expected_performance": "high",
        "expected_consistency": "low"
    },
    {
        "name": "Acknowledged",
        "description": "Базове підтвердження",
        "write_concern": WriteConcern(w=1),
        "read_preference": ReadPreference.PRIMARY,
        "expected_performance": "medium",
        "expected_consistency": "medium"
    },
    {
        "name": "Majority",
        "description": "Підтвердження від більшості",
        "write_concern": WriteConcern(w="majority"),
        "read_preference": ReadPreference.PRIMARY,
        "expected_performance": "low",
        "expected_consistency": "high"
    }
]

class ConsistencyTester:
    def __init__(self, client, test_data_size=10000):
        self.client = client
        self.is_cassandra = isinstance(client, CassandraClient)
        self.test_data_size = test_data_size
        self.test_ids = []
        
    def prepare_test_data(self):
        """Підготовка тестових даних"""
        print(f"[Consistency] Preparing {self.test_data_size} test records...")
        test_data = generate_bulk(n=self.test_data_size, size="medium", nested=not self.is_cassandra)
        
        # Вставляємо тестові дані
        inserted_count = 0
        for record in test_data:
            try:
                self.client.insert(record)
                self.test_ids.append(record["id"])
                inserted_count += 1
            except Exception as e:
                print(f"[Consistency] Error inserting test data: {e}")
        
        print(f"[Consistency] Prepared {inserted_count}/{self.test_data_size} test records")
        
        if inserted_count == 0:
            raise Exception("No test data was inserted successfully")
    
    def test_cassandra_consistency_level(self, variant, operations_count=1000):
        """Тестування конкретного рівня консистентності для Cassandra"""
        print(f"\n--- Testing Cassandra Consistency Level: {variant['name']} ---")
        print(f"Description: {variant['description']}")
        
        # Встановлюємо consistency levels
        original_write_level = self.client.session.default_consistency_level
        self.client.session.default_consistency_level = variant['write_level']
        
        # Трекери для різних операцій
        write_tracker = LatencyTracker()
        read_tracker = LatencyTracker()
        update_tracker = LatencyTracker()
        
        # Статистика
        write_errors = 0
        read_errors = 0
        update_errors = 0
        
        # Тестуємо write операції
        print(f"Testing WRITE operations with {variant['name']}...")
        for i in range(operations_count // 3):
            try:
                new_record = generate_record(size="medium", nested=False)
                start_time = time.time()
                self.client.insert(new_record)
                duration = time.time() - start_time
                write_tracker.times.append(duration)
            except Exception as e:
                write_errors += 1
                print(f"[Consistency] Write error: {e}")
        
        # Тестуємо read операції
        print(f"Testing READ operations with {variant['name']}...")
        for i in range(operations_count // 3):
            try:
                random_id = random.choice(self.test_ids)
                start_time = time.time()
                result = self.client.find_by_id(random_id)
                duration = time.time() - start_time
                read_tracker.times.append(duration)
            except Exception as e:
                read_errors += 1
                print(f"[Consistency] Read error: {e}")
        
        # Тестуємо update операції
        print(f"Testing UPDATE operations with {variant['name']}...")
        for i in range(operations_count // 3):
            try:
                random_id = random.choice(self.test_ids)
                update_data = {"payload_metrics_count": random.randint(1, 1000)}
                start_time = time.time()
                self.client.update(random_id, update_data)
                duration = time.time() - start_time
                update_tracker.times.append(duration)
            except Exception as e:
                update_errors += 1
                print(f"[Consistency] Update error: {e}")
        
        # Відновлюємо оригінальний consistency level
        self.client.session.default_consistency_level = original_write_level
        
        # Результати
        write_summary = write_tracker.summary()
        read_summary = read_tracker.summary()
        update_summary = update_tracker.summary()
        
        total_operations = operations_count
        total_errors = write_errors + read_errors + update_errors
        
        print(f"\n=== RESULTS: {variant['name']} ===")
        print(f"Total operations: {total_operations}")
        print(f"Total errors: {total_errors} ({total_errors/total_operations*100:.1f}%)")
        print(f"Write errors: {write_errors}")
        print(f"Read errors: {read_errors}")
        print(f"Update errors: {update_errors}")
        
        print(f"\nLatency statistics:")
        print(f"  WRITE  - Avg: {write_summary['avg']*1000:.2f}ms, P95: {write_summary['p95']*1000:.2f}ms")
        print(f"  READ   - Avg: {read_summary['avg']*1000:.2f}ms, P95: {read_summary['p95']*1000:.2f}ms")
        print(f"  UPDATE - Avg: {update_summary['avg']*1000:.2f}ms, P95: {update_summary['p95']*1000:.2f}ms")
        
        return {
            "variant": variant,
            "total_operations": total_operations,
            "total_errors": total_errors,
            "write_errors": write_errors,
            "read_errors": read_errors,
            "update_errors": update_errors,
            "write_stats": write_summary,
            "read_stats": read_summary,
            "update_stats": update_summary
        }
    
    def test_mongodb_consistency_level(self, variant, operations_count=1000):
        """Тестування конкретного рівня консистентності для MongoDB"""
        print(f"\n--- Testing MongoDB Consistency Level: {variant['name']} ---")
        print(f"Description: {variant['description']}")
        
        # Зберігаємо оригінальні налаштування
        original_write_concern = self.client.col.write_concern
        original_read_preference = self.client.col.read_preference
        
        # Встановлюємо нові налаштування
        self.client.col = self.client.col.with_options(
            write_concern=variant['write_concern'],
            read_preference=variant['read_preference']
        )
        
        # Трекери для різних операцій
        write_tracker = LatencyTracker()
        read_tracker = LatencyTracker()
        update_tracker = LatencyTracker()
        
        # Статистика
        write_errors = 0
        read_errors = 0
        update_errors = 0
        
        # Тестуємо write операції
        print(f"Testing WRITE operations with {variant['name']}...")
        for i in range(operations_count // 3):
            try:
                new_record = generate_record(size="medium", nested=True)
                start_time = time.time()
                self.client.insert(new_record)
                duration = time.time() - start_time
                write_tracker.times.append(duration)
            except Exception as e:
                write_errors += 1
                print(f"[Consistency] Write error: {e}")
        
        # Тестуємо read операції
        print(f"Testing READ operations with {variant['name']}...")
        for i in range(operations_count // 3):
            try:
                random_id = random.choice(self.test_ids)
                start_time = time.time()
                result = self.client.find_by_id(random_id)
                duration = time.time() - start_time
                read_tracker.times.append(duration)
            except Exception as e:
                read_errors += 1
                print(f"[Consistency] Read error: {e}")
        
        # Тестуємо update операції
        print(f"Testing UPDATE operations with {variant['name']}...")
        for i in range(operations_count // 3):
            try:
                random_id = random.choice(self.test_ids)
                update_data = {"payload.metrics.count": random.randint(1, 1000)}
                start_time = time.time()
                self.client.update(random_id, update_data)
                duration = time.time() - start_time
                update_tracker.times.append(duration)
            except Exception as e:
                update_errors += 1
                print(f"[Consistency] Update error: {e}")
        
        # Відновлюємо оригінальні налаштування
        self.client.col = self.client.col.with_options(
            write_concern=original_write_concern,
            read_preference=original_read_preference
        )
        
        # Результати
        write_summary = write_tracker.summary()
        read_summary = read_tracker.summary()
        update_summary = update_tracker.summary()
        
        total_operations = operations_count
        total_errors = write_errors + read_errors + update_errors
        
        print(f"\n=== RESULTS: {variant['name']} ===")
        print(f"Total operations: {total_operations}")
        print(f"Total errors: {total_errors} ({total_errors/total_operations*100:.1f}%)")
        print(f"Write errors: {write_errors}")
        print(f"Read errors: {read_errors}")
        print(f"Update errors: {update_errors}")
        
        print(f"\nLatency statistics:")
        print(f"  WRITE  - Avg: {write_summary['avg']*1000:.2f}ms, P95: {write_summary['p95']*1000:.2f}ms")
        print(f"  READ   - Avg: {read_summary['avg']*1000:.2f}ms, P95: {read_summary['p95']*1000:.2f}ms")
        print(f"  UPDATE - Avg: {update_summary['avg']*1000:.2f}ms, P95: {update_summary['p95']*1000:.2f}ms")
        
        return {
            "variant": variant,
            "total_operations": total_operations,
            "total_errors": total_errors,
            "write_errors": write_errors,
            "read_errors": read_errors,
            "update_errors": update_errors,
            "write_stats": write_summary,
            "read_stats": read_summary,
            "update_stats": update_summary
        }
    
    def run_consistency_benchmark(self):
        """Запуск benchmark consistency levels"""
        print(f"\n=== CONSISTENCY LEVEL BENCHMARK ===")
        
        # Підготовка тестових даних
        self.prepare_test_data()
        
        results = []
        
        if self.is_cassandra:
            print("Testing Cassandra Consistency Levels...")
            for variant in CASSANDRA_CONSISTENCY_VARIANTS:
                try:
                    result = self.test_cassandra_consistency_level(variant)
                    if result:
                        results.append(result)
                except Exception as e:
                    print(f"[Consistency] Error testing {variant['name']}: {e}")
        else:
            print("Testing MongoDB Write Concern & Read Preference...")
            for variant in MONGODB_CONSISTENCY_VARIANTS:
                try:
                    result = self.test_mongodb_consistency_level(variant)
                    if result:
                        results.append(result)
                except Exception as e:
                    print(f"[Consistency] Error testing {variant['name']}: {e}")
        
        # Підсумкова таблиця
        self._print_summary_table(results)
        
        return results
    
    def _print_summary_table(self, results):
        """Виведення підсумкової таблиці"""
        print(f"\n=== CONSISTENCY LEVEL SUMMARY ===")
        print(f"{'Level':<15} | {'Write Avg':<12} | {'Read Avg':<12} | {'Update Avg':<12} | {'Error Rate':<12} | {'Performance':<12}")
        print("-" * 80)
        
        for result in results:
            variant = result["variant"]
            write_avg = result["write_stats"]["avg"] * 1000
            read_avg = result["read_stats"]["avg"] * 1000
            update_avg = result["update_stats"]["avg"] * 1000
            error_rate = result["total_errors"] / result["total_operations"] * 100
            
            # Визначаємо performance rating
            avg_latency = (write_avg + read_avg + update_avg) / 3
            if avg_latency < 5:
                performance = "Excellent"
            elif avg_latency < 10:
                performance = "Good"
            elif avg_latency < 20:
                performance = "Fair"
            else:
                performance = "Poor"
            
            print(f"{variant['name']:<15} | {write_avg:<12.2f} | {read_avg:<12.2f} | {update_avg:<12.2f} | {error_rate:<12.1f} | {performance:<12}")
    
    def run_consistency_tradeoff_analysis(self):
        """Аналіз trade-offs між consistency та performance"""
        print(f"\n=== CONSISTENCY vs PERFORMANCE TRADEOFF ANALYSIS ===")
        
        if self.is_cassandra:
            print("Cassandra Consistency Levels Trade-offs:")
            print("1. ONE - Найшвидший, але найменша гарантія консистентності")
            print("   • Використовується для: Analytics, logging, non-critical data")
            print("   • Ризики: Можливість втрати даних при node failures")
            
            print("\n2. QUORUM - Баланс між швидкістю та консистентністю")
            print("   • Використовується для: Більшість production додатків")
            print("   • Гарантії: Strong consistency при нормальній роботі")
            
            print("\n3. ALL - Найповільніший, але найвища гарантія")
            print("   • Використовується для: Critical financial data, user accounts")
            print("   • Гарантії: Maximum consistency, але висока латентність")
        else:
            print("MongoDB Write Concern & Read Preference Trade-offs:")
            print("1. Unacknowledged - Найшвидший, без підтвердження")
            print("   • Використовується для: High-throughput logging, analytics")
            print("   • Ризики: Можливість втрати даних")
            
            print("\n2. Acknowledged - Базове підтвердження")
            print("   • Використовується для: Більшість додатків")
            print("   • Гарантії: Підтвердження запису")
            
            print("\n3. Majority - Підтвердження від більшості")
            print("   • Використовується для: Critical data, financial transactions")
            print("   • Гарантії: Durability, але висока латентність")
        
        print("\nРекомендації:")
        print("- Для read-heavy додатків: Lower consistency для writes, higher для reads")
        print("- Для write-heavy додатків: Higher consistency для writes, lower для reads")
        print("- Для critical data: Maximum consistency для writes, balanced для reads")


def run_consistency_benchmark(client):
    """Головна функція для запуску benchmark consistency levels"""
    tester = ConsistencyTester(client)
    
    # Основний тест
    results = tester.run_consistency_benchmark()
    
    # Аналіз trade-offs
    tester.run_consistency_tradeoff_analysis()
    
    return results 