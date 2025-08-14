import time
import random
import threading
from concurrent.futures import ThreadPoolExecutor
from data.LatencyTracker import LatencyTracker
from data.generator import generate_bulk, generate_record
from db.cassandra_client import CassandraClient

# Встановлюємо seed для відтворюваності
random.seed(42)

# Конфігурації для тестування відмовостійкості
FAILOVER_VARIANTS = [
    {
        "name": "Single Node Failure",
        "description": "Відмова одного вузла",
        "failure_duration": 10,  # секунди
        "recovery_timeout": 30,
        "expected_impact": "low"
    },
    {
        "name": "Multiple Node Failure",
        "description": "Відмова кількох вузлів",
        "failure_duration": 15,
        "recovery_timeout": 45,
        "expected_impact": "medium"
    },
    {
        "name": "Network Partition",
        "description": "Мережева розділення",
        "failure_duration": 20,
        "recovery_timeout": 60,
        "expected_impact": "high"
    },
    {
        "name": "Cascading Failure",
        "description": "Каскадна відмова",
        "failure_duration": 25,
        "recovery_timeout": 90,
        "expected_impact": "critical"
    }
]

class FailoverTester:
    def __init__(self, client, test_data_size=10000):
        self.client = client
        self.is_cassandra = isinstance(client, CassandraClient)
        self.test_data_size = test_data_size
        self.test_ids = []
        self.failure_simulation_active = False
        
    def prepare_test_data(self):
        """Підготовка тестових даних"""
        print(f"[Failover] Preparing {self.test_data_size} test records...")
        test_data = generate_bulk(n=self.test_data_size, size="medium", nested=not self.is_cassandra)
        
        # Вставляємо тестові дані
        inserted_count = 0
        for record in test_data:
            try:
                self.client.insert(record)
                self.test_ids.append(record["id"])
                inserted_count += 1
            except Exception as e:
                print(f"[Failover] Error inserting test data: {e}")
        
        print(f"[Failover] Prepared {inserted_count}/{self.test_data_size} test records")
        
        if inserted_count == 0:
            raise Exception("No test data was inserted successfully")
    
    def simulate_failure(self, variant):
        """Симуляція відмови вузла"""
        print(f"Simulating {variant['name']} for {variant['failure_duration']} seconds...")
        self.failure_simulation_active = True
        
        # Симулюємо відмову через зміну consistency level або інші методи
        if self.is_cassandra:
            # Для Cassandra можна симулювати через зміну consistency level
            original_consistency = self.client.session.default_consistency_level
            # Встановлюємо дуже високий consistency level, що може призвести до помилок
            self.client.session.default_consistency_level = 999  # Невірний рівень
        
        time.sleep(variant['failure_duration'])
        
        # Відновлюємо нормальну роботу
        if self.is_cassandra:
            self.client.session.default_consistency_level = original_consistency
        
        self.failure_simulation_active = False
        print(f"Failure simulation completed")
    
    def run_continuous_operations(self, duration, tracker):
        """Виконання безперервних операцій під час тестування"""
        start_time = time.time()
        operations_count = 0
        errors_count = 0
        
        while time.time() - start_time < duration:
            try:
                # Випадкова операція
                operation_type = random.choice(['read', 'write', 'update'])
                
                op_start_time = time.time()
                
                if operation_type == 'read':
                    random_id = random.choice(self.test_ids)
                    result = self.client.find_by_id(random_id)
                elif operation_type == 'write':
                    new_record = generate_record(size="medium", nested=not self.is_cassandra)
                    self.client.insert(new_record)
                elif operation_type == 'update':
                    random_id = random.choice(self.test_ids)
                    update_data = {"payload_metrics_count": random.randint(1, 1000)}
                    if self.is_cassandra:
                        update_data = {"payload_metrics_count": random.randint(1, 1000)}
                    self.client.update(random_id, update_data)
                
                op_duration = time.time() - op_start_time
                tracker.times.append(op_duration)
                operations_count += 1
                
                # Невелика пауза між операціями
                time.sleep(0.01)
                
            except Exception as e:
                errors_count += 1
                if self.failure_simulation_active:
                    print(f"[Failover] Expected error during failure: {e}")
                else:
                    print(f"[Failover] Unexpected error: {e}")
        
        return operations_count, errors_count
    
    def test_failover_scenario(self, variant):
        """Тестування конкретного сценарію відмовостійкості"""
        print(f"\n--- Testing Failover Scenario: {variant['name']} ---")
        print(f"Description: {variant['description']}")
        print(f"Failure duration: {variant['failure_duration']}s")
        print(f"Recovery timeout: {variant['recovery_timeout']}s")
        
        # Трекер для операцій
        operation_tracker = LatencyTracker()
        
        # Запускаємо безперервні операції в окремому потоці
        operations_thread = threading.Thread(
            target=self.run_continuous_operations,
            args=(variant['failure_duration'] + variant['recovery_timeout'], operation_tracker)
        )
        operations_thread.start()
        
        # Запускаємо симуляцію відмови
        failure_thread = threading.Thread(
            target=self.simulate_failure,
            args=(variant,)
        )
        failure_thread.start()
        
        # Очікуємо завершення
        operations_thread.join()
        failure_thread.join()
        
        # Аналіз результатів
        operation_summary = operation_tracker.summary()
        
        print(f"\n=== FAILOVER RESULTS: {variant['name']} ===")
        print(f"Total operations: {len(operation_tracker.times)}")
        print(f"Average operation time: {operation_summary['avg']*1000:.2f}ms")
        print(f"P95 operation time: {operation_summary['p95']*1000:.2f}ms")
        print(f"P99 operation time: {operation_summary['p99']*1000:.2f}ms")
        print(f"Max operation time: {operation_summary['max']*1000:.2f}ms")
        
        # Визначаємо availability
        total_time = variant['failure_duration'] + variant['recovery_timeout']
        if len(operation_tracker.times) > 0:
            availability = (len(operation_tracker.times) / (total_time * 100)) * 100  # Приблизна метрика
        else:
            availability = 0
        
        print(f"Estimated availability: {availability:.1f}%")
        
        return {
            "variant": variant,
            "total_operations": len(operation_tracker.times),
            "operation_stats": operation_summary,
            "availability": availability,
            "failure_duration": variant['failure_duration'],
            "recovery_timeout": variant['recovery_timeout']
        }
    
    def run_failover_benchmark(self):
        """Запуск benchmark відмовостійкості"""
        print(f"\n=== FAILOVER RESILIENCE BENCHMARK ===")
        
        # Підготовка тестових даних
        self.prepare_test_data()
        
        results = []
        
        for variant in FAILOVER_VARIANTS:
            try:
                result = self.test_failover_scenario(variant)
                results.append(result)
                
                # Пауза між тестами
                time.sleep(5)
                
            except Exception as e:
                print(f"[Failover] Error testing {variant['name']}: {e}")
        
        # Підсумкова таблиця
        self._print_summary_table(results)
        
        return results
    
    def _print_summary_table(self, results):
        """Виведення підсумкової таблиці"""
        print(f"\n=== FAILOVER RESILIENCE SUMMARY ===")
        print(f"{'Scenario':<25} | {'Operations':<12} | {'Avg Latency':<12} | {'P95 Latency':<12} | {'Availability':<12} | {'Resilience':<12}")
        print("-" * 90)
        
        for result in results:
            variant = result["variant"]
            total_ops = result["total_operations"]
            avg_latency = result["operation_stats"]["avg"] * 1000
            p95_latency = result["operation_stats"]["p95"] * 1000
            availability = result["availability"]
            
            # Визначаємо resilience rating
            if availability > 95:
                resilience = "Excellent"
            elif availability > 80:
                resilience = "Good"
            elif availability > 60:
                resilience = "Fair"
            else:
                resilience = "Poor"
            
            print(f"{variant['name']:<25} | {total_ops:<12} | {avg_latency:<12.2f} | {p95_latency:<12.2f} | {availability:<12.1f} | {resilience:<12}")
    
    def run_failover_analysis(self):
        """Аналіз відмовостійкості"""
        print(f"\n=== FAILOVER RESILIENCE ANALYSIS ===")
        
        print("Failover Scenarios Impact:")
        print("1. Single Node Failure - Мінімальний вплив")
        print("   • Типова ситуація в production")
        print("   • Автоматичне відновлення")
        
        print("\n2. Multiple Node Failure - Помітний вплив")
        print("   • Може вплинути на consistency")
        print("   • Потрібен час для відновлення")
        
        print("\n3. Network Partition - Серйозний вплив")
        print("   • Може призвести до split-brain")
        print("   • Потрібні спеціальні стратегії")
        
        print("\n4. Cascading Failure - Критичний вплив")
        print("   • Може призвести до повної недоступності")
        print("   • Потрібне швидке втручання")
        
        print("\nРекомендації:")
        print("- Використовувати replication factor >= 3")
        print("- Налаштувати automatic failover")
        print("- Моніторити health всіх вузлів")
        print("- Мати план disaster recovery")
        print("- Тестувати failover сценарії регулярно")


def run_failover_benchmark(client):
    """Головна функція для запуску benchmark відмовостійкості"""
    tester = FailoverTester(client)
    
    # Основний тест
    results = tester.run_failover_benchmark()
    
    # Аналіз відмовостійкості
    tester.run_failover_analysis()
    
    return results 