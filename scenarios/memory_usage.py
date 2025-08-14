import time
import random
import psutil
import gc
from concurrent.futures import ThreadPoolExecutor
from data.LatencyTracker import LatencyTracker
from data.generator import generate_bulk, generate_record
from db.cassandra_client import CassandraClient

# Встановлюємо seed для відтворюваності
random.seed(42)

# Конфігурації для тестування використання пам'яті
MEMORY_VARIANTS = [
    {
        "name": "Small Dataset",
        "description": "Малий набір даних (1K записів)",
        "data_size": 1000,
        "operations": 100
    },
    {
        "name": "Medium Dataset",
        "description": "Середній набір даних (10K записів)",
        "data_size": 10000,
        "operations": 500
    },
    {
        "name": "Large Dataset",
        "description": "Великий набір даних (100K записів)",
        "data_size": 100000,
        "operations": 1000
    },
    {
        "name": "Very Large Dataset",
        "description": "Дуже великий набір даних (500K записів)",
        "data_size": 500000,
        "operations": 2000
    }
]

class MemoryUsageTester:
    def __init__(self, client):
        self.client = client
        self.is_cassandra = isinstance(client, CassandraClient)
        self.process = psutil.Process()
        
    def get_memory_usage(self):
        """Отримання поточної використання пам'яті"""
        memory_info = self.process.memory_info()
        return {
            "rss": memory_info.rss,  # Resident Set Size (фізична пам'ять)
            "vms": memory_info.vms,  # Virtual Memory Size
            "percent": self.process.memory_percent(),
            "available": psutil.virtual_memory().available
        }
    
    def format_bytes(self, bytes_value):
        """Форматування байтів в читабельний вигляд"""
        for unit in ['B', 'KB', 'MB', 'GB']:
            if bytes_value < 1024.0:
                return f"{bytes_value:.2f} {unit}"
            bytes_value /= 1024.0
        return f"{bytes_value:.2f} TB"
    
    def prepare_test_data(self, data_size):
        """Підготовка тестових даних з моніторингом пам'яті"""
        print(f"[Memory] Preparing {data_size} test records...")
        
        # Базова використання пам'яті
        initial_memory = self.get_memory_usage()
        print(f"Initial memory usage: {self.format_bytes(initial_memory['rss'])}")
        
        test_data = generate_bulk(n=data_size, size="large", nested=not self.is_cassandra)
        
        # Після генерації даних
        after_generation = self.get_memory_usage()
        generation_overhead = after_generation['rss'] - initial_memory['rss']
        print(f"After data generation: {self.format_bytes(after_generation['rss'])} (+{self.format_bytes(generation_overhead)})")
        
        # Вставляємо дані
        inserted_count = 0
        for i, record in enumerate(test_data):
            try:
                self.client.insert(record)
                inserted_count += 1
                
                # Моніторинг кожні 10% прогресу
                if (i + 1) % (data_size // 10) == 0:
                    current_memory = self.get_memory_usage()
                    print(f"Progress: {(i+1)/data_size*100:.0f}% - Memory: {self.format_bytes(current_memory['rss'])}")
                    
            except Exception as e:
                print(f"[Memory] Error inserting record {i}: {e}")
        
        # Фінальна використання пам'яті
        final_memory = self.get_memory_usage()
        total_overhead = final_memory['rss'] - initial_memory['rss']
        
        print(f"Final memory usage: {self.format_bytes(final_memory['rss'])}")
        print(f"Total memory overhead: {self.format_bytes(total_overhead)}")
        print(f"Memory per record: {self.format_bytes(total_overhead / inserted_count) if inserted_count > 0 else 'N/A'}")
        
        return {
            "initial_memory": initial_memory,
            "final_memory": final_memory,
            "total_overhead": total_overhead,
            "inserted_count": inserted_count,
            "memory_per_record": total_overhead / inserted_count if inserted_count > 0 else 0
        }
    
    def test_memory_usage(self, variant):
        """Тестування використання пам'яті для конкретного варіанту"""
        print(f"\n--- Testing Memory Usage: {variant['name']} ---")
        print(f"Description: {variant['description']}")
        print(f"Data size: {variant['data_size']:,} records")
        print(f"Operations: {variant['operations']}")
        
        # Підготовка даних
        data_info = self.prepare_test_data(variant['data_size'])
        
        # Примусове очищення пам'яті
        gc.collect()
        time.sleep(1)
        
        # Базова використання після очищення
        baseline_memory = self.get_memory_usage()
        print(f"Baseline memory after GC: {self.format_bytes(baseline_memory['rss'])}")
        
        # Трекер для операцій
        operation_tracker = LatencyTracker()
        memory_samples = []
        
        # Виконуємо операції з моніторингом пам'яті
        print(f"Executing {variant['operations']} operations...")
        
        for i in range(variant['operations']):
            try:
                # Випадкова операція
                operation_type = random.choice(['read', 'write', 'update'])
                
                start_time = time.time()
                
                if operation_type == 'read':
                    # Симулюємо read операцію
                    pass
                elif operation_type == 'write':
                    # Симулюємо write операцію
                    new_record = generate_record(size="medium", nested=not self.is_cassandra)
                elif operation_type == 'update':
                    # Симулюємо update операцію
                    pass
                
                duration = time.time() - start_time
                operation_tracker.times.append(duration)
                
                # Збираємо зразки пам'яті кожні 10% операцій
                if (i + 1) % (variant['operations'] // 10) == 0:
                    current_memory = self.get_memory_usage()
                    memory_samples.append({
                        "operation": i + 1,
                        "memory": current_memory,
                        "timestamp": time.time()
                    })
                    print(f"Operation {i+1}: Memory {self.format_bytes(current_memory['rss'])}")
                
            except Exception as e:
                print(f"[Memory] Operation error: {e}")
        
        # Фінальна використання пам'яті
        final_memory = self.get_memory_usage()
        
        # Примусове очищення пам'яті
        gc.collect()
        time.sleep(1)
        after_gc_memory = self.get_memory_usage()
        
        # Аналіз результатів
        operation_summary = operation_tracker.summary()
        memory_growth = final_memory['rss'] - baseline_memory['rss']
        memory_after_gc = after_gc_memory['rss'] - baseline_memory['rss']
        
        print(f"\n=== MEMORY USAGE RESULTS: {variant['name']} ===")
        print(f"Baseline memory: {self.format_bytes(baseline_memory['rss'])}")
        print(f"Peak memory: {self.format_bytes(final_memory['rss'])}")
        print(f"Memory after GC: {self.format_bytes(after_gc_memory['rss'])}")
        print(f"Memory growth: {self.format_bytes(memory_growth)}")
        print(f"Memory after GC: {self.format_bytes(memory_after_gc)}")
        print(f"Memory leak (if any): {self.format_bytes(memory_after_gc)}")
        print(f"Average operation time: {operation_summary['avg']*1000:.2f}ms")
        
        return {
            "variant": variant,
            "baseline_memory": baseline_memory,
            "peak_memory": final_memory,
            "after_gc_memory": after_gc_memory,
            "memory_growth": memory_growth,
            "memory_after_gc": memory_after_gc,
            "operation_stats": operation_summary,
            "memory_samples": memory_samples,
            "data_info": data_info
        }
    
    def run_memory_benchmark(self):
        """Запуск benchmark використання пам'яті"""
        print(f"\n=== MEMORY USAGE BENCHMARK ===")
        
        results = []
        
        for variant in MEMORY_VARIANTS:
            try:
                result = self.test_memory_usage(variant)
                results.append(result)
                
                # Очищення між тестами
                self.client.clear()
                gc.collect()
                time.sleep(2)
                
            except Exception as e:
                print(f"[Memory] Error testing {variant['name']}: {e}")
        
        # Підсумкова таблиця
        self._print_summary_table(results)
        
        return results
    
    def _print_summary_table(self, results):
        """Виведення підсумкової таблиці"""
        print(f"\n=== MEMORY USAGE SUMMARY ===")
        print(f"{'Dataset':<20} | {'Peak Memory':<15} | {'Memory Growth':<15} | {'After GC':<15} | {'Memory/Record':<15} | {'Efficiency':<12}")
        print("-" * 100)
        
        for result in results:
            variant = result["variant"]
            peak_memory = result["peak_memory"]["rss"]
            memory_growth = result["memory_growth"]
            after_gc = result["after_gc_memory"]
            memory_per_record = result["data_info"]["memory_per_record"]
            
            # Визначаємо efficiency rating
            if after_gc < 1024 * 1024:  # < 1MB
                efficiency = "Excellent"
            elif after_gc < 10 * 1024 * 1024:  # < 10MB
                efficiency = "Good"
            elif after_gc < 100 * 1024 * 1024:  # < 100MB
                efficiency = "Fair"
            else:
                efficiency = "Poor"
            
            print(f"{variant['name']:<20} | {self.format_bytes(peak_memory):<15} | {self.format_bytes(memory_growth):<15} | {self.format_bytes(after_gc):<15} | {self.format_bytes(memory_per_record):<15} | {efficiency:<12}")
    
    def run_memory_analysis(self):
        """Аналіз використання пам'яті"""
        print(f"\n=== MEMORY USAGE ANALYSIS ===")
        
        print("Memory Usage Patterns:")
        print("1. Small Dataset - Мінімальне використання пам'яті")
        print("   • Ідеально для embedded систем")
        print("   • Швидке очищення пам'яті")
        
        print("\n2. Medium Dataset - Збалансоване використання")
        print("   • Типове для середніх додатків")
        print("   • Прийнятне очищення пам'яті")
        
        print("\n3. Large Dataset - Помітне використання пам'яті")
        print("   • Потрібна увага до memory management")
        print("   • Можливі memory leaks")
        
        print("\n4. Very Large Dataset - Критичне використання пам'яті")
        print("   • Потрібна оптимізація")
        print("   • Ризик OOM (Out of Memory)")
        
        print("\nРекомендації:")
        print("- Регулярно викликати garbage collection")
        print("- Використовувати streaming для великих даних")
        print("- Моніторити memory usage в production")
        print("- Розглядати connection pooling для зменшення overhead")


def run_memory_usage_benchmark(client):
    """Головна функція для запуску benchmark використання пам'яті"""
    tester = MemoryUsageTester(client)
    
    # Основний тест
    results = tester.run_memory_benchmark()
    
    # Аналіз використання пам'яті
    tester.run_memory_analysis()
    
    return results 