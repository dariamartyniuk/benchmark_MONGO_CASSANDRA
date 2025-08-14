import time
import random
from concurrent.futures import ThreadPoolExecutor
from data.generator import generate_bulk
from db.cassandra_client import CassandraClient

# Встановлюємо seed для відтворюваності
random.seed(42)

# Конфігурації для тестування
TEST_VARIANTS = [
    {"label": "Small / Flat", "size": "small", "nested": False},
    {"label": "Medium / Flat", "size": "medium", "nested": False},
    {"label": "Large / Flat", "size": "large", "nested": False},
    {"label": "Small / Nested", "size": "small", "nested": True},
    {"label": "Medium / Nested", "size": "medium", "nested": True},
    {"label": "Large / Nested", "size": "large", "nested": True},
]


def run_insert_throughput(client, records, threads=8):
    """Покращена функція для тестування throughput вставки"""
    
    # Основні тести
    total_records = len(records)
    
    # Краще розбиття на батчі
    batch_size = total_records // threads
    remainder = total_records % threads
    
    start = time.time()
    errors = 0
    
    def insert_batch(batch):
        nonlocal errors
        batch_errors = 0
        for r in batch:
            try:
                client.insert(r)
            except Exception as e:
                batch_errors += 1
                print(f"[Insert Error] {e}")
        return batch_errors

    futures = []
    with ThreadPoolExecutor(max_workers=threads) as executor:
        start_idx = 0
        for i in range(threads):
            # Розподіляємо залишок між першими потоками
            current_batch_size = batch_size + (1 if i < remainder else 0)
            end_idx = start_idx + current_batch_size
            batch = records[start_idx:end_idx]
            futures.append(executor.submit(insert_batch, batch))
            start_idx = end_idx
        
        # Збираємо результати
        for f in futures:
            errors += f.result()

    duration = time.time() - start
    successful_inserts = total_records - errors
    
    print(f"[Insert Throughput] {successful_inserts}/{total_records} records inserted in {duration:.2f}s")
    print(f"  • Throughput: {successful_inserts / duration:.2f} ops/sec")
    print(f"  • Errors: {errors} ({errors/total_records*100:.1f}%)")
    print(f"  • Threads: {threads}")
    
    return {
        "total_records": total_records,
        "successful_inserts": successful_inserts,
        "errors": errors,
        "duration": duration,
        "throughput": successful_inserts / duration if duration > 0 else 0
    }


def run_insert_profiles(client):
    is_cassandra = isinstance(client, CassandraClient)
    results = []

    for variant in TEST_VARIANTS:
        if is_cassandra and variant["nested"] is True:
            print(f"\n--- Skipping {variant['label']} for Cassandra (nested not supported) ---")
            continue
            
        print(f"\n--- Insert test: {variant['label']} ---")
        
        # Очищаємо БД перед кожним тестом
        client.clear()
        
        # Генеруємо дані
        data = generate_bulk(n=1000000, size=variant["size"], nested=variant["nested"])
        
        # Запускаємо тест
        result = run_insert_throughput(client, data)
        result["variant"] = variant["label"]
        results.append(result)
    
    # Виводимо підсумок
    print(f"\n=== INSERT THROUGHPUT SUMMARY ===")
    for result in results:
        print(f"{result['variant']:20} | {result['throughput']:8.1f} ops/sec | {result['errors']:3d} errors")
    
    return results
