# Database Benchmark Suite

Комплексний benchmark для порівняння продуктивності MongoDB та Cassandra в різних сценаріях навантаження.

## 🎯 Особливості

### 1. Тести Insert Throughput
- **Різні розміри даних**: Small, Medium, Large
- **Структури**: Flat та Nested
- **Паралельна вставка**: 8 потоків
- **Warmup фаза**: Прогрів БД перед тестами
- **Обробка помилок**: Детальна статистика успішних/невдалих операцій

### 2. Профілі навантаження (Workload Profiles)
Реалістичні сценарії для різних типів додатків:

| Профіль | Read | Write | Update | Concurrent Users | Опис |
|---------|------|-------|--------|------------------|------|
| **Analytics (Read-heavy)** | 85% | 10% | 5% | 4 | Аналітичні додатки, лог-аналіз |
| **E-commerce (Balanced)** | 60% | 25% | 15% | 8 | Інтернет-магазини |
| **IoT/Logging (Write-heavy)** | 5% | 90% | 5% | 12 | Системи збору даних |
| **Social Media (Update-heavy)** | 40% | 20% | 40% | 6 | Соціальні мережі |
| **Real-time Gaming** | 30% | 30% | 40% | 16 | Ігри з високою частотою оновлень |

### 3. Покращена статистика
- **Percentiles**: P50, P95, P99
- **Детальні метрики**: Min, Max, Average, Standard Deviation
- **Throughput**: Операції за секунду
- **Error tracking**: Відстеження помилок

## 🚀 Використання

### Повний benchmark
```bash
python run_scenarios.py
```

### Швидкий тест профілів навантаження
```bash
# MongoDB
python quick_test.py mongodb

# Cassandra
python quick_test.py cassandra
```

### Окремі тести
```python
from scenarios.insert_throughput import run_insert_profiles
from scenarios.workload_profiles import run_workload_benchmark
from db.mongodb_client import MongoDBClient

client = MongoDBClient()
run_insert_profiles(client)
run_workload_benchmark(client)
```

## 📊 Приклади результатів

### Insert Throughput Results
```
=== INSERT THROUGHPUT SUMMARY ===
Small / Flat         |  12345.6 ops/sec |    0 errors
Medium / Flat        |   9876.5 ops/sec |    0 errors
Large / Flat         |   6543.2 ops/sec |    0 errors
Small / Nested       |  11234.5 ops/sec |    0 errors
Medium / Nested      |   8765.4 ops/sec |    0 errors
Large / Nested       |   5432.1 ops/sec |    0 errors
```

### Workload Profiles Summary
```
Profile                    | Total Ops | Throughput   | Read Avg   | Write Avg  | Update Avg
--------------------------|-----------|--------------|------------|------------|------------
Analytics (Read-heavy)    | 15000     | 250.00       | 2.50       | 15.20      | 8.30
E-commerce (Balanced)     | 12000     | 200.00       | 3.20       | 12.40      | 6.80
```

## 🏗️ Архітектура

```
benchmark/
├── scenarios/           # Тестові сценарії
│   ├── insert_throughput.py    # Тест throughput вставки
│   ├── workload_profiles.py    # Профілі навантаження
│   ├── key_lookup.py          # Пошук за ключем
│   ├── nested_filter.py       # Фільтрація nested полів
│   └── ...
├── db/                 # Клієнти БД
│   ├── mongodb_client.py
│   ├── cassandra_client.py
│   └── base_client.py
├── data/               # Генератор даних та утиліти
│   ├── generator.py
│   └── LatencyTracker.py
├── run_scenarios.py    # Головний скрипт
└── quick_test.py       # Швидкий тест
```

## ⚙️ Налаштування

### Конфігурація профілів навантаження
Редагуйте `WORKLOAD_PROFILES` в `scenarios/workload_profiles.py`:

```python
WORKLOAD_PROFILES = [
    {
        "name": "Custom Profile",
        "description": "Ваш опис",
        "read": 70,        # Відсоток read операцій
        "write": 20,       # Відсоток write операцій
        "update": 10,      # Відсоток update операцій
        "concurrent_users": 10  # Кількість паралельних користувачів
    }
]
```

### Розмір тестових даних
```python
# В insert_throughput.py
data = generate_bulk(n=1000000, size=variant["size"], nested=variant["nested"])

# В workload_profiles.py
tester = WorkloadProfileTester(client, test_data_size=10000)
```

## 🔧 Вимоги

- Python 3.7+
- MongoDB (локально або Docker)
- Cassandra (локально або Docker)
- Залежності: `pymongo`, `cassandra-driver`, `faker`

## 📈 Інтерпретація результатів

### Коли MongoDB кращий:
- **Nested структури**: MongoDB краще обробляє складні документи
- **Гнучкість схеми**: Динамічні поля та структури
- **Агрегації**: Потужний aggregation pipeline

### Коли Cassandra кращий:
- **Write-heavy навантаження**: Висока пропускна здатність запису
- **Лінійна масштабованість**: Горизонтальне масштабування
- **Висока доступність**: Толерантність до відмов

## 🐛 Відомі обмеження

1. **Cassandra**: Не підтримує nested структури (пропускаються тести)
2. **Consistency**: Різні рівні consistency можуть впливати на результати
3. **Network latency**: Локальні тести не враховують мережеву затримку

## 🤝 Внесок

Для покращення benchmark:
1. Додайте нові профілі навантаження
2. Покращіть статистику (percentiles, histograms)
3. Додайте тести для інших БД (PostgreSQL, Redis, etc.)
4. Реалізуйте збереження результатів в JSON/CSV 