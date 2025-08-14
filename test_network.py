#!/usr/bin/env python3
"""
Тест мережевої затримки
Використання: python test_network.py [mongodb|cassandra]
"""

import sys
from db.mongodb_client import MongoDBClient
from db.cassandra_client import CassandraClient
from scenarios.network_latency import run_network_latency_benchmark


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ['mongodb', 'cassandra']:
        print("Використання: python test_network.py [mongodb|cassandra]")
        sys.exit(1)
    
    db_type = sys.argv[1]
    
    print(f"Network latency test for {db_type.upper()}")
    print("="*60)
    
    try:
        if db_type == 'mongodb':
            client = MongoDBClient()
        else:
            client = CassandraClient()
        
        run_network_latency_benchmark(client)
        
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)
    
    print("\nNetwork latency test completed!")

if __name__ == "__main__":
    main() 