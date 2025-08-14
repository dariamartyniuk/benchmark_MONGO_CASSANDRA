#!/usr/bin/env python3
"""
Тест рівнів консистентності
Використання: python test_consistency.py [mongodb|cassandra]
"""

import sys
from db.mongodb_client import MongoDBClient
from db.cassandra_client import CassandraClient
from scenarios.consistency_tests import run_consistency_benchmark


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ['mongodb', 'cassandra']:
        print("Використання: python test_consistency.py [mongodb|cassandra]")
        sys.exit(1)
    
    db_type = sys.argv[1]
    
    print(f"Consistency level test for {db_type.upper()}")
    print("="*60)
    
    try:
        if db_type == 'mongodb':
            client = MongoDBClient()
        else:
            client = CassandraClient()
        
        run_consistency_benchmark(client)
        
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)
    
    print("\nConsistency test completed!")

if __name__ == "__main__":
    main() 