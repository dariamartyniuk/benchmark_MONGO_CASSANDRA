#!/usr/bin/env python3
"""
Тест primary key lookup
Використання: python test_key_lookup.py [mongodb|cassandra]
"""

import sys
from db.mongodb_client import MongoDBClient
from db.cassandra_client import CassandraClient
from scenarios.key_lookup import run_key_lookup_benchmark


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ['mongodb', 'cassandra']:
        print("Використання: python test_key_lookup.py [mongodb|cassandra]")
        sys.exit(1)
    
    db_type = sys.argv[1]
    
    print(f"Primary key lookup test for {db_type.upper()}")
    print("="*60)
    
    try:
        if db_type == 'mongodb':
            client = MongoDBClient()
        else:
            client = CassandraClient()
        
        run_key_lookup_benchmark(client)
        
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)
    
    print("\nKey lookup test completed!")

if __name__ == "__main__":
    main() 