#!/usr/bin/env python3
"""
Швидкий тест профілів навантаження
Використання: python quick_test.py [mongodb|cassandra]
"""

import sys
from db.mongodb_client import MongoDBClient
from db.cassandra_client import CassandraClient
from scenarios.workload_profiles import WorkloadProfileTester


def main():
    if len(sys.argv) != 2 or sys.argv[1] not in ['mongodb', 'cassandra']:
        print("Використання: python quick_test.py [mongodb|cassandra]")
        sys.exit(1)

    db_type = sys.argv[1]
    print(f"Quick workload test for {db_type.upper()}")
    print("="*60)

    try:
        client = MongoDBClient() if db_type == 'mongodb' else CassandraClient()
        tester = WorkloadProfileTester(client, test_data_size=5000)
        results = []
        for profile in tester.WORKLOAD_PROFILES[:2]:
            try:
                result = tester.run_workload_profile(profile, duration_seconds=30)
                results.append(result)
            except Exception as e:
                print(f"[Quick Test] Error running profile {profile['name']}: {e}")
    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)

    print("\nQuick test completed!")


if __name__ == "__main__":
    main() 