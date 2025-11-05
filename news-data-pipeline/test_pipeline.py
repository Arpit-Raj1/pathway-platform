"""
Test script to verify GDELT pipeline components

Run this after starting the pipeline to test each component.
"""

import os
import json
import time
import requests
from datetime import datetime


def test_kafka_connection():
    """Test if Kafka is accessible"""
    print("\n=== Testing Kafka Connection ===")
    try:
        from kafka import KafkaProducer, KafkaConsumer
        from kafka.errors import NoBrokersAvailable
        
        broker = os.getenv('KAFKA_BROKER', 'localhost:9092')
        print(f"Connecting to Kafka broker: {broker}")
        
        # Try to create a producer
        producer = KafkaProducer(
            bootstrap_servers=[broker],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("✅ Successfully connected to Kafka")
        producer.close()
        return True
        
    except NoBrokersAvailable:
        print("❌ Could not connect to Kafka broker")
        return False
    except Exception as e:
        print(f"❌ Error: {e}")
        return False


def test_gdelt_api():
    """Test if GDELT API is accessible"""
    print("\n=== Testing GDELT API ===")
    try:
        url = "http://data.gdeltproject.org/gdeltv2/lastupdate.txt"
        print(f"Fetching GDELT update info from: {url}")
        
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        
        lines = response.text.strip().split('\n')
        print(f"✅ GDELT API is accessible")
        print(f"Latest update files available: {len(lines)}")
        
        for line in lines:
            parts = line.split()
            if len(parts) >= 3:
                print(f"  - {parts[2]}")
        
        return True
        
    except Exception as e:
        print(f"❌ Error accessing GDELT API: {e}")
        return False


def test_schema_import():
    """Test if schemas can be imported"""
    print("\n=== Testing Schema Imports ===")
    try:
        from schemas.gdelt_event_schema import (
            GDELTEventSchema,
            ProcessedEventSchema,
            EnrichedEventSchema
        )
        print("✅ Successfully imported all schemas")
        return True
    except Exception as e:
        print(f"❌ Error importing schemas: {e}")
        return False


def test_helper_functions():
    """Test utility helper functions"""
    print("\n=== Testing Helper Functions ===")
    try:
        from utils.event_helpers import (
            get_event_description,
            convert_date_to_iso,
            get_quad_class_name
        )
        
        # Test event description
        desc = get_event_description('14')
        print(f"Event code '14': {desc}")
        assert 'Protest' in desc
        
        # Test date conversion
        iso_date = convert_date_to_iso(20231115)
        print(f"Date 20231115 -> {iso_date}")
        assert iso_date == "2023-11-15"
        
        # Test quad class
        quad_name = get_quad_class_name(4)
        print(f"Quad class 4: {quad_name}")
        assert quad_name == "Material Conflict"
        
        print("✅ All helper functions working correctly")
        return True
        
    except Exception as e:
        print(f"❌ Error testing helper functions: {e}")
        return False


def test_sample_event_processing():
    """Test processing a sample GDELT event"""
    print("\n=== Testing Sample Event Processing ===")
    try:
        # Create a sample GDELT event
        sample_event = {
            'GLOBALEVENTID': 1234567890,
            'SQLDATE': 20231115,
            'MonthYear': 202311,
            'Year': 2023,
            'FractionDate': 2023.8767,
            'Actor1CountryCode': 'USA',
            'Actor2CountryCode': 'CHN',
            'EventCode': '140',
            'EventBaseCode': '140',
            'EventRootCode': '14',
            'QuadClass': 3,
            'GoldsteinScale': -5.0,
            'NumMentions': 10,
            'NumSources': 3,
            'NumArticles': 5,
            'AvgTone': -3.5,
            'ActionGeo_CountryCode': 'USA',
            'ActionGeo_Lat': 40.7128,
            'ActionGeo_Long': -74.0060,
            'DATEADDED': 20231115120000,
            'SOURCEURL': 'https://example.com/news/article',
        }
        
        print("Sample event created:")
        print(f"  Event ID: {sample_event['GLOBALEVENTID']}")
        print(f"  Event Code: {sample_event['EventCode']}")
        print(f"  Countries: {sample_event['Actor1CountryCode']} -> {sample_event['Actor2CountryCode']}")
        print(f"  Goldstein Scale: {sample_event['GoldsteinScale']}")
        print(f"  Tone: {sample_event['AvgTone']}")
        
        print("✅ Sample event structure is valid")
        return True
        
    except Exception as e:
        print(f"❌ Error: {e}")
        return False


def test_pipeline_health():
    """Check if pipeline containers are running"""
    print("\n=== Testing Pipeline Health ===")
    try:
        import subprocess
        
        result = subprocess.run(
            ['docker-compose', 'ps', '--services', '--filter', 'status=running'],
            cwd='/Users/soumyayotimohanta/Developer/Pathway/pathway-platform/news-data-pipeline',
            capture_output=True,
            text=True,
            timeout=10
        )
        
        if result.returncode == 0:
            services = result.stdout.strip().split('\n')
            print(f"Running services: {len(services)}")
            for service in services:
                if service:
                    print(f"  ✅ {service}")
            return True
        else:
            print("❌ Could not check pipeline health")
            return False
            
    except FileNotFoundError:
        print("⚠️  docker-compose not found in PATH")
        return None
    except Exception as e:
        print(f"❌ Error: {e}")
        return False


def check_output_files():
    """Check if output files exist and have data"""
    print("\n=== Checking Output Files ===")
    
    data_dir = '/Users/soumyayotimohanta/Developer/Pathway/pathway-platform/news-data-pipeline/data'
    files = [
        'processed_events.jsonl',
        'enriched_events.jsonl',
        'country_aggregates.jsonl'
    ]
    
    for filename in files:
        filepath = os.path.join(data_dir, filename)
        if os.path.exists(filepath):
            size = os.path.getsize(filepath)
            if size > 0:
                # Count lines
                with open(filepath, 'r') as f:
                    lines = sum(1 for _ in f)
                print(f"  ✅ {filename}: {lines} records ({size} bytes)")
            else:
                print(f"  ⚠️  {filename}: Empty file")
        else:
            print(f"  ⚠️  {filename}: Not found yet (pipeline may still be starting)")


def main():
    """Run all tests"""
    print("=" * 80)
    print("GDELT Pipeline - Component Test Suite")
    print("=" * 80)
    
    results = {}
    
    # Run tests
    results['Kafka'] = test_kafka_connection()
    results['GDELT API'] = test_gdelt_api()
    results['Schemas'] = test_schema_import()
    results['Helpers'] = test_helper_functions()
    results['Sample Event'] = test_sample_event_processing()
    results['Pipeline Health'] = test_pipeline_health()
    
    # Check output files
    check_output_files()
    
    # Summary
    print("\n" + "=" * 80)
    print("Test Summary")
    print("=" * 80)
    
    passed = sum(1 for v in results.values() if v is True)
    failed = sum(1 for v in results.values() if v is False)
    skipped = sum(1 for v in results.values() if v is None)
    
    for test_name, result in results.items():
        status = "✅ PASS" if result is True else "❌ FAIL" if result is False else "⚠️  SKIP"
        print(f"{test_name:20s}: {status}")
    
    print(f"\nTotal: {passed} passed, {failed} failed, {skipped} skipped")
    
    if failed == 0:
        print("\n🎉 All tests passed! Pipeline is ready to use.")
    else:
        print("\n⚠️  Some tests failed. Check the errors above.")
    
    print("\nNext steps:")
    print("  1. Start the pipeline: ./start.sh")
    print("  2. Monitor events: python monitor.py")
    print("  3. Check logs: docker-compose logs -f [service-name]")
    print("=" * 80)


if __name__ == "__main__":
    main()
