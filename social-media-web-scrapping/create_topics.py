"""
Create Kafka topics for medallion architecture
Bronze -> Silver -> Gold layers
"""
import os
import time
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException


def create_topics():
    """Create Kafka topics for all medallion layers"""
    kafka_broker = os.getenv('KAFKA_BROKER', 'kafka:9092')
    
    # Medallion Architecture Topics
    topics = {
        # Bronze Layer - Raw data
        'bronze': [
            'bronze_reddit_posts',
            'bronze_reddit_comments',
            'bronze_metadata',
        ],
        # Silver Layer - Cleaned data
        'silver': [
            'silver_reddit_posts',
            'silver_reddit_comments',
        ],
        # Gold Layer - Business analytics
        'gold': [
            'gold_company_analytics',
        ]
    }
    
    admin_client = AdminClient({'bootstrap.servers': kafka_broker})
    
    # Wait for Kafka to be ready
    print("[Topic Creation] Waiting for Kafka to be ready...")
    max_retries = 30
    for i in range(max_retries):
        try:
            metadata = admin_client.list_topics(timeout=5)
            print(f"[Topic Creation] Kafka is ready! Found {len(metadata.topics)} existing topics")
            break
        except KafkaException as e:
            if i == max_retries - 1:
                print(f"[Topic Creation] ERROR: Could not connect to Kafka after {max_retries} attempts")
                raise
            print(f"[Topic Creation] Kafka not ready yet, waiting... (attempt {i+1}/{max_retries})")
            time.sleep(1)
    
    # Get existing topics
    existing_topics = set(admin_client.list_topics(timeout=10).topics.keys())
    
    # Create new topics by layer
    new_topics = []
    
    print("\n" + "="*60)
    print("MEDALLION ARCHITECTURE - TOPIC CREATION")
    print("="*60)
    
    for layer, topic_list in topics.items():
        print(f"\n[{layer.upper()} LAYER]")
        for topic_name in topic_list:
            if topic_name not in existing_topics:
                # Higher partitions for bronze (high throughput)
                # Fewer for gold (aggregated data)
                num_partitions = 5 if layer == 'bronze' else 3 if layer == 'silver' else 1
                
                new_topics.append(NewTopic(
                    topic=topic_name,
                    num_partitions=num_partitions,
                    replication_factor=1
                ))
                print(f"  ✓ Will create: {topic_name} ({num_partitions} partitions)")
            else:
                print(f"  ℹ Already exists: {topic_name}")
    
    # Create all new topics
    if new_topics:
        print(f"\n[Topic Creation] Creating {len(new_topics)} new topics...")
        fs = admin_client.create_topics(new_topics)
        
        # Wait for topic creation to complete
        for topic, f in fs.items():
            try:
                f.result()
                print(f"  ✓ Topic {topic} created successfully")
            except Exception as e:
                print(f"  ✗ Failed to create topic {topic}: {e}")
    else:
        print("\n[Topic Creation] All topics already exist!")
    
    print("\n" + "="*60)
    print("TOPIC CREATION COMPLETE")
    print("="*60)
    print("\nData Flow:")
    print("  Reddit API → Bronze Layer (raw)")
    print("             → Silver Layer (cleaned)")
    print("             → Gold Layer (analytics)")
    print("="*60 + "\n")


if __name__ == "__main__":
    create_topics()