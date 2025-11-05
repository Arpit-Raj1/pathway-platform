import os
import time
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka import KafkaException

def create_topics():
    """Create Kafka topics if they don't exist"""
    kafka_broker = os.getenv('KAFKA_BROKER', 'kafka:9092')
    
    # Topic configuration
    topics = [
        os.getenv('RAW_POST_TOPIC', 'raw_reddit_posts'),
        os.getenv('RAW_COMMENT_TOPIC', 'raw_reddit_comments'),
        os.getenv('STARTING_METADATA_TOPIC', 'starting_metadata'),
        os.getenv('CLEANED_POST_TOPIC', 'cleaned_reddit_posts'),
        os.getenv('CLEANED_COMMENT_TOPIC', 'cleaned_reddit_comments'),
        os.getenv('AGGREGATED_COMPANY_DATA_TOPIC', 'aggregated_company_data'),
        os.getenv('APP_LOG_TOPIC', 'reddit_data'),
    ]
    
    admin_client = AdminClient({'bootstrap.servers': kafka_broker})
    
    # Wait for Kafka to be ready
    print("Waiting for Kafka to be ready...")
    max_retries = 30
    for i in range(max_retries):
        try:
            metadata = admin_client.list_topics(timeout=5)
            print(f"Kafka is ready! Found {len(metadata.topics)} existing topics")
            break
        except KafkaException as e:
            if i == max_retries - 1:
                print(f"ERROR: Could not connect to Kafka after {max_retries} attempts")
                raise
            print(f"Kafka not ready yet, waiting... (attempt {i+1}/{max_retries})")
            time.sleep(1)
    
    # Get existing topics
    existing_topics = set(admin_client.list_topics(timeout=10).topics.keys())
    
    # Create new topics
    new_topics = []
    for topic_name in topics:
        if topic_name not in existing_topics:
            new_topics.append(NewTopic(
                topic=topic_name,
                num_partitions=3,
                replication_factor=1
            ))
            print(f"Will create topic: {topic_name}")
        else:
            print(f"Topic already exists: {topic_name}")
    
    if new_topics:
        print(f"Creating {len(new_topics)} new topics...")
        fs = admin_client.create_topics(new_topics)
        
        # Wait for topic creation to complete
        for topic, f in fs.items():
            try:
                f.result()
                print(f"✓ Topic {topic} created successfully")
            except Exception as e:
                print(f"✗ Failed to create topic {topic}: {e}")
    else:
        print("All topics already exist!")
    
    print("Topic creation complete!")

if __name__ == "__main__":
    create_topics()