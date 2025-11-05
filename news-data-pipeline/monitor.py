#!/usr/bin/env python3
"""
Simple monitoring script to watch GDELT events flowing through the pipeline
"""

import json
import time
from collections import defaultdict
from datetime import datetime
from kafka import KafkaConsumer

# ANSI color codes for terminal output
class Colors:
    HEADER = '\033[95m'
    OKBLUE = '\033[94m'
    OKCYAN = '\033[96m'
    OKGREEN = '\033[92m'
    WARNING = '\033[93m'
    FAIL = '\033[91m'
    ENDC = '\033[0m'
    BOLD = '\033[1m'
    UNDERLINE = '\033[4m'


def monitor_topic(topic_name, broker='localhost:9092', duration=60):
    """Monitor a Kafka topic and display statistics"""
    
    print(f"\n{Colors.HEADER}{Colors.BOLD}Monitoring {topic_name}{Colors.ENDC}")
    print("=" * 80)
    
    try:
        consumer = KafkaConsumer(
            topic_name,
            bootstrap_servers=[broker],
            auto_offset_reset='latest',
            enable_auto_commit=True,
            group_id=f'monitor-{topic_name}-{int(time.time())}',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        
        event_count = 0
        start_time = time.time()
        countries = defaultdict(int)
        event_types = defaultdict(int)
        
        print(f"{Colors.OKCYAN}Waiting for events...{Colors.ENDC}")
        print(f"Will monitor for {duration} seconds\n")
        
        for message in consumer:
            event = message.value
            event_count += 1
            
            # Collect statistics based on topic
            if 'enriched' in topic_name:
                country = event.get('country_code', 'Unknown')
                countries[country] += 1
                event_cat = event.get('event_category', 'Unknown')
                event_types[event_cat] += 1
                
                print(f"{Colors.OKGREEN}[{event_count}]{Colors.ENDC} "
                      f"Event ID: {event.get('event_id')} | "
                      f"Country: {country} | "
                      f"Category: {event_cat} | "
                      f"Sentiment: {event.get('sentiment_category')} | "
                      f"Tone: {event.get('avg_tone', 0):.2f}")
                
            elif 'processed' in topic_name:
                country = event.get('country_code', 'Unknown')
                countries[country] += 1
                
                print(f"{Colors.OKGREEN}[{event_count}]{Colors.ENDC} "
                      f"Event ID: {event.get('event_id')} | "
                      f"Date: {event.get('event_date')} | "
                      f"Country: {country} | "
                      f"Description: {event.get('event_description', 'N/A')[:50]}")
                
            else:  # raw topic
                event_id = event.get('GLOBALEVENTID', 'N/A')
                country = event.get('ActionGeo_CountryCode', 'Unknown')
                countries[country] += 1
                
                print(f"{Colors.OKGREEN}[{event_count}]{Colors.ENDC} "
                      f"Event ID: {event_id} | "
                      f"Event Code: {event.get('EventCode')} | "
                      f"Country: {country}")
            
            # Check if duration has elapsed
            if time.time() - start_time > duration:
                break
        
        # Print summary
        print(f"\n{Colors.HEADER}{Colors.BOLD}Summary{Colors.ENDC}")
        print("=" * 80)
        print(f"Total events: {Colors.BOLD}{event_count}{Colors.ENDC}")
        print(f"\nTop 10 countries:")
        for country, count in sorted(countries.items(), key=lambda x: x[1], reverse=True)[:10]:
            print(f"  {country}: {count}")
        
        if event_types:
            print(f"\nEvent categories:")
            for event_type, count in sorted(event_types.items(), key=lambda x: x[1], reverse=True):
                print(f"  {event_type}: {count}")
        
    except Exception as e:
        print(f"{Colors.FAIL}Error: {e}{Colors.ENDC}")
    finally:
        consumer.close()


def main():
    print(f"{Colors.HEADER}{Colors.BOLD}")
    print("=" * 80)
    print("GDELT Pipeline Monitor")
    print("=" * 80)
    print(f"{Colors.ENDC}")
    
    topics = [
        ('raw_gdelt_events', 'Raw GDELT events from fetcher'),
        ('processed_gdelt_events', 'Processed events from bronze pipeline'),
        ('enriched_gdelt_events', 'Enriched events from silver pipeline'),
    ]
    
    print("Available topics to monitor:")
    for i, (topic, desc) in enumerate(topics, 1):
        print(f"  {i}. {topic} - {desc}")
    print(f"  4. Monitor all (sequential)")
    
    try:
        choice = input(f"\n{Colors.OKCYAN}Select topic (1-4): {Colors.ENDC}")
        duration = input(f"{Colors.OKCYAN}Monitor duration in seconds (default 60): {Colors.ENDC}") or "60"
        duration = int(duration)
        
        if choice == '4':
            # Monitor all topics
            for topic, desc in topics:
                print(f"\n{Colors.BOLD}Switching to {topic}...{Colors.ENDC}")
                time.sleep(2)
                monitor_topic(topic, duration=duration // 3)
        else:
            topic_idx = int(choice) - 1
            if 0 <= topic_idx < len(topics):
                monitor_topic(topics[topic_idx][0], duration=duration)
            else:
                print(f"{Colors.FAIL}Invalid choice{Colors.ENDC}")
    
    except KeyboardInterrupt:
        print(f"\n{Colors.WARNING}Monitoring stopped by user{Colors.ENDC}")
    except Exception as e:
        print(f"{Colors.FAIL}Error: {e}{Colors.ENDC}")


if __name__ == "__main__":
    main()
