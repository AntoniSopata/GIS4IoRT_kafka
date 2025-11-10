#!/usr/bin/env python3

import json
import time
import os
import sys
from kafka import KafkaConsumer
import math

# Calculate statistics based on pre-calculated speed from ksqlDB
def calculate_window_stats(messages):
    if not messages:
        return {'avg_speed_ms': 0.0, 'avg_speed_kmh': 0.0, 'max_speed_ms': 0.0, 'max_speed_kmh': 0.0}

    # Read speed in m/s
    speeds_ms = []
    for msg in messages:
        speed_m_s = msg.get('SPEED_MPS', 0.0)
        speeds_ms.append(speed_m_s)
    
    if not speeds_ms:
        return {'avg_speed_ms': 0.0, 'avg_speed_kmh': 0.0, 'max_speed_ms': 0.0, 'max_speed_kmh': 0.0}

    # Calculate statistics in m/s
    avg_speed_ms = sum(speeds_ms) / len(speeds_ms)
    max_speed_ms = max(speeds_ms)

    # Convert final statistics to km/h
    avg_speed_kmh = avg_speed_ms * 3.6
    max_speed_kmh = max_speed_ms * 3.6
    
    # Return all four values
    return {
        'avg_speed_ms': avg_speed_ms,
        'avg_speed_kmh': avg_speed_kmh,
        'max_speed_ms': max_speed_ms,
        'max_speed_kmh': max_speed_kmh,
    }

# Connects to Kafka, fetches messages for a specific robot within a time window, and performs analysis
def main(target_robot_id, start_s, end_s):
    print(f"Historical GPS Speed Monitor for '{target_robot_id}'")
    print(f"Analyzing time window: {start_s:.1f}s to {end_s:.1f}s")
    print("=" * 60)

    kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'broker:29092')
    topic = 'ros_calculated_speed'
    consumer = None
    target_messages = []
    first_ts = None
    
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers=[kafka_servers],
            auto_offset_reset='earliest',
            consumer_timeout_ms=5000,
            group_id=f'past-speed-analyzer-stream-{time.time()}',
            value_deserializer=lambda x: json.loads(x.decode('utf-8'))
        )
        print(f"Connected to Kafka topic '{topic}'")
        print("... Streaming and filtering data for the target time window ...")

        for msg in consumer:
            # Rely on the message key (msg.key)
            source_topic = None
            if msg.key:
                try: # str() for safety, in case the key is not bytes
                    source_topic = msg.key.decode('utf-8') if isinstance(msg.key, bytes) else str(msg.key)
                except Exception as e:
                    print(f" Error decoding key: {e}")
                    pass # source_topic will remain None

            if not source_topic:
                # Skip the message if the key is missing or invalid
                continue

            if source_topic == target_robot_id:
                # Establish "time zero" with the first message found for this robot
                if first_ts is None:
                    first_ts = msg.value['TIMESTAMP']
                
                # Calculate the message's relative time
                relative_time_s = (msg.value['TIMESTAMP'] - first_ts) / 1000.0

                # Only store messages within the desired window
                if start_s <= relative_time_s <= end_s:
                    target_messages.append(msg.value)
                
                # Stop consuming passed the end time
                if relative_time_s > end_s:
                    break
        
        if not target_messages:
            if first_ts is None:
                print(f"\nNo messages found for '{target_robot_id}' at all")
            else:
                print(f"\nNo messages found for '{target_robot_id}' in the specified time window ({start_s:.1f}s - {end_s:.1f}s)")
            return

        print(f"Found {len(target_messages)} messages in the target window")
        stats = calculate_window_stats(target_messages)
        
        print("\n--- Analysis Results ---")
        print(f"   Average Speed: {stats['avg_speed_ms']:.2f} m/s | {stats['avg_speed_kmh']:.2f} km/h")
        print(f"   Maximum Speed: {stats['max_speed_ms']:.2f} m/s | {stats['max_speed_kmh']:.2f} km/h")
        print("------------------------\n")

    except Exception as e:
        print(f"An error occurred: {e}")
    finally:
        if consumer:
            consumer.close()
        print("Analysis complete. Consumer shut down")



if __name__ == "__main__":
    # Require robot_id, start_time, and end_time as arguments
    if len(sys.argv) != 4:
        print("Usage: python3 past_speed_consumer.py <robot_id> <start_time_seconds> <end_time_seconds>")
        print("Example: python3 past_speed_consumer.py robot1 10 25.5")
        sys.exit(1)
    
    try:
        robot_to_analyze = sys.argv[1]
        start_time = float(sys.argv[2])
        end_time = float(sys.argv[3])
        
        if start_time >= end_time:
            print("Error: Start time must be less than end time")
            sys.exit(1)
        
        main(robot_to_analyze, start_time, end_time)

    except ValueError:
        print("Error: Start and end times must be valid numbers")
        sys.exit(1)