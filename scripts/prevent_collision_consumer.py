#!/usr/bin/env python3

import json
import os
from kafka import KafkaConsumer
import math
import time
from itertools import combinations
from datetime import datetime, timezone, timedelta

# Configuration
KAFKA_TOPIC = 'ros_calculated_speed'
KAFKA_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'broker:29092')
COLLISION_DISTANCE_THRESHOLD = 6.0 
MESSAGE_STALENESS_THRESHOLD_S = 10.0
CHECK_INTERVAL_S = 1.0 

class CollisionPreventer:
    def __init__(self):
        self.robot_states = {}
        self.consumer = None
        self.last_check_time = 0
        self.check_iterator = 0

    # Establishes connection to Kafka
    def connect(self):
        try:
            self.consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=[KAFKA_SERVERS],
                auto_offset_reset='latest',
                group_id='collision-preventer-v4',
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            print(f" Successfully connected to Kafka topic '{KAFKA_TOPIC}'")
            return True
        except Exception as e:
            print(f" Failed to connect to Kafka: {e}")
            return False

    # Updates the state of a robot based on an incoming message
    def process_message(self, message):
        data = message.value
        
        robot_id = None
        if message.key:
            try:
                # Use str() to be safe if the key is not bytes
                robot_id = message.key.decode('utf-8') if isinstance(message.key, bytes) else str(message.key)
            except Exception as e:
                print(f" Error decoding key: {e}")
                pass # robot_id will remain None

        if not robot_id:
            return
        
        if not all(k in data for k in ['TIMESTAMP', 'POSITION_X', 'POSITION_Y', 'POSITION_Z']):
            # Check if position data is present in the message value
            return

        self.robot_states[robot_id] = {
            'pos': (data['POSITION_X'], data['POSITION_Y'], data['POSITION_Z']),
            'ts': data['TIMESTAMP'] / 1000.0,
            'last_updated': time.time()
        }

    # Prints a status check using current data and purges stale data
    def check_and_purge(self):
        current_time = time.time()
        self.check_iterator += 1
        
        cest_timezone = timezone(timedelta(hours=2))
        current_datetime_cest = datetime.fromtimestamp(current_time, tz=cest_timezone)
        current_time_str = current_datetime_cest.strftime('%H:%M:%S')

        print(f"\n--- Collision Check #{self.check_iterator:05d} at {current_time_str} ---")
        
        active_robots = list(self.robot_states.keys())
        print(f"Active Robots: {active_robots}")

        if len(active_robots) < 2:
            print(" Waiting for at least two active robots...")
        else:
            robot_pairs = combinations(active_robots, 2)
            for r1_id, r2_id in robot_pairs:
                r1_state = self.robot_states[r1_id]
                r2_state = self.robot_states[r2_id]
                
                distance = math.sqrt(sum([(a - b) ** 2 for a, b in zip(r1_state['pos'], r2_state['pos'])]))
                
                r1_age = current_time - r1_state['last_updated']
                r2_age = current_time - r2_state['last_updated']

                status_line = f" {r1_id} (Age: {r1_age:.1f}s) <-> {r2_id} (Age: {r2_age:.1f}s)"
                print(status_line)

                if distance < COLLISION_DISTANCE_THRESHOLD:
                    print(f"   -> CRITICAL WARNING! Distance: {distance:.2f}m")
                else:
                    print(f"   -> Status: OK | Distance: {distance:.2f}m")

                print("  Positions:")
                print(f"    {r1_id}: pos=[{r1_state['pos'][0]:.2f}, {r1_state['pos'][1]:.2f}, {r1_state['pos'][2]:.2f}], ts=[{r1_state['ts']:.2f}]")
                print(f"    {r2_id}: pos=[{r2_state['pos'][0]:.2f}, {r2_state['pos'][1]:.2f}, {r2_state['pos'][2]:.2f}], ts=[{r2_state['ts']:.2f}]")


        stale_robots = [
            robot_id for robot_id, state in self.robot_states.items()
            if current_time - state['last_updated'] > MESSAGE_STALENESS_THRESHOLD_S
        ]
        if stale_robots:
            print("--- Purging Stale Data ---")
            for robot_id in stale_robots:
                if robot_id in self.robot_states:
                    del self.robot_states[robot_id]
                    print(f"Lost signal for {robot_id} (data was > {MESSAGE_STALENESS_THRESHOLD_S}s old)")

    # Main loop to consume messages and periodically check for collisions
    def run(self):
        if not self.connect():
            return

        print("\n Collision Prevention System is LIVE")
        print(f"Checking for collisions every {CHECK_INTERVAL_S} seconds...")
        
        try:
            while True:
                message_pack = self.consumer.poll(timeout_ms=100, max_records=50)
                for tp, messages in message_pack.items():
                    for message in messages:
                        self.process_message(message)
                
                if time.time() - self.last_check_time > CHECK_INTERVAL_S:
                    self.check_and_purge()
                    self.last_check_time = time.time()

        except KeyboardInterrupt:
            print("\n Shutting down collision preventer")
        finally:
            if self.consumer:
                self.consumer.close()

def main():
    preventer = CollisionPreventer()
    preventer.run()

if __name__ == "__main__":
    main()