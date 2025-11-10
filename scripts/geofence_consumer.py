#!/usr/bin/env python3

import json
import os
import time
from kafka import KafkaConsumer
from shapely.wkb import loads as wkb_loads
from shapely.geometry import Point

# Configuration
KAFKA_TOPIC = 'ros_gps_fix' 
KAFKA_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'broker:29092')
CHECK_INTERVAL_S = 1.0 

PLOT_NAME = "1 MONT"
PLOT_WKB_HEX = "0103000020E61000000100000005000000C081182C28780B4068436B9D732B4740803F61E91B770B4074FEB9DD6E2B474080629C0F4C770B4010DE9EC4602B474000977541CD780B403C520AF8692B4740C081182C28780B4068436B9D732B4740"

class GeofenceChecker:
    def __init__(self):
        self.robot_states = {} 
        self.consumer = None
        self.last_check_time = 0
        self.check_count = 0  
        
        try:
            self.plot_polygon = wkb_loads(PLOT_WKB_HEX, hex=True)
            print(f"Successfully loaded global GPS geometry for plot: '{PLOT_NAME}'")
            print(f"Polygon bounds (lon, lat): {self.plot_polygon.bounds}")
        except Exception as e:
            print(f"CRITICAL: Failed to load plot geometry: {e}")
            exit(1)

    # Establishes connection to Kafka
    def connect(self):
        try:
            self.consumer = KafkaConsumer(
                KAFKA_TOPIC,
                bootstrap_servers=[KAFKA_SERVERS],
                auto_offset_reset='latest', 
                group_id='geofence-gps-checker-v1',
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            print(f"Successfully connected to Kafka topic '{KAFKA_TOPIC}'")
            return True
        except Exception as e:
            print(f"Failed to connect to Kafka: {e}")
            return False

    # Updates the last known GPS position of the robot
    def process_message(self, message):
        robot_id = message.key.decode('utf-8') if isinstance(message.key, bytes) else str(message.key)
        if not robot_id:
            return

        data = message.value
        if 'latitude' in data and 'longitude' in data:
            self.robot_states[robot_id] = (data['longitude'], data['latitude'])

    # Checks if robots are outside the plot
    def check_geofence(self):
        self.check_count += 1
        
        print("\n" + "="*80)
        print(f"--- Geofence Check #{self.check_count} ---")
        print("="*80)
        
        if not self.robot_states:
            print("  No robot GPS data received yet...")
            return

        for robot_id, (lon, lat) in self.robot_states.items():
            robot_point = Point(lon, lat)
            
            is_inside = self.plot_polygon.contains(robot_point)
            
            is_out = not is_inside
            status = "OUT OF BOUNDS" if is_out else "INSIDE PLOT"
            
            print(f"  - {robot_id.ljust(8)} | Pos (Lon, Lat): ({lon:.6f}, {lat:.6f}) | Status: {status.ljust(13)} | Is Out?: {is_out}")

    # Main loop to consume messages and periodically check
    def run(self):
        if not self.connect():
            return

        print("\nGeofence Monitoring System is LIVE")
        print(f"Checking boundaries every {CHECK_INTERVAL_S} seconds...")
        
        try:
            while True:
                message_pack = self.consumer.poll(timeout_ms=100, max_records=50)
                for tp, messages in message_pack.items():
                    for message in messages:
                        self.process_message(message)
                
                current_time = time.time()
                if current_time - self.last_check_time > CHECK_INTERVAL_S:
                    self.check_geofence()
                    self.last_check_time = current_time

        except KeyboardInterrupt:
            print("\nShutting down geofence monitor")
        finally:
            if self.consumer:
                self.consumer.close()

def main():
    checker = GeofenceChecker()
    checker.run()

if __name__ == "__main__":
    main()