#!/usr/bin/env python3

import json
import time
import os
import sys
from kafka import KafkaConsumer
from collections import deque
import math

class LiveSpeedConsumer:
    def __init__(self, target_robot_id):
        # The robot we want to monitor
        self.target_robot_id = target_robot_id

        # Kafka configuration
        self.kafka_servers = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'broker:29092')
        self.topic = 'ros_calculated_speed'
        
        # State for speed calculation
        self.last_message = None

        # Speed tracking
        self.speeds = deque()
        self.recent_speeds = deque(maxlen=10) # Keep last 10 for a rolling average
        self.session_start_time = time.time()
        
        # Statistics
        self.total_messages = 0
        self.last_message_receipt_time = None
        
        # Display settings
        self.display_interval = 0.5
        
        # Store the last known state for display
        self.last_known_speed_ms = 0.0
        self.last_known_position = None
        
        self.consumer = None
        self.running = False
        
        print(f" Live GPS Speed Monitor for '{self.target_robot_id}'")
        print("=" * 60)
    
    # Initialize Kafka consumer
    def connect_to_kafka(self):
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=[self.kafka_servers],
                auto_offset_reset='latest',
                enable_auto_commit=True,
                group_id=f'live-speed-consumer-{self.target_robot_id}',
                value_deserializer=lambda x: json.loads(x.decode('utf-8'))
            )
            print(f" Connected to Kafka topic '{self.topic}' at {self.kafka_servers}")
            return True
        except Exception as e:
            print(f" Failed to connect to Kafka: {e}")
            return False

    # Format speed in different units
    def format_speed(self, speed_ms):
        speed_kmh = speed_ms * 3.6
        return {'ms': speed_ms, 'kmh': speed_kmh}
    
    # Display current status
    def display_status(self, current_speed_ms, position):
        current_time = time.time()
        
        print(f" Live GPS Speed Monitor")
        print("=" * 60)
        print(f" MONITORING ROBOT: {self.target_robot_id}")
        print("-" * 60)

        session_duration = current_time - self.session_start_time
        print(f" Session Duration: {int(session_duration//3600):02d}:{int((session_duration%3600)//60):02d}:{int(session_duration%60):02d}")
        print(f" Messages (for this robot): {self.total_messages}")
        if self.last_message_receipt_time:
            print(f" Last Message Received: {current_time - self.last_message_receipt_time:.1f}s ago")
        else:
            print(" Last Message Received: Never")
        print("-" * 60)
        
        speeds = self.format_speed(current_speed_ms)
        print(f" Current Speed:")
        print(f"   {speeds['ms']:.2f} m/s | {speeds['kmh']:.2f} km/h")
        
        if self.speeds:
            # Only calculate averages if it has data
            recent_avg = sum(self.recent_speeds) / len(self.recent_speeds) if self.recent_speeds else 0
            session_avg = sum(self.speeds) / len(self.speeds)
            max_speed = max(self.speeds)

            recent_speeds_fmt = self.format_speed(recent_avg)
            session_speeds_fmt = self.format_speed(session_avg)
            max_speeds_fmt = self.format_speed(max_speed)

            print(f"\n Recent Average (last {len(self.recent_speeds)} readings):")
            print(f"   {recent_speeds_fmt['ms']:.2f} m/s | {recent_speeds_fmt['kmh']:.2f} km/h")
            print(f"\n Session Average:")
            print(f"   {session_speeds_fmt['ms']:.2f} m/s | {session_speeds_fmt['kmh']:.2f} km/h")
            print(f"\n Max Speed Recorded: {max_speeds_fmt['kmh']:.2f} km/h")
        
        if position:
            print(f"\n Current Position:")
            print(f"   X: {position['x']:.3f} m, Y: {position['y']:.3f} m, Z: {position['z']:.3f} m")
        
        print("\n" + "=" * 60)
        print(f"Press Ctrl+C to stop monitoring")
    

    # Process incoming message
    def process_message(self, message):
        try:
            data = message.value
            
            # Rely on the message key to identify the source robot
            source_topic = None
            if message.key:
                try:
                    # Use str() if the key is not in bytes
                    source_topic = message.key.decode('utf-8') if isinstance(message.key, bytes) else str(message.key)
                except Exception as e:
                    print(f" Error decoding key: {e}")
                    pass # source_topic will remain None
            
            if not source_topic:
                # Skip the message if the key is missing or invalid
                return
                    
            message_robot_id = source_topic.split('/')[-1]
            if message_robot_id != self.target_robot_id:
                return

            self.last_message_receipt_time = time.time()
            self.total_messages += 1
            
            # Read pre-calculated speed values
            speed_ms = data.get('SPEED_MPS', 0.0)
            
            pos_x = data.get('POSITION_X')
            pos_y = data.get('POSITION_Y')
            pos_z = data.get('POSITION_Z')
            
            if pos_x is not None and pos_y is not None and pos_z is not None:
                current_pos = {'x': pos_x, 'y': pos_y, 'z': pos_z}
            else:
                current_pos = None 
            
            # Update stats
            self.speeds.append(speed_ms)
            self.recent_speeds.append(speed_ms)
            
            # Store this as the latest known state
            self.last_known_speed_ms = speed_ms
            self.last_known_position = current_pos

        except Exception as e:
            print(f" Error processing message: {e}")
            import traceback
            traceback.print_exc()

    
    # Main consumer loop
    def run(self):
        if not self.connect_to_kafka(): return
        self.running = True
        print(f"Listening for position data for '{self.target_robot_id}'...")
        
        # Timer for display
        last_display_time = time.time() 
        
        try:
            while self.running:
                # Checks for new messages
                message_pack = self.consumer.poll(timeout_ms=500)
                
                # If received messages, process them all
                if message_pack:
                    for tp, messages in message_pack.items():
                        for message in messages:
                            self.process_message(message)
                
                # Check if it's time to update the display
                current_time = time.time()
                if (current_time - last_display_time) >= self.display_interval:
                    #os.system('clear' if os.name == 'posix' else 'cls')
                    
                    # Update the display with the last known data
                    self.display_status(self.last_known_speed_ms, self.last_known_position)
                    # Reset the display timer
                    last_display_time = current_time

        except KeyboardInterrupt:
            print(f"\n  Stopping consumer...")
        finally:
            #os.system('clear' if os.name == 'posix' else 'cls')
            self.cleanup()
    
    # Clean up resources
    def cleanup(self):
        self.running = False
        if self.consumer: self.consumer.close()
        print("\n" + "="*60)
        print(f" Final Session Statistics for '{self.target_robot_id}':")
        print(f"   Duration: {time.time() - self.session_start_time:.1f}s")
        print(f"   Messages processed: {self.total_messages}")
        if self.speeds:
            non_zero_speeds = [s for s in self.speeds if s > 0.01]
            if non_zero_speeds:
                avg_speed = sum(non_zero_speeds) / len(non_zero_speeds)
                max_speed = max(self.speeds)
                print(f"   Average speed (moving): {self.format_speed(avg_speed)['kmh']:.2f} km/h")
                print(f"   Max speed: {self.format_speed(max_speed)['kmh']:.2f} km/h")
        print(" Consumer shutdown complete")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python3 live_speed_consumer.py <robot_id_to_monitor>")
        print("Example: python3 live_speed_consumer.py robot1")
        sys.exit(1)
    
    robot_to_monitor = sys.argv[1]
    consumer = LiveSpeedConsumer(target_robot_id=robot_to_monitor)
    consumer.run()