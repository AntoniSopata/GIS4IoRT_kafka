# Usage

git clone https://github.com/AntoniSopata/GIS4IoRT_kafka

cd GIS4IoRT_kafka

docker compose pull

docker compose up -d --build

# Terminal 1: ROS Bridge

docker compose exec -it ros2_bridge /bin/bash -c "source /opt/ros/humble/setup.bash && python3 /scripts/ros2_live_bridge.py"

# Terminal 2: ROS Bag Player

docker compose exec -it ros2_bridge /bin/bash -c "source /opt/ros/humble/setup.bash && ros2 bag play /bags/rorbots_follower_leader_parcelle_1MONT_ros2"

# Monitoring Terminals

## Live Speed

docker compose exec -it python-env python3 /scripts/live_speed_consumer.py leader

docker compose exec -it python-env python3 /scripts/live_speed_consumer.py follower

## Collision Prevention

docker compose exec -it python-env python3 /scripts/prevent_collision_consumer.py

## Geofence

docker compose exec -it python-env python3 /scripts/geofence_consumer.py

## Historical Speed

docker compose exec -it python-env python3 /scripts/past_speed_consumer.py leader 1 2

docker compose exec -it python-env python3 /scripts/past_speed_consumer.py follower 1 2

# Shutdown

docker compose down -v