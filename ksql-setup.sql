SET 'auto.offset.reset' = 'earliest';

-- Define input stream for odometry data
CREATE STREAM ros_filtered_odom_stream (
  robot_id VARCHAR KEY,  
  timestamp BIGINT,
  position_x DOUBLE,
  position_y DOUBLE,
  position_z DOUBLE,
  source_topic VARCHAR
) WITH (
  KAFKA_TOPIC='ros_filtered_odom',
  VALUE_FORMAT='JSON',
  TIMESTAMP='timestamp'
);

-- Create table storing only the latest position for each robot
-- This serves as the "previous" point for the next calculation
CREATE TABLE robot_previous_position WITH (
  KAFKA_TOPIC='ROBOT_PREVIOUS_POSITION',
  VALUE_FORMAT='JSON'
) AS
SELECT
  robot_id,
  LATEST_BY_OFFSET(timestamp) AS prev_timestamp,
  LATEST_BY_OFFSET(position_x) AS prev_x,
  LATEST_BY_OFFSET(position_y) AS prev_y,
  LATEST_BY_OFFSET(position_z) AS prev_z
FROM ros_filtered_odom_stream
GROUP BY robot_id
EMIT CHANGES;

-- Join the stream (current data) with the table (previous data) to calculate speed
CREATE STREAM ros_calculated_speed_stream WITH (
  KAFKA_TOPIC='ros_calculated_speed',
  VALUE_FORMAT='JSON',
  PARTITIONS=2,
  RETENTION_MS=604800000
) AS
SELECT
  s.robot_id AS source_topic,
  s.timestamp AS timestamp,
  s.position_x AS position_x,
  s.position_y AS position_y,
  s.position_z AS position_z,
  
  -- This compares current (s) and previous (t)
  (s.timestamp - t.prev_timestamp) / 1000.0 AS time_delta_s,
  
  SQRT(
      POWER(s.position_x - t.prev_x, 2) +
      POWER(s.position_y - t.prev_y, 2) +
      POWER(s.position_z - t.prev_z, 2)
  ) AS distance_m,

  CASE
      WHEN (s.timestamp - t.prev_timestamp) > 1 THEN
          SQRT(
              POWER(s.position_x - t.prev_x, 2) +
              POWER(s.position_y - t.prev_y, 2) +
              POWER(s.position_z - t.prev_z, 2)
          ) / ((s.timestamp - t.prev_timestamp) / 1000.0)
      ELSE CAST(0.0 AS DOUBLE)
  END AS speed_mps
  
-- Join the stream of NEW messages...
FROM ros_filtered_odom_stream s
-- with the table of PREVIOUS messages
LEFT JOIN robot_previous_position t ON s.robot_id = t.robot_id
-- Only emit if a "previous" message exists
WHERE t.prev_timestamp IS NOT NULL
EMIT CHANGES;