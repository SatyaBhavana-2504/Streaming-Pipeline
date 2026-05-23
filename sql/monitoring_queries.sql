-- =============================================================
-- Streaming Pipeline — SQL Monitoring Queries
-- Run in Microsoft Fabric SQL Analytics Endpoint after pipeline runs
-- =============================================================

-- 1. Latest window aggregations per device
SELECT
    device_id,
    window_start,
    window_end,
    event_count,
    avg_temperature,
    avg_humidity,
    max_temperature
FROM streaming_sensor_agg
ORDER BY window_start DESC, device_id
LIMIT 40;


-- 2. Devices with highest average temperature
SELECT
    device_id,
    ROUND(AVG(avg_temperature), 2)  AS overall_avg_temp,
    MAX(max_temperature)             AS peak_temperature,
    SUM(event_count)                 AS total_events
FROM streaming_sensor_agg
GROUP BY device_id
ORDER BY overall_avg_temp DESC;


-- 3. Events per 5-minute window (throughput check)
SELECT
    window_start,
    SUM(event_count)  AS total_events_in_window,
    COUNT(device_id)  AS devices_active
FROM streaming_sensor_agg
GROUP BY window_start
ORDER BY window_start;


-- 4. Alert summary
SELECT
    alert_reason,
    COUNT(*)                           AS alert_count,
    ROUND(AVG(temperature), 2)         AS avg_temp_at_alert,
    ROUND(MAX(temperature), 2)         AS max_temp_at_alert
FROM streaming_sensor_alerts
GROUP BY alert_reason;


-- 5. Most frequently alerting devices
SELECT
    device_id,
    alert_reason,
    COUNT(*) AS alert_count
FROM streaming_sensor_alerts
GROUP BY device_id, alert_reason
ORDER BY alert_count DESC
LIMIT 10;


-- 6. Row count in both output tables (pipeline health check)
SELECT 'streaming_sensor_agg'    AS table_name, COUNT(*) AS rows FROM streaming_sensor_agg
UNION ALL
SELECT 'streaming_sensor_alerts', COUNT(*) FROM streaming_sensor_alerts;
