-- KPI dashboard queries for the NOC (network operations centre) view.
-- Source: gold_network_availability_kpi. 100% synthetic.
-- Parameterize catalog/schema when running: replace :catalog / :schema.

-- 1. Network availability % by region over time
SELECT event_hour, region, avg_availability_pct
FROM `:catalog`.`:schema`.gold_network_availability_kpi
ORDER BY event_hour, region;

-- 2. Average latency by region (the KPI the incident breaks, goes NULL)
SELECT event_hour, region, avg_latency_ms
FROM `:catalog`.`:schema`.gold_network_availability_kpi
ORDER BY event_hour, region;

-- 3. Sites reporting per region per hour (collapses during incident)
SELECT event_hour, region, sites_reporting
FROM `:catalog`.`:schema`.gold_network_availability_kpi
ORDER BY event_hour, region;

-- 4. Latest-hour NOC summary tile
SELECT region,
       avg_availability_pct,
       avg_latency_ms,
       avg_packet_loss_pct,
       total_active_users,
       sites_reporting
FROM `:catalog`.`:schema`.gold_network_availability_kpi
WHERE event_hour = (SELECT MAX(event_hour) FROM `:catalog`.`:schema`.gold_network_availability_kpi)
ORDER BY region;
