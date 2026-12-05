# Databricks notebook source
# MAGIC %md
# MAGIC ## Table Gold daily_kpis

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.nyc_gold.daily_kpis AS
# MAGIC SELECT
# MAGIC   pickup_date,
# MAGIC   date_format(pickup_date, 'EEEE')                                   AS day_name,
# MAGIC   COUNT(*)                                                           AS nb_trips,
# MAGIC   ROUND(SUM(total_amount), 2)                                        AS revenue_total,
# MAGIC   ROUND(AVG(total_amount), 2)                                        AS avg_ticket,
# MAGIC   ROUND(AVG(trip_distance), 2)                                       AS avg_distance_miles,
# MAGIC   ROUND(AVG(CASE WHEN NOT is_outlier THEN trip_duration_min END), 1) AS avg_duration_min,
# MAGIC   ROUND(AVG(CASE WHEN payment_type = 1 THEN tip_pct END), 1)         AS avg_tip_pct_card,
# MAGIC   ROUND(SUM(cbd_congestion_fee), 2)                                  AS cbd_fee_total
# MAGIC FROM workspace.nyc_silver.trips
# MAGIC GROUP BY pickup_date;
# MAGIC
# MAGIC SELECT * FROM workspace.nyc_gold.daily_kpis ORDER BY pickup_date;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table zone_kpis (les zones les plus rentables)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.nyc_gold.zone_kpis AS
# MAGIC SELECT
# MAGIC   pu_borough,
# MAGIC   pu_zone,
# MAGIC   COUNT(*)                                             AS nb_trips,
# MAGIC   ROUND(SUM(total_amount), 2)                          AS revenue_total,
# MAGIC   ROUND(AVG(total_amount), 2)                          AS avg_ticket,
# MAGIC   ROUND(AVG(trip_distance), 2)                         AS avg_distance_miles,
# MAGIC   ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2)   AS pct_trips
# MAGIC FROM workspace.nyc_silver.trips
# MAGIC GROUP BY pu_borough, pu_zone;
# MAGIC
# MAGIC SELECT * FROM workspace.nyc_gold.zone_kpis
# MAGIC ORDER BY revenue_total DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## hourly_demand

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.nyc_gold.hourly_demand AS
# MAGIC SELECT
# MAGIC   pickup_day_name                                                AS day_name,
# MAGIC   dayofweek(pickup_date)                                         AS day_num,
# MAGIC   pickup_hour,
# MAGIC   COUNT(*)                                                       AS nb_trips,
# MAGIC   ROUND(COUNT(*) / COUNT(DISTINCT pickup_date), 0)               AS avg_trips_per_day,
# MAGIC   ROUND(AVG(CASE WHEN NOT is_outlier THEN avg_speed_mph END), 1) AS avg_speed_mph
# MAGIC FROM workspace.nyc_silver.trips
# MAGIC GROUP BY ALL;
# MAGIC
# MAGIC SELECT * FROM workspace.nyc_gold.hourly_demand
# MAGIC ORDER BY avg_trips_per_day DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Table payment_mix (modes de paiement)

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE workspace.nyc_gold.payment_mix AS
# MAGIC SELECT
# MAGIC   payment_type,
# MAGIC   payment_label,
# MAGIC   COUNT(*)                                            AS nb_trips,
# MAGIC   ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2)  AS pct_trips,
# MAGIC   ROUND(SUM(total_amount), 2)                         AS revenue_total,
# MAGIC   ROUND(AVG(total_amount), 2)                         AS avg_ticket,
# MAGIC   ROUND(AVG(tip_amount), 2)                           AS avg_tip
# MAGIC FROM workspace.nyc_silver.trips
# MAGIC GROUP BY payment_type, payment_label;
# MAGIC
# MAGIC SELECT * FROM workspace.nyc_gold.payment_mix ORDER BY nb_trips DESC;