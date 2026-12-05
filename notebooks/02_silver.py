# Databricks notebook source
# MAGIC %md
# MAGIC Ce qu'on fait :
# MAGIC
# MAGIC Chaque colonne du résultat compte les lignes qui violent une règle métier :
# MAGIC une course ne peut pas finir avant d'avoir commencé ;
# MAGIC une distance ou un prix ne peut pas être négatif ;
# MAGIC les dates doivent tomber en janvier 2025.
# MAGIC COUNT(*) - COUNT(DISTINCT …) estime le nombre de doublons.
# MAGIC
# MAGIC Pourquoi : en entreprise, on ne nettoie jamais « au feeling ». Chaque règle de nettoyage doit être justifiée par un chiffre. Ce résultat devient ton rapport de qualité des données.

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   COUNT(*) AS total,
# MAGIC   SUM(CASE WHEN tpep_pickup_datetime <  '2025-01-01'
# MAGIC              OR tpep_pickup_datetime >= '2025-02-01' THEN 1 ELSE 0 END)        AS hors_janvier,
# MAGIC   SUM(CASE WHEN tpep_dropoff_datetime <= tpep_pickup_datetime THEN 1 ELSE 0 END) AS duree_negative_ou_nulle,
# MAGIC   SUM(CASE WHEN trip_distance <= 0  THEN 1 ELSE 0 END)                         AS distance_nulle_ou_neg,
# MAGIC   SUM(CASE WHEN trip_distance > 100 THEN 1 ELSE 0 END)                         AS distance_sup_100_miles,
# MAGIC   SUM(CASE WHEN fare_amount  <= 0   THEN 1 ELSE 0 END)                         AS tarif_nul_ou_neg,
# MAGIC   SUM(CASE WHEN total_amount <= 0   THEN 1 ELSE 0 END)                         AS total_nul_ou_neg,
# MAGIC   SUM(CASE WHEN passenger_count IS NULL THEN 1 ELSE 0 END)                     AS passagers_null,
# MAGIC   SUM(CASE WHEN passenger_count = 0     THEN 1 ELSE 0 END)                     AS passagers_zero,
# MAGIC   COUNT(*) - COUNT(DISTINCT VendorID, tpep_pickup_datetime, tpep_dropoff_datetime,
# MAGIC                    PULocationID, DOLocationID, total_amount)                    AS doublons_potentiels
# MAGIC FROM workspace.nyc_bronze.yellow_trips;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Vérifier les codes de paiement

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT payment_type, COUNT(*) AS nb
# MAGIC FROM workspace.nyc_bronze.yellow_trips
# MAGIC GROUP BY payment_type
# MAGIC ORDER BY nb DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC ## 🥈 Règles de qualité – Silver
# MAGIC
# MAGIC | Règle | Action | Justification (profilage) |
# MAGIC |---|---|---|
# MAGIC | Doublons exacts | Supprimer | 1 ligne |
# MAGIC | Date hors janvier 2025 | Rejeter → quarantaine | 22 lignes, hors périmètre |
# MAGIC | Durée ≤ 0 | Rejeter → quarantaine | 2 051 lignes, impossible |
# MAGIC | Distance ≤ 0 ou > 100 miles | Rejeter → quarantaine | 90 893 + 162 lignes, aberrant |
# MAGIC | Tarif ≤ 0 ou total ≤ 0 | Rejeter → quarantaine | 145 516 / 63 596 lignes, remboursements |
# MAGIC | Passagers NULL | Garder | 540 149 lignes = exactement les payment_type 0 (Flex Fare) |
# MAGIC ### | Passagers = 0 | Garder, remplacer par NULL | 24 656 lignes, saisie oubliée |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Étiqueter chaque ligne avec son problème

# COMMAND ----------

from pyspark.sql import functions as F

bronze = spark.table("workspace.nyc_bronze.yellow_trips")

# 1) Dédoublonnage
key_cols = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
            "PULocationID", "DOLocationID", "total_amount"]
df = bronze.dropDuplicates(key_cols)

# 2) Mois attendu, extrait du nom du fichier (ex. "2025-02")
df = df.withColumn("_file_month",
                   F.regexp_extract("_source_file", r"yellow_tripdata_(\d{4}-\d{2})", 1))

# 3) Raison du rejet (NULL = ligne valide)
df = df.withColumn(
    "_dq_issue",
    F.when(F.date_format("tpep_pickup_datetime", "yyyy-MM") != F.col("_file_month"), "hors_periode")
     .when(F.col("tpep_dropoff_datetime") <= F.col("tpep_pickup_datetime"),          "duree_invalide")
     .when((F.col("trip_distance") <= 0) | (F.col("trip_distance") > 100),           "distance_invalide")
     .when((F.col("fare_amount") <= 0) | (F.col("total_amount") <= 0),               "montant_invalide")
)

display(df.groupBy("_file_month", "_dq_issue").count().orderBy("_file_month", F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Enrichir les lignes valides (affichage seulement)

# COMMAND ----------

# --- Dimension zones (pour départ et arrivée) ---
zones = spark.table("workspace.nyc_bronze.taxi_zones")
pu = zones.select(F.col("LocationID").alias("pu_location_id"),
                  F.col("Borough").alias("pu_borough"), F.col("Zone").alias("pu_zone"))
do = zones.select(F.col("LocationID").alias("do_location_id"),
                  F.col("Borough").alias("do_borough"), F.col("Zone").alias("do_zone"))

# --- Traduction des codes de paiement ---
payment_labels = {0: "Flex Fare/Inconnu", 1: "Carte", 2: "Espèces",
                  3: "Sans frais", 4: "Litige", 5: "Inconnu", 6: "Annulé"}
payment_map = F.create_map([F.lit(x) for kv in payment_labels.items() for x in kv])

# --- Construction Silver ---
silver = (
    df.filter(F.col("_dq_issue").isNull())
      .select(
          F.col("VendorID").alias("vendor_id"),
          F.col("tpep_pickup_datetime").alias("pickup_ts"),
          F.col("tpep_dropoff_datetime").alias("dropoff_ts"),
          F.when(F.col("passenger_count") == 0, F.lit(None))
           .otherwise(F.col("passenger_count")).cast("int").alias("passenger_count"),
          "trip_distance",
          F.col("RatecodeID").cast("int").alias("rate_code_id"),
          F.col("PULocationID").alias("pu_location_id"),
          F.col("DOLocationID").alias("do_location_id"),
          F.col("payment_type").cast("int").alias("payment_type"),
          "fare_amount", "tip_amount", "tolls_amount", "total_amount",
          "congestion_surcharge", F.col("Airport_fee").alias("airport_fee"),
          "cbd_congestion_fee", "_source_file")
      # colonnes calculées
      .withColumn("trip_duration_min",
                  F.round(F.expr("timestampdiff(SECOND, pickup_ts, dropoff_ts)") / 60, 2))
      .withColumn("avg_speed_mph",
                  F.round(F.col("trip_distance") / (F.col("trip_duration_min") / 60), 2))
      .withColumn("pickup_date", F.to_date("pickup_ts"))
      .withColumn("pickup_hour", F.hour("pickup_ts"))
      .withColumn("pickup_day_name", F.date_format("pickup_ts", "EEEE"))
      .withColumn("is_weekend", F.dayofweek("pickup_ts").isin(1, 7))
      .withColumn("payment_label", payment_map[F.col("payment_type")])
      .withColumn("tip_pct", F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2))
      # jointures avec la dimension zones
      .join(pu, "pu_location_id", "left")
      .join(do, "do_location_id", "left")
      .withColumn("_silver_ts", F.current_timestamp())
)

print("Lignes Silver :", silver.count())
display(silver.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Écrire les tables Silver

# COMMAND ----------

def save(df_, table):
    (df_.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable(table))

# 1) Courses propres
save(silver, "workspace.nyc_silver.trips")

# 2) Quarantaine (lignes rejetées + raison)
quarantine = (df.filter(F.col("_dq_issue").isNotNull())
                .withColumn("_quarantine_ts", F.current_timestamp()))
save(quarantine, "workspace.nyc_silver.trips_quarantine")

# 3) Dimension zones nettoyée
zones_silver = zones.select(F.col("LocationID").alias("location_id"),
                            F.col("Borough").alias("borough"),
                            F.col("Zone").alias("zone"),
                            "service_zone")
save(zones_silver, "workspace.nyc_silver.taxi_zones")

print("✅ Silver écrit")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Réconciliation (pas encore lancée)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze'     AS couche, COUNT(*) AS nb FROM workspace.nyc_bronze.yellow_trips
# MAGIC UNION ALL SELECT 'silver',     COUNT(*) FROM workspace.nyc_silver.trips
# MAGIC UNION ALL SELECT 'quarantine', COUNT(*) FROM workspace.nyc_silver.trips_quarantine
# MAGIC UNION ALL SELECT 'zones',      COUNT(*) FROM workspace.nyc_silver.taxi_zones;

# COMMAND ----------

# MAGIC %md
# MAGIC ## contrôle des durées, des vitesses et des zones

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC   ROUND(AVG(trip_duration_min), 1)                                    AS duree_moy_min,
# MAGIC   ROUND(PERCENTILE(trip_duration_min, 0.5), 1)                        AS duree_mediane,
# MAGIC   SUM(CASE WHEN trip_duration_min > 180 THEN 1 ELSE 0 END)            AS duree_sup_3h,
# MAGIC   ROUND(PERCENTILE(avg_speed_mph, 0.5), 1)                            AS vitesse_mediane_mph,
# MAGIC   SUM(CASE WHEN avg_speed_mph > 80 THEN 1 ELSE 0 END)                 AS vitesse_sup_80mph,
# MAGIC   SUM(CASE WHEN pu_zone IS NULL OR do_zone IS NULL THEN 1 ELSE 0 END) AS zones_non_trouvees
# MAGIC FROM workspace.nyc_silver.trips;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Ajouter un flag avec les commandes Delta

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE workspace.nyc_silver.trips ADD COLUMN is_outlier BOOLEAN;
# MAGIC
# MAGIC UPDATE workspace.nyc_silver.trips
# MAGIC SET is_outlier = (trip_duration_min > 180 OR avg_speed_mph > 80);
# MAGIC
# MAGIC SELECT is_outlier, COUNT(*) AS nb
# MAGIC FROM workspace.nyc_silver.trips
# MAGIC GROUP BY is_outlier;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Voir l'historique Delta (time travel)

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.nyc_silver.trips;

# COMMAND ----------

# MAGIC %md
# MAGIC %md
# MAGIC # 🥈 Silver – Récap
# MAGIC
# MAGIC **Objectif :** nettoyer et enrichir les données Bronze sans perte.
# MAGIC
# MAGIC | Étape | Action | Résultat |
# MAGIC |---|---|---|
# MAGIC | Profilage | Mesurer les anomalies | 6,4 % de lignes invalides |
# MAGIC | Règles | Dates, durée, distance, montants | chaque règle justifiée par un chiffre |
# MAGIC | Nettoyage | Dédoublonnage + quarantaine | 3 252 330 lignes valides |
# MAGIC | Enrichissement | Durée, vitesse, heure, paiement, zones | données prêtes pour l'analyse |
# MAGIC | Réconciliation | Silver + quarantaine + doublon = Bronze | 0 perte ✅ |
# MAGIC | Outliers | Flag `is_outlier` (Delta `UPDATE`) | 2 133 lignes marquées |
# MAGIC | Historique | `DESCRIBE HISTORY` | 3 versions (time travel) |
# MAGIC
# MAGIC **Tables :** `trips` (3 252 330) · `trips_quarantine` (222 895) · `taxi_zones` (265)
# MAGIC
# MAGIC **Constat clé :** les passagers NULL correspondent exactement aux lignes `payment_type = 0` (Flex Fare).

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze'     AS couche, COUNT(*) AS nb FROM workspace.nyc_bronze.yellow_trips
# MAGIC UNION ALL SELECT 'silver',     COUNT(*) FROM workspace.nyc_silver.trips
# MAGIC UNION ALL SELECT 'quarantine', COUNT(*) FROM workspace.nyc_silver.trips_quarantine
# MAGIC UNION ALL SELECT 'zones',      COUNT(*) FROM workspace.nyc_silver.taxi_zones;