# Databricks notebook source
display(dbutils.fs.ls("/Volumes/workspace/nyc_bronze/raw/"))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Lire le fichier brute
# MAGIC

# COMMAND ----------

RAW = "/Volumes/workspace/nyc_bronze/raw"

df_trips_raw = spark.read.parquet(f"{RAW}/yellow_tripdata_2025-01.parquet")

print("Nombre de lignes :", df_trips_raw.count())
df_trips_raw.printSchema()
display(df_trips_raw.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Écrire la table Bronze des courses (Delta)

# COMMAND ----------

from pyspark.sql import functions as F

RAW        = "/Volumes/workspace/nyc_bronze/raw"
CHECKPOINT = "/Volumes/workspace/nyc_bronze/checkpoints/yellow_trips"

(spark.readStream
      .format("cloudFiles")
      .option("cloudFiles.format", "parquet")
      .option("cloudFiles.schemaLocation", CHECKPOINT)
      .option("pathGlobFilter", "yellow_tripdata_*.parquet")
      .load(RAW)
      .select("*", F.col("_metadata.file_path").alias("_source_file"))
      .withColumn("_ingestion_ts", F.current_timestamp())
 .writeStream
      .option("checkpointLocation", CHECKPOINT)
      .option("mergeSchema", "true")
      .trigger(availableNow=True)
      .toTable("workspace.nyc_bronze.yellow_trips")
 .awaitTermination())

print("✅ Lignes Bronze :", spark.table("workspace.nyc_bronze.yellow_trips").count())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Écrire la table Bronze des zones (CSV)

# COMMAND ----------

df_zones_bronze = (
    spark.read
         .option("header", "true")        # 1re ligne = noms de colonnes
         .option("inferSchema", "true")   # deviner les types
         .csv(f"{RAW}/taxi_zone_lookup.csv")
         .select("*", F.col("_metadata.file_path").alias("_source_file"))
         .withColumn("_ingestion_ts", F.current_timestamp())
)

(df_zones_bronze.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable("workspace.nyc_bronze.taxi_zones"))

display(spark.table("workspace.nyc_bronze.taxi_zones").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Vérifier en SQL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT _source_file, _ingestion_ts, COUNT(*) AS nb_lignes
# MAGIC FROM workspace.nyc_bronze.yellow_trips
# MAGIC GROUP BY ALL;

# COMMAND ----------

# MAGIC %md
# MAGIC ## # Les données réelles NYC Taxi ont été ingérées depuis une landing zone vers des tables Delta Bronze, sans transformation, avec des métadonnées d'audit. Elles sont gouvernées par Unity Catalog et accessibles en Python et en SQL.