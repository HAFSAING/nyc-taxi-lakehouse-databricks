# Databricks notebook source
# MAGIC %sql
# MAGIC -- Free Edition : le catalogue par défaut s'appelle "workspace"
# MAGIC USE CATALOG workspace;
# MAGIC
# MAGIC CREATE SCHEMA IF NOT EXISTS nyc_bronze COMMENT 'Couche brute';
# MAGIC CREATE SCHEMA IF NOT EXISTS nyc_silver COMMENT 'Couche nettoyée';
# MAGIC CREATE SCHEMA IF NOT EXISTS nyc_gold   COMMENT 'Couche métier / agrégats';
# MAGIC
# MAGIC -- Volume = dossier de stockage pour les fichiers bruts
# MAGIC CREATE VOLUME IF NOT EXISTS nyc_bronze.raw COMMENT 'Fichiers sources NYC TLC';
# MAGIC
# MAGIC SHOW SCHEMAS;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.nyc_bronze.checkpoints
# MAGIC COMMENT 'Mémoire d''Auto Loader (fichiers déjà ingérés)';