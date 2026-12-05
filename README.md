# 🚕 NYC Taxi Data Lakehouse – Architecture Medallion sur Databricks

Pipeline de données de bout en bout (**Bronze → Silver → Gold**) construit sur **Databricks Free Edition** à partir de **données réelles** : les courses de taxis jaunes de New York (NYC TLC), soit **plus de 7 millions de lignes** sur janvier et février 2025.

> Projet réalisé dans le cadre du module DataOps (projet n°38 : *Data Lakehouse avec architecture Medallion*), ENSA Al Hoceima.

---

## 🎯 Objectifs

- Construire un **Lakehouse** en couches Bronze / Silver / Gold avec **Delta Lake**
- Appliquer des **règles de qualité justifiées** et tracer les lignes rejetées (quarantaine)
- Produire des **tables métier** et un **dashboard** analytique
- **Automatiser** le pipeline (Job orchestré) avec un **chargement incrémental** (Auto Loader)

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A["Fichiers NYC TLC<br/>Parquet + CSV"] -->|upload| B["Volume raw<br/>landing zone"]
    B -->|Auto Loader| C["🥉 Bronze<br/>yellow_trips<br/>taxi_zones"]
    C -->|nettoyage + enrichissement| D["🥈 Silver<br/>trips<br/>trips_quarantine<br/>taxi_zones"]
    D -->|agrégations| E["🥇 Gold<br/>daily_kpis · zone_kpis<br/>hourly_demand · payment_mix"]
    E --> F["📊 Dashboard Databricks"]
```

Orchestration : **Databricks Job** `bronze → silver → gold` (DAG, compute serverless).

---

## 🧰 Stack technique

| Domaine | Outils |
|---|---|
| Plateforme | Databricks Free Edition (serverless) |
| Traitement | PySpark, Spark SQL |
| Stockage | Delta Lake, Unity Catalog (catalogue, schémas, volumes) |
| Ingestion incrémentale | Auto Loader (`cloudFiles`, checkpoints, `availableNow`) |
| Orchestration | Databricks Jobs (DAG à 3 tâches) |
| Visualisation | Databricks AI/BI Dashboards |

---

## 📂 Données

| Source | Contenu | Volume |
|---|---|---|
| [NYC TLC – Yellow Taxi Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | courses (janv. + févr. 2025), Parquet | 7 052 769 lignes |
| Taxi Zone Lookup | 265 zones (borough, nom de zone), CSV | 265 lignes |

---

## 🥉 Couche Bronze – Ingestion brute

- Ingestion **incrémentale** des fichiers `yellow_tripdata_*.parquet` avec **Auto Loader**
- Aucune transformation : copie fidèle de la source
- Colonnes d'audit : `_source_file` (lineage) et `_ingestion_ts`
- **Idempotence vérifiée** : relancer le pipeline n'ajoute aucun doublon (checkpoint)

| Fichier | Lignes |
|---|---|
| yellow_tripdata_2025-01.parquet | 3 475 226 |
| yellow_tripdata_2025-02.parquet | 3 577 543 |

---

## 🥈 Couche Silver – Qualité et enrichissement

### Règles de qualité (justifiées par profilage)

| Règle | Action |
|---|---|
| Doublons exacts | suppression |
| Course hors du mois du fichier | quarantaine |
| Durée ≤ 0 | quarantaine |
| Distance ≤ 0 ou > 100 miles | quarantaine |
| Tarif ≤ 0 ou total ≤ 0 | quarantaine |
| Passagers = 0 | remplacés par NULL |

🔎 **Constat de profilage :** les 540 149 valeurs `passenger_count` NULL de janvier correspondent **exactement** aux courses `payment_type = 0` (Flex Fare). Les valeurs manquantes dépendent de la source et ne sont pas aléatoires : elles sont conservées.

### Résultat

| Mois | Valides | Rejetées |
|---|---|---|
| 2025-01 | 3 252 330 (93,6 %) | 222 895 |
| 2025-02 | 3 306 121 (92,4 %) | 271 422 |

**Réconciliation ✅** : `Silver (6 558 451) + Quarantaine (494 317) + Doublon (1) = Bronze (7 052 769)`, donc aucune perte silencieuse.

### Enrichissements
- Renommage en `snake_case`, typage
- Indicateurs : `trip_duration_min`, `avg_speed_mph`, `tip_pct`
- Axes temporels : `pickup_date`, `pickup_hour`, `pickup_day_name`, `is_weekend`
- Libellés de paiement (`payment_label`)
- Double jointure avec les zones (départ / arrivée, *role-playing dimension*)
- Flag `is_outlier` (durée > 3 h ou vitesse > 80 mph) ajouté via Delta `ALTER` + `UPDATE`

### Fonctionnalités Delta Lake utilisées
`ALTER TABLE ADD COLUMN` · `UPDATE` · `DESCRIBE HISTORY` · time travel (`VERSION AS OF`)

---

## 🥇 Couche Gold – Tables métier

| Table | Question métier |
|---|---|
| `daily_kpis` | Activité et chiffre d'affaires par jour |
| `zone_kpis` | Zones les plus rentables |
| `hourly_demand` | Demande moyenne par jour de semaine × heure (normalisée) |
| `payment_mix` | Répartition des modes de paiement |

---

## 📊 Insights clés (janvier 2025)

- 🚦 La **taxe de congestion de Manhattan** apparaît dans les données à partir du **5 janvier 2025**, date de son entrée en vigueur. Elle représente 1,6 M$ en janvier et 3,44 M$ cumulés sur 2 mois.
- ✈️ **JFK** est la 1re zone en chiffre d'affaires (10,9 M$) avec seulement 4,1 % des courses (ticket moyen de 80,9 $ contre environ 24 $ à Midtown).
- 🕔 Les pics de demande se situent **à 17–18 h en semaine**, au moment où la vitesse moyenne est la plus basse (≈ 9 mph, congestion).
- 📅 L'activité suit le calendrier social : creux pendant les fêtes et le **jour de Martin Luther King** (20 janvier), pics du jeudi au samedi.
- 💳 **74,5 %** des courses sont payées par carte. Les pourboires en espèces ne sont pas enregistrés (0 $), donc le taux de pourboire est calculé sur les paiements par carte uniquement.

---

## ⚙️ Orchestration et incrémental

- **Job** `nyc_taxi_medallion_pipeline` : `bronze → silver → gold` (dépendances : une tâche ne démarre que si la précédente a réussi)
- **Ajouter un mois** = déposer le fichier dans le Volume, puis lancer le Job. Aucun code n'est à modifier.
- **Lineage** tracé automatiquement par Unity Catalog

| Run | bronze | silver | gold | Total |
|---|---|---|---|---|
| Janvier (chargement initial) | 2 min 29 s | 46 s | 20 s | 3 min 36 s |
| Relance après ajout de février | 50 s* | 59 s | 21 s | 2 min 13 s |

\* *Fichiers déjà ingérés et ignorés grâce au checkpoint d'Auto Loader.*

---

## 📁 Structure du dépôt

```
├── notebooks/
│   ├── 00_setup        # catalogue, schémas, volumes
│   ├── 01_bronze       # ingestion Auto Loader + zones
│   ├── 02_silver       # profilage, règles, quarantaine, enrichissement
│   └── 03_gold         # tables métier
├── docs/screenshots/   # dashboard, job, lineage
└── README.md
```

---

## ▶️ Reproduire le projet

1. Créer un compte **Databricks Free Edition**
2. Exécuter `00_setup` (schémas `nyc_bronze`, `nyc_silver`, `nyc_gold` et volumes `raw`, `checkpoints`)
3. Télécharger `yellow_tripdata_2025-01.parquet` et `taxi_zone_lookup.csv`, puis les déposer dans `/Volumes/workspace/nyc_bronze/raw/`
4. Créer un Job avec 3 tâches notebook : `01_bronze → 02_silver → 03_gold` (serverless)
5. Lancer le Job, puis créer le dashboard sur les tables `nyc_gold.*`

---

## 📸 Captures

| Dashboard | Job (DAG) |
|---|---|
| ![Dashboard](docs/screenshots/dashboard.png) | ![Job](docs/screenshots/job.png) |

---

## 👩‍💻 Auteure

**Hafsa El-Mahdi** – Élève ingénieure en Ingénierie des Données, ENSA Al Hoceima
GitHub : [@HAFSAING](https://github.com/HAFSAING)
