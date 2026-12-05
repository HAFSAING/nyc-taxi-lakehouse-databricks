# NYC Taxi Data Lakehouse

Pipeline de données en architecture Medallion (Bronze, Silver, Gold) développé sur Databricks à partir des données publiques des taxis jaunes de New York (NYC Taxi & Limousine Commission). Le pipeline traite 7 millions de courses sur janvier et février 2025, de l'ingestion des fichiers bruts jusqu'à un tableau de bord analytique.

Projet réalisé dans le cadre du module DataOps, ENSA Al Hoceima.

## Sommaire

- [Architecture](#architecture)
- [Stack technique](#stack-technique)
- [Données sources](#données-sources)
- [Couche Bronze](#couche-bronze)
- [Couche Silver](#couche-silver)
- [Couche Gold](#couche-gold)
- [Orchestration](#orchestration)
- [Résultats](#résultats)
- [Structure du dépôt](#structure-du-dépôt)
- [Installation](#installation)

## Architecture

```mermaid
flowchart LR
    A[Fichiers NYC TLC<br/>Parquet, CSV] --> B[Volume raw]
    B -->|Auto Loader| C[Bronze]
    C -->|Nettoyage, enrichissement| D[Silver]
    D -->|Agrégation| E[Gold]
    E --> F[Dashboard]
```

| Couche | Schéma | Rôle |
|---|---|---|
| Landing | `nyc_bronze.raw` (volume) | Stockage des fichiers sources sans modification |
| Bronze | `nyc_bronze` | Copie fidèle de la source au format Delta, avec métadonnées d'audit |
| Silver | `nyc_silver` | Données validées, typées et enrichies ; lignes rejetées en quarantaine |
| Gold | `nyc_gold` | Tables agrégées orientées usage métier |

## Stack technique

| Composant | Technologie |
|---|---|
| Plateforme | Databricks (compute serverless) |
| Traitement | PySpark, Spark SQL |
| Format de stockage | Delta Lake |
| Gouvernance | Unity Catalog (catalogue, schémas, volumes, lineage) |
| Ingestion incrémentale | Auto Loader |
| Orchestration | Databricks Jobs |
| Visualisation | Databricks AI/BI Dashboards |

## Données sources

| Jeu de données | Format | Volume |
|---|---|---|
| [Yellow Taxi Trip Records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), janvier et février 2025 | Parquet | 7 052 769 lignes |
| Taxi Zone Lookup | CSV | 265 zones |

## Couche Bronze

Les fichiers de courses sont ingérés de manière incrémentale par Auto Loader. Seuls les fichiers correspondant au motif `yellow_tripdata_*.parquet` sont pris en compte, et un checkpoint garantit qu'un fichier n'est jamais traité deux fois. Aucune transformation n'est appliquée à ce stade.

Deux colonnes d'audit sont ajoutées à chaque ligne :

- `_source_file` : chemin du fichier d'origine
- `_ingestion_ts` : horodatage du chargement

| Fichier | Lignes |
|---|---|
| `yellow_tripdata_2025-01.parquet` | 3 475 226 |
| `yellow_tripdata_2025-02.parquet` | 3 577 543 |

## Couche Silver

### Profilage

Un profilage préalable de la couche Bronze a servi à définir les règles de qualité. Il a notamment montré que les 540 149 valeurs manquantes de `passenger_count` en janvier correspondent exactement aux courses de type de paiement 0 (Flex Fare). Ces lignes sont donc conservées.

### Règles de qualité

| Règle | Traitement |
|---|---|
| Doublons sur les colonnes clés | Suppression |
| Date de prise en charge hors du mois du fichier | Quarantaine |
| Durée nulle ou négative | Quarantaine |
| Distance nulle, négative ou supérieure à 100 miles | Quarantaine |
| Tarif ou montant total nul ou négatif | Quarantaine |
| Nombre de passagers égal à 0 | Remplacé par NULL |

Le mois de référence est extrait du nom du fichier source, ce qui rend la règle applicable à tout nouveau fichier sans modification du code.

| Mois | Lignes valides | Lignes en quarantaine |
|---|---|---|
| 2025-01 | 3 252 330 (93,6 %) | 222 895 |
| 2025-02 | 3 306 121 (92,4 %) | 271 422 |

Contrôle de réconciliation : Silver (6 558 451) + quarantaine (494 317) + doublon (1) = Bronze (7 052 769).

### Transformations

- Normalisation des noms de colonnes en `snake_case` et typage
- Colonnes calculées : durée, vitesse moyenne, taux de pourboire
- Dimensions temporelles : date, heure, jour de la semaine, week-end
- Traduction des codes de paiement en libellés
- Jointure avec la table des zones pour le départ et l'arrivée
- Indicateur `is_outlier` pour les courses de plus de 3 heures ou à plus de 80 mph, ajouté via `ALTER TABLE` et `UPDATE`

### Tables produites

| Table | Lignes |
|---|---|
| `nyc_silver.trips` | 6 558 451 |
| `nyc_silver.trips_quarantine` | 494 317 |
| `nyc_silver.taxi_zones` | 265 |

## Couche Gold

| Table | Granularité | Contenu |
|---|---|---|
| `daily_kpis` | Jour | Nombre de courses, chiffre d'affaires, ticket moyen, durée moyenne, taux de pourboire, taxe de congestion |
| `zone_kpis` | Zone de départ | Volume, chiffre d'affaires, ticket moyen, part des courses |
| `hourly_demand` | Jour de semaine et heure | Demande moyenne normalisée par nombre de jours, vitesse moyenne |
| `payment_mix` | Mode de paiement | Volume, part, chiffre d'affaires, pourboire moyen |

Les durées et vitesses moyennes excluent les valeurs aberrantes. Le taux de pourboire est calculé uniquement sur les paiements par carte, les pourboires en espèces n'étant pas enregistrés dans la source.

## Orchestration

Le pipeline est orchestré par un Job Databricks composé de trois tâches dépendantes :

```
01_bronze  ->  02_silver  ->  03_gold
```

Une tâche ne démarre que si la précédente a réussi. L'intégration d'un nouveau mois se limite au dépôt du fichier dans le volume et au lancement du Job.

| Exécution | Bronze | Silver | Gold | Total |
|---|---|---|---|---|
| Chargement initial (janvier) | 2 min 29 s | 46 s | 20 s | 3 min 36 s |
| Relance après ajout de février | 50 s | 59 s | 21 s | 2 min 13 s |

Lors d'une relance sans nouveau fichier, la couche Bronze reste inchangée, ce qui confirme l'idempotence de l'ingestion. Le lineage des tables, du volume source jusqu'au tableau de bord, est enregistré automatiquement par Unity Catalog.

## Résultats

Sur janvier et février 2025 : 6,56 millions de courses valides, 176 M$ de chiffre d'affaires et 3,44 M$ de taxe de congestion.

Principaux constats :

- La taxe de congestion de Manhattan apparaît dans les données à partir du 5 janvier 2025, date de son entrée en vigueur.
- L'aéroport JFK génère le chiffre d'affaires le plus élevé (10,9 M$ en janvier) avec seulement 4,1 % des courses, pour un ticket moyen de 80,9 $ contre environ 24 $ dans Midtown.
- La demande atteint son maximum entre 17 h et 19 h en semaine, période où la vitesse moyenne descend à environ 9 mph.
- L'activité baisse nettement pendant les fêtes de fin d'année et le jour de Martin Luther King (20 janvier).
- 74,5 % des courses sont réglées par carte bancaire.

| Tableau de bord | Job |
|---|---|
| ![Dashboard](docs/screenshots/dashboard.png) | ![Job](docs/screenshots/job.png) |

Lineage Unity Catalog :

![Lineage](docs/screenshots/lineage.png)

## Structure du dépôt

```
.
├── notebooks/
│   ├── 00_setup.py      Création des schémas et volumes
│   ├── 01_bronze.py     Ingestion Auto Loader et table des zones
│   ├── 02_silver.py     Profilage, règles de qualité, enrichissement
│   └── 03_gold.py       Tables agrégées
├── docs/
│   └── screenshots/
└── README.md
```

## Installation

1. Importer les notebooks dans un espace de travail Databricks.
2. Exécuter `00_setup` pour créer les schémas `nyc_bronze`, `nyc_silver`, `nyc_gold` et les volumes `raw` et `checkpoints`.
3. Télécharger les fichiers `yellow_tripdata_2025-01.parquet` et `taxi_zone_lookup.csv` depuis le site de la NYC TLC, puis les déposer dans `/Volumes/workspace/nyc_bronze/raw/`.
4. Créer un Job enchaînant `01_bronze`, `02_silver` et `03_gold` sur compute serverless.
5. Lancer le Job, puis construire le tableau de bord à partir des tables du schéma `nyc_gold`.

## Auteure

Hafsa El-Mahdi, élève ingénieure en Ingénierie des Données, ENSA Al Hoceima.
GitHub : [HAFSAING](https://github.com/HAFSAING)
