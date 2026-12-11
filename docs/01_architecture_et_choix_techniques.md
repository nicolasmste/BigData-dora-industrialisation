# Architecture et Choix Techniques — Projet DORA (TP 08)

## 1. Architecture globale de la plateforme

Dans le contexte du règlement européen **DORA (UE 2022/2554)**, la plateforme implémente la couche **Cold Storage, Analytics & Fast Operational Lookup** :

```mermaid
flowchart LR
    RAW["HDFS /raw/application_logs<br/>(CSV partitionné year/month/day)"] --> SPARK["Apache Spark sur YARN<br/>(Validation, Enrichissement, KPIs, Incidents z>2)"]
    REF["HDFS /reference<br/>(6 référentiels CSV)"] --> SPARK
    SPARK -->|"Parquet partitionné event_date<br/>trié par app_id, event_ts"| PROC["HDFS /processed<br/>(enriched_events, daily_app/team_metrics, incidents)"]
    SPARK -->|"Parquet audit"| AUD["HDFS /audit/spark<br/>(rejected_logs, execution_summary, quality_checks)"]
    RAW --> HIVE["Apache Hive 4<br/>(15 tables externes + MSCK REPAIR)"]
    REF --> HIVE
    PROC --> HIVE
    AUD --> HIVE
    PROC -->|"ImportTsv + Shell"| HBASE["Apache HBase<br/>(5 tables d'accès rapide par clé)"]
    AUD -->|"Audit index"| HBASE
```

### Séparation des responsabilités

| Composant | Rôle exact dans DORA | Justification |
|---|---|---|
| **HDFS** | Source de vérité immuable (`raw`, `reference`, `processed`, `audit`) | Stockage distribué optimisé pour la rétention longue durée et les gros débits séquentiels. La zone `raw` n'est jamais écrasée ni modifiée par Spark. |
| **YARN** | Arbitrage CPU / RAM entre Spark, Hive (MR) et `ImportTsv` | Isolation et partage des ressources (`2048 Mo` / `2 vCores` sous Docker ; paramétrable en `2 × 1 Go` sur le cluster via `SPARK_EXECUTOR_INSTANCES=2 SPARK_EXECUTOR_MEMORY=1g`). |
| **Spark** | Ingestion structurée, contrôle qualité, jointures et agrégations | Exécution en DAG distribué avec Catalyst, broadcast des référentiels, persistance `MEMORY_AND_DISK` et réécriture dynamique de partition. |
| **Hive** | Entrepôt analytique SQL (`15` tables externes uniquement) | Expose les zones HDFS sans déplacer les fichiers (`Schema-on-Read`, `CREATE EXTERNAL TABLE`). |
| **HBase** | Couche d'accès rapide par clé / plage de clés (`0,63 %` du volume) | Répond aux lookups opérationnels en quelques millisecondes tout en pointant vers les preuves HDFS (`links:hdfs_evidence_path`). |

---

## 2. Organisation du Data Lake HDFS

Chemin racine : `/user/<identifiant>/datalake` (`/user/hadoop/datalake` sous Docker).

| Zone | Chemin HDFS | Format | Rôle et immuabilité |
|---|---|---|---|
| `raw` | `/user/hadoop/datalake/raw/application_logs/year=YYYY/month=MM/day=DD/` | CSV | Données brutes d'origine (`90` partitions, `293.5 Mo`). Lecture seule pour Spark et Hive. |
| `reference` | `/user/hadoop/datalake/reference/{applications,teams,team_budgets,services,sla_contracts,deployments}/` | CSV | `6` référentiels métiers et SLA (`6.1 Ko`). |
| `processed` | `/user/hadoop/datalake/processed/{logs,metrics,incidents,hbase_export}/` | Parquet | Données validées, enrichies et agrégées (`93.6 Mo`). |
| `audit` | `/user/hadoop/datalake/audit/{spark,hive}/` | Parquet / CSV | Rejets, résumés d'exécution, contrôles qualité Spark et contrôles de partitionnement Hive (`7.9 Ko`). |

---

## 3. Choix techniques Spark (`spark/`)

### Schémas explicites (`schemas.py`)
- **Décision** : Tous les datasets (`application_logs` à 30 colonnes et les 6 référentiels) sont lus avec des `StructType` explicites.
- **Justification** : Évite la passe supplémentaire coûteuse d'`inferSchema`, stabilise le contrat de données entre producteurs et consommateurs, et garantit le typage exact (`status_code: IntegerType`, `response_time_ms: IntegerType`, `bytes_in/out: LongType`, `is_sla_breach: BooleanType`, `annual_budget: LongType`).

### Enrichissement, broadcast et persistance (`transforms.py` & `dora_pipeline_job.py`)
- **Broadcast Join (`F.broadcast`)** : `LEFT JOIN` avec `F.broadcast(...)` sur les 6 référentiels (`6.1 Ko` au total). Évite un shuffle coûteux des `900 000` lignes de logs tout en conservant 100 % des événements (même orphelins de référentiel) pour le contrôle qualité.
- **`persist(StorageLevel.MEMORY_AND_DISK)`** : `valid_logs` et `rejected_logs` sont mis en cache car `valid_logs` alimente plusieurs sorties (comptage audit, `enriched_events`, `daily_app_metrics`, `daily_team_metrics`, `daily_incidents`, `app_latest_status`, `critical_sla_events`) sans recalculer tout le DAG depuis le CSV brut. `MEMORY_AND_DISK` protège les exécuteurs contraints (`512 Mo` en Docker) contre les `OOM` en débordant sur disque si besoin.
- **`spark.sql.shuffle.partitions=24`** : Sur `~90–300 Mo` de données, la valeur par défaut Spark (`200`) créerait trop de petites tâches et d'overhead de planification ; `24` partitions équilibrent le parallélisme et la taille des tâches sur un petit cluster.
- **Cohérence métier** : Recalcul systématique de `computed_sla_breach = (response_time_ms > sla_ms)` et vérification `sla_breach_mismatch` ainsi que `team_ref_mismatch`.

### Qualité sans perte silencieuse (`quality.py` & `dora_pipeline_job.py`)
- **Protection contre la logique ternaire SQL (`NULL`)** : En Spark SQL, une comparaison impliquant `NULL` (par exemple `severity IS NULL` dans `isin(...)`) retourne `NULL` et non `False`. Sans précaution, `filter(valid_condition)` et `filter(~valid_condition)` excluent tous deux la ligne, la faisant disparaître silencieusement.
  - Correctif : encapsulation par `F.coalesce(raw_valid_condition, F.lit(False))` et tests explicites `.isNull()` dans le routage `rejection_reason` et `team_ref_mismatch`.
- **Comptage indépendant de conservation** : `raw_count = raw_logs.count()` est mesuré directement à la source (`raw_logs`) et comparé à `valid_count + rejected_count`, rendant le contrôle `row_conservation_raw_eq_valid_plus_rejected` réellement discriminant. Validé par le test unitaire `test_quality_never_drops_null_severity_or_invalid_rows`.

### Partitionnement, Small Files Problem et réécriture incrémentale (`io.py` & `dora_pipeline_job.py`)
- **Partitionnement physique `partitionBy("event_date")` uniquement** :
  - Partitionner `enriched_events_parquet` par `(event_date, app_id)` produisait `1 080` petits fichiers d'environ `100 Ko` (loin d'un bloc HDFS de `128 Mo`, soit le *small files problem*).
  - Le choix retenu partitionne par `event_date` uniquement (`90` partitions = `90` fichiers Parquet d'environ `1.0 Mo` chacun), puis applique **`sortWithinPartitions("event_date", "app_id", "event_ts")`** (`event_date` doit venir en tête : sinon, à l'écriture, Spark remplace notre tri par un tri sur la seule colonne de partition et les fichiers ne sont plus triés par application) : les statistiques min/max et dictionnaires Parquet permettent ainsi de sauter les blocs ne contenant pas une `app_id` cible sans multiplier par `12` le nombre de fichiers HDFS et de métadonnées Hive.
- **Maîtrise du nombre de fichiers** : `.repartition(*partition_columns)` + `sortWithinPartitions` produit **exactement `1` fichier Parquet par partition physique**, sans passer par `coalesce(1)` sur l'ensemble des `900 000` lignes.
- **Compatibilité Hive 4 (`spark.sql.parquet.writeLegacyFormat=true`) & limite `--output-format orc`** : Garantit un format Parquet compatible avec Hive 4 (`INT96` / structures standard). Bien que `--output-format orc` soit proposé dans l'interface CLI Spark à titre démonstratif, le DDL Hive (`hive/01_ddl_external_tables.hql`) pointe vers les dossiers `*_parquet` (`STORED AS PARQUET`) afin d'éviter l'incompatibilité ORC/protobuf entre Spark et Hive 4 sur cette pile Docker (documentée au TP 06).
- **Réécriture ciblée vs complète (`spark.sql.sources.partitionOverwriteMode`)** : En mode `--process-date` ou `--year-month`, le mode `dynamic` ne remplace que les partitions recalculées afin de préserver les `89` autres jours. En revanche, lors d'un traitement complet (`scope == "ALL"`), Spark repasse explicitement en mode **`static`** (`resolve_partition_overwrite_mode`) afin de purger d'éventuelles partitions obsolètes (par exemple d'anciens incidents lors d'un changement de `--z-threshold`). Validé par `test_dynamic_partition_overwrite_preserves_other_dates` et `test_full_scope_static_overwrite_removes_stale_incident_partitions`.

### Détection statistique d'incidents (`metrics.py`)
- **Problème des seuils fixes sur ce jeu de données** : Les logs synthétiques présentent uniformément ~`8 %` d'erreurs et ~`92 %` de disponibilité chaque jour. Des seuils statiques (`availability < 99 %` ou `error_rate >= 8 %`) déclenchaient `1 080` incidents (100 % des couples `(jour, app)`), rendant l'alerte inexploitable.
- **Approche retenue (baseline par application)** : Calcul pour chaque application de sa moyenne et de son écart-type (`stddev_samp`) sur l'historique observé (`error_rate`, `sla_breach_rate`, `p95_response_time_ms`). Un incident n'est levé que si au moins un indicateur dépasse **`moyenne + 2.0 × écart-type`** (`error_z_score > 2.0`, `sla_z_score > 2.0` ou `p95_z_score > 2.0`, paramétrable via `--z-threshold`), avec repli sur seuils unitaires si le périmètre couvre moins de `3` jours. Validé par `test_statistical_incident_detection_flags_only_spike_day`.

---

## 4. Modélisation Hive (`hive/`)

- **Base dédiée** : `dora_prod_<user>` (`dora_prod_hadoop` sous Docker).
- **15 tables externes (`CREATE EXTERNAL TABLE`)** couvrant les 4 zones (`1` table `raw_application_logs`, `6` tables `ref_*`, `4` tables `processed_*`, `4` tables d'audit : `audit_execution_summary`, `audit_quality_checks`, `audit_rejected_logs`, `audit_hive_checks`). Un `DROP TABLE` préserve intactes les données HDFS.
- **Synchronisation des partitions et contrôle réel** : `MSCK REPAIR TABLE` recense automatiquement les `90` partitions de `raw_application_logs`, `processed_enriched_events` et `processed_daily_app_metrics`. Le script `scripts/03_setup_hive.sh` compare le nombre de dossiers HDFS (`hdfs dfs -ls`) au nombre retourné par `SHOW PARTITIONS` avant d'inscrire `OK` (ou `FAIL` en cas d'écart) dans `audit_hive_checks`.
- **Contournement Hive 4 MR en local** : `SET hive.auto.convert.join=false;` évite l'échec de `MapredLocalTask` lors des jointures avec les petits référentiels CSV sous Hive 4 / Java 11.

---

## 5. Modélisation HBase (`hbase/` & `scripts/04_load_hbase.sh`)

**HBase ne duplique pas les `900 000` logs** : il n'indexe que les états synthétiques, les `56` incidents statistiques et les `5 652` événements critiques récents (`0.63 %` du volume total).

| Table HBase (`dora_hadoop:...`) | Cas d'accès | RowKey choisie | Familles & versions | Liens vers HDFS / Hive |
|---|---|---|---|---|
| `app_latest_status` | Dernier statut connu d'une app (`GET`) | `<app_id>` | `meta` (1), `status` (10), `links` (1) | `links:hdfs_metrics_path`, `links:hive_table` |
| `incidents` | Recherche d'incident (`GET`) ou cycle de vie | `INC-<YYYYMMDD>-<app_id>` | `identity` (1), `state` (5), `metrics` (1), `links` (1), `audit` (5) | `links:hdfs_evidence_path` vers `enriched_events_parquet/event_date=<date>` |
| `recent_sla_breaches` | `ERROR + SLA breach` sur 7 jours (`SCAN` borné) | `<app_id>#<YYYYMMDD>#<reverse_ts>#<request_id>` | `event` (1), `tech` (1), `audit` (3) | `tech:source_file` vers le CSV `raw` |
| `request_lookup` | Lookup direct d'une requête critique (`GET`) | `<request_id>` | `ref` (1) | `ref:hdfs_processed_path`, `ref:event_rowkey` |
| `audit_index` | Preuve d'un run Spark par `run_id` (`GET`) | `<run_id>` | `run` (1), `counts` (1), `paths` (1) | `paths:execution_summary_hdfs`, `paths:quality_checks_hdfs` |

### Conception des RowKeys, robustesse & limites identifiées
1. **Exécution non interactive garantie (`04_load_hbase.sh`)** :
   - `exec < /dev/null` en début de script coupe l'entrée standard afin que `hbase shell` ne reste pas bloqué en attente clavier lors d'un lancement avec terminal interactif (`docker exec -it` ou `run_all_docker.sh`).
   - Au 2e lancement sur un namespace existant, `disable_all` / `drop_all` bloquent en attente d'une confirmation interactive (`y/n`) : le script exécute donc `disable` puis `drop` explicitement table par table puis `drop_namespace`.
2. **Évitement des points chauds (Hotspotting)** : Dans `recent_sla_breaches`, préfixer par `app_id` (et non la date) répartit les écritures sur les `12` applications et exploite les `SPLITS => ['billing-worker#', 'fraud-detector#', 'mobile-backend#', 'risk-engine#']`, tandis que `reverse_ts = 9999999999 - epoch` trie les plus récents en tête.
3. **Limites du modèle** :
   - Sur le conteneur Docker mono-RegionServer, les régions pré-découpées résident physiquement sur le même serveur.
   - `VERSIONS => 5` sur `state:status` trace jusqu'à 5 états ; dans `02_load_from_spark.py`, la séquence `OPEN → INVESTIGATING → RESOLVED` est une **transition simulée par le script de chargement** à des fins de démonstration technique du versionnement (elle ne remplace pas un véritable outil de ticketing ni un journal d'audit multi-annuel HDFS/Hive).
   - `recent_sla_breaches` et `request_lookup` nécessitent deux tables car une seule RowKey ne permet pas efficacement un scan par `(app_id, date)` et un `GET` direct par `request_id`.
