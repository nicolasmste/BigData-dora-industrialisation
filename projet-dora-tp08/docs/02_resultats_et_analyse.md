# Résultats Observés et Analyse Technique — Projet DORA (TP 08)

Toutes les mesures ci-dessous proviennent de l'exécution réelle réalisée dans le conteneur Docker `tp-hadoop` (Hadoop 3.3.6, Spark 3.5.8, Hive 4.0.1, HBase 2.5.15) après application de l'ensemble des correctifs.

---

## 1. Résultats HDFS (Zones, compression Parquet et maîtrise des fichiers)

| Zone / Jeu de données | Chemin HDFS | Taille observée | Nombre de fichiers |
|---|---|---:|---:|
| `raw` | `/user/hadoop/datalake/raw/application_logs` | `293.5 M` | `90` CSV (90 partitions) |
| `reference` | `/user/hadoop/datalake/reference` (6 répertoires) | `6.1 K` | `6` CSV |
| `processed` (total) | `/user/hadoop/datalake/processed` | `84.9 M` | — |
| ↳ logs enrichis | `/user/hadoop/datalake/processed/logs/enriched_events_parquet` | **`82.6 M`** | **`90` fichiers Parquet** (~`1.0 M`/jour) |
| ↳ incidents quotidiens | `/user/hadoop/datalake/processed/incidents/daily_incidents_parquet` | `609.6 K` | `45` partitions actives (`56` incidents) |
| ↳ métriques apps | `/user/hadoop/datalake/processed/metrics/daily_app_metrics_parquet` | `840.2 K` | `90` partitions |
| ↳ métriques équipes | `/user/hadoop/datalake/processed/metrics/daily_team_metrics_parquet` | `572.0 K` | `90` partitions |
| ↳ export HBase | `/user/hadoop/datalake/processed/hbase_export/` | `331.2 K` | `10.9 K` + `320.3 K` |
| `audit` (total) | `/user/hadoop/datalake/audit` | `7.9 K` | `4.8 K` + `3.0 K` (+ `0` rejet) |

**Constat technique** :
- Le passage au partitionnement par `event_date` uniquement (`90` fichiers de `~1.0 M` au lieu de `1 080` fichiers de `~100 Ko`) combiné à `sortWithinPartitions("event_date", "app_id", "event_ts")` réduit le nombre de fichiers Parquet par **12×** tout en améliorant la compression : les `900 000` événements enrichis passent de `293.5 M` (CSV) à **`82.6 M`** (Parquet trié), soit une **réduction de `71.9 %`** de l'empreinte HDFS malgré l'ajout des colonnes d'enrichissement et de lineage.

---

## 2. Résultats Spark et Qualité des données

### Tests unitaires (`spark/tests/test_dora_pipeline.py`)
`python3 -m unittest discover` : **`Ran 4 tests in 52.394s — OK`** :
1. `test_quality_never_drops_null_severity_or_invalid_rows` : **OK** — vérifie sur `4` lignes (`1` valide, `1` à `severity=None`, `1` à latence négative, `1` à `app_id` inconnu) que `raw (4) == valid (1) + rejected (3)` et qu'aucune ligne `NULL` ne disparaît.
2. `test_statistical_incident_detection_flags_only_spike_day` : **OK** — vérifie sur 6 jours qu'une journée de pic (`25 %` d'erreurs vs `~5 %` habituel) est détectée (`SEV1`, `STATISTICAL_ERROR_SPIKE`), contrairement aux jours normaux.
3. `test_dynamic_partition_overwrite_preserves_other_dates` : **OK** — vérifie qu'une réécriture ciblée de `2025-12-02` avec `spark.sql.sources.partitionOverwriteMode=dynamic` laisse intacte la partition `2025-12-01`.
4. `test_full_scope_static_overwrite_removes_stale_incident_partitions` : **OK** — vérifie que `resolve_partition_overwrite_mode("ALL")` bascule sur `static` et supprime les anciennes partitions d'incidents obsolètes lors d'un relancement complet.

### Exécution YARN (`dora_pipeline_job.py`)
- **Application YARN** : `application_1796504277603_0021` (`run-20261205T220113Z`)
- **Durée** : `448.14 s` (7 min 28 s avec 1 executor de `512 Mo` / `1 vCore` sous Docker)
- **Statut** : `SUCCESS`
- **Volumétrie et contrôles qualité (`audit_execution_summary` & `audit_quality_checks`)** :
  - `raw_count` : `900 000` (`raw_non_empty` = **PASS**)
  - `valid_count` : `900 000` (`row_conservation_raw_eq_valid_plus_rejected` : écart = `0`, **PASS**)
  - `rejected_count` : `0` (`rejected_rows_count` = **PASS** — le jeu `datalake/` fourni est 100 % propre, donc `audit_rejected_logs` est vide en exécution réelle ; le routage des rejets et la non-perte de `severity=None` sont démontrés par `test_quality_never_drops_null_severity_or_invalid_rows`)
  - `sla_mismatch_count` : `0` (`sla_breach_formula_consistency` = **PASS**)
  - `incidents_detected_count` : **`56`** épisodes anormaux sur `1 080` couples `(jour, app)` (au lieu de `1 080` avec les anciens seuils fixes)
  - `critical_events_indexed_count` : `5 652` événements `ERROR` avec dépassement SLA sur les 7 derniers jours (`2026-02-22` à `2026-02-28`).

---

## 3. Résultats HiveQL (`dora_prod_hadoop`)

### Synchronisation HDFS ↔ Hive (`audit_hive_checks` & `DESCRIBE FORMATTED PARTITION`)
- `audit_hive_checks` compare dynamiquement le nombre de répertoires HDFS au résultat de `SHOW PARTITIONS raw_application_logs` : **`hdfs=90 matches hive=90` (`OK`)**.
- `DESCRIBE FORMATTED raw_application_logs PARTITION (year='2026', month='01', day='15')` pointe directement vers `hdfs://localhost:9000/user/hadoop/datalake/raw/application_logs/year=2026/month=01/day=15` (`numFiles = 1`, `totalSize = 3421160`).

### Volume quotidien sur les 90 jours (`processed_daily_app_metrics` & `raw_application_logs`)
- Sur `processed_daily_app_metrics` (`90 rows selected` sans `LIMIT`), chaque journée du `2025-12-01` au `2026-02-28` contient exactement **`10 000` événements**, avec entre `747` (`2025-12-18`) et `851` erreurs/jour (`2025-12-07`, `7.47 %` à `8.51 %`) et de `2 870` (`2025-12-30`) à `3 072` (`2025-12-31`) dépassements de SLA/jour (`873` erreurs max le `2025-12-29`).
- Sur `raw_application_logs` (`90 rows selected`), `COUNT(*)` retourne `10 001` lignes/jour sous Hive `TEXTFILE` (car `COUNT(*)` inclut la ligne d'en-tête CSV dans chaque partition, tandis que Spark `.option("header", True)` lit exactement `10 000` événements/jour).

### Applications les plus en erreur (`processed_daily_app_metrics`)

| `app_id` | Criticité | Événements | Erreurs | Taux d'erreur | Latence moy. (ms) |
|---|---|---:|---:|---:|---:|
| `payment-api` | critical | 74 785 | **6 247** | **8.35 %** | 250.16 |
| `ticketing-api` | medium | 74 972 | 6 222 | 8.30 % | 894.72 |
| `risk-engine` | critical | 75 596 | 6 084 | 8.05 % | 248.61 |
| `datalake-ingest` | high | 75 040 | 6 034 | 8.04 % | 494.89 |
| `fraud-detector` | high | 75 333 | 6 014 | 7.98 % | 497.39 |
| `notification-api` | medium | 74 929 | 5 959 | 7.95 % | 889.31 |
| `billing-worker` | high | 74 012 | 5 958 | 8.05 % | 497.01 |
| `auth-service` | critical | 74 514 | 5 875 | 7.88 % | 246.65 |
| `crm-sync` | low | 75 587 | 5 874 | 7.77 % | 1 474.52 |
| `metrics-api` | medium | 74 913 | 5 827 | 7.78 % | 889.92 |
| `mobile-backend` | high | 75 472 | 5 813 | 7.70 % | 494.78 |
| `identity-portal` | medium | 74 847 | 5 712 | 7.63 % | 880.13 |

### Dépassements SLA et disponibilité (`JOIN ref_sla_contracts`)

| `app_id` | `sla_ms` | Cible dispo. | Dépassements SLA | Taux SLA breach | Dispo. observée moy. | Jours hors cible |
|---|---:|---:|---:|---:|---:|---:|
| `mobile-backend` | 500 | 99.0 % | 22 679 | **30.05 %** | 92.29 % | 90 / 90 |
| `risk-engine` | 250 | 99.5 % | 22 592 | 29.89 % | 91.95 % | 90 / 90 |
| `ticketing-api` | 900 | 99.0 % | 22 405 | 29.88 % | 91.70 % | 90 / 90 |
| `metrics-api` | 900 | 99.0 % | 22 383 | 29.88 % | 92.22 % | 90 / 90 |
| `datalake-ingest` | 500 | 99.0 % | 22 394 | 29.84 % | 91.95 % | 90 / 90 |
| `fraud-detector` | 500 | 99.0 % | 22 399 | 29.73 % | 92.02 % | 90 / 90 |
| `payment-api` | 250 | 99.5 % | 22 193 | 29.68 % | 91.65 % | 90 / 90 |
| `billing-worker` | 500 | 99.0 % | 21 953 | 29.66 % | 91.95 % | 90 / 90 |
| `crm-sync` | 1500 | 99.0 % | 22 368 | 29.59 % | 92.24 % | 90 / 90 |
| `auth-service` | 250 | 99.5 % | 21 952 | 29.46 % | 92.11 % | 90 / 90 |
| `identity-portal` | 900 | 99.0 % | 22 041 | 29.45 % | 92.37 % | 90 / 90 |
| `notification-api` | 900 | 99.0 % | 21 790 | 29.08 % | 92.05 % | 90 / 90 |

### Indicateurs par équipe et budget DORA (`JOIN ref_teams + ref_team_budgets`)

| `team_id` | Domaine | Budget annuel (€) | Budget conformité (€) | Événements | Erreurs | SLA breaches | Taux erreur | Latence moy. (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `team_risk` | risk | 1 420 000 | 300 000 | 150 929 | 12 098 | **44 991** | 8.02 % | 372.77 |
| `team_data` | platform | 1 550 000 | 240 000 | 149 953 | 11 861 | 44 777 | 7.91 % | 692.19 |
| `team_support` | operations | 640 000 | 90 000 | 150 559 | 12 096 | 44 773 | 8.03 % | 1 185.93 |
| `team_mobile` | digital | 860 000 | 120 000 | 150 401 | 11 772 | 44 469 | 7.83 % | 691.29 |
| `team_payments` | finance | 1 250 000 | 180 000 | 148 797 | **12 205** | 44 146 | **8.20 %** | 372.94 |
| `team_identity` | security | 980 000 | 220 000 | 149 361 | 11 587 | 43 993 | 7.76 % | 564.13 |

### Échantillon des `56` incidents statistiques (`processed_daily_incidents`, z-score > 2.0)

| `event_date` | `incident_id` | Sévérité | Raison | Taux d'erreur (moy. / z) | Taux SLA (z) |
|---|---|---|---|---|---|
| `2026-02-24` | `INC-20260224-risk-engine` | `SEV1` | `STATISTICAL_ERROR_SPIKE` | `10.11 %` (moy `8.05 %` / **`z = 2.42`**) | `31.81 %` (`z = 1.23`) |
| `2026-02-16` | `INC-20260216-payment-api` | `SEV1` | `STATISTICAL_SLA_SPIKE` | `10.10 %` (moy `8.35 %` / `z = 1.61`) | `33.12 %` (**`z = 2.41`**) |
| `2026-02-07` | `INC-20260207-payment-api` | `SEV1` | `STATISTICAL_ERROR_SPIKE` | `10.75 %` (moy `8.35 %` / **`z = 2.20`**) | `30.31 %` (`z = 0.45`) |
| `2026-02-27` | `INC-20260227-identity-portal` | `SEV2` | `STATISTICAL_ERROR_SPIKE` | `9.47 %` (moy `7.63 %` / **`z = 2.14`**) | `31.06 %` (`z = 1.05`) |
| `2026-02-07` | `INC-20260207-datalake-ingest` | `SEV2` | `STATISTICAL_SLA_SPIKE` | `7.44 %` (moy `8.05 %` / `z = -0.59`) | `33.95 %` (**`z = 2.85`**) |

### Impact du Partition Pruning et du Predicate Pushdown (`EXPLAIN` Hive)

| Requête | Table et filtre | Estimation `TableScan` | Facteur de réduction |
|---|---|---|---|
| Sans filtre de partition | `raw_application_logs` (`WHERE severity='ERROR'`) | `1 089 781` lignes / **`376.80 Mo`** (`376798880` o) | Référence (1×) |
| Filtrée sur 1 jour (`raw`) | `raw_application_logs` (`year='2026', month='01', day='15'`) | `12 114` lignes / **`4.19 Mo`** (`4188944` o) | **~90× moins de données lues** |
| Partition pruning (`event_date`) + Parquet PPD (`app_id`) | `processed_enriched_events` (`event_date='2026-01-15'`, `app_id='payment-api'`) | `TableScan` 1 partition : `2 186` lignes / **`770.4 Ko`** (`770412` o) → `Filter Operator`: `5` lignes | **~489× moins au `TableScan`** (+ saut de row-groups Parquet via le tri sur `app_id`, qui n'est pas une colonne de partition) |

---

## 4. Résultats HBase (`dora_hadoop`)

La réinitialisation table par table (`disable` / `drop`) et le rechargement complet ont été validés en mode interactif (`docker exec -it`) grâce à `exec < /dev/null`, qui empêche le shell HBase d'attendre une saisie clavier après exécution d'un script (ainsi que sans prompt `y/n` de `disable_all`). La séquence `OPEN → INVESTIGATING → RESOLVED` sur `INC-20260227-identity-portal` est **simulée lors du chargement** (`02_load_from_spark.py`) pour démontrer le mécanisme `VERSIONS => 5`.

| Table HBase | Nombre de lignes | Exemple d'opération vérifiée | Latence observée |
|---|---:|---|---|
| `dora_hadoop:app_latest_status` | `12` | `get 'dora_hadoop:app_latest_status', 'payment-api'` | `0.9748 s` (1er appel JVM/meta) |
| `dora_hadoop:incidents` | **`56`** | `get '...:incidents', 'INC-20260227-identity-portal', {COLUMN=>'state:status', VERSIONS=>5}` (cycle simulé `OPEN` → `INVESTIGATING` → `RESOLVED`) | `0.0279 s` (`0.0750 s` ligne complète) |
| `dora_hadoop:recent_sla_breaches` | `5 652` | `scan` borné `STARTROW => 'payment-api#20260222#'`, `STOPROW => 'payment-api#20260229#'`, `LIMIT => 5` | `0.1784 s` |
| `dora_hadoop:request_lookup` | `5 652` | `get 'dora_hadoop:request_lookup', 'req-20260224-00000005'` (pointe vers `.../event_date=2026-02-24`) | `0.1248 s` |
| `dora_hadoop:audit_index` | `1` | `get 'dora_hadoop:audit_index', 'run-20261205T220113Z'` | `0.0840 s` |

---

## 5. Interprétation métier DORA

1. **Bruit statistique sur données synthétiques vs vraies pannes (`56` incidents)** : Dans ce jeu synthétique aléatoire et uniforme (~`92 %` de disponibilité moyenne, ~`8 %` d'erreurs, sans panne réelle injectée), un seuil `z ≥ 2` sur `3` indicateurs signale par pur hasard environ **`5 %` des couples jour × application** (`56 / 1 080`). Ces `56` détections reflètent le bruit statistique attendu : la méthode par baseline est pertinente car elle s'adapte au profil normal de chaque app ; sur des logs de production, une vraie panne donnerait un z-score beaucoup plus élevé, et passer `--z-threshold 3` ne laisserait presque rien ici.
2. **Pression budgétaire sur `team_payments` et `team_support`** : `team_payments` affiche le plus fort taux d'erreur (`8.20 %`, `payment-api` en tête avec `6 247` erreurs), tandis que `team_support` cumule un taux d'erreur élevé (`8.03 %`) avec le plus petit budget de conformité (`90 000 €`, `run_budget_ratio = 0.2812`).
3. **Traçabilité complète** : Un auditeur DORA peut partir d'un incident dans HBase (`INC-20260227-identity-portal`), suivre ses transitions d'état (`OPEN → INVESTIGATING → RESOLVED`), remonter au fichier Parquet journalier dans HDFS (`links:hdfs_evidence_path`), ou agréger la tendance sur `90` jours dans Hive via `processed_daily_app_metrics`.

---

## 6. Exécution sur le cluster du cours

La chaîne complète a aussi été relancée sur le cluster (5 workers YARN, file `students`), le 11 décembre 2026, avec le jeu de données Docker (le jeu propre au cluster n'est pas encore fourni : `<lien_donnees_tp08_cluster>` dans l'énoncé).

| Étape | Résultat |
|---|---|
| Tests unitaires | `4` tests OK sur la gateway |
| Spark | `application_1796666278043_0202` en `SUCCEEDED`, **7 min** (`08:55:59` → `09:02:58` UTC), mode cluster, `2` executors de `1 Go` |
| Qualité | `900 005` lignes lues = `900 000` valides + **`5` rejetées** |
| Incidents | `56`, dont `INC-20260224-risk-engine` avec les mêmes chiffres que sous Docker (`0.1011`, z = `2.42`) |
| Hive | base `dora_prod_marie_sainte_nicolas`, contrôle `hdfs=90 matches hive=90` (`OK`) |
| HBase | namespace `dora_marie_sainte_nicolas` : `12` / `56` / `5 652` / `5 652` / `1` lignes, `ImportTsv` sans ligne invalide (`Bad Lines=0`) |

Les `5` lignes rejetées ne viennent pas du jeu fourni : elles proviennent d'un ancien fichier du TP 6 resté dans la partition `year=2026/month=01/day=15` de l'espace HDFS étudiant. La règle qualité les écarte dans `audit/spark/rejected_logs_parquet`, et le décompte entrée = valides + rejets reste exact.

Trois adaptations ont été nécessaires par rapport à Docker :

1. **Mode cluster pour le job principal** : en mode client, l'ApplicationMaster ne parvenait pas à joindre le driver sur la gateway (`Attempted to request executors before the AM has registered`) et aucun executor n'était alloué. Avec `SPARK_DEPLOY_MODE=cluster`, le driver tourne dans YARN ; le résumé d'exécution se lit dans `yarn logs` et dans `audit/spark`.
2. **Tests en mode client forcé** : la configuration du cours impose `spark.submit.deployMode=cluster`, incompatible avec `local[2]` ; les tests fixent donc `spark.submit.deployMode=client`.
3. **Noms Hive et HBase normalisés** : un identifiant comme `marie-sainte.nicolas` contient `-` et `.`, interdits dans un nom de base Hive ou de namespace HBase ; les scripts les remplacent par `_`. L'export HBase, qui écrit des fichiers locaux, tourne en `local[2]` sur la gateway (`HBASE_EXPORT_MASTER`).
