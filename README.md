# Projet 08 - Industrialisation DORA (Docker & Cluster Hadoop)

Ce dossier contient l'implémentation complète et reproductible du **Projet 08 - Industrialisation du fil rouge DORA** (HDFS, Spark, Hive, HBase) à partir du jeu de données `datalake/` fourni (`900 000` événements sur `90` jours du `2025-12-01` au `2026-02-28`, et `6` référentiels).

## Structure du projet

```text
08-dora-industrialisation/
├── README.md                          # Guide d'exécution et vue d'ensemble
├── .gitignore
├── datalake/                          # Données du cours, NON versionnées (à copier, voir ci-dessous)
├── spark/
│   ├── jobs/dora_pipeline_job.py      # Point d'entrée spark-submit
│   ├── src/dora_pipeline/
│   │   ├── schemas.py                 # Schémas explicites (logs + 6 référentiels)
│   │   ├── io.py                      # Lecture HDFS / écriture Parquet/ORC triée et partitionnée
│   │   ├── transforms.py              # Enrichissement, lineage et jointures broadcast
│   │   ├── quality.py                 # Règles qualité (garde NULL via coalesce) et rejets audit/
│   │   ├── metrics.py                 # KPIs apps/équipes, anomalies statistiques z>2, exports HBase
│   │   └── audit.py                   # Résumé d'exécution et contrôles qualité
│   └── tests/test_dora_pipeline.py    # 4 tests unitaires PySpark (qualité NULL, incidents z-score, overwrite dynamic/static)
├── hive/
│   ├── 01_ddl_external_tables.hql     # Base dora_prod_<user> + 15 tables externes + MSCK REPAIR
│   └── 02_queries_dora.hql            # Requêtes analytiques DORA + comparaisons EXPLAIN + DESCRIBE PARTITION
├── hbase/
│   ├── 01_schema.hbase                # Namespace dora_<user> + 5 tables d'accès rapide
│   ├── 02_load_from_spark.py          # Extraction Spark -> commandes HBase shell & TSV ImportTsv
│   └── 03_queries_demo.hbase          # Démonstration GET, SCAN borné, VERSIONS et COUNT
├── scripts/
│   ├── 01_ingest_hdfs.sh              # Création des zones HDFS et chargement raw/reference
│   ├── 02_run_spark.sh                # Tests unitaires + packaging zip + spark-submit YARN
│   ├── 03_setup_hive.sh               # DDL Hive, audit check et requêtes analytiques
│   ├── 04_load_hbase.sh               # Reset non interactif, schéma HBase, ImportTsv, shell puts et démo
│   └── run_all_docker.sh              # Exécution complète de bout en bout
└── docs/
    ├── 00_enonce.md                   # Énoncé officiel du projet
    ├── 01_architecture_et_choix_techniques.md
    ├── 02_resultats_et_analyse.md
    └── presentation_dora.pdf          # Support de la soutenance
```

> **Données** : le dossier `datalake/` (295 Mo) n'est pas versionné. Avant de lancer le projet, copier le `datalake/` fourni dans `tp/08-dora-industrialisation/` du dépôt du cours à la racine de ce projet, sans le modifier.

## Relancer le projet sur Docker (`tp-hadoop`)

1. Démarrer l'environnement Hadoop tout-en-un depuis `tp/01-big-data-hadoop/` du dépôt du cours :

```bash
cd <depot-du-cours>/tp/01-big-data-hadoop
docker compose up -d
```

2. Copier le dossier projet dans le conteneur et lancer la chaîne complète en tant qu'utilisateur `hadoop` :

```bash
docker cp <chemin-de-ce-projet> tp-hadoop:/home/hadoop/tp08-dora
docker exec tp-hadoop bash -lc "chown -R hadoop:hadoop /home/hadoop/tp08-dora && chmod +x /home/hadoop/tp08-dora/scripts/*.sh"
docker exec -it --user hadoop tp-hadoop bash -lc "/home/hadoop/tp08-dora/scripts/run_all_docker.sh /home/hadoop/tp08-dora"
```

Les paramètres Spark par défaut sous Docker (`1` executor de `512m`, driver `512m`) respectent le quota YARN du conteneur (`2048 Mo` RAM / `2 vCores`).

## Relancer sur le cluster Hadoop (gateway)

Les scripts s'adaptent automatiquement à l'identifiant (`HDFS_USER=$(whoami)`). Comme une base Hive et un namespace HBase n'acceptent que lettres, chiffres et `_`, un identifiant comme `dupont-martin.alice` donne la base `dora_prod_dupont_martin_alice` et le namespace `dora_dupont_martin_alice` (sous Docker, `hadoop` donne toujours `dora_prod_hadoop` et `dora_hadoop`).

1. Récupérer le projet et les données sur la gateway :

```bash
git clone <url-de-ce-depot> ~/tp08-dora
git clone --depth 1 https://github.com/elomedah/big-data.git ~/big-data
cp -r ~/big-data/tp/08-dora-industrialisation/datalake ~/tp08-dora/
cd ~/tp08-dora
```

2. Charger l'environnement et lancer la chaîne avec le dimensionnement du cluster (`2` executors de `1 Go`) :

```bash
source /etc/profile.d/hadoop.sh
source /etc/profile.d/spark.sh
source /etc/profile.d/hive.sh
source /etc/profile.d/hbase.sh

chmod +x scripts/*.sh
SPARK_DEPLOY_MODE=cluster SPARK_EXECUTOR_INSTANCES=2 SPARK_EXECUTOR_MEMORY=1g HBASE_EXPORT_MASTER="local[2]" \
  nohup ./scripts/run_all_docker.sh "$(pwd)" > run.log 2>&1 &
tail -f run.log
```

Sur le cluster du cours, le driver doit tourner dans YARN (`SPARK_DEPLOY_MODE=cluster`) : en mode client, l'ApplicationMaster ne parvient pas à joindre le driver sur la gateway et aucun executor n'est alloué. Le résumé d'exécution du job principal se lit alors dans les logs YARN (`yarn logs -applicationId <id> | grep -A40 "Execution summary"`) ou dans la zone `audit/spark`. Le petit export HBase, qui écrit des fichiers locaux, tourne en `local[2]` sur la gateway.

## Documentation détaillée

- [Architecture et choix techniques](docs/01_architecture_et_choix_techniques.md)
- [Résultats observés et analyse DORA](docs/02_resultats_et_analyse.md)
- [Support de soutenance (PDF)](docs/presentation_dora.pdf)
- [Énoncé du projet](docs/00_enonce.md)

## Équipe

| Membre | Partie |
|---|---|
| Tinwendé Kenanja
 | HDFS et Hive |
| Nicolas MARIE-SAINTE | Spark |
| Valentin NADAL
 | HBase, qualité et livrables |
