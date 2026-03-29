# 🚀 Real-time CDC Pipeline : PostgreSQL → Kafka → Iceberg

[![Architecture](https://img.shields.io/badge/Architecture-Event--Driven-blue)](docs/architecture.md)
> **Pipeline de Change Data Capture (CDC) en temps réel** capturant les modifications d'une base PostgreSQL, les transmettant via Kafka, et les stockant dans un data lake Iceberg avec orchestration Airflow et Spark pour les traitements des tables Iceberg.

![Architecture Diagram](docs/images/architecture-diagram.png)

---

## 📋 Table des matières

- [Vue d'ensemble](#-vue-densemble)
- [Architecture](#-architecture)
- [Technologies](#-technologies)
- [Démarrage rapide](#-démarrage-rapide)
- [Démonstration](#-démonstration)
- [Documentation](#-documentation)

---

## 🎯 Vue d'ensemble

Ce projet démontre la mise en place d'une **architecture moderne de données** pour capturer et analyser les changements d'une base de données en temps réel.

### Cas d'usage

Système de gestion de commandes e-commerce avec :
- ✅ Capture temps réel des INSERT/UPDATE/DELETE
- ✅ Streaming via Kafka pour haute disponibilité
- ✅ Stockage optimisé dans un data lake Iceberg
- ✅ Orchestration des transformations (Airflow + Spark)
- ✅ Analyse interactive (PySpark + DuckDB)

### Problématiques résolues

| Défi | Solution implémentée |
|------|---------------------|
| **Traçabilité** (historique complet) | Bronze layer (append-only) |
| **Performance analytique** | Silver layer (état actuel optimisé) |
| **Scalabilité** | Architecture événementielle découplée |
| **Reproductibilité** | Pipeline orchestré par Airflow |

---

## 🏗️ Architecture
```
┌─────────────────┐
│   PostgreSQL    │  Source de données (commandes e-commerce)
└────────┬────────┘
         │ Debezium CDC (Change Data Capture)
         ↓
┌─────────────────┐
│  Apache Kafka   │  Streaming temps réel
└────────┬────────┘
         │ Iceberg Sink Connector
         ↓
┌─────────────────────────────────────────────────────────┐
│              ICEBERG DATA LAKE (S3/MinIO)               │
├─────────────────────────────────────────────────────────┤
│  📦 BRONZE LAYER                                       │
│  └─ orders_cdc (append-only)                            │
│     Tous les events CDC avec historique complet         │
│                                                         │
│         ↓ Airflow DAG (scheduled every 15min)           │
│         ↓ Spark transformations (via Spark Connect)     │
│                                                         │
│  📦 SILVER LAYER                                        │
│  └─ orders_clean (upsert)                               │
│     État actuel nettoyé et dédupliqué                   │
└─────────────────────────────────────────────────────────┘
         ↓
┌─────────────────┐
│  Analytics      │  PySpark / DuckDB / Jupyter
└─────────────────┘
```

### Flux de données détaillé
```mermaid
graph LR
    A[PostgreSQL] -->|Debezium CDC| B[Kafka Topics]
    B -->|Sink Connector| C[Bronze: orders_cdc]
    C -->|Airflow Scheduler| D[Spark Processing]
    D -->|Transformations| E[Deduplication]
    E -->|MERGE INTO| F[Silver: orders_clean]
    F -->|Analytics| G[PySpark/DuckDB]
```

**Documentation complète :** [Architecture détaillée](docs/architecture.md)

---

## 🛠️ Technologies

| Composant | Technologie | Version | Rôle |
|-----------|-------------|---------|------|
| **Source DB** | PostgreSQL | 17 | Base de données source |
| **CDC** | Debezium | 3.1.2 | Capture des changements |
| **Streaming** | Confluent Kafka Community Version | 7.8.6 | Message broker |
| **Data Lake** | Apache Iceberg | 1.6 | Table format ACID |
| **Storage** | MinIO | Latest | S3-compatible storage |
| **Processing** | Apache Spark | 3.5 | Transformations big data |
| **Orchestration** | Apache Airflow | 3.1.2 | Pipeline scheduling |
| **Analytics** | DuckDB | 1.3.2 | Requêtes SQL rapides |
| **Containerization** | Docker | Latest | Infrastructure as code |


---

## 🚀 Démarrage rapide

> **Note :** Ce projet est conçu pour être déployé sur une **Machine virtuelle Linux** (testé sur Debian). 
> Tous les services communiquent via l'IP de la VM: **192.168.70.2**.

### Prérequis
```bash
- Docker & Docker Compose
- 8GB RAM minimum
- 20GB espace disque
```

### Installation 
```bash
# 1. Cloner le repository
git clone https://github.com/Razaka8/cdc-kafka-iceberg.git
cd cdc-kafka-iceberg

# 2. Pour démarrer l'infrastructure complète, suivre les instructions décrites dans le setup-guide
./docs/setup-guide.md

# 4. Accéder aux interfaces
```

### Interfaces Web

| Service | URL | Credentials |
|---------|-----|-------------|
| **Airflow** | http://localhost:8081 | Dans le fichier du conteur ``airflow``:`simple_auth_manager_passwords.json.generated`|
| **Kafka UI(KafBat)** | http://localhost:8080 | - |
| **MinIO Console** | http://localhost:9001 | minioadmin / minioadmin |

### Test du pipeline
```bash
# Charger les données initiales (Vague 1)
./scripts/03-load-wave-1.sh

# Attendre 30 secondes pour propagation CDC

# Déclencher le DAG Airflow manuellement
# Ou attendre le schedule (toutes les 15 minutes)

# Appliquer modifications (Vague 2)
./scripts/04-load-wave-2.sh

```

---

## 🎬 Démonstration

### Vague 1 : Données initiales

<details>
<summary>📸 Cliquer pour voir les screenshots</summary>

![PostgreSQL Initial Data](docs/images/04-duckdb_4213/01-orders_postgres_wave1.png)
*10 commandes insérées dans PostgreSQL*

![Kafka Topics](docs/images/01-kafka_ui_8080/topics.png)
*Events CDC dans Kafka*

![Bronze Layer 01](docs/images/04-duckdb_4213/02-orders_iceberg_wave1.png)
![Bronze Layer 02](docs/images/04-duckdb_4213/03-orders_iceberg_wave1.png)
*Données brutes dans Iceberg Bronze*

</details>

### Vague 2 : Modifications CDC

<details>
<summary>📸 Cliquer pour voir les transformations</summary>

![CDC Operations](docs/images/04-duckdb_4213/04-orders_postgres_wave2.png)
*Après les modifications*

![Airflow DAG](docs/images/03-airflow_8081/02-clean-wave_2.png)
*Pipeline Airflow en exécution*

![Silver Layer](docs/images/04-duckdb_4213/04-orders_silver_wave2.png)
*Données nettoyées dans Silver*

</details>


**Notebooks d'analyse :** [Jupyter notebooks](analysis/notebooks/)

---

## 📚 Documentation

### Guides

- 📐 [Architecture détaillée](docs/architecture.md)
- 🚀 [Guide d'installation complet](docs/setup-guide.md)


### Concepts clés

- <b>Pourquoi Bronze + Silver ?</b>

   *Bronze Layer (append-only) :*
  * Garde l'historique complet de tous les events CDC
  - Permet le replay et l'audit
  - Source de vérité immuable


  *Silver Layer (upsert) :*
  - État actuel optimisé pour l'analytique
  - Données nettoyées et dédupliquées
  - Performance maximale pour les requêtes

- <b>Pourquoi Spark Connect ?</b>

  *Avantages de Spark Connect avec Airflow :*
  - Découplage : Airflow n'a pas besoin d'être installé sur le driver Spark
  - Léger : Connexion client-serveur plutôt que mode cluster
  - Isolation : Meilleure gestion des ressources
  - Simplicité : Configuration minimale

- <b>Comment fonctionne le CDC ?</b>

  *Change Data Capture (Debezium) :*
  1. Lit le Write-Ahead Log (WAL) de PostgreSQL
  2. Capture les opérations : INSERT (`c`), UPDATE (`u`), DELETE (`d`)
  3. Produit des events JSON dans Kafka
  4. Le Sink Connector écrit dans Iceberg Bronze

**Avantages :**
- ✅ Sans impact sur la base source
- ✅ Capture temps réel
- ✅ Historique complet préservé

</details>

---

## 🎯 Compétences démontrées

### Architecture & Design
- ✅ Event-driven architecture (Kafka)
- ✅ Medallion architecture (Bronze/Silver)
- ✅ Data lake avec Apache Iceberg
- ✅ Change Data Capture (CDC) pattern

### Data Engineering
- ✅ Pipeline orchestration (Airflow + Spark Connect)
- ✅ Transformations big data (PySpark)
- ✅ Incremental processing (checkpointing)
- ✅ ACID transactions (Iceberg MERGE)

### DevOps & Infrastructure
- ✅ Infrastructure as Code (Docker Compose)
- ✅ Containerisation complète


### Analytics
- ✅ SQL analytics (DuckDB, Spark SQL)
- ✅ Data exploration (Jupyter)
- ✅ Time-series analysis (CDC history)



---

## 📧 Contact

**RAZAKATSIORY Andriamalala Samuelson** - Data Engineer

-  Email: razakasam8@gmail.com

-  GitHub: [@Razaka8](https://github.com/Razaka8)

---

## 🙏 Remerciements

- [Apache Iceberg](https://iceberg.apache.org/) pour le table format
- [Debezium](https://debezium.io/) pour le CDC
- [Apache Airflow](https://airflow.apache.org/) pour l'orchestration
- [DuckDB](https://duckdb.org/) pour les analyses ad hoc 
- [Apache Spark](https://spark.apache.org/)
- Communauté open-source





---

## **📂 Structure**
```
cdc-kafka-iceberg/
├───airflow/
│   ├───dags/
│   │   │  └──dag.py                              DAG principal
│   │   │   
│   │   └───include/
│   │         └──pipeline_clean_and_merge.py
│   ├───logs/
│   └───plugins/
├───analysis/
│   └───notebooks/                              Notebook Jupyter (Duckdb et PySpark)
├───config/
│   ├───postgres_src/
│   │      ├───init.sql                            Données initiales
│   │      └───modifications.sql                   Modifications CDC
│   └───spark
│          └───spark-defaults.conf                Configuration de Spark
├───connectors/
│   ├───sink/
│   │      └───sink-ecommerce-iceberg.json          Sink Iceberg
│   └───source/
│         └───source-postgres-ecommerce.json        Debezium CDC   
├───data_persistent/
│   └───kafka/
│       ├───kafka_connect_pluging/
│       │   └───confluent-hub-components/                         Les plugings de kafka Connect: Debezium et Iceberg
│       │          ├───iceberg-kafka-connect-runtime-0.6.19/
│       │          └───debezium-debezium-connector-postgresql/
│       └───kafka_ui_config/                                       Persisté les données de KafBat(kafka ui)
├───docs
│   └───images/
│       ├───01-kafka_ui_8080/
│       ├───02-MinIO_9001/
│       ├───03-airflow_8081/
│       └───04-duckdb_4213/
├───les_jars/                  Les jars nécessaires à Spark pour se connecter à Iceberg, MinIO  
├───scripts/
└──sql/
    ├── init/
    │   └── create-tables.sql            Schéma PostgreSQL
    └── sample-data/
        ├── wave-1-initial.sql           Données initiales
        └── wave-2-updates.sql           Modifications CDC
```