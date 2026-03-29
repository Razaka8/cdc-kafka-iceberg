# 🚀 Guide d'installation complet

## Prérequis

### Système

- OS : Linux, macOS, ou Windows avec WSL2
- RAM : 8GB minimum (16GB recommandé)
- Disk : 20GB disponible
- CPU : 4 cores recommandé

### Logiciels
```bash
# Docker & Docker Compose
docker --version  # >= 20.10
docker compose version  # >= 2.0

# Git
git --version  # >= 2.0

# Python (pour scripts)
python3 --version  # >= 3.8
```

## Installation pas à pas

### 1. Cloner le repository
```bash
git clone https://github.com/Razaka8/cdc-kafka-iceberg.git
cd cdc-kafka-iceberg
```

### 2. Démarrage de l'infrastructure

```bash
# 1. Tous les services
docker compose up -d
```
Ce compose :
1. Démarre PostgreSQL Source
2. Démarre Zookeeper + Kafka Broker + Kafka Connect
3. Démarre Iceberg REST + MinIO
4. Démarre Airflow
5. Démarre Spark Connect

```bash
# 2. Permettre le CDC sur la base de donnée source
./scripts/01-activate-cdc.sh
```

```bash
# 3. Créer les connecteurs kafka, il faut attendre que Spark-connect soit prêt (~7min) avant de publier les connectors

# Pour vérifier :
curl http://localhost:8083/connectors
# Devrait retourner: []

# Créer les connecteurs kafka
./scripts/02-create-connectors.sh
```

### 3. Vérification

#### Vérifier que tous les conteneurs sont UP
```bash
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"
```

Vous devriez voir :
```
NAMES                              STATUS                        PORTS
psql-src                Up 31 minutes                         0.0.0.0:5434->5432/tcp, :::5434->5432/tcp
kafka-connect           Up About a minute (health: starting)  0.0.0.0:8083->8083/tcp, :::8083->8083/tcp, 9092/tcp
kafbat                  Up About a minute                     0.0.0.0:8080->8080/tcp, :::8080->8080/tcp
kafka-broker            Up About a minute                     0.0.0.0:9092->9092/tcp, :::9092->9092/tcp, 0.0.0.0:29092->29092/tcp, :::29092->29092/tcp
iceberg-rest            Up About a minute                     0.0.0.0:8181->8181/tcp, :::8181->8181/tcp
warehouse-minio         Up About a minute (healthy)           0.0.0.0:9000-9001->9000-9001/tcp, :::9000-9001->9000-9001/tcp
zookeeper               Up About a minute                     2888/tcp, 0.0.0.0:2181->2181/tcp, :::2181->2181/tcp, 3888/tcp
postgres_rest_iceberg   Up About a minute (healthy)           0.0.0.0:5435->5432/tcp, :::5435->5432/tcp
spark-connect           Up 3 minutes (unhealthy)              0.0.0.0:4040->4040/tcp, :::4040->4040/tcp, 0.0.0.0:15002->15002/tcp, :::15002->15002/tcp, 8888/tcp
airflow                 Up About a minute                     0.0.0.0:8081->8080/tcp, :::8081->8080/tcp
postgres-airflow        Up About a minute (healthy)           5432/tcp
```

#### Vérifier les connecteurs et les plugings Kafka
```bash
curl http://localhost:8083/connectors
# Devrait retourner: ["source-postgres-ecommerce","sink-ecommerce-iceberg"]

curl http://localhost:8083/connectors-plugings
# Devrait montrer :
 
#[{"class":"io.tabular.iceberg.connect.IcebergSinkConnector","type":"sink","version":"1.5.2-kc-0.6.19"},{"class":"io.debezium.connector.postgresql.PostgresConnector","type":"source","version":"3.1.2.Final"},{"class":"org.apache.kafka.connect.mirror.MirrorCheckpointConnector","type":"source","version":"7.8.6-ccs"},{"class":"org.apache.kafka.connect.mirror.MirrorHeartbeatConnector","type":"source","version":"7.8.6-ccs"},{"class":"org.apache.kafka.connect.mirror.MirrorSourceConnector","type":"source","version":"7.8.6-ccs"}]
```

#### Vérifier Airflow
```bash
# Accéder à http://localhost:8081
# Login: admin / dans le conteur airflow:
docker exec airflow cat simple_auth_manager_passwords.json.generated
# => {"admin": "xxx"}

# Le DAG 'ecommerce_cdc_pipeline_spark_connect' devrait être visible
```
