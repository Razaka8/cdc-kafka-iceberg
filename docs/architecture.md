# 📐 Architecture détaillée

## Vue d'ensemble

Ce document décrit l'architecture technique complète du pipeline CDC.

## Composants

### 1. Source de données (PostgreSQL)

**Rôle :** Base de données transactionnelle source

**Configuration CDC :**
```sql
-- Activation de la réplication logique
ALTER SYSTEM SET wal_level=logical;

-- Reboot container

--Verification
 select name, setting from pg_settings where name='wal_level';
```

### 2. Change Data Capture (Debezium)

**Rôle :** Capture les changements dans PostgreSQL

**Connecteur :**
- Plugin : `pgoutput` (natif PostgreSQL)
- Slot : `debezium_slot`

**Opérations capturées :**
- `c` (create) : Nouveaux INSERT
- `r` (read) : Snapshot initial
- `u` (update) : Modifications
- `d` (delete) : Suppressions

### 3. Streaming (Kafka)

**Rôle :** Message broker pour découplage

**Topics :**
- `ecommerce_cdc_.ecommerce.orders`
- Format : JSON

### 4. Data Lake (Iceberg)

**Rôle :** Stockage ACID pour analytics

**Layers :**

#### Bronze Layer
```
my_catalog.bronze.orders_cdc
- Mode : Append-only (pas d'upsert)
- Contenu : Tous les events CDC bruts
- Usage : Audit, replay, debugging
```

#### Silver Layer
```
my_catalog.silver.orders_clean
- Mode : Upsert (1 ligne par order_id)
- Contenu : Données nettoyées et validées
- Usage : Analytics, BI, ML
```

### 5. Processing (Spark)

**Rôle :** Transformations et nettoyage

**Pipeline :**
1. Lecture incrémentale depuis Bronze
2. Normalisation (casse, formats)
3. Gestion des NULLs 
4. Déduplication (window functions)
5. MERGE INTO Silver

### 6. Orchestration (Airflow)

**Rôle :** Scheduling et monitoring

**DAG :**
- Checkpointing : Traitement incrémental
- Idempotence : Même run = même résultat

## Flux de données détaillé
```
┌──────────────────────────────────────────────────────────┐
│ PHASE 1 : CAPTURE                                        │
├──────────────────────────────────────────────────────────┤
│                                                          │
│  PostgreSQL                                              │
│    ↓ WAL (Write-Ahead Log)                               │
│  Debezium Connector                                      │
│    ↓ Parse WAL changes                                   │
│  Kafka Producer                                          │
│    ↓ Serialize to JSON                                   │
│  Kafka Topic                                             │
│                                                          │
└──────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────┐
│ PHASE 2 : INGESTION                                      │
├──────────────────────────────────────────────────────────┤
│                                                          │
│  Kafka Consumer (Iceberg Sink)                           │
│    ↓ Batch events (30s ou 1000 messages)                 │
│  Iceberg Write                                           │
│    ↓ Parquet files + metadata                            │
│  Bronze Layer                                            │
│    └─ Append-only, tous les events                       │
│                                                          │
└──────────────────────────────────────────────────────────┘

┌──────────────────────────────────────────────────────────┐
│ PHASE 3 : TRANSFORMATION (Airflow DAG)                   │
├──────────────────────────────────────────────────────────┤
│                                                          │
│  Task 1: Get Checkpoint                                  │
│    ↓ SELECT MAX(source_timestamp) FROM silver            │
│    ↓ Store in XCom                                       │
│                                                          │
│  Task 2: Process Events                                  │
│    ↓ Read Bronze WHERE ts > checkpoint                   │
│    ↓ Count new events                                    │
│    ↓ Push metrics to XCom                                │
│                                                          │
│  Task 3: Branch Decision                                 │
│    ↓ If events > 0 → continue                            │
│    ↓ Else → skip                                         │
│                                                          │
│  Task 4: Transform & Merge                               │
│    ├─ Normalize (casse, trim)                            │
│    ├─ Handle NULLs                                       │
│    ├─ Deduplicate (window functions)                     │
│    └─ MERGE INTO Silver                                  │
│       ├─ DELETE if cdc_op = 'd'                          │
│       ├─ UPDATE if MATCHED                               │
│       └─ INSERT if NOT MATCHED                           │
│                                                          │
└──────────────────────────────────────────────────────────┘
```

## Décisions d'architecture

### Pourquoi Iceberg ?

| Feature | Bénéfice |
|---------|----------|
| ACID transactions | Consistency garantie |
| Time travel | Rollback possible |
| Schema evolution | Flexibilité |
| Hidden partitioning | Performance auto |
| MERGE support | Upserts efficaces |

### Pourquoi Spark Connect ?

- Pas besoin d'installer Airflow sur le driver Spark
- Léger et découplé
- Meilleure isolation
- Facilite le scaling


