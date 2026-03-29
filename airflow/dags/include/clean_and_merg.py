from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, upper, trim, lower, 
    regexp_replace, coalesce, current_timestamp,
    row_number, timestamp_millis, timestamp_micros
)
from pyspark.sql.window import Window


 

def get_last_checkpoint(spark: SparkSession) -> int:
    """
    Récupère le dernier timestamp traité depuis Silver
    Retourne le checkpoint via return (sera capturé par XCom)
    """
    try:
        result = spark.sql("""
            SELECT COALESCE(MAX(source_timestamp),   CAST('1970-01-01 00:00:00' AS TIMESTAMP)) as last_ts
            FROM my_catalog.silver.orders_clean
        """).collect()
        
        # il faut convertir en Millisecond
        checkpoint = int(result[0]['last_ts'].timestamp()*1_000)
        
        print(f" Checkpoint récupéré: {checkpoint}")
        
        # Sera capturé par Airflow XCom
        return checkpoint
        
    except Exception as e:
        print(f" Table Silver n'existe pas encore, checkpoint = 0")
        return 0


def process_cdc_events(spark: SparkSession, checkpoint: int) -> dict:
    """
    Traite les events CDC depuis le checkpoint
    
    """
    
    print(f"\n{'='*70}")
    print(f" Traitement CDC depuis checkpoint: {checkpoint}")
    print(f"{'='*70}\n")
    
    # Lecture incrémentale
    df_new = spark.sql(f"""
        SELECT 
            order_id,
            customer_id,
            order_date,
            status,
            total_amount,
            payment_method,
            shipping_address,
            __op as cdc_op,
            __source_ts_ms as source_ts_ms
        FROM my_catalog.bronze.orders_cdc
        WHERE __source_ts_ms > {checkpoint}
        ORDER BY __source_ts_ms
    """)
    
    events_count = df_new.count()
    
    print(f" Nouveaux events: {events_count}")
    
    if events_count == 0:
        print("  Aucun nouvel event")
        return {
            'events_processed': 0,
            'status': 'no_new_data'
        }
    
    # Afficher aperçu
    print("\n Aperçu des nouveaux events:")
    df_new.show(5, truncate=False)
    
    # Retourner métriques (sera stocké dans XCom)
    return {
        'events_processed': events_count,
        'latest_timestamp': df_new.agg({"source_ts_ms": "max"}).collect()[0][0],
        'status': 'success'
    }


def transform_and_merge(spark: SparkSession, checkpoint: int) -> dict:
    """
    Pipeline complet : lecture, transformation, MERGE
    
    """

    print(f"\n{'='*70}")
    print(f" Pipeline complet depuis checkpoint: {checkpoint}")
    print(f"{'='*70}\n")
    
    # ========== 1. LECTURE ==========
    print(" Étape 1: Lecture Bronze...")
    
    df = spark.sql(f"""
        SELECT * FROM my_catalog.bronze.orders_cdc
        WHERE __source_ts_ms > {checkpoint}
    """)
    
    events_count = df.count()
    
    if events_count == 0:
        return {'status': 'no_data', 'events_processed': 0}
    
    print(f"   Nouveaux events: {events_count}")
    
    # =============================================
    # ÉTAPE 1 : Déduplication
    # =============================================
    print(" 1. Déduplication...")
    
    # Suppression des doublons quasi-exactes
    df_transformed = df.distinct()
    
    # Détecter doublons potentiels sur les colonnes: customer_id, total_amount, shipping_address
    dup_window = Window.partitionBy("customer_id", "order_date", "total_amount") \
                    .orderBy(col("__source_ts_ms").desc())
    
    df_transformed =(
                df_transformed 
                    .withColumn("dup_rank", row_number().over(dup_window)) 
                        .filter(col("dup_rank")==1)
                        .drop(col("dup_rank"))        
        ) 
            
    
    # Garder seulement le dernier état par order_id
    final_window = Window.partitionBy("order_id").orderBy(col("__source_ts_ms").desc())
    
    df_transformed =(
                df_transformed 
                    .withColumn("row_num", row_number().over(final_window)) 
                    .filter(col("row_num") == 1) 
                    .drop("row_num")
        
        ) 
    
    
    # =============================================
    # ÉTAPE 2 : Normalisation
    # =============================================
    print(" 2. Normalisation des champs...")
    
    df_transformed =(
                df_transformed 
                    .withColumn("status",
                                upper(trim(col("status")))) 
                    
                    .withColumn("payment_method", 
                                regexp_replace(lower(trim(col("payment_method"))), " ", "_")) 
                    
                    .withColumn("shipping_address",
                            trim(col("shipping_address")))
         )
    # =============================================
    # ÉTAPE 3 : Gestion des NULLs  des colonnes: customer_id, total_amount, shipping_address
    # =============================================
    print(" 3. Gestion des NULLs...")
    
    # Remplacer les NULLs
    df_transformed =(
                df_transformed 
                    .withColumn("customer_id_clean",
                                coalesce(col("customer_id"), lit("UNKNOWN"))) 
                    
                    .withColumn("total_amount_clean",
                                coalesce(col("total_amount"), lit(0.0))) 
                    
                    .withColumn("shipping_address_clean", 
                            coalesce(col("shipping_address"), lit("ADDRESS MISSING")))        
        )  
    
    # =============================================
    # ÉTAPE 5 : Sélection finale des colonnes
    # =============================================
    print(" 4. Préparation pour MERGE...")
    
    df_final =(
        df_transformed
                    .select(
                        col("order_id"),
                        col("customer_id_clean").alias("customer_id"),
                        
                        # le timestamp[PG] ---> timestamp[Debezium] en Micro seconde
                        timestamp_micros(col("order_date")).alias("order_date"),
                        
                        col("status"),
                        col("total_amount_clean").alias("total_amount"),
                        col("payment_method"),
                        col("shipping_address_clean").alias("shipping_address"),
                        col("__op").alias("cdc_op"),
                        
                        # les timestamp[Debezium] est en Milli seconde
                        timestamp_millis(col("__source_ts_ms")).alias("source_ts_ms"),
                        current_timestamp().alias("processed_at")
                )        
        )
    
    final_count = df_final.count()
    
    print(f"  Résultat: {final_count})")
    
    # ========== 3. MERGE ==========
    print("\n Étape 3: MERGE INTO Silver...")
    
    # Créer la table si nécessaire
    spark.sql("CREATE NAMESPACE IF NOT EXISTS my_catalog.silver")
    
    spark.sql("""
        CREATE TABLE IF NOT EXISTS my_catalog.silver.orders_clean (
            order_id STRING,
            customer_id STRING,
            order_date TIMESTAMP,
            status STRING,
            total_amount DOUBLE,
            payment_method STRING,
            shipping_address STRING,
            cdc_operation STRING,
            source_timestamp TIMESTAMP,
            processed_at TIMESTAMP
        ) USING iceberg
    """)
    
    # Vue temp
    df_final.createOrReplaceTempView("source_clean")
    
    # MERGE
    spark.sql("""
        MERGE INTO my_catalog.silver.orders_clean AS target
        USING source_clean AS source
        ON target.order_id = source.order_id
        
        WHEN MATCHED AND source.cdc_op = 'd' THEN DELETE
        
        WHEN MATCHED AND source.cdc_op IN ('u', 'r', 'c') THEN UPDATE SET
            target.customer_id = source.customer_id,
            target.order_date = source.order_date,
            target.status = source.status,
            target.total_amount = source.total_amount,
            target.payment_method = source.payment_method,
            target.shipping_address = source.shipping_address,
            target.cdc_operation = source.cdc_op,
            target.source_timestamp = source.source_ts_ms,
            target.processed_at = source.processed_at
        
        WHEN NOT MATCHED AND source.cdc_op IN ('c', 'r') THEN 
        
        INSERT (
                order_id,
                customer_id,
                order_date,
                status,
                total_amount,
                payment_method,
                shipping_address,
                cdc_operation,
                source_timestamp,
                processed_at
            )
            VALUES (
                source.order_id,
                source.customer_id,
                source.order_date,
                source.status,
                source.total_amount,
                source.payment_method,
                source.shipping_address,
                source.cdc_op,
                source.source_ts_ms,
                source.processed_at
            )
    """)
    
    print(" MERGE terminé")
    
    # Retourne le nombre des événements traités
    return {
        'status': 'success',
        'events_processed': events_count
    }