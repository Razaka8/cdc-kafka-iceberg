from airflow.sdk import dag, task
from airflow.providers.apache.spark.operators.spark_pyspark import PySparkOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime
from pyspark.sql import SparkSession

# Import des fonctions de transformation
from include.clean_and_merg import (
    get_last_checkpoint,
    process_cdc_events,
    transform_and_merge
)


# ===================================================
# WRAPPERS pour passer les arguments via XCom
# ===================================================

def checkpoint_wrapper(spark: SparkSession, **context):
    """
    Wrapper qui exécute get_last_checkpoint
    Le résultat est automatiquement pusher dans XCom par PySparkOperator
    """
    checkpoint = get_last_checkpoint(spark)
    
   
    print(f" Checkpoint récupéré et stocké dans XCom: {checkpoint}")
    
    return checkpoint


def process_wrapper(spark: SparkSession, **context):
    """
    Wrapper qui récupère le checkpoint depuis XCom
    puis appelle process_cdc_events
    """
    # Récupérer le checkpoint depuis XCom
    ti = context['task_instance']
    checkpoint = ti.xcom_pull(task_ids='get_checkpoint')
    
    print(f" Checkpoint récupéré depuis XCom: {checkpoint}")
    
    # Appeler la fonction avec le checkpoint
    result = process_cdc_events(spark, checkpoint=checkpoint)
    
    return result


def check_new_data(**context):
    """
    Décide si on continue ou on skip
    """
    ti = context['task_instance']
    metrics = ti.xcom_pull(task_ids='process_events')
    
    if metrics and metrics.get('events_processed', 0) > 0:
        print(f" {metrics['events_processed']} nouveaux events → continuer")
        return 'transform_and_merge'
    else:
        print("  Aucun nouvel event → skip")
        return 'skip_processing'


def transform_wrapper(spark: SparkSession, **context):
    """
    Wrapper pour le pipeline complet
    """
    ti = context['task_instance']
    checkpoint = ti.xcom_pull(task_ids='get_checkpoint')
    
    print(f" Checkpoint récupéré depuis XCom: {checkpoint}")
    
    # Appeler le pipeline complet
    result = transform_and_merge(spark, checkpoint=checkpoint)
    
    return result





# ===================================================
#                    DAG
# ===================================================

@dag(
    dag_id='ecommerce_cdc_pipeline_spark_connect',
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=['cdc', 'iceberg', 'spark-connect']
)
def ecommerce_cdc_dag():
    
    start = EmptyOperator(task_id='start')
    
    # TASK 1: Récupérer le checkpoint
    # Le résultat est automatiquement pusher dans XCom
    get_checkpoint_task = PySparkOperator(
        task_id='get_checkpoint',
        conn_id='spark-connect-net',
        python_callable=checkpoint_wrapper
    )
    
    # TASK 2: Traiter les events (récupère checkpoint via XCom)
    process_events = PySparkOperator(
        task_id='process_events',
        conn_id='spark-connect-net',
        python_callable=process_wrapper
    )
    
    # TASK 3: Décision (branching)
    check_data = BranchPythonOperator(
        task_id='check_new_data',
        python_callable=check_new_data
    )
    
    # TASK 4: Pipeline complet (si nouvelles données)
    transform_task = PySparkOperator(
        task_id='transform_and_merge',
        conn_id='spark-connect-net',
        python_callable=transform_wrapper
    )
    
    skip = EmptyOperator(task_id='skip_processing')
    
    end = EmptyOperator(
        task_id='end',
        trigger_rule='none_failed_min_one_success'
    )
    
    # Orchestration
    start >> get_checkpoint_task >> process_events >> check_data
    check_data >> transform_task >> end
    check_data >> skip >> end


# Instancier le DAG
ecommerce_cdc_dag()