from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# 1. Cấu hình mặc định
default_args = {
    'owner': 'data_engineer_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 3, 13, 0, 0), 
    'end_date': datetime(2026, 3, 26, 23, 0),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 2. Khởi tạo DAG
with DAG(
    'mdt_spatial_analytics_pipeline',
    default_args=default_args,
    description='Pipeline MDT Lakehouse Star Schema',
    schedule_interval='@hourly', 
    catchup=True, 
    max_active_runs=1, 
    tags=['mdt', 'star_schema']
) as dag:

    # Tham số chung cho các task từ 2 đến 6
    common_args = [
        '--date', '{{ ds }}', 
        '--hour', '{{ execution_date.strftime("%H") }}'
    ]
    
    # Tham số ĐẶC BIỆT cho Task 1 (Script Universal Ingest bắt buộc có --type)
    ingest_args = ['--type', 'mdt'] + common_args

    # Task 1: Ingest (Landing Zone -> Bronze)
    task_ingest = SparkSubmitOperator(
        task_id='1_ingest_to_bronze',
        application='/opt/spark_scripts/1_ingest_data.py', # Tên file cũ, ruột code mới
        conn_id='spark_default', 
        application_args=ingest_args # Dùng bộ arg có --type mdt
    )

    # Task 2: Quality Check (Silver & Quarantine) - Gatekeeper (Nguyên bản)
    task_quality = SparkSubmitOperator(
        task_id='2_run_quality_check',
        application='/opt/spark_scripts/2_quality_check.py',
        conn_id='spark_default',
        execution_timeout=timedelta(minutes=10),
        application_args=common_args
    )

    # Task 3: Fact Builder (Chạy code Star Schema mới nhưng mượn tên file cũ)
    task_fact_builder = SparkSubmitOperator(
        task_id='3_build_fact_model',
        application='/opt/spark_scripts/3_h3_enrichment.py', # Tên file cũ, ruột code mới
        conn_id='spark_default',
        application_args=common_args
    )

    # TASK 4 CŨ BỊ XÓA BỎ VÌ ĐÃ GỘP VÀO TASK 3

    # Task 5: Đẩy cấu trúc lên Trino (Tên file cũ, ruột code trino mới)
    task_publish_trino = BashOperator(
        task_id='5_publish_to_trino',
        bash_command='python /opt/spark_scripts/5_push_to_postgis.py --date {{ ds }} --hour {{ execution_date.strftime("%H") }}'
    )

    # Task 6: Visualise Dashboard (Tên file cũ, ruột code UI mới)
    #task_visualise = BashOperator(
    #    task_id='6_visualise_dashboard',
    #    bash_command='python /opt/spark_scripts/6_visualise.py --date {{ ds }} --hour {{ execution_date.strftime("%H") }}'
    #)

    # 3. KẾT NỐI ĐƯỜNG ỐNG (DEPENDENCIES) - Còn lại 5 nhịp thẳng tắp
    task_ingest >> task_quality >> task_fact_builder >> task_publish_trino 