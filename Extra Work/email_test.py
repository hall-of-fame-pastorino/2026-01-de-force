#Tim Force
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.smtp.operators.smtp import EmailOperator

# Default arguments apply to all tasks in the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'test_email_connection',       # DAG ID: Use this to find the DAG in the UI
    default_args=default_args,
    description='A simple DAG to test Gmail App Password connection',
    schedule='@once',     # Runs only once when triggered manually
    start_date=datetime(2023, 1, 1),
    catchup=False,                 # Prevents running for all past dates
    tags=['test', 'email'],
) as dag:

    send_test_email = EmailOperator(
        task_id='send_gmail_test',
        conn_id='gmail',          # Connection ID defined in Airflow
        to='tmforce@gmail.com',        # <--- Replace with your actual email
        from_email='tmforce@gmail.com',
        subject='Airflow Alert: It Works!',
        html_content="""
            <h3>Hello from Airflow!</h3>
            <p>If you are reading this, your <b>Gmail App Password</b> configuration is correct.</p>
            <p>Happy Automating!</p>
        """,
    )
