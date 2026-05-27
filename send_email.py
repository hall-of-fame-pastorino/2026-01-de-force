#Aurthor : Tim Force
from datetime import datetime, timedelta
import json
from airflow import DAG
from airflow.providers.smtp.hooks.smtp import SmtpHook
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
import logging

MINIO_CONN_ID = "minio_conn"
S3_BUCKET     = "retrievaldata"
DRAFT_PREFIX  = "raw/email_drafts"

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def process_and_send_emails(ti) -> None:
    '''Process email drafts from S3, send them using SMTP, and delete the drafts from S3.'''
    s3 = S3Hook(aws_conn_id=MINIO_CONN_ID)

    emails = s3.list_keys(bucket_name=S3_BUCKET, prefix=DRAFT_PREFIX)
    if not emails:
        logging.info("No email drafts found in S3.")
        return
    with SmtpHook(smtp_conn_id='gmail') as smtp_hook:
        for email in emails:
            raw_data = s3.read_key(key=email, bucket_name=S3_BUCKET)
            try:
                email_content = json.loads(raw_data)
            except json.JSONDecodeError:
                logging.error(f"Skipping email draft {email} due to JSON decode error.")
                s3.delete_objects(bucket=S3_BUCKET, keys=[email])
                continue

            to = email_content.get('to')
            subject = email_content.get('subject', 'No Subject')
            html_content = email_content.get('html', '')
            
            if not to:
                logging.error(f"Skipping email draft {email} due to missing 'to' field.")
                s3.delete_objects(bucket=S3_BUCKET, keys=[email])
                continue
            
            logging.info(f"Processing email draft: {subject} to {to}")
            smtp_hook.send_email_smtp(
                    to=to,
                    from_email='tmforce@gmail.com',
                    subject=subject,
                    html_content=html_content,
                )
            s3.delete_objects(bucket=S3_BUCKET, keys=[email])
            logging.info(f"Email sent and draft {email} deleted from S3.")

with DAG(
    'send_email',
    default_args=default_args,
    description='A DAG to send emails using Airflow',
    schedule='@once',     # Runs only once when triggered manually. Change to daily in production
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['transmit', 'email'],
) as dag:
    
    send_emails = PythonOperator(
        task_id='send_emails',
        python_callable=process_and_send_emails,
    )

    
