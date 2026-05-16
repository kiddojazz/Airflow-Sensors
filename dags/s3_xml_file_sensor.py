from __future__ import annotations

import os
import logging
import json
from datetime import datetime, timezone, timedelta
from typing import Optional

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Configuration helpers (Same logic as ADLS)
# ---------------------------------------------------------------------------

def get_env(key: str) -> str:
    try:
        value = Variable.get(key)
        if value:
            return value
    except Exception:
        pass

    value = os.environ.get(key)
    if not value:
        raise EnvironmentError(f"Required configuration key '{key}' was not found.")
    return value


# ---------------------------------------------------------------------------
# S3 helper functions
# ---------------------------------------------------------------------------

def get_s3_hook() -> S3Hook:
    """
    Creates an S3Hook. Since credentials are in the .env file, 
    the hook will automatically pick them up from the OS environment.
    """
    return S3Hook(aws_conn_id=None)


def list_s3_xml_files(hook: S3Hook) -> list[dict]:
    bucket = get_env("S3_BUCKET")
    prefix = get_env("S3_PREFIX")

    keys = hook.list_keys(bucket_name=bucket, prefix=prefix)
    xml_files = []

    if keys:
        for key in keys:
            if not key.lower().endswith(".xml"):
                continue
            
            # Get object metadata for last_modified
            obj = hook.get_key(key, bucket_name=bucket)
            xml_files.append({
                "name": os.path.basename(key),
                "full_path": key,
                "last_modified": obj.last_modified  # Already timezone-aware UTC
            })

    return xml_files


def is_file_processed_s3(hook: S3Hook, file_name: str) -> bool:
    bucket = get_env("S3_BUCKET")
    # Marker stored in 'processed/' prefix
    processed_key = f"processed/{file_name}"
    return hook.check_for_key(processed_key, bucket_name=bucket)


def mark_file_as_processed_s3(hook: S3Hook, file_name: str, metadata: dict) -> None:
    bucket = get_env("S3_BUCKET")
    processed_key = f"processed/{file_name}"
    
    hook.load_string(
        string_data=json.dumps(metadata),
        key=processed_key,
        bucket_name=bucket,
        replace=True
    )


# ---------------------------------------------------------------------------
# Slack helper (Reused)
# ---------------------------------------------------------------------------

def send_slack_notification(file_name: str, dropped_at: datetime, source: str = "S3") -> None:
    slack_token = get_env("SLACK_TOKEN")
    slack_channel = get_env("SLACK_CHANNEL")

    formatted_time = dropped_at.strftime("%Y-%m-%d %H:%M:%S UTC")
    message = (
        f"New XML file detected in AWS {source}.\n"
        f"File name : {file_name}\n"
        f"Dropped at: {formatted_time}"
    )

    client = WebClient(token=slack_token)
    try:
        client.chat_postMessage(channel=slack_channel, text=message)
    except SlackApiError as exc:
        log.error("Failed to send Slack notification: %s", exc)
        raise


# ---------------------------------------------------------------------------
# Custom S3 Sensor
# ---------------------------------------------------------------------------

class S3XMLFileSensor(BaseSensorOperator):
    template_fields = ("bucket", "prefix")

    def __init__(self, bucket: str = "", prefix: str = "", *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.bucket = bucket
        self.prefix = prefix

    def poke(self, context: dict) -> bool:
        hook = get_s3_hook()
        all_files = list_s3_xml_files(hook)
        
        unprocessed_files = [
            f for f in all_files 
            if not is_file_processed_s3(hook, f["name"])
        ]

        if not unprocessed_files:
            log.info("No NEW XML files found in S3.")
            return False

        # Get latest
        latest_file = max(unprocessed_files, key=lambda f: f["last_modified"])
        
        context["task_instance"].xcom_push(
            key="latest_xml_file",
            value={
                "name": latest_file["name"],
                "full_path": latest_file["full_path"],
                "last_modified": latest_file["last_modified"].isoformat(),
            }
        )
        return True


# ---------------------------------------------------------------------------
# Notification task
# ---------------------------------------------------------------------------

def notify_slack_s3_task(ti, **context) -> None:
    file_info = ti.xcom_pull(task_ids="watch_for_s3_xml_file", key="latest_xml_file")
    if not file_info:
        raise ValueError("No file metadata in XCom.")

    file_name = file_info["name"]
    dropped_at = datetime.fromisoformat(file_info["last_modified"])

    # 1. Notify
    send_slack_notification(file_name=file_name, dropped_at=dropped_at, source="S3")
    
    # 2. Mark processed
    hook = get_s3_hook()
    mark_file_as_processed_s3(hook, file_name, file_info)


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="s3_xml_file_sensor",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule_interval=timedelta(minutes=10),
    catchup=False,
    max_active_runs=1,
    tags=["aws", "s3", "sensor", "xml", "slack"],
) as dag:

    watch_for_s3_xml_file = S3XMLFileSensor(
        task_id="watch_for_s3_xml_file",
        poke_interval=300,
        timeout=3600,
        mode="reschedule",
        soft_fail=True,
    )

    notify_slack_s3 = PythonOperator(
        task_id="notify_slack_s3",
        python_callable=notify_slack_s3_task,
    )

    watch_for_s3_xml_file >> notify_slack_s3
