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
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.providers.ssh.hooks.ssh import SSHHook

from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Configuration helpers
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
# SFTP helper functions
# ---------------------------------------------------------------------------

def get_sftp_hook() -> SFTPHook:
    """
    Creates an SFTPHook using credentials from environment variables.
    """
    return SFTPHook(
        ssh_conn_id=None,
        remote_host=get_env("SFTP_HOST"),
        username=get_env("SFTP_USERNAME"),
        password=get_env("SFTP_PASSWORD"),
        port=int(get_env("SFTP_PORT")),
    )


def list_sftp_xml_files(hook: SFTPHook) -> list[dict]:
    remote_path = "upload/event"
    
    files = hook.list_directory(remote_path)
    xml_files = []

    for file_name in files:
        if not file_name.lower().endswith(".xml"):
            continue
        
        full_path = os.path.join(remote_path, file_name)
        # Get file attributes for last_modified
        attributes = hook.get_conn().stat(full_path)
        last_modified = datetime.fromtimestamp(attributes.st_mtime, tz=timezone.utc)
        
        xml_files.append({
            "name": file_name,
            "full_path": full_path,
            "last_modified": last_modified
        })

    return xml_files


def is_file_processed_sftp(hook: SFTPHook, file_name: str) -> bool:
    processed_path = f"upload/processed/{file_name}"
    try:
        hook.get_conn().stat(processed_path)
        return True
    except (IOError, OSError):
        return False


def mark_file_as_processed_sftp(hook: SFTPHook, file_name: str, metadata: dict) -> None:
    processed_path = f"upload/processed/{file_name}"
    
    # Create a small marker file with metadata
    with hook.get_conn().open(processed_path, 'w') as f:
        f.write(json.dumps(metadata))


# ---------------------------------------------------------------------------
# Slack helper (Reused)
# ---------------------------------------------------------------------------

def send_slack_notification(file_name: str, dropped_at: datetime, source: str = "SFTP") -> None:
    slack_token = get_env("SLACK_TOKEN")
    slack_channel = get_env("SLACK_CHANNEL")

    formatted_time = dropped_at.strftime("%Y-%m-%d %H:%M:%S UTC")
    message = (
        f"New XML file detected in {source}.\n"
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
# Custom SFTP Sensor
# ---------------------------------------------------------------------------

class SFTPXMLFileSensor(BaseSensorOperator):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)

    def poke(self, context: dict) -> bool:
        hook = get_sftp_hook()
        all_files = list_sftp_xml_files(hook)
        
        unprocessed_files = [
            f for f in all_files 
            if not is_file_processed_sftp(hook, f["name"])
        ]

        if not unprocessed_files:
            log.info("No NEW XML files found on SFTP.")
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

def notify_slack_sftp_task(ti, **context) -> None:
    file_info = ti.xcom_pull(task_ids="watch_for_sftp_xml_file", key="latest_xml_file")
    if not file_info:
        raise ValueError("No file metadata in XCom.")

    file_name = file_info["name"]
    dropped_at = datetime.fromisoformat(file_info["last_modified"])

    # 1. Notify
    send_slack_notification(file_name=file_name, dropped_at=dropped_at, source="SFTP")
    
    # 2. Mark processed
    hook = get_sftp_hook()
    mark_file_as_processed_sftp(hook, file_name, file_info)


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="sftp_xml_file_sensor",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule_interval=timedelta(minutes=10),
    catchup=False,
    max_active_runs=1,
    tags=["sftp", "sensor", "xml", "slack"],
) as dag:

    watch_for_sftp_xml_file = SFTPXMLFileSensor(
        task_id="watch_for_sftp_xml_file",
        poke_interval=300,
        timeout=3600,
        mode="reschedule",
        soft_fail=True,
    )

    notify_slack_sftp = PythonOperator(
        task_id="notify_slack_sftp",
        python_callable=notify_slack_sftp_task,
    )

    watch_for_sftp_xml_file >> notify_slack_sftp
