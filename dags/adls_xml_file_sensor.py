from __future__ import annotations

import os
import logging
from datetime import datetime, timezone, timedelta
from typing import Optional

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.sensors.base import BaseSensorOperator
from airflow.utils.decorators import apply_defaults

from azure.storage.filedatalake import DataLakeServiceClient
from slack_sdk import WebClient
from slack_sdk.errors import SlackApiError

log = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Configuration helpers
# ---------------------------------------------------------------------------

def get_env(key: str) -> str:
    """
    Retrieve a configuration value. Checks Airflow Variables first,
    then falls back to OS environment variables. Raises if not found.
    """
    try:
        value = Variable.get(key)
        if value:
            return value
    except Exception:
        pass

    value = os.environ.get(key)
    if not value:
        raise EnvironmentError(
            f"Required configuration key '{key}' was not found in "
            "Airflow Variables or environment variables."
        )
    return value


# ---------------------------------------------------------------------------
# ADLS Gen2 helper functions
# ---------------------------------------------------------------------------

def build_adls_client() -> DataLakeServiceClient:
    """
    Build and return an authenticated DataLakeServiceClient using a SAS token.
    """
    account_name = get_env("accountName")
    sas_token = get_env("sasToken")

    account_url = f"https://{account_name}.dfs.core.windows.net"
    client = DataLakeServiceClient(
        account_url=account_url,
        credential=sas_token
    )
    return client


def list_xml_files(client: DataLakeServiceClient) -> list[dict]:
    """
    List all XML files in the configured container and directory.

    Returns a list of dicts, each containing:
        - name          : file name (basename)
        - full_path     : full path within the container
        - last_modified : datetime the file was last modified (UTC)
    """
    container = get_env("container")
    directory = get_env("directory")

    file_system_client = client.get_file_system_client(file_system=container)

    xml_files = []
    paths = file_system_client.get_paths(path=directory)

    for path in paths:
        if path.is_directory:
            continue

        file_name = os.path.basename(path.name)
        if not file_name.lower().endswith(".xml"):
            continue

        xml_files.append({
            "name": file_name,
            "full_path": path.name,
            "last_modified": path.last_modified,  # already a datetime object
        })

    return xml_files


def get_latest_xml_file(files: list[dict]) -> Optional[dict]:
    """
    Given a list of file metadata dicts, return the one with the
    most recent last_modified timestamp. Returns None if the list is empty.
    """
    if not files:
        return None
    return max(files, key=lambda f: f["last_modified"])


def is_file_processed(client: DataLakeServiceClient, file_name: str) -> bool:
    """
    Check if a file with the given name exists in the processed directory.
    """
    container = get_env("container")
    # We look for the marker in the 'processed' subdirectory
    processed_path = f"processed/{file_name}"
    
    file_system_client = client.get_file_system_client(file_system=container)
    try:
        file_client = file_system_client.get_file_client(processed_path)
        file_client.get_file_properties()
        return True
    except Exception:
        return False


def mark_file_as_processed(client: DataLakeServiceClient, file_name: str, metadata: dict) -> None:
    """
    Create a marker file in the processed directory to record that the file was handled.
    """
    import json
    container = get_env("container")
    processed_path = f"processed/{file_name}"
    
    file_system_client = client.get_file_system_client(file_system=container)
    file_client = file_system_client.get_file_client(processed_path)
    
    # Upload the metadata as the content of the marker file
    file_client.create_file()
    file_client.append_data(json.dumps(metadata), offset=0, flush=True)


# ---------------------------------------------------------------------------
# Slack helper function
# ---------------------------------------------------------------------------

def send_slack_notification(file_name: str, dropped_at: datetime) -> None:
    """
    Send a plain-text Slack message reporting the dropped file.

    Args:
        file_name  : Name of the XML file that was detected.
        dropped_at : UTC datetime when the file was last modified.
    """
    slack_token = get_env("SLACK_TOKEN")
    slack_channel = get_env("SLACK_CHANNEL")

    formatted_time = dropped_at.strftime("%Y-%m-%d %H:%M:%S UTC")
    message = (
        f"New XML file detected in Azure Data Lake Storage Gen2.\n"
        f"File name : {file_name}\n"
        f"Dropped at: {formatted_time}"
    )

    client = WebClient(token=slack_token)
    try:
        response = client.chat_postMessage(
            channel=slack_channel,
            text=message
        )
        log.info(
            "Slack notification sent. Message timestamp: %s",
            response["ts"]
        )
    except SlackApiError as exc:
        log.error(
            "Failed to send Slack notification. Slack API error: %s",
            exc.response["error"]
        )
        raise


# ---------------------------------------------------------------------------
# Custom Sensor
# ---------------------------------------------------------------------------

class ADLSXMLFileSensor(BaseSensorOperator):
    """
    Sensor that polls an Azure Data Lake Storage Gen2 directory and pokes
    True when at least one XML file is present.

    On success, the sensor pushes the latest XML file metadata to XCom
    under the key 'latest_xml_file' so downstream tasks can consume it.

    Template fields allow container and directory to be set dynamically
    via Jinja if needed.
    """

    template_fields = ("container", "directory")

    @apply_defaults
    def __init__(
        self,
        container: str = "",
        directory: str = "",
        *args,
        **kwargs
    ) -> None:
        super().__init__(*args, **kwargs)
        self.container = container
        self.directory = directory

    def poke(self, context: dict) -> bool:
        """
        Called by Airflow on each poke interval.

        Returns True  - file found and NOT processed; sensor succeeds.
        Returns False - no file yet or already processed; sensor waits.
        """
        log.info(
            "Polling ADLS Gen2 - container: '%s', directory: '%s'",
            self.container or get_env("container"),
            self.directory or get_env("directory"),
        )

        try:
            client = build_adls_client()
            all_xml_files = list_xml_files(client)
            
            # Filter out files that have already been marked as processed
            unprocessed_files = [
                f for f in all_xml_files 
                if not is_file_processed(client, f["name"])
            ]
        except Exception as exc:
            log.error("Error while listing ADLS files: %s", exc)
            return False

        if not unprocessed_files:
            log.info("No NEW XML files found. Will retry on next poke interval.")
            return False

        latest_file = get_latest_xml_file(unprocessed_files)
        log.info(
            "New XML file detected - name: '%s', last modified: %s",
            latest_file["name"],
            latest_file["last_modified"],
        )

        # Push metadata to XCom so the notification task can read it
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
# Notification task callable
# ---------------------------------------------------------------------------

def notify_slack_task(ti, **context) -> None:
    """
    PythonOperator callable. Pulls file metadata from XCom, sends
    a Slack notification, and marks the file as processed.
    """
    file_info = ti.xcom_pull(
        task_ids="watch_for_xml_file",
        key="latest_xml_file"
    )

    if not file_info:
        raise ValueError(
            "No file metadata found in XCom. "
            "The sensor task may not have pushed data correctly."
        )

    file_name = file_info["name"]
    dropped_at = datetime.fromisoformat(file_info["last_modified"])

    # Ensure the datetime is timezone-aware (UTC)
    if dropped_at.tzinfo is None:
        dropped_at = dropped_at.replace(tzinfo=timezone.utc)

    log.info(
        "Sending Slack notification for file '%s' dropped at %s",
        file_name,
        dropped_at,
    )

    # 1. Send Notification
    send_slack_notification(file_name=file_name, dropped_at=dropped_at)
    
    # 2. Mark as processed in ADLS
    client = build_adls_client()
    mark_file_as_processed(client, file_name, file_info)
    log.info("File '%s' marked as processed in ADLS.", file_name)


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="adls_xml_file_sensor",
    description=(
        "Monitors an ADLS Gen2 directory for XML files and sends a "
        "Slack notification when one is detected."
    ),
    default_args=default_args,
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule_interval=timedelta(minutes=10),   # adjust polling frequency as needed
    catchup=False,
    max_active_runs=1,
    tags=["adls", "sensor", "xml", "slack"],
) as dag:

    watch_for_xml_file = ADLSXMLFileSensor(
        task_id="watch_for_xml_file",
        poke_interval=300,          # check every 5 minutes within a DAG run
        timeout=3600,           # give up after 1 hour if no file appears
        mode="reschedule",         # release the worker slot between pokes
        soft_fail=True,
    )

    notify_slack = PythonOperator(
        task_id="notify_slack",
        python_callable=notify_slack_task,
    )

    watch_for_xml_file >> notify_slack