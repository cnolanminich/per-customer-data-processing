"""
New data detection sensor for per-customer data processing.

This sensor monitors for new data availability and automatically triggers
partition runs when new data is detected for a customer.
"""
from datetime import datetime, timedelta
from pathlib import Path
from typing import Iterator

from dagster import (
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    sensor,
)

from .partition_based_approach import all_customers_job, ALL_CUSTOMERS
from .customer_metadata import CUSTOMERS, get_customer_metadata


def check_for_new_data(customer_id: str, cursor_data: dict) -> tuple[bool, dict]:
    """
    Check if new data is available for a customer.

    This implementation checks the raw data directory for new files that
    haven't been processed yet. In production, this might:
    - Query an API for new data availability
    - Check S3 bucket for new files
    - Monitor a database table for new records
    - Check file modification times

    Args:
        customer_id: Customer ID to check
        cursor_data: Sensor cursor tracking last processed data

    Returns:
        Tuple of (has_new_data: bool, metadata: dict with details)
    """
    # Check raw data directory for this customer
    raw_data_dir = Path("/tmp/dagster_demo/partitioned_raw") / customer_id

    if not raw_data_dir.exists():
        return False, {}

    # Look for new data files across all sources
    new_files = []
    for source in ["shopify", "google_ads", "facebook_ads"]:
        source_dir = raw_data_dir / source
        if source_dir.exists():
            files = list(source_dir.glob("*.json"))
            for file_path in files:
                # Check if this file is newer than our cursor
                file_mtime = file_path.stat().st_mtime
                cursor_key = f"{customer_id}_{source}_last_processed"
                last_processed_time = cursor_data.get(cursor_key, 0)

                if file_mtime > last_processed_time:
                    new_files.append({
                        "source": source,
                        "path": str(file_path),
                        "mtime": file_mtime,
                    })

    if new_files:
        return True, {
            "new_file_count": len(new_files),
            "sources_with_new_data": list(set(f["source"] for f in new_files)),
            "newest_file_time": max(f["mtime"] for f in new_files),
        }

    return False, {}


def should_trigger_partition(customer_id: str, new_data_metadata: dict, cursor_data: dict) -> bool:
    """
    Determine if we should trigger a partition run based on new data.

    You might add additional logic here like:
    - Throttling (don't run more than once per hour)
    - Minimum data threshold (need data from at least 2 sources)
    - Business hours only
    - Customer-specific rules

    Args:
        customer_id: Customer ID
        new_data_metadata: Metadata about new data
        cursor_data: Sensor cursor

    Returns:
        True if should trigger partition run
    """
    # Check if we've run recently (throttle to prevent too frequent runs)
    cursor_key = f"{customer_id}_last_run"
    last_run_time = cursor_data.get(cursor_key, 0)
    current_time = datetime.now().timestamp()

    # Don't run more than once per hour
    min_interval_seconds = 3600  # 1 hour
    if current_time - last_run_time < min_interval_seconds:
        return False

    # Could add more conditions here:
    # - Require data from all 3 sources
    # - Require minimum amount of new data
    # - Check business hours
    # - etc.

    return True


@sensor(
    name="new_data_detection_sensor",
    job=all_customers_job,
    minimum_interval_seconds=300,  # Check every 5 minutes
    description="Triggers partition runs when new data is detected for a customer",
)
def new_data_detection_sensor(context: SensorEvaluationContext) -> SensorResult:
    """
    Sensor that monitors for new data and triggers partition runs.

    Logic:
    1. Check each customer's raw data directory for new files
    2. Compare file modification times against cursor (last processed time)
    3. If new data found AND throttle period passed:
       - Trigger partition run for that customer
       - Update cursor with latest file time

    Use cases:
    - External systems drop files into S3/filesystem
    - API webhooks notify of new data
    - Database polling for new records
    - File watcher for uploaded data

    This provides event-driven processing instead of schedule-based.
    """

    # Parse cursor to track last processed times
    cursor_data = {}
    if context.cursor:
        import json
        try:
            cursor_data = json.loads(context.cursor)
        except json.JSONDecodeError:
            context.log.warning("Failed to parse cursor, starting fresh")
            cursor_data = {}

    run_requests = []
    current_time = datetime.now()

    context.log.info(f"Checking for new data across {len(ALL_CUSTOMERS)} customers")

    for customer_id in ALL_CUSTOMERS:
        # Check if new data is available
        has_new_data, new_data_metadata = check_for_new_data(customer_id, cursor_data)

        if not has_new_data:
            context.log.debug(f"No new data for customer {customer_id}")
            continue

        # Check if we should trigger a run (throttling, business rules, etc.)
        if not should_trigger_partition(customer_id, new_data_metadata, cursor_data):
            context.log.info(
                f"New data found for {customer_id} but throttled "
                f"(last run too recent)"
            )
            continue

        # Trigger partition run
        context.log.info(
            f"New data detected for {customer_id}: "
            f"{new_data_metadata['new_file_count']} new files from "
            f"{new_data_metadata['sources_with_new_data']}"
        )

        # Get customer metadata if available
        customer_metadata = {}
        if customer_id in CUSTOMERS:
            customer = get_customer_metadata(customer_id)
            customer_metadata = {
                "stage": customer.stage,
                "timezone": customer.timezone,
                "size": customer.size,
            }

        run_requests.append(
            RunRequest(
                run_key=f"new_data_{customer_id}_{current_time.strftime('%Y%m%d_%H%M%S')}",
                partition_key=customer_id,  # Trigger specific customer partition
                tags={
                    "customer_id": customer_id,
                    "trigger": "new_data_sensor",
                    "new_file_count": str(new_data_metadata["new_file_count"]),
                    "sources": ",".join(new_data_metadata["sources_with_new_data"]),
                    **customer_metadata,
                },
            )
        )

        # Update cursor to prevent immediate re-triggering
        cursor_data[f"{customer_id}_last_run"] = current_time.timestamp()

        # Update per-source cursors with the newest file time
        for source in new_data_metadata["sources_with_new_data"]:
            cursor_key = f"{customer_id}_{source}_last_processed"
            cursor_data[cursor_key] = new_data_metadata["newest_file_time"]

    if not run_requests:
        return SkipReason(
            f"No new data detected for any customers. "
            f"Checked {len(ALL_CUSTOMERS)} customers at {current_time.strftime('%Y-%m-%d %H:%M:%S')}"
        )

    context.log.info(f"Triggering {len(run_requests)} partition runs for new data")

    # Return sensor result with updated cursor
    import json
    return SensorResult(
        run_requests=run_requests,
        cursor=json.dumps(cursor_data),
    )


@sensor(
    name="external_api_data_ready_sensor",
    job=all_customers_job,
    minimum_interval_seconds=60,  # Check every minute
    description="Example sensor that polls external API for data readiness",
)
def external_api_data_ready_sensor(context: SensorEvaluationContext) -> SensorResult:
    """
    Example sensor that polls an external API to check data readiness.

    In production, this might:
    - Poll a vendor API for "data ready" status
    - Check a webhook queue for notifications
    - Query a database for completion flags
    - Monitor a message queue (SQS, Kafka, etc.)

    This is a simplified example showing the pattern.
    """

    # Parse cursor
    cursor_data = {}
    if context.cursor:
        import json
        try:
            cursor_data = json.loads(context.cursor)
        except json.JSONDecodeError:
            cursor_data = {}

    run_requests = []

    # Example: Simulate checking external API
    # In production, replace with actual API calls
    for customer_id in ALL_CUSTOMERS:
        # Simulate API check
        # In production:
        # api_response = requests.get(f"https://vendor.com/api/data-ready/{customer_id}")
        # is_ready = api_response.json()["ready"]

        # For demo purposes, check filesystem as proxy
        raw_data_dir = Path("/tmp/dagster_demo/partitioned_raw") / customer_id

        if not raw_data_dir.exists():
            continue

        # Check if we have a "ready" marker file (simulates API response)
        ready_marker = raw_data_dir / ".ready"

        if ready_marker.exists():
            # Check if we've already processed this ready marker
            cursor_key = f"{customer_id}_ready_marker_mtime"
            marker_mtime = ready_marker.stat().st_mtime
            last_processed = cursor_data.get(cursor_key, 0)

            if marker_mtime > last_processed:
                context.log.info(f"External data ready for {customer_id}")

                run_requests.append(
                    RunRequest(
                        run_key=f"api_ready_{customer_id}_{int(marker_mtime)}",
                        partition_key=customer_id,
                        tags={
                            "customer_id": customer_id,
                            "trigger": "external_api_ready",
                        },
                    )
                )

                # Update cursor
                cursor_data[cursor_key] = marker_mtime

    if not run_requests:
        return SkipReason("No external data ready signals detected")

    import json
    return SensorResult(
        run_requests=run_requests,
        cursor=json.dumps(cursor_data),
    )
