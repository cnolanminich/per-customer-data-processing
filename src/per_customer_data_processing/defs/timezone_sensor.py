"""
Timezone-based sensor for per-customer data pulls.

This sensor monitors customer timezones and triggers data pulls when:
1. It's past midnight in the customer's timezone
2. The customer's data hasn't been pulled today yet (new data available)
"""
from datetime import datetime, time, timedelta
from pathlib import Path
from typing import Iterator

import pytz
from dagster import (
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    sensor,
)

from .partition_based_approach import all_customers_job
from .customer_metadata import CUSTOMERS, CustomerMetadata


def is_past_midnight_in_timezone(customer: CustomerMetadata, current_utc: datetime) -> bool:
    """
    Check if it's currently past midnight in the customer's timezone.

    Args:
        customer: Customer metadata with timezone info
        current_utc: Current UTC datetime

    Returns:
        True if it's past midnight (00:00) in customer's local timezone
    """
    tz = pytz.timezone(customer.timezone)
    local_time = current_utc.astimezone(tz)

    # Check if we're past midnight (00:00)
    # We consider "past midnight" to be between 00:00 and 01:00
    return local_time.hour == 0


def has_new_data_available(customer: CustomerMetadata, cursor_data: dict) -> bool:
    """
    Check if new data is available for this customer (hasn't been pulled today).

    Args:
        customer: Customer metadata
        cursor_data: Sensor cursor tracking last pull times

    Returns:
        True if data hasn't been pulled today in customer's timezone
    """
    tz = pytz.timezone(customer.timezone)
    now_local = datetime.now(tz)
    today_str = now_local.strftime('%Y-%m-%d')

    cursor_key = f"{customer.customer_id}_last_pull"
    last_pull_str = cursor_data.get(cursor_key)

    if not last_pull_str:
        # Never pulled before
        return True

    # Check if last pull was on a different day (in customer timezone)
    return last_pull_str != today_str


@sensor(
    name="timezone_aware_data_pull_sensor",
    job=all_customers_job,
    minimum_interval_seconds=60,  # Check every minute
    description="Triggers data pulls when it's past midnight in customer timezone and new data is available",
)
def timezone_aware_data_pull_sensor(context: SensorEvaluationContext) -> SensorResult:
    """
    Sensor that monitors customer timezones and triggers data pulls.

    Logic:
    1. Check current time for each customer's timezone
    2. If it's past midnight (00:00-01:00) in their timezone
    3. AND they haven't been pulled today yet
    4. Trigger a partition run for that customer

    This ensures:
    - Complete daily data (pulled after midnight)
    - No duplicate pulls (cursor tracks daily pulls)
    - Timezone-aware scheduling (respects customer local time)
    """

    # Parse cursor to track which customers were pulled today
    cursor_data = {}
    if context.cursor:
        import json
        try:
            cursor_data = json.loads(context.cursor)
        except json.JSONDecodeError:
            context.log.warning("Failed to parse cursor, starting fresh")
            cursor_data = {}

    current_utc = datetime.now(pytz.UTC)
    run_requests = []

    context.log.info(f"Evaluating timezone-aware pulls for {len(CUSTOMERS)} customers at {current_utc}")

    for customer_id, customer in CUSTOMERS.items():
        # Check if it's past midnight in customer timezone
        if not is_past_midnight_in_timezone(customer, current_utc):
            continue

        # Check if new data is available (not pulled today)
        if not has_new_data_available(customer, cursor_data):
            context.log.debug(f"Customer {customer_id} already pulled today, skipping")
            continue

        # Trigger data pull for this customer
        context.log.info(
            f"Triggering data pull for {customer_id} - "
            f"past midnight in {customer.timezone}, new data available"
        )

        # Get local time for logging
        tz = pytz.timezone(customer.timezone)
        local_time = current_utc.astimezone(tz)

        run_requests.append(
            RunRequest(
                run_key=f"timezone_pull_{customer_id}_{local_time.strftime('%Y%m%d_%H%M')}",
                partition_key=customer_id,  # Trigger the partition for this customer
                tags={
                    "customer_id": customer_id,
                    "timezone": customer.timezone,
                    "local_time": local_time.strftime('%Y-%m-%d %H:%M:%S %Z'),
                    "stage": customer.stage,
                    "trigger": "timezone_sensor",
                    "priority": "high" if customer.is_onboarding else "normal",
                },
            )
        )

        # Update cursor to mark this customer as pulled today
        tz = pytz.timezone(customer.timezone)
        today_str = local_time.strftime('%Y-%m-%d')
        cursor_data[f"{customer_id}_last_pull"] = today_str

    if not run_requests:
        return SkipReason(
            f"No customers ready for pull. "
            f"Checked {len(CUSTOMERS)} customers at {current_utc.strftime('%Y-%m-%d %H:%M:%S UTC')}"
        )

    context.log.info(f"Triggering {len(run_requests)} customer data pulls")

    # Return sensor result with updated cursor
    import json
    return SensorResult(
        run_requests=run_requests,
        cursor=json.dumps(cursor_data),
    )
