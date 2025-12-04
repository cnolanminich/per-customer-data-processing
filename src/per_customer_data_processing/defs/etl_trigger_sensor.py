"""
Sensor to automatically trigger ETL processing when data ingestion completes.

This sensor monitors ingestion asset materializations and triggers ETL
as soon as all data sources are pulled for a customer.
"""
from collections import defaultdict
from datetime import datetime, timedelta
from typing import Iterator

from dagster import (
    AssetKey,
    DagsterEventType,
    EventRecordsFilter,
    RunRequest,
    SensorEvaluationContext,
    SensorResult,
    SkipReason,
    sensor,
)

from .config_based_approach import config_all_job
from .customer_metadata import CUSTOMERS, get_customer_metadata


@sensor(
    name="auto_trigger_etl_on_ingestion_complete",
    job=config_all_job,
    minimum_interval_seconds=30,  # Check every 30 seconds
    description="Automatically triggers ETL when all data sources are ingested for a customer",
)
def auto_trigger_etl_sensor(context: SensorEvaluationContext) -> Iterator[RunRequest] | SkipReason:
    """
    Monitor ingestion asset materializations and trigger ETL per customer.

    Logic:
    1. Check for recent materializations of ingestion assets
    2. Group by customer_id
    3. When all 3 sources (shopify, google_ads, facebook_ads) are materialized
       for a customer, trigger ETL for that customer
    4. Track processed customers in cursor to avoid duplicate triggers
    """

    # Parse cursor (tracks which customers we've already triggered ETL for)
    cursor_data = context.cursor or "{}"
    import json
    processed_customers = json.loads(cursor_data)

    # Get recent materialization events for ingestion assets
    # We look back 1 hour to catch any recent ingestion completions
    lookback_time = datetime.now() - timedelta(hours=1)

    ingestion_assets = [
        AssetKey(["config_raw", "config_raw_shopify"]),
        AssetKey(["config_raw", "config_raw_google_ads"]),
        AssetKey(["config_raw", "config_raw_facebook_ads"]),
    ]

    # Track which sources have been materialized per customer
    customer_sources_completed = defaultdict(set)

    for asset_key in ingestion_assets:
        # Get recent materializations for this asset
        events = context.instance.get_event_records(
            EventRecordsFilter(
                event_type=DagsterEventType.ASSET_MATERIALIZATION,
                asset_key=asset_key,
                after_timestamp=lookback_time.timestamp(),
            ),
            limit=100,
        )

        for event_record in events:
            event = event_record.event_log_entry
            if event.dagster_event and event.dagster_event.asset_materialization:
                materialization = event.dagster_event.asset_materialization
                metadata = materialization.metadata

                # Extract customer_ids from metadata
                if "customers_processed" in metadata:
                    # This is from a config-based run, extract from run tags
                    run_id = event.run_id
                    run = context.instance.get_run_by_id(run_id)

                    if run and run.tags:
                        # Try to determine customers from the run config
                        # In a real implementation, we'd parse the run config
                        # For now, we'll use a simplified approach
                        pass

                # For simplicity in this demo, we'll check the file system
                # to see which customers have data
                source_name = asset_key.path[-1].replace("config_raw_", "")
                customer_sources_completed[source_name].add(event.run_id)

    # Alternative approach: Check the file system for completed data pulls
    from pathlib import Path

    base_dir = Path("/tmp/dagster_demo/config_raw")

    customers_ready_for_etl = []

    if base_dir.exists():
        for customer_id in CUSTOMERS.keys():
            customer_dir = base_dir / customer_id

            if not customer_dir.exists():
                continue

            # Check if all three sources have data
            has_shopify = (customer_dir / "shopify").exists() and list((customer_dir / "shopify").glob("*.json"))
            has_google_ads = (customer_dir / "google_ads").exists() and list((customer_dir / "google_ads").glob("*.json"))
            has_facebook_ads = (customer_dir / "facebook_ads").exists() and list((customer_dir / "facebook_ads").glob("*.json"))

            if has_shopify and has_google_ads and has_facebook_ads:
                # All sources present - check if we've already processed this customer
                cursor_key = f"{customer_id}_{datetime.now().strftime('%Y%m%d')}"

                if cursor_key not in processed_customers:
                    customers_ready_for_etl.append(customer_id)
                    processed_customers[cursor_key] = datetime.now().isoformat()

    if not customers_ready_for_etl:
        return SkipReason("No customers ready for ETL processing")

    context.log.info(
        f"Triggering ETL for {len(customers_ready_for_etl)} customers: {customers_ready_for_etl}"
    )

    # Group customers by stage for efficient processing
    onboarding_customers = [
        cid for cid in customers_ready_for_etl
        if get_customer_metadata(cid).is_onboarding
    ]

    funded_customers = [
        cid for cid in customers_ready_for_etl
        if not get_customer_metadata(cid).is_onboarding
    ]

    run_requests = []

    # Trigger ETL for onboarding customers (one at a time for speed)
    for customer_id in onboarding_customers:
        customer = get_customer_metadata(customer_id)

        run_requests.append(
            RunRequest(
                run_key=f"etl_onboarding_{customer_id}_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
                run_config={
                    "ops": {
                        "config_processed_orders": {
                            "config": {"customer_ids": [customer_id], "priority": "high"}
                        },
                        "config_processed_ad_performance": {
                            "config": {"customer_ids": [customer_id], "priority": "high"}
                        },
                        "config_processed_customer_metrics": {
                            "config": {"customer_ids": [customer_id], "priority": "high"}
                        },
                    }
                },
                tags={
                    "customer_id": customer_id,
                    "stage": customer.stage,
                    "priority": "high",
                    "trigger": "auto_etl",
                    "timezone": customer.timezone,
                },
            )
        )

    # Trigger ETL for funded customers (can batch for efficiency)
    if funded_customers:
        # Group by size to batch similar-duration customers together
        small_customers = [
            cid for cid in funded_customers
            if get_customer_metadata(cid).size == "small"
        ]
        medium_customers = [
            cid for cid in funded_customers
            if get_customer_metadata(cid).size == "medium"
        ]
        large_customers = [
            cid for cid in funded_customers
            if get_customer_metadata(cid).size == "large"
        ]

        # Process each size group separately
        for group_name, customer_group in [
            ("small", small_customers),
            ("medium", medium_customers),
            ("large", large_customers),
        ]:
            if customer_group:
                run_requests.append(
                    RunRequest(
                        run_key=f"etl_funded_{group_name}_{datetime.now().strftime('%Y%m%d_%H%M%S')}",
                        run_config={
                            "ops": {
                                "config_processed_orders": {
                                    "config": {"customer_ids": customer_group, "priority": "normal"}
                                },
                                "config_processed_ad_performance": {
                                    "config": {"customer_ids": customer_group, "priority": "normal"}
                                },
                                "config_processed_customer_metrics": {
                                    "config": {"customer_ids": customer_group, "priority": "normal"}
                                },
                            }
                        },
                        tags={
                            "customer_group": "funded",
                            "size": group_name,
                            "priority": "normal",
                            "trigger": "auto_etl",
                            "customer_count": str(len(customer_group)),
                        },
                    )
                )

    # Update cursor with processed customers
    context.update_cursor(json.dumps(processed_customers))

    # Return sensor result with run requests
    return SensorResult(
        run_requests=run_requests,
        cursor=json.dumps(processed_customers),
    )
