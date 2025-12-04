"""
Partition-based approach for per-customer data processing.

This approach uses Dagster's partitioning system where each customer is a partition.
The UI provides a clear view of which customers have been processed and when.

Pros:
- Clear visibility in UI (partition status grid)
- Easy to see processing history per customer
- Built-in backfill support
- Simple to understand what's been processed
- Great for audit trails and data quality monitoring

Cons:
- All partitions defined upfront (less dynamic)
- Can't easily express "process all underwriting customers" without listing them
- Partition definitions need updates when adding customers
- May have large partition counts with many customers
"""
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    Definitions,
    RunRequest,
    StaticPartitionsDefinition,
    asset,
    define_asset_job,
    schedule,
)
from datetime import datetime
import json
from pathlib import Path


# Define customer partitions
HIGH_PRIORITY_CUSTOMERS = [
    "high_priority_cust_001",
    "high_priority_cust_002",
    "high_priority_cust_003",
]

LOW_PRIORITY_CUSTOMERS = [
    "low_priority_cust_001",
    "low_priority_cust_002",
    "low_priority_cust_003",
    "low_priority_cust_004",
    "low_priority_cust_005",
]

ALL_CUSTOMERS = HIGH_PRIORITY_CUSTOMERS + LOW_PRIORITY_CUSTOMERS

# Create partition definition
customer_partitions = StaticPartitionsDefinition(ALL_CUSTOMERS)


# Define partitioned ingestion assets

@asset(
    key_prefix=["partitioned_raw"],
    partitions_def=customer_partitions,
    group_name="partitioned_ingestion",
    metadata={"source": "shopify"},
)
def shopify(context: AssetExecutionContext) -> dict:
    """Ingest Shopify data for a specific customer partition."""
    customer_id = context.partition_key
    output_dir = Path("/tmp/dagster_demo/partitioned_raw")

    context.log.info(f"Ingesting shopify data for customer {customer_id}")

    # Simulate data ingestion
    timestamp = datetime.now().isoformat()
    raw_data = {
        "customer_id": customer_id,
        "source": "shopify",
        "timestamp": timestamp,
        "partition_key": customer_id,
        "records": _generate_sample_data("shopify", customer_id),
    }

    # Write to partitioned storage
    output_path = output_dir / customer_id / "shopify"
    output_path.mkdir(parents=True, exist_ok=True)

    file_path = output_path / f"data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(file_path, "w") as f:
        json.dump(raw_data, f, indent=2)

    context.log.info(f"Ingestion completed: {file_path}")

    return {
        "file_path": str(file_path),
        "record_count": len(raw_data["records"]),
        "partition": customer_id,
    }


@asset(
    key_prefix=["partitioned_raw"],
    partitions_def=customer_partitions,
    group_name="partitioned_ingestion",
    metadata={"source": "google_ads"},
)
def google_ads(context: AssetExecutionContext) -> dict:
    """Ingest Google Ads data for a specific customer partition."""
    customer_id = context.partition_key
    output_dir = Path("/tmp/dagster_demo/partitioned_raw")

    context.log.info(f"Ingesting google_ads data for customer {customer_id}")

    # Simulate data ingestion
    timestamp = datetime.now().isoformat()
    raw_data = {
        "customer_id": customer_id,
        "source": "google_ads",
        "timestamp": timestamp,
        "partition_key": customer_id,
        "records": _generate_sample_data("google_ads", customer_id),
    }

    # Write to partitioned storage
    output_path = output_dir / customer_id / "google_ads"
    output_path.mkdir(parents=True, exist_ok=True)

    file_path = output_path / f"data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(file_path, "w") as f:
        json.dump(raw_data, f, indent=2)

    context.log.info(f"Ingestion completed: {file_path}")

    return {
        "file_path": str(file_path),
        "record_count": len(raw_data["records"]),
        "partition": customer_id,
    }


@asset(
    key_prefix=["partitioned_raw"],
    partitions_def=customer_partitions,
    group_name="partitioned_ingestion",
    metadata={"source": "facebook_ads"},
)
def facebook_ads(context: AssetExecutionContext) -> dict:
    """Ingest Facebook Ads data for a specific customer partition."""
    customer_id = context.partition_key
    output_dir = Path("/tmp/dagster_demo/partitioned_raw")

    context.log.info(f"Ingesting facebook_ads data for customer {customer_id}")

    # Simulate data ingestion
    timestamp = datetime.now().isoformat()
    raw_data = {
        "customer_id": customer_id,
        "source": "facebook_ads",
        "timestamp": timestamp,
        "partition_key": customer_id,
        "records": _generate_sample_data("facebook_ads", customer_id),
    }

    # Write to partitioned storage
    output_path = output_dir / customer_id / "facebook_ads"
    output_path.mkdir(parents=True, exist_ok=True)

    file_path = output_path / f"data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(file_path, "w") as f:
        json.dump(raw_data, f, indent=2)

    context.log.info(f"Ingestion completed: {file_path}")

    return {
        "file_path": str(file_path),
        "record_count": len(raw_data["records"]),
        "partition": customer_id,
    }


# Define partitioned ETL assets - now as separate assets

@asset(
    key_prefix=["partitioned_processed"],
    partitions_def=customer_partitions,
    group_name="partitioned_etl",
    deps=[AssetKey(["partitioned_raw", "shopify"])],
    metadata={"output_location": "s3://data-lake/customers/{customer}/orders/"},
)
def orders(context: AssetExecutionContext) -> dict:
    """Process orders for a specific customer partition."""
    customer_id = context.partition_key

    # Read from partitioned raw data
    input_dir = Path("/tmp/dagster_demo/partitioned_raw") / customer_id
    output_dir = Path("/tmp/dagster_demo/partitioned_processed") / customer_id

    context.log.info(f"Processing orders for customer {customer_id}")
    orders_result = _transform_orders_partitioned(context, customer_id, input_dir)

    output_path = output_dir / "orders"
    output_path.mkdir(parents=True, exist_ok=True)
    orders_file = output_path / f"orders_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(orders_file, "w") as f:
        json.dump(orders_result, f, indent=2)

    return {
        "file_path": str(orders_file),
        "record_count": len(orders_result.get("records", [])),
        "partition": customer_id,
        "s3_partition_key": f"customer={customer_id}",
    }


@asset(
    key_prefix=["partitioned_processed"],
    partitions_def=customer_partitions,
    group_name="partitioned_etl",
    deps=[AssetKey(["partitioned_raw", "google_ads"]), AssetKey(["partitioned_raw", "facebook_ads"])],
    metadata={"output_location": "s3://data-lake/customers/{customer}/ad_performance/"},
)
def ad_performance(context: AssetExecutionContext) -> dict:
    """Process ad performance for a specific customer partition."""
    customer_id = context.partition_key

    # Read from partitioned raw data
    input_dir = Path("/tmp/dagster_demo/partitioned_raw") / customer_id
    output_dir = Path("/tmp/dagster_demo/partitioned_processed") / customer_id

    context.log.info(f"Processing ad_performance for customer {customer_id}")
    ad_result = _transform_ad_performance_partitioned(context, customer_id, input_dir)

    output_path = output_dir / "ad_performance"
    output_path.mkdir(parents=True, exist_ok=True)
    ad_file = output_path / f"ad_performance_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(ad_file, "w") as f:
        json.dump(ad_result, f, indent=2)

    return {
        "file_path": str(ad_file),
        "record_count": len(ad_result.get("records", [])),
        "partition": customer_id,
        "s3_partition_key": f"customer={customer_id}",
    }


@asset(
    key_prefix=["partitioned_processed"],
    partitions_def=customer_partitions,
    group_name="partitioned_etl",
    deps=[AssetKey(["partitioned_processed", "orders"]), AssetKey(["partitioned_processed", "ad_performance"])],
    metadata={"output_location": "s3://data-lake/customers/{customer}/metrics/"},
)
def customer_metrics(context: AssetExecutionContext) -> dict:
    """Calculate enriched metrics for a specific customer partition."""
    customer_id = context.partition_key

    context.log.info(f"Calculating metrics for customer {customer_id}")

    # Read processed data for this partition
    processed_dir = Path("/tmp/dagster_demo/partitioned_processed") / customer_id

    # Calculate metrics
    metrics = _calculate_metrics_partitioned(context, customer_id, processed_dir)

    # Write to partitioned output
    output_path = processed_dir / "customer_metrics"
    output_path.mkdir(parents=True, exist_ok=True)

    file_path = output_path / f"metrics_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    with open(file_path, "w") as f:
        json.dump(metrics, f, indent=2)

    context.log.info(f"Metrics calculated: {file_path}")

    return {
        "file_path": str(file_path),
        "partition": customer_id,
        **metrics.get("metrics", {}),
    }


# Helper functions
def _generate_sample_data(source: str, customer_id: str) -> list[dict]:
    """Generate sample data for demonstration."""
    base_count = 100

    if source == "shopify":
        return [
            {
                "order_id": f"ORD_{customer_id}_{i:05d}",
                "product_id": f"PROD_{i % 20:03d}",
                "quantity": (i % 5) + 1,
                "amount": 29.99 + (i % 100),
                "customer_email": f"customer_{i % 50}@example.com",
                "order_date": datetime.now().isoformat(),
            }
            for i in range(base_count)
        ]
    elif source == "google_ads":
        return [
            {
                "campaign_id": f"CMP_{customer_id}_{i % 10:03d}",
                "ad_id": f"AD_{i:05d}",
                "impressions": 1000 + (i * 100),
                "clicks": 10 + (i * 2),
                "cost": 50.0 + (i * 5),
                "date": datetime.now().isoformat(),
            }
            for i in range(base_count)
        ]
    elif source == "facebook_ads":
        return [
            {
                "campaign_id": f"FB_CMP_{customer_id}_{i % 10:03d}",
                "ad_set_id": f"FB_ADSET_{i:05d}",
                "impressions": 2000 + (i * 150),
                "clicks": 20 + (i * 3),
                "spend": 75.0 + (i * 7),
                "date": datetime.now().isoformat(),
            }
            for i in range(base_count)
        ]
    return []


def _transform_orders_partitioned(context: AssetExecutionContext, customer_id: str, input_dir: Path) -> dict:
    """Transform orders for a partitioned customer."""
    shopify_path = input_dir / "shopify"
    if shopify_path.exists():
        files = sorted(shopify_path.glob("*.json"))
        if files:
            with open(files[-1], "r") as f:
                raw_data = json.load(f)
        else:
            raw_data = {"records": []}
    else:
        raw_data = {"records": []}

    transformed_records = []
    for record in raw_data.get("records", []):
        transformed_records.append({
            "order_id": record["order_id"],
            "product_id": record["product_id"],
            "total_amount": record["quantity"] * record["amount"],
            "quantity": record["quantity"],
            "order_date": record["order_date"],
        })

    return {
        "customer_id": customer_id,
        "dataset": "orders",
        "partition": customer_id,
        "transformed_at": datetime.now().isoformat(),
        "records": transformed_records,
    }


def _transform_ad_performance_partitioned(context: AssetExecutionContext, customer_id: str, input_dir: Path) -> dict:
    """Transform ad performance for a partitioned customer."""
    aggregated_records = []

    # Read Google Ads
    google_path = input_dir / "google_ads"
    if google_path.exists():
        files = sorted(google_path.glob("*.json"))
        if files:
            with open(files[-1], "r") as f:
                google_data = json.load(f)
                for record in google_data.get("records", []):
                    aggregated_records.append({
                        "campaign_id": record["campaign_id"],
                        "source": "google_ads",
                        "impressions": record["impressions"],
                        "clicks": record["clicks"],
                        "cost": record["cost"],
                        "ctr": record["clicks"] / record["impressions"] if record["impressions"] > 0 else 0,
                    })

    # Read Facebook Ads
    fb_path = input_dir / "facebook_ads"
    if fb_path.exists():
        files = sorted(fb_path.glob("*.json"))
        if files:
            with open(files[-1], "r") as f:
                fb_data = json.load(f)
                for record in fb_data.get("records", []):
                    aggregated_records.append({
                        "campaign_id": record["campaign_id"],
                        "source": "facebook_ads",
                        "impressions": record["impressions"],
                        "clicks": record["clicks"],
                        "cost": record["spend"],
                        "ctr": record["clicks"] / record["impressions"] if record["impressions"] > 0 else 0,
                    })

    return {
        "customer_id": customer_id,
        "dataset": "ad_performance",
        "partition": customer_id,
        "transformed_at": datetime.now().isoformat(),
        "records": aggregated_records,
    }


def _calculate_metrics_partitioned(context: AssetExecutionContext, customer_id: str, processed_dir: Path) -> dict:
    """Calculate metrics for a partitioned customer."""
    # Read orders
    orders_path = processed_dir / "orders"
    total_revenue = 0.0
    order_count = 0

    if orders_path.exists():
        files = sorted(orders_path.glob("*.json"))
        if files:
            with open(files[-1], "r") as f:
                orders_data = json.load(f)
                order_count = len(orders_data.get("records", []))
                total_revenue = sum(r["total_amount"] for r in orders_data.get("records", []))

    # Read ad performance
    ad_path = processed_dir / "ad_performance"
    total_ad_spend = 0.0
    total_clicks = 0

    if ad_path.exists():
        files = sorted(ad_path.glob("*.json"))
        if files:
            with open(files[-1], "r") as f:
                ad_data = json.load(f)
                total_ad_spend = sum(r["cost"] for r in ad_data.get("records", []))
                total_clicks = sum(r["clicks"] for r in ad_data.get("records", []))

    roas = total_revenue / total_ad_spend if total_ad_spend > 0 else 0
    avg_order_value = total_revenue / order_count if order_count > 0 else 0

    return {
        "customer_id": customer_id,
        "partition": customer_id,
        "calculated_at": datetime.now().isoformat(),
        "metrics": {
            "total_revenue": total_revenue,
            "total_ad_spend": total_ad_spend,
            "order_count": order_count,
            "total_clicks": total_clicks,
            "roas": roas,
            "avg_order_value": avg_order_value,
            "revenue_per_click": total_revenue / total_clicks if total_clicks > 0 else 0,
        }
    }


# Define jobs for partitioned assets
all_customers_job = define_asset_job(
    name="all_customers_partitioned_job",
    description="Process all customers - use partition selection in UI to target specific customers",
    selection=AssetSelection.all(),
)


# Schedules that target specific partition ranges
# Schedule 1: Daily for high priority customers
@schedule(
    name="high_priority_daily",
    job=all_customers_job,
    cron_schedule="0 8 * * *",  # 8 AM daily
)
def high_priority_daily_schedule(context):
    """Schedule that runs daily for high priority customers."""
    # Return run requests for each high priority customer
    for customer_id in HIGH_PRIORITY_CUSTOMERS:
        yield RunRequest(
            run_key=f"high_priority_{customer_id}_{context.scheduled_execution_time.strftime('%Y%m%d')}",
            partition_key=customer_id,
            tags={
                "customer_group": "high_priority",
                "priority": "high",
            }
        )


# Schedule 2: Weekly for low priority customers (batch processing)
@schedule(
    name="low_priority_weekly",
    job=all_customers_job,
    cron_schedule="0 2 * * 1",  # 2 AM Monday
)
def low_priority_weekly_schedule(context):
    """Schedule that runs weekly for low priority customers (batch processing)."""
    # Return run requests for each low priority customer
    for customer_id in LOW_PRIORITY_CUSTOMERS:
        yield RunRequest(
            run_key=f"low_priority_{customer_id}_{context.scheduled_execution_time.strftime('%Y%m%d')}",
            partition_key=customer_id,
            tags={
                "customer_group": "low_priority",
                "priority": "normal",
            }
        )


# Import sensors
from .timezone_sensor import timezone_aware_data_pull_sensor
from .new_data_sensor import new_data_detection_sensor, external_api_data_ready_sensor


# Combine all definitions
defs = Definitions(
    assets=[
        shopify,
        google_ads,
        facebook_ads,
        orders,
        ad_performance,
        customer_metrics,
    ],
    jobs=[all_customers_job],
    schedules=[high_priority_daily_schedule, low_priority_weekly_schedule],
    sensors=[
        timezone_aware_data_pull_sensor,
        new_data_detection_sensor,
        external_api_data_ready_sensor,
    ],
)
