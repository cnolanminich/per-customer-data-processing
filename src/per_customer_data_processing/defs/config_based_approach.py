"""
Config-based approach for per-customer data processing.

This approach uses Dagster's config system to dynamically select which customers to process.
Unlike partitions, the customer selection is determined at runtime via config.

Pros:
- Maximum flexibility - can process any subset of customers dynamically
- Easy to add customers - no code changes needed
- Can pass customer list via config at runtime
- Good for dynamic, data-driven customer selection

Cons:
- Less visible in the UI (no partition grid view)
- Harder to track per-customer processing history
- Config must be specified for each run
- No built-in backfill UI

Key Difference from Partition-Based:
- Partitions: Customer set defined at definition time, visible in UI
- Config: Customer set defined at runtime via config, maximum flexibility
"""
from dagster import (
    AssetExecutionContext,
    AssetIn,
    AssetKey,
    AssetSpec,
    Config,
    Definitions,
    Output,
    RunRequest,
    asset,
    define_asset_job,
    schedule,
)
from datetime import datetime
import json
from pathlib import Path
from pydantic import Field


# Define customer groups (used by schedules)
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


# Config class for customer selection
class CustomerConfig(Config):
    """Runtime configuration for customer selection."""

    customer_ids: list[str] = Field(
        description="List of customer IDs to process in this run",
        default=["high_priority_cust_001"],  # Default to one customer
    )

    priority: str = Field(
        default="normal",
        description="Priority level: 'high' for high priority customers, 'normal' for others"
    )


# Helper functions for data generation (same as partition-based)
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


# Define config-driven ingestion assets
@asset(
    name="config_raw_shopify",
    key_prefix=["config_raw"],
    group_name="config_ingestion",
)
def config_raw_shopify(context: AssetExecutionContext, config: CustomerConfig):
    """Ingest Shopify data for configured customers."""
    results = []

    for customer_id in config.customer_ids:
        context.log.info(f"Ingesting Shopify data for customer {customer_id}")

        timestamp = datetime.now().isoformat()
        raw_data = {
            "customer_id": customer_id,
            "source": "shopify",
            "timestamp": timestamp,
            "records": _generate_sample_data("shopify", customer_id),
        }

        # Write to output directory
        output_dir = Path("/tmp/dagster_demo/config_raw")
        output_path = output_dir / customer_id / "shopify"
        output_path.mkdir(parents=True, exist_ok=True)

        file_path = output_path / f"data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(file_path, "w") as f:
            json.dump(raw_data, f, indent=2)

        context.log.info(f"Data pull completed: {file_path}")
        results.append(raw_data)

    context.add_output_metadata({
        "customers_processed": len(config.customer_ids),
        "total_records": sum(len(r["records"]) for r in results),
    })

    return results


@asset(
    name="config_raw_google_ads",
    key_prefix=["config_raw"],
    group_name="config_ingestion",
)
def config_raw_google_ads(context: AssetExecutionContext, config: CustomerConfig):
    """Ingest Google Ads data for configured customers."""
    results = []

    for customer_id in config.customer_ids:
        context.log.info(f"Ingesting Google Ads data for customer {customer_id}")

        timestamp = datetime.now().isoformat()
        raw_data = {
            "customer_id": customer_id,
            "source": "google_ads",
            "timestamp": timestamp,
            "records": _generate_sample_data("google_ads", customer_id),
        }

        output_dir = Path("/tmp/dagster_demo/config_raw")
        output_path = output_dir / customer_id / "google_ads"
        output_path.mkdir(parents=True, exist_ok=True)

        file_path = output_path / f"data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(file_path, "w") as f:
            json.dump(raw_data, f, indent=2)

        context.log.info(f"Data pull completed: {file_path}")
        results.append(raw_data)

    context.add_output_metadata({
        "customers_processed": len(config.customer_ids),
        "total_records": sum(len(r["records"]) for r in results),
    })

    return results


@asset(
    name="config_raw_facebook_ads",
    key_prefix=["config_raw"],
    group_name="config_ingestion",
)
def config_raw_facebook_ads(context: AssetExecutionContext, config: CustomerConfig):
    """Ingest Facebook Ads data for configured customers."""
    results = []

    for customer_id in config.customer_ids:
        context.log.info(f"Ingesting Facebook Ads data for customer {customer_id}")

        timestamp = datetime.now().isoformat()
        raw_data = {
            "customer_id": customer_id,
            "source": "facebook_ads",
            "timestamp": timestamp,
            "records": _generate_sample_data("facebook_ads", customer_id),
        }

        output_dir = Path("/tmp/dagster_demo/config_raw")
        output_path = output_dir / customer_id / "facebook_ads"
        output_path.mkdir(parents=True, exist_ok=True)

        file_path = output_path / f"data_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(file_path, "w") as f:
            json.dump(raw_data, f, indent=2)

        context.log.info(f"Data pull completed: {file_path}")
        results.append(raw_data)

    context.add_output_metadata({
        "customers_processed": len(config.customer_ids),
        "total_records": sum(len(r["records"]) for r in results),
    })

    return results


# Define config-driven ETL assets
@asset(
    name="config_processed_orders",
    key_prefix=["config_processed"],
    group_name="config_etl",
    ins={"config_raw_shopify": AssetIn(key=AssetKey(["config_raw", "config_raw_shopify"]))},
)
def config_processed_orders(context: AssetExecutionContext, config: CustomerConfig, config_raw_shopify):
    """Process orders for configured customers."""
    results = []

    for customer_id in config.customer_ids:
        context.log.info(f"Processing orders for customer {customer_id}")

        # Read latest raw data
        input_dir = Path("/tmp/dagster_demo/config_raw") / customer_id / "shopify"
        if input_dir.exists():
            files = sorted(input_dir.glob("*.json"))
            if files:
                with open(files[-1], "r") as f:
                    raw_data = json.load(f)
            else:
                raw_data = {"records": []}
        else:
            raw_data = {"records": []}

        # Transform orders
        transformed_records = []
        for record in raw_data.get("records", []):
            transformed_records.append({
                "order_id": record["order_id"],
                "product_id": record["product_id"],
                "total_amount": record["quantity"] * record["amount"],
                "quantity": record["quantity"],
                "order_date": record["order_date"],
            })

        result = {
            "customer_id": customer_id,
            "dataset": "orders",
            "transformed_at": datetime.now().isoformat(),
            "records": transformed_records,
        }

        # Write output
        output_dir = Path("/tmp/dagster_demo/config_processed") / customer_id
        output_path = output_dir / "orders"
        output_path.mkdir(parents=True, exist_ok=True)

        file_path = output_path / f"orders_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(file_path, "w") as f:
            json.dump(result, f, indent=2)

        context.log.info(f"Orders processed: {file_path}")
        results.append(result)

    context.add_output_metadata({
        "customers_processed": len(config.customer_ids),
        "total_records": sum(len(r["records"]) for r in results),
    })

    return results


@asset(
    name="config_processed_ad_performance",
    key_prefix=["config_processed"],
    group_name="config_etl",
    ins={
        "config_raw_google_ads": AssetIn(key=AssetKey(["config_raw", "config_raw_google_ads"])),
        "config_raw_facebook_ads": AssetIn(key=AssetKey(["config_raw", "config_raw_facebook_ads"])),
    },
)
def config_processed_ad_performance(
    context: AssetExecutionContext,
    config: CustomerConfig,
    config_raw_google_ads,
    config_raw_facebook_ads,
):
    """Aggregate ad performance for configured customers."""
    results = []

    for customer_id in config.customer_ids:
        context.log.info(f"Aggregating ad performance for customer {customer_id}")

        aggregated_records = []

        # Read Google Ads
        google_path = Path("/tmp/dagster_demo/config_raw") / customer_id / "google_ads"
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
        fb_path = Path("/tmp/dagster_demo/config_raw") / customer_id / "facebook_ads"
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

        result = {
            "customer_id": customer_id,
            "dataset": "ad_performance",
            "transformed_at": datetime.now().isoformat(),
            "records": aggregated_records,
        }

        # Write output
        output_dir = Path("/tmp/dagster_demo/config_processed") / customer_id
        output_path = output_dir / "ad_performance"
        output_path.mkdir(parents=True, exist_ok=True)

        file_path = output_path / f"ad_performance_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(file_path, "w") as f:
            json.dump(result, f, indent=2)

        context.log.info(f"Ad performance aggregated: {file_path}")
        results.append(result)

    context.add_output_metadata({
        "customers_processed": len(config.customer_ids),
        "total_records": sum(len(r["records"]) for r in results),
    })

    return results


@asset(
    name="config_processed_customer_metrics",
    key_prefix=["config_processed"],
    group_name="config_etl",
    ins={
        "config_processed_orders": AssetIn(key=AssetKey(["config_processed", "config_processed_orders"])),
        "config_processed_ad_performance": AssetIn(key=AssetKey(["config_processed", "config_processed_ad_performance"])),
    },
)
def config_processed_customer_metrics(
    context: AssetExecutionContext,
    config: CustomerConfig,
    config_processed_orders,
    config_processed_ad_performance,
):
    """Calculate enriched metrics for configured customers."""
    results = []

    for customer_id in config.customer_ids:
        context.log.info(f"Calculating metrics for customer {customer_id}")

        # Read processed orders
        orders_path = Path("/tmp/dagster_demo/config_processed") / customer_id / "orders"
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
        ad_path = Path("/tmp/dagster_demo/config_processed") / customer_id / "ad_performance"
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

        result = {
            "customer_id": customer_id,
            "dataset": "customer_metrics",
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

        # Write output
        output_dir = Path("/tmp/dagster_demo/config_processed") / customer_id
        output_path = output_dir / "customer_metrics"
        output_path.mkdir(parents=True, exist_ok=True)

        file_path = output_path / f"metrics_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        with open(file_path, "w") as f:
            json.dump(result, f, indent=2)

        context.log.info(f"Metrics calculated: {file_path}")
        results.append(result)

    context.add_output_metadata({
        "customers_processed": len(config.customer_ids),
    })

    return results


# Define jobs
config_all_job = define_asset_job(
    name="config_all_customers_job",
    description="Process data for customers specified via config",
    config={
        "ops": {
            "config_raw_shopify": CustomerConfig,
            "config_raw_google_ads": CustomerConfig,
            "config_raw_facebook_ads": CustomerConfig,
            "config_processed_orders": CustomerConfig,
            "config_processed_ad_performance": CustomerConfig,
            "config_processed_customer_metrics": CustomerConfig,
        }
    }
)


# Schedules
@schedule(
    name="config_high_priority_daily",
    job=config_all_job,
    cron_schedule="0 8 * * *",
)
def config_high_priority_daily_schedule(context):
    """Daily schedule for high priority customers using config."""
    return RunRequest(
        run_key=f"config_high_priority_{context.scheduled_execution_time.strftime('%Y%m%d')}",
        run_config={
            "ops": {
                "config_raw_shopify": {"config": {"customer_ids": HIGH_PRIORITY_CUSTOMERS, "priority": "high"}},
                "config_raw_google_ads": {"config": {"customer_ids": HIGH_PRIORITY_CUSTOMERS, "priority": "high"}},
                "config_raw_facebook_ads": {"config": {"customer_ids": HIGH_PRIORITY_CUSTOMERS, "priority": "high"}},
                "config_processed_orders": {"config": {"customer_ids": HIGH_PRIORITY_CUSTOMERS, "priority": "high"}},
                "config_processed_ad_performance": {"config": {"customer_ids": HIGH_PRIORITY_CUSTOMERS, "priority": "high"}},
                "config_processed_customer_metrics": {"config": {"customer_ids": HIGH_PRIORITY_CUSTOMERS, "priority": "high"}},
            }
        },
        tags={"customer_group": "high_priority", "priority": "high"},
    )


@schedule(
    name="config_low_priority_weekly",
    job=config_all_job,
    cron_schedule="0 2 * * 1",
)
def config_low_priority_weekly_schedule(context):
    """Weekly schedule for low priority customers using config."""
    return RunRequest(
        run_key=f"config_low_priority_{context.scheduled_execution_time.strftime('%Y%m%d')}",
        run_config={
            "ops": {
                "config_raw_shopify": {"config": {"customer_ids": LOW_PRIORITY_CUSTOMERS, "priority": "normal"}},
                "config_raw_google_ads": {"config": {"customer_ids": LOW_PRIORITY_CUSTOMERS, "priority": "normal"}},
                "config_raw_facebook_ads": {"config": {"customer_ids": LOW_PRIORITY_CUSTOMERS, "priority": "normal"}},
                "config_processed_orders": {"config": {"customer_ids": LOW_PRIORITY_CUSTOMERS, "priority": "normal"}},
                "config_processed_ad_performance": {"config": {"customer_ids": LOW_PRIORITY_CUSTOMERS, "priority": "normal"}},
                "config_processed_customer_metrics": {"config": {"customer_ids": LOW_PRIORITY_CUSTOMERS, "priority": "normal"}},
            }
        },
        tags={"customer_group": "low_priority", "priority": "normal"},
    )


# Import sensors
from .etl_trigger_sensor import auto_trigger_etl_sensor


# Combine all definitions
defs = Definitions(
    assets=[
        config_raw_shopify,
        config_raw_google_ads,
        config_raw_facebook_ads,
        config_processed_orders,
        config_processed_ad_performance,
        config_processed_customer_metrics,
    ],
    jobs=[config_all_job],
    schedules=[
        config_high_priority_daily_schedule,
        config_low_priority_weekly_schedule,
    ],
    sensors=[
        auto_trigger_etl_sensor,  # Automatically trigger ETL when ingestion completes
    ],
)
