# Timezone-Based Scheduling & Automatic ETL Triggering

This document explains the production-ready timezone scheduling and automatic ETL triggering features implemented in this demo.

## Overview

This demo implements a real-world pattern where:
1. **Data pulls happen at customer midnight** - Ensures complete daily data
2. **Onboarding customers get priority** - Speed is critical for this stage
3. **ETL triggers automatically** - No manual intervention needed
4. **Customer size affects batching** - Large customers processed differently than small ones

## Architecture

```
Customer Midnight (Timezone-Aware)
          ↓
    Data Ingestion
    (Shopify, Google Ads, Facebook Ads)
          ↓
    Sensor Detects Completion
          ↓
    ETL Triggered Automatically
    (Grouping by customer size)
          ↓
    Processed Data Ready
```

## 1. Customer Metadata

All customers have metadata including:
- **Timezone**: IANA timezone (e.g., "America/New_York")
- **Stage**: onboarding, funded, or churned
- **Size**: small, medium, or large (affects data pull duration)

**File**: `customer_metadata.py`

```python
@dataclass
class CustomerMetadata:
    customer_id: str
    timezone: str
    stage: Literal["onboarding", "funded", "churned"]
    size: Literal["small", "medium", "large"]
```

**Example Customers:**
```python
"onboarding_cust_001": CustomerMetadata(
    customer_id="onboarding_cust_001",
    timezone="America/New_York",  # EST
    stage="onboarding",
    size="small",
)
```

## 2. Timezone-Based Scheduling

### How It Works

For **onboarding customers** (where speed is critical):
- Each unique timezone gets its own schedule
- Schedule runs at 00:05 (5 minutes after midnight) in that timezone
- Processes all onboarding customers in that timezone

**File**: `timezone_scheduling.py`

### Schedules Created

The demo automatically creates schedules for each timezone:

- `onboarding_america_new_york_midnight` - Runs at 00:05 EST
- `onboarding_america_los_angeles_midnight` - Runs at 00:05 PST
- `onboarding_europe_london_midnight` - Runs at 00:05 GMT

### Why Midnight?

Running just after midnight in customer timezone ensures:
- ✅ Complete daily data (full 24 hours)
- ✅ Data available first thing in the morning
- ✅ Consistent daily snapshots
- ✅ No partial data issues

### Code Example

```python
@schedule(
    name="onboarding_america_new_york_midnight",
    job=config_all_job,
    cron_schedule="5 0 * * *",  # 00:05
    execution_timezone="America/New_York",  # EST
)
def schedule_func(context):
    # Get all onboarding customers in this timezone
    customers = get_customers_by_timezone("America/New_York")
    onboarding = [c for c in customers if c.is_onboarding]

    return RunRequest(
        run_config={
            "ops": {
                "config_raw_shopify": {
                    "config": {"customer_ids": [c.customer_id for c in onboarding]}
                },
                # ... other sources
            }
        }
    )
```

## 3. Automatic ETL Triggering

### The Problem

After data ingestion completes, you need to:
1. Detect when ALL sources (Shopify, Google Ads, Facebook Ads) are pulled
2. Trigger ETL only for those customers
3. Avoid re-processing already-processed customers
4. Group customers efficiently (onboarding vs funded, by size)

### The Solution: Sensor-Based Triggering

**File**: `etl_trigger_sensor.py`

The sensor:
- Checks every 30 seconds for new data
- Monitors the file system for completed data pulls
- Tracks which customers have been processed today (using cursor)
- Triggers ETL automatically when all sources are present

### Sensor Logic

```python
@sensor(
    name="auto_trigger_etl_on_ingestion_complete",
    job=config_all_job,
    minimum_interval_seconds=30,
)
def auto_trigger_etl_sensor(context):
    # Check file system for completed data pulls
    for customer_id in CUSTOMERS:
        has_shopify = check_file_exists(customer_id, "shopify")
        has_google_ads = check_file_exists(customer_id, "google_ads")
        has_facebook_ads = check_file_exists(customer_id, "facebook_ads")

        if has_shopify and has_google_ads and has_facebook_ads:
            # All sources complete - trigger ETL
            if not already_processed_today(customer_id):
                yield RunRequest(...)
```

### Intelligent Batching

The sensor groups customers for efficient processing:

**Onboarding Customers** (Speed Critical):
- Processed **individually** for fastest turnaround
- One ETL run per customer
- Tagged with `priority: "high"`

**Funded Customers** (Can Batch):
- Grouped by **size** (small, medium, large)
- Batched together in same-size groups
- More efficient resource utilization

```python
# Onboarding: Individual runs
for customer_id in onboarding_customers:
    yield RunRequest(
        run_config={"customer_ids": [customer_id]},  # Single customer
        tags={"priority": "high"}
    )

# Funded: Batched by size
yield RunRequest(
    run_config={"customer_ids": all_small_customers},  # Batch
    tags={"size": "small"}
)
```

## 4. Customer Size & Pull Duration

Different customer sizes have different data pull durations:

| Size   | Expected Duration | Example                |
|--------|------------------|------------------------|
| Small  | 5 minutes        | New onboarding customer |
| Medium | 15 minutes       | Growing business       |
| Large  | 45 minutes       | Enterprise customer    |

### Why This Matters

**Batching by size prevents:**
- Small customers waiting for large customers
- Inefficient resource usage
- Unpredictable completion times

**Example:**
```
❌ Bad: Batch [small, large, small]
   - First small completes in 5 min, but must wait 45 min for large
   - Second small also waits 45 min

✅ Good: Batch [small, small], Batch [large]
   - Small batch completes in 5 min
   - Large batch completes in 45 min independently
```

## 5. End-to-End Flow

### Onboarding Customer (onboarding_cust_001 in EST)

**Time: 00:05 EST**
```
1. Schedule: onboarding_america_new_york_midnight triggers
   → Pulls Shopify data for onboarding_cust_001
   → Pulls Google Ads data for onboarding_cust_001
   → Pulls Facebook Ads data for onboarding_cust_001

2. Time: 00:10 EST (5 min later, data pull complete)
   → Sensor detects all 3 sources present
   → Automatically triggers ETL
   → ETL runs with config: {"customer_ids": ["onboarding_cust_001"]}
   → Processes orders, ad_performance, customer_metrics

3. Time: 00:12 EST (ETL complete, 2 min later)
   → Data available for analysis
   → Total time: 7 minutes from midnight
```

### Funded Customer Batch (3 small customers)

**Time: 02:00 Monday (Weekly Schedule)**
```
1. Schedule: funded_weekly triggers for small customers
   → Pulls data for funded_cust_003, funded_cust_006, funded_cust_009

2. Time: 02:15 (15 min later, all pulls complete)
   → Sensor detects completion
   → Groups by size (all "small")
   → Triggers single batched ETL run
   → ETL runs with config: {"customer_ids": ["funded_cust_003", "funded_cust_006", "funded_cust_009"]}

3. Time: 02:18 (3 min later)
   → All 3 customers processed in one run
   → More efficient than 3 separate runs
```

## 6. Monitoring & Observability

### In the Dagster UI

**Schedules Page:**
- See all timezone-specific schedules
- View execution history per timezone
- Check next execution time in each timezone

**Sensors Page:**
- Monitor `auto_trigger_etl_on_ingestion_complete`
- View sensor evaluations every 30 seconds
- See which customers triggered ETL

**Runs Page - Filter by Tags:**
- `trigger: "timezone_midnight"` - Scheduled data pulls
- `trigger: "auto_etl"` - Sensor-triggered ETL
- `stage: "onboarding"` - Onboarding customer runs
- `priority: "high"` - High-priority runs
- `size: "small"/"medium"/"large"` - Batched by size

### Cursor Tracking

The sensor uses a cursor to track processed customers:

```json
{
  "onboarding_cust_001_20231204": "2023-12-04T00:12:00",
  "funded_cust_003_20231204": "2023-12-04T02:18:00"
}
```

This prevents:
- Duplicate ETL runs for same customer same day
- Unnecessary reprocessing
- Resource waste

## 7. Production Considerations

### Timezone Management

**Adding a new customer in a new timezone:**
1. Add to `CUSTOMERS` dict with timezone
2. Schedule automatically created on next deploy
3. No code changes needed beyond metadata

**Handling DST:**
- `execution_timezone` handles DST automatically
- Cron remains "5 0 * * *" in local time
- Dagster adjusts UTC execution time

### Scalability

**For 100+ customers:**
- Sensor checks become more expensive
- Consider: Query Dagster event log instead of file system
- Consider: Use database to track completion state

**For 1000+ customers:**
- Group timezones (e.g., "US East Coast" = EST + nearby)
- Use partition-based approach for better UI
- Consider separate code locations per region

### Error Handling

**What if one source fails?**
- Sensor won't trigger ETL (needs all 3 sources)
- Customer waits until next scheduled pull
- Can manually trigger ETL with `priority: "high"`

**What if ETL fails?**
- Sensor cursor not updated
- Will retry on next evaluation (30 seconds)
- Can manually re-trigger

### Testing

**Test timezone schedules:**
```python
# Set current time to midnight EST
with freeze_time("2023-12-04 00:05:00", tz="America/New_York"):
    # Evaluate schedule
    result = schedule_func(context)
    assert len(result.run_config["ops"]) > 0
```

**Test sensor:**
```python
# Create mock data files
create_file(customer_id="onboarding_cust_001", source="shopify")
create_file(customer_id="onboarding_cust_001", source="google_ads")
create_file(customer_id="onboarding_cust_001", source="facebook_ads")

# Evaluate sensor
result = sensor_func(context)
assert len(result.run_requests) == 1
```

## 8. Comparison: Partition-Based vs Config-Based Timezone

| Feature | Partition-Based | Config-Based (This Approach) |
|---------|----------------|------------------------------|
| Timezone Support | ❌ Partitions don't support per-partition timezones | ✅ Full timezone support per customer |
| Dynamic Customer List | ⚠️ Requires code changes | ✅ Add to metadata only |
| UI Visibility | ✅ Great partition grid | ⚠️ Less visible (run tags) |
| Batching Flexibility | ⚠️ Fixed partition groups | ✅ Dynamic batching by size |
| Best For | Stable customer base, clear groupings | Dynamic customers, timezone-specific needs |

## Summary

This implementation demonstrates production-ready patterns for:

✅ **Timezone-aware scheduling** - Pull data at customer midnight
✅ **Automatic ETL triggering** - No manual intervention
✅ **Intelligent batching** - Grouped by customer characteristics
✅ **Priority handling** - Onboarding customers get speed
✅ **Scalable architecture** - Sensor-based, event-driven

Perfect for SaaS platforms processing per-customer data across global timezones!
