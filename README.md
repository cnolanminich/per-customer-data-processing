# Per-Customer Data Processing Demo

This Dagster demo showcases two different approaches for handling per-customer data processing at scale, specifically designed for companies that manage separate data connections for each customer.

## Use Case

Your company runs data pulls from customers' connected data sources (Shopify, Google Ads, Facebook Ads, etc.) with these requirements:

1. **Per-customer, per-connector data pulls** - Each customer has independent connections
2. **Different cadences** - High priority customers need daily processing, low priority customers can be processed weekly
3. **Selective processing** - Ability to process a subset of customers independently
4. **Efficient batching** - Process customers in batches to manage resources
5. **S3 partitioned storage** - Store processed data in customer-partitioned S3 locations

## Demo Architecture

### Data Flow

```
Raw Data Ingestion → ETL Processing → Enriched Metrics
```

#### 1. Raw Data Ingestion
- **Shopify**: Order data from customer stores
- **Google Ads**: Campaign performance metrics
- **Facebook Ads**: Ad spend and engagement data

#### 2. ETL Processing
- **Orders Processing**: Transform and clean order data
- **Ad Performance Aggregation**: Combine Google + Facebook ads
- **Customer Metrics**: Calculate ROAS, LTV, and other KPIs

#### 3. Output
- All data stored in S3-like partitioned structure: `s3://data-lake/customers/{customer_id}/{dataset}/`

### Customer Groups

- **High Priority Customers** (3 customers): High priority, daily processing
- **Low Priority Customers** (5 customers): Normal priority, weekly batch processing

## Two Approaches Demonstrated

This demo implements **both approaches** to help you choose the best fit for your use case.

### 🎯 Approach 1: Partition-Based (Default, Recommended)

**Location**: `src/per_customer_data_processing/defs/partition_based_approach.py`

**How it works:**
- Each customer is a partition
- Clear UI visibility with partition status grids
- Built-in backfill support
- Easy audit trails

**Pros:**
- ✅ **Best UI visibility** - Partition grid shows exactly which customers have been processed
- ✅ **Clear history tracking** - See processing status per customer over time
- ✅ **Easy backfills** - Use Dagster's built-in partition backfill UI
- ✅ **Audit-friendly** - Clear record of what ran when for each customer
- ✅ **Simple mental model** - One partition = one customer

**Cons:**
- ⚠️ All partitions defined upfront (less dynamic for adding customers)
- ⚠️ Can have many partitions if you have thousands of customers
- ⚠️ Partition definitions need updates when adding new customers

**When to use:**
- You have a stable, manageable number of customers (< 1000)
- You need clear visibility and audit trails
- You want to use Dagster's partition UI features
- **This is the recommended approach for most use cases**

### 🛠️ Approach 2: Config-Based

**Location**: `src/per_customer_data_processing/defs/config_based_approach.py`

**How it works:**
- Assets exist for all customers
- Use job selection to target specific customer groups
- Sensors monitor completion and trigger dependent jobs

**Pros:**
- ✅ **Maximum flexibility** - Can process any subset of customers dynamically
- ✅ **Easy to add customers** - No partition definition updates needed
- ✅ **Programmatic control** - Use sensors and config to control execution
- ✅ **Good for dynamic customer sets** - Customers added/removed frequently

**Cons:**
- ⚠️ Less visible in UI (no partition grid view)
- ⚠️ Harder to track per-customer processing history
- ⚠️ More complex scheduling logic
- ⚠️ Manual asset selection required for targeting customer groups

**When to use:**
- You have a highly dynamic customer base
- You need maximum flexibility in customer selection
- You want programmatic control via sensors
- UI visibility is less critical than flexibility

## Both Approaches Active Simultaneously

Both approaches are loaded at the same time, so you can compare them side-by-side in the Dagster UI!

**Partition-based assets** (6 assets with 8 customer partitions each):
- `partitioned_raw/shopify`, `partitioned_raw/google_ads`, `partitioned_raw/facebook_ads`
- `partitioned_processed/orders`, `partitioned_processed/ad_performance`, `partitioned_processed/customer_metrics`
- Each asset has 8 partitions (one per customer)
- Customer selection via partition key

**Config-based assets** (6 assets that process multiple customers via config):
- `config_raw/config_raw_shopify`, `config_raw/config_raw_google_ads`, `config_raw/config_raw_facebook_ads`
- `config_processed/config_processed_orders`, `config_processed/config_processed_ad_performance`, `config_processed/config_processed_customer_metrics`
- Each asset accepts a `CustomerConfig` with a list of `customer_ids` to process
- Customer selection via runtime config

**Key Difference:**
- **Partitions**: Customer set defined at code time, visible in UI partition grid
- **Config**: Customer list passed at runtime via config, maximum flexibility

This allows you to:
- Compare UI visibility (partition grid vs single assets)
- See partition-based scheduling vs config-based scheduling
- Understand when to use each approach
- Experience both patterns in the same UI

## Quick Start

### 1. Install Dependencies

```bash
uv sync
```

### 2. Check Definitions

```bash
uv run dg check defs
```

### 3. View Asset Structure

```bash
uv run dg list defs
```

### 4. Start Development Server

```bash
uv run dg dev
```

Then open http://localhost:3000

### 5. Materialize Assets

#### Partition-Based Approach

In the Dagster UI:
1. Navigate to "Assets" → "Asset Groups" → "partitioned_ingestion"
2. Click "Materialize" on `partitioned_raw/shopify`
3. Select partition(s) to materialize (e.g., `high_priority_cust_001`)
4. Click "Materialize"

Or use the CLI:
```bash
# Materialize all assets for a specific customer
uv run dagster asset materialize -m per_customer_data_processing --partition high_priority_cust_001
```

#### Config-Based Approach

**Using the Job with Config:**

In the Dagster UI:
1. Navigate to "Jobs" → "config_all_customers_job"
2. Click "Launchpad"
3. In the config editor, specify which customers to process:

```yaml
ops:
  config_raw_shopify:
    config:
      customer_ids:
        - high_priority_cust_001
        - low_priority_cust_001
      priority: high
  config_raw_google_ads:
    config:
      customer_ids:
        - high_priority_cust_001
        - low_priority_cust_001
      priority: high
  config_raw_facebook_ads:
    config:
      customer_ids:
        - high_priority_cust_001
        - low_priority_cust_001
      priority: high
  config_processed_orders:
    config:
      customer_ids:
        - high_priority_cust_001
        - low_priority_cust_001
      priority: high
  config_processed_ad_performance:
    config:
      customer_ids:
        - high_priority_cust_001
        - low_priority_cust_001
      priority: high
  config_processed_customer_metrics:
    config:
      customer_ids:
        - high_priority_cust_001
        - low_priority_cust_001
      priority: high
```

4. Click "Launch Run"

**Or Materialize Individual Assets:**

1. Navigate to Assets → "config_raw/config_raw_shopify"
2. Click "Materialize"
3. In the config section, specify customers:
```yaml
customer_ids:
  - high_priority_cust_001
  - high_priority_cust_002
priority: high
```

**Key Advantage**: You can specify ANY customer list at runtime without code changes!

## Asset Dependencies

The demo creates a clear lineage:

```
Raw Data Sources:
├── partitioned_raw/shopify (no deps)
├── partitioned_raw/google_ads (no deps)
└── partitioned_raw/facebook_ads (no deps)

Processed Data:
├── partitioned_processed/orders
│   └── depends on: shopify
├── partitioned_processed/ad_performance
│   └── depends on: google_ads, facebook_ads
└── partitioned_processed/customer_metrics
    └── depends on: orders, ad_performance
```

## Schedules & Automation

### Partition-Based Approach

**Schedules:**
- **`high_priority_daily`**: Runs daily at 8 AM for high priority customers
- **`low_priority_weekly`**: Runs Monday at 2 AM for low priority customers (batch)

Each schedule generates separate run requests for each customer in the group, allowing parallel processing.

**Sensors:**

**Timezone-Aware Data Pull** (🌍):
- **`timezone_aware_data_pull_sensor`**: Monitors customer timezones and triggers partition runs
  - Checks every minute to see if it's past midnight in each customer's timezone
  - Only triggers if new data is available (hasn't been pulled today)
  - Ensures complete daily data by pulling just after midnight
  - Uses cursor to track daily pulls per customer
  - Triggers specific partition for each customer

**Event-Driven Data Processing** (🎯):
- **`new_data_detection_sensor`**: Triggers partition runs when new data files are detected
  - Checks every 5 minutes for new files in raw data directories
  - Compares file modification times against cursor (last processed time)
  - Includes throttling to prevent excessive runs (minimum 1 hour between runs)
  - Event-driven alternative to schedule-based processing
  - Perfect for scenarios where data arrives unpredictably

**External API Integration** (🔌):
- **`external_api_data_ready_sensor`**: Polls external API for data readiness signals
  - Checks every minute for "data ready" markers
  - Useful for webhook-based or API-based data pipelines
  - Demonstrates integration with external systems
  - Example pattern for vendor API polling

### Config-Based Approach (Production-Ready Features)

**Schedules:**
- **`config_high_priority_daily`**: Daily at 8 AM, targets all high priority customers
- **`config_low_priority_weekly`**: Weekly on Monday at 2 AM, targets low priority customers in batches

**Sensors:**

**Timezone-Aware Data Pull Sensor** (NEW! 🌍):
- **`timezone_aware_data_pull_sensor`**: Monitors customer timezones and triggers data pulls
  - Checks every minute to see if it's past midnight in each customer's timezone
  - Only triggers if new data is available (hasn't been pulled today)
  - Ensures complete daily data by pulling just after midnight in customer timezone
  - Uses cursor to track daily pulls per customer
  - Works with partition-based approach for customer isolation

**Automatic ETL Triggering** (⚡):
- **`auto_trigger_etl_on_ingestion_complete`**: Monitors data ingestion completion
  - Detects when all sources (Shopify, Google Ads, Facebook Ads) complete for a customer
  - Automatically triggers ETL without manual intervention
  - Batches by customer size for efficiency (small/medium/large)
  - Processes onboarding customers individually for speed

## Key Concepts Demonstrated

### 1. Per-Customer Isolation
Each customer's data is processed independently, preventing one customer's issues from affecting others.

### 2. Priority-Based Processing
High-priority customers (underwriting) processed more frequently than lower-priority (funded).

### 3. Batch Processing
Ability to process multiple customers in parallel while controlling resource usage.

### 4. S3 Partitioned Storage
Data stored in customer-partitioned structure for easy access and compliance: `customer={customer_id}/`.

### 5. Multi-Source Integration
Demonstrates pulling from multiple data sources per customer and aggregating them.

### 6. Incremental Processing
Can process subsets of customers without reprocessing everything.

## File Structure

```
src/per_customer_data_processing/
├── definitions.py                          # Main definitions (switch approaches here)
└── defs/
    ├── data_source_ingestion.py           # Shared: Data ingestion logic
    ├── customer_etl.py                    # Shared: ETL transformation logic
    ├── partition_based_approach.py        # Approach 1: Partition-based
    └── config_based_approach.py           # Approach 2: Config-based
```

## Output Locations

All data is written to local filesystem for demo purposes:

- **Raw data**: `/tmp/dagster_demo/raw_data/{customer_id}/{source}/`
- **Processed data**: `/tmp/dagster_demo/processed_data/{customer_id}/{dataset}/`
- **Partitioned (approach 1)**: `/tmp/dagster_demo/partitioned_*/`

In production, these would map to S3:
- `s3://data-lake/customers/{customer_id}/raw/{source}/`
- `s3://data-lake/customers/{customer_id}/processed/{dataset}/`

## Scaling Considerations

### For 100s of Customers
- ✅ Partition-based approach works great
- ✅ Clear UI visibility for all customers
- ✅ Easy to manage and monitor

### For 1000s of Customers
- Consider partition-based with time windows (e.g., MultiPartitionsDefinition)
- Or switch to config-based for more dynamic control
- Use run tags for grouping and filtering in the UI

### For 10,000+ Customers
- Config-based approach likely better
- Use sensors with cursors to track processing
- Consider sharding customers across multiple code locations
- Use Dagster+ for cloud-scale orchestration

## Comparison Summary

| Feature | Partition-Based | Config-Based |
|---------|----------------|--------------|
| UI Visibility | ⭐⭐⭐⭐⭐ Excellent partition grid | ⭐⭐⭐ Good, but manual |
| History Tracking | ⭐⭐⭐⭐⭐ Built-in per partition | ⭐⭐ Via run tags |
| Flexibility | ⭐⭐⭐ Good, but needs partition defs | ⭐⭐⭐⭐⭐ Excellent |
| Backfills | ⭐⭐⭐⭐⭐ Built-in UI support | ⭐⭐ Manual |
| Dynamic Customers | ⭐⭐ Requires code changes | ⭐⭐⭐⭐⭐ Fully dynamic |
| Complexity | ⭐⭐⭐⭐ Simple | ⭐⭐⭐ More complex |
| Recommended For | Stable customer base | Highly dynamic |

## Next Steps

### To Adapt for Your Use Case

1. **Replace mock data sources** in `data_source_ingestion.py` with real API calls
2. **Update ETL logic** in `customer_etl.py` to match your business rules
3. **Configure S3 paths** to match your data lake structure
4. **Add authentication** for customer data sources
5. **Implement error handling** and retry logic
6. **Add data quality checks** using Dagster's asset checks
7. **Set up alerts** for failed runs or SLA breaches

### Production Considerations

- Use Dagster+ for cloud deployment and monitoring
- Implement proper secrets management for customer credentials
- Add resource limits and concurrency controls
- Set up log aggregation and monitoring
- Implement data retention policies
- Add customer-specific SLAs and alerting

## Questions?

This demo is designed to show both approaches side-by-side. For your specific use case:

- **Start with partition-based** if you have < 500 customers and want the best UI/UX
- **Use config-based** if you need maximum flexibility and have a dynamic customer base
- **Consider a hybrid** where you use partitions for customer groupings rather than individual customers

## Resources

- [Dagster Partitions Documentation](https://docs.dagster.io/concepts/partitions-schedules-sensors/partitions)
- [Dagster Jobs Documentation](https://docs.dagster.io/concepts/ops-jobs-graphs/jobs)
- [Dagster Asset Selection](https://docs.dagster.io/concepts/assets/asset-selection-syntax)
- [Dagster Schedules & Sensors](https://docs.dagster.io/concepts/partitions-schedules-sensors/schedules)
