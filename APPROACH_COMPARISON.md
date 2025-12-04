# Approach Comparison: Partition-Based vs Config-Based

This document provides a detailed comparison of the two approaches implemented in this demo.

## Quick Decision Guide

```
Do you have < 500 customers?
├─ YES → Use Partition-Based (better UI/UX)
└─ NO → Continue...
    │
    Do customers change frequently (add/remove daily)?
    ├─ YES → Use Config-Based (more dynamic)
    └─ NO → Use Partition-Based (better visibility)
```

## Side-by-Side Code Comparison

### Defining Assets

#### Partition-Based Approach

```python
# Each customer is a partition
customer_partitions = StaticPartitionsDefinition([
    "high_priority_cust_001",
    "low_priority_cust_001",
    # ...
])

@asset(
    key_prefix=["partitioned_raw"],
    partitions_def=customer_partitions,  # ← Partitioned by customer
    group_name="partitioned_ingestion",
)
def shopify(context: AssetExecutionContext):
    customer_id = context.partition_key  # ← Get customer from partition
    # Process for this specific customer
```

**Key characteristics:**
- Simple `@asset` decorator with partitions
- One execution per partition (customer)
- Context automatically provides partition key
- Clear in UI which customers processed

#### Config-Based Approach

```python
# Single asset that accepts runtime config for customer selection
class CustomerConfig(Config):
    customer_ids: list[str] = Field(
        description="List of customer IDs to process"
    )

@asset(
    name="config_raw_shopify",
    key_prefix=["config_raw"],
    group_name="config_ingestion",
)
def config_raw_shopify(context: AssetExecutionContext, config: CustomerConfig):
    # Process all customers specified in config
    for customer_id in config.customer_ids:
        # Process for this customer
        ...
```

**Key characteristics:**
- Single asset with runtime customer selection
- Maximum flexibility via config
- Customer list determined at materialization time
- No partitions needed

### Scheduling

#### Partition-Based Approach

```python
@schedule(
    name="high_priority_daily",
    job=all_customers_job,
    cron_schedule="0 8 * * *",
)
def high_priority_daily_schedule(context):
    # Generate run request for each underwriting customer
    for customer_id in HIGH_PRIORITY_CUSTOMERS:
        yield RunRequest(
            partition_key=customer_id,  # ← Target specific partition
            tags={"priority": "high"}
        )
```

**Advantages:**
- ✅ One schedule, multiple customers via RunRequests
- ✅ Partition key clearly indicates which customer
- ✅ Run history tracked per partition

#### Config-Based Approach

```python
underwriting_schedule = ScheduleDefinition(
    name="high_priority_daily",
    job=data_ingestion_job,
    cron_schedule="0 8 * * *",
)

# Need sensor to trigger specific customers
@sensor(job=data_ingestion_job)
def customer_selector_sensor(context):
    # Custom logic to determine which customers
    for customer_id in get_underwriting_customers():
        yield RunRequest(
            tags={"customer_id": customer_id}  # ← Customer in tags only
        )
```

**Advantages:**
- ✅ Can use complex logic to select customers
- ✅ Dynamic customer determination at runtime
- ⚠️ Customer tracking via tags, not partitions

### Backfilling

#### Partition-Based Approach

```bash
# UI: Click "Backfill" → Select partitions → Execute
# CLI:
dagster asset backfill \
    --partition-selector high_priority_cust_001 \
    --from 2024-01-01 \
    --to 2024-01-31
```

**UI Experience:**
- Partition grid shows checkboxes
- Select customers visually
- See backfill progress per customer
- Resume failed backfills easily

#### Config-Based Approach

```bash
# Need to manually launch runs
for customer in underwriting_001 funded_001; do
    dagster asset materialize \
        --select "raw/${customer}/*"
done
```

**UI Experience:**
- No built-in backfill UI
- Need to launch multiple runs manually
- Track via run tags
- More manual tracking

### UI Visualization

#### Partition-Based Approach

**Asset Page:**
```
partitioned_raw/shopify                    [📊 Partition Grid]
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
Partition                  Status    Last Run
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
high_priority_cust_001      ✅       2 hours ago
high_priority_cust_002      ✅       2 hours ago
low_priority_cust_001            ✅       2 days ago
low_priority_cust_002            ⏸️       Never
```

**Lineage View:**
Shows dependencies clearly with partition context.

#### Config-Based Approach

**Asset Page:**
```
raw/high_priority_cust_001/shopify    ✅ 2 hours ago
raw/high_priority_cust_002/shopify    ✅ 2 hours ago
raw/low_priority_cust_001/shopify          ✅ 2 days ago
raw/low_priority_cust_002/shopify          ⏸️ Never
```

**Lineage View:**
Shows more assets (one per customer-source combination).

### Adding New Customers

#### Partition-Based Approach

```python
# Step 1: Update partition definition
LOW_PRIORITY_CUSTOMERS = [
    "low_priority_cust_001",
    "low_priority_cust_002",
    "low_priority_cust_003",
    "low_priority_cust_NEW",  # ← Add here
]

customer_partitions = StaticPartitionsDefinition(
    HIGH_PRIORITY_CUSTOMERS + LOW_PRIORITY_CUSTOMERS
)

# Step 2: Code reload (no other changes needed)
# Step 3: New partition appears in UI automatically
```

**Process:**
- ✅ Single place to update
- ✅ No asset code changes
- ⚠️ Requires code deploy
- ⚠️ All assets get new partition

#### Config-Based Approach

```python
# Step 1: Add to customer list
ALL_CUSTOMERS = [
    "high_priority_cust_001",
    "low_priority_cust_001",
    "low_priority_cust_NEW",  # ← Add here
]

# Step 2: Rebuild definitions
ingestion_defs = build_data_source_ingestion_defs(
    customer_ids=ALL_CUSTOMERS,  # ← Automatically includes new customer
    data_sources=["shopify", "google_ads", "facebook_ads"],
)

# Step 3: Code reload - new assets appear
```

**Process:**
- ✅ Single place to update
- ✅ Automatic asset generation
- ✅ Can add without deploy (if loaded from config file)
- ✅ Only new customer's assets created

### Error Handling & Retries

#### Partition-Based Approach

```python
# One partition fails → doesn't block others
# Retry specific partition:
dagster asset materialize --partition high_priority_cust_001

# UI: Failed partition shows in grid, click to retry
```

**Isolation:**
- ✅ Clear which customer failed
- ✅ Easy to retry specific customer
- ✅ Partition grid shows failures
- ✅ Other customers unaffected

#### Config-Based Approach

```python
# One customer's asset fails → doesn't block others
# Retry specific customer:
dagster asset materialize --select "raw/high_priority_cust_001/*"

# UI: Asset shows failed, click to retry
```

**Isolation:**
- ✅ Clear which customer failed
- ✅ Can retry via asset selection
- ⚠️ Need to know asset naming pattern
- ✅ Other customers unaffected

## Real-World Scenarios

### Scenario 1: Daily Operations

**Partition-Based:**
```
8:00 AM - Schedule triggers
↓
Creates 3 RunRequests (one per underwriting customer)
↓
UI shows partition grid: all green ✅
↓
Team member sees at a glance all customers processed
```

**Config-Based:**
```
8:00 AM - Schedule triggers
↓
Sensor evaluates which customers to run
↓
Creates RunRequests with customer tags
↓
Team member filters runs by tag to see status
```

### Scenario 2: Customer Requests Re-processing

**Partition-Based:**
```
Customer: "Can you reprocess last week for me?"
Engineer: Opens UI → Selects customer partition → Clicks backfill → Selects date range → Done
Time: 30 seconds
```

**Config-Based:**
```
Customer: "Can you reprocess last week for me?"
Engineer: Writes script to launch runs for customer's assets for each day
Time: 5 minutes
```

### Scenario 3: Investigating Issues

**Partition-Based:**
```
Alert: High failure rate
↓
Open partition grid
↓
Visually see which customers failing
↓
Notice all low_priority_cust_* failing
↓
Identify systemic issue with funded customer connector
```

**Config-Based:**
```
Alert: High failure rate
↓
Open runs page
↓
Filter by failed status
↓
Look at tags to identify customer pattern
↓
Identify systemic issue
```

## Performance Considerations

### Partition-Based

**Metadata overhead:**
- Partition info stored per asset materialization
- Partition status queries can be slower with 1000+ partitions
- Partition grid rendering can be slow with many partitions

**Best for:**
- < 1000 customers
- Regular, predictable processing
- When UI performance matters

### Config-Based

**Code generation overhead:**
- Creating assets at definition time
- More assets in the asset graph
- Graph traversal can be slower with 10,000+ assets

**Best for:**
- 1000+ customers
- Dynamic customer sets
- When flexibility matters more than UI

## Migration Path

### From Config-Based → Partition-Based

```python
# Before: Config-driven asset
@asset
def shopify(context, config: CustomerConfig):
    for customer_id in config.customer_ids:
        # Process each customer
        ...

# After: Partitioned asset
@asset(partitions_def=customer_partitions)
def shopify(context):
    customer_id = context.partition_key
    # Process this partition's customer
    ...
```

**Why migrate:**
- Want better UI visibility
- Need backfill support
- Want partition grid view

### From Partition-Based → Config-Based

```python
# Before: Partitioned asset
@asset(partitions_def=customer_partitions)
def shopify(context):
    customer_id = context.partition_key
    # Process this partition

# After: Config-driven asset
@asset
def shopify(context, config: CustomerConfig):
    for customer_id in config.customer_ids:
        # Process each customer
        ...
```

**Why migrate:**
- Need runtime customer selection
- Want more flexibility
- Don't need partition UI features

## Recommendation

### Start Here: Partition-Based ⭐
**Use partition-based if:**
- You have < 500 customers
- UI visibility is important
- You want built-in Dagster features (backfills, partition grid)
- Your customer base is relatively stable
- **This is the right choice for 80% of use cases**

### Consider: Config-Based
**Use config-based if:**
- You have > 1000 customers
- Customers are added/removed daily
- You need maximum flexibility
- You're comfortable building custom tooling
- UI features are less critical

### Hybrid Approach
**Consider a hybrid:**
- Use partitions for customer *tiers* rather than individual customers
- Example: `["underwriting", "funded", "churned"]` as partitions
- Within each partition, dynamically determine which customers to process
- Balances UI visibility with flexibility

## Conclusion

Both approaches are valid and production-ready. The partition-based approach provides the best developer and operator experience for most use cases. The config-based approach offers more flexibility at the cost of UI features.

**For this demo's use case (8 customers, clear groupings)**: Partition-based is the clear winner ✅

**If scaling to 10,000+ customers**: Config-based or hybrid becomes more attractive
