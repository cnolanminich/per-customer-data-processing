"""
Main Dagster definitions for per-customer data processing demo.

This demo showcases TWO different approaches for handling per-customer data processing,
both loaded simultaneously so you can compare them side-by-side in the Dagster UI.

1. Partition-based approach (prefix: "partitioned_")
   - Clear visibility in the UI with partition status grids
   - Built-in backfill support
   - Better for audit trails and tracking processing history
   - Recommended for most use cases

2. Config-based approach (prefix: "raw/", "processed/")
   - Fine-grained control over customer selection
   - Use jobs and sensors to target specific customer groups
   - Better for dynamic customer sets
   - More flexibility but less UI visibility

Both approaches process the same data and demonstrate the same use case,
just with different orchestration patterns.
"""

from dagster import Definitions

# Import both approaches
from .defs import partition_based_approach, config_based_approach

# Merge both approaches into a single Definitions object
defs = Definitions.merge(
    partition_based_approach.defs,
    config_based_approach.defs,
)
