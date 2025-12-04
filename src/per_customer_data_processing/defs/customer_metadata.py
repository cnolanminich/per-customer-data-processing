"""
Customer metadata for timezone-based scheduling and grouping.
"""
from dataclasses import dataclass
from typing import Literal


@dataclass
class CustomerMetadata:
    """Metadata for a customer including timezone and characteristics."""

    customer_id: str
    timezone: str  # IANA timezone (e.g., "America/New_York")
    stage: Literal["onboarding", "funded", "churned"]
    size: Literal["small", "medium", "large"]  # Affects data pull duration

    @property
    def is_onboarding(self) -> bool:
        """Check if customer is in onboarding stage (speed critical)."""
        return self.stage == "onboarding"

    @property
    def expected_pull_duration_minutes(self) -> int:
        """Estimate data pull duration based on customer size."""
        return {
            "small": 5,
            "medium": 15,
            "large": 45,
        }[self.size]


# Customer database - in production, this would come from a database or API
CUSTOMERS = {
    # Onboarding customers - speed is critical, use their timezone
    "onboarding_cust_001": CustomerMetadata(
        customer_id="onboarding_cust_001",
        timezone="America/New_York",  # EST
        stage="onboarding",
        size="small",
    ),
    "onboarding_cust_002": CustomerMetadata(
        customer_id="onboarding_cust_002",
        timezone="America/Los_Angeles",  # PST
        stage="onboarding",
        size="medium",
    ),
    "onboarding_cust_003": CustomerMetadata(
        customer_id="onboarding_cust_003",
        timezone="Europe/London",  # GMT
        stage="onboarding",
        size="small",
    ),

    # Funded customers - can group for efficiency
    "funded_cust_001": CustomerMetadata(
        customer_id="funded_cust_001",
        timezone="America/New_York",
        stage="funded",
        size="large",
    ),
    "funded_cust_002": CustomerMetadata(
        customer_id="funded_cust_002",
        timezone="America/Chicago",  # CST
        stage="funded",
        size="medium",
    ),
    "funded_cust_003": CustomerMetadata(
        customer_id="funded_cust_003",
        timezone="America/Denver",  # MST
        stage="funded",
        size="small",
    ),
    "funded_cust_004": CustomerMetadata(
        customer_id="funded_cust_004",
        timezone="Europe/Paris",  # CET
        stage="funded",
        size="large",
    ),
    "funded_cust_005": CustomerMetadata(
        customer_id="funded_cust_005",
        timezone="Asia/Tokyo",
        stage="funded",
        size="medium",
    ),
}


def get_customers_by_stage(stage: Literal["onboarding", "funded", "churned"]) -> list[CustomerMetadata]:
    """Get all customers in a specific stage."""
    return [c for c in CUSTOMERS.values() if c.stage == stage]


def get_customers_by_timezone(timezone: str) -> list[CustomerMetadata]:
    """Get all customers in a specific timezone."""
    return [c for c in CUSTOMERS.values() if c.timezone == timezone]


def get_onboarding_customers() -> list[CustomerMetadata]:
    """Get all onboarding customers (speed critical)."""
    return get_customers_by_stage("onboarding")


def get_funded_customers() -> list[CustomerMetadata]:
    """Get all funded customers (can batch)."""
    return get_customers_by_stage("funded")


def get_customer_metadata(customer_id: str) -> CustomerMetadata:
    """Get metadata for a specific customer."""
    return CUSTOMERS[customer_id]
