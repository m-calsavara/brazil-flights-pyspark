"""Pipeline path configuration.

The same code runs locally (base = "data") or on GCP (base = "gs://my-bucket").
Only the base path changes: the folder layout is always the same.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Paths:
    base: str

    def _join(self, *parts: str) -> str:
        return "/".join([self.base.rstrip("/"), *parts])

    @property
    def raw(self) -> str:
        """Original CSV files downloaded from ANAC."""
        return self._join("raw", "vra")

    @property
    def bronze(self) -> str:
        """Raw data stored as Parquet, every column as string."""
        return self._join("bronze", "vra")

    @property
    def silver(self) -> str:
        """Clean, typed data with derived columns."""
        return self._join("silver", "flights")

    def gold(self, table: str) -> str:
        """Aggregated tables, ready for analysis."""
        return self._join("gold", table)


# Departure delay (in minutes) above which a flight counts as "delayed".
# 15 minutes is the international standard for on-time performance.
DELAY_THRESHOLD_MIN = 15

# A departure more than 24 h away from schedule (late OR early) is flagged as `delay_outlier`.
# In the real data these are a mix of genuine multi-day delays and date typos (e.g. the wrong month).
# Since the two can't be told apart reliably, Gold leaves them out of delay metrics only.
MAX_PLAUSIBLE_DELAY_MIN = 24 * 60

# Line types included in the Gold tables.
# "N" = domestic passenger flights (ANAC "linha nacional mista").
GOLD_LINE_TYPES = ["N"]

# Minimum completed flights for a route to enter the ranking (keeps rare routes off the top).
MIN_ROUTE_FLIGHTS = 100
