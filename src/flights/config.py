"""Pipeline path configuration.

The same code runs locally (base = "data"), on GCP (base = "gs://my-bucket") or on Databricks
(base = "/Volumes/catalog/schema/volume"). Only the base path changes: the folder layout is the same.

On Databricks the tables are not folders but Unity Catalog tables: pass `tables="catalog.schema"`
and every layer after the raw files becomes a table name (e.g. workspace.brazil_flights.silver_flights).
Raw CSVs always stay files, under `base`.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Paths:
    base: str
    tables: str | None = None  # "catalog.schema" -> Unity Catalog table names instead of folders

    def _join(self, *parts: str) -> str:
        return "/".join([self.base.rstrip("/"), *parts])

    def _table(self, layer: str, name: str) -> str:
        """data/silver/flights (folder) or catalog.schema.silver_flights (Unity Catalog table)."""
        return f"{self.tables}.{layer}_{name}" if self.tables else self._join(layer, name)

    @property
    def raw(self) -> str:
        """Original CSV files downloaded from ANAC."""
        return self._join("raw", "vra")

    @property
    def raw_aerodromes(self) -> str:
        """ANAC's public aerodrome registry (a single CSV, replaced by each new download)."""
        return self._join("raw", "aerodromes")

    @property
    def bronze(self) -> str:
        """Raw data stored as a Delta table, every column as string."""
        return self._table("bronze", "vra")

    @property
    def silver(self) -> str:
        """Clean, typed data with derived columns."""
        return self._table("silver", "flights")

    @property
    def silver_aerodromes(self) -> str:
        """Clean aerodrome registry: one row per ICAO code, used to enrich Gold."""
        return self._table("silver", "aerodromes")

    def gold(self, table: str) -> str:
        """Aggregated tables, ready for analysis."""
        return self._table("gold", table)


# Departure delay (in minutes) above which a flight counts as "delayed".
# 15 minutes is the international standard for on-time performance.
DELAY_THRESHOLD_MIN = 15

# Departures this far from schedule are flagged as `delay_outlier`; Gold leaves them out of delay
# metrics only. The limits are asymmetric because the data is (2025, domestic):
#   - early: departures 1-3 h early are rare and tail off smoothly; beyond 3 h almost all sit at
#     ~24 h early (the actual date is one day off, e.g. exactly -1440 min). A scheduled flight
#     cannot leave hours early, so these are date typos.
#   - late: multi-day delays can be real (e.g. aircraft grounded abroad), but a day or more late is
#     also where typos land (one flight was "31 days late"). The two can't be told apart reliably.
MAX_EARLY_DEPARTURE_MIN = 3 * 60
MAX_LATE_DEPARTURE_MIN = 24 * 60

# Line types included in the Gold tables.
# "N" = domestic passenger flights (ANAC "linha nacional mista").
GOLD_LINE_TYPES = ["N"]

# Minimum completed flights for a route to enter the ranking (keeps rare routes off the top).
MIN_ROUTE_FLIGHTS = 100
