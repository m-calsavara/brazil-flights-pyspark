"""Column name standardization.

ANAC has renamed the VRA columns over the years
(e.g. "Sigla ICAO Aeroporto Origem" became "ICAO Aeródromo Origem").
This module:
  1. normalizes any header to snake_case without accents;
  2. maps every known variant to a single canonical English name.
"""

import re
import unicodedata

from pyspark.sql import DataFrame


def normalize_name(name: str) -> str:
    """'Sigla ICAO Empresa Aérea' -> 'sigla_icao_empresa_aerea'."""
    name = name.replace("﻿", "")  # strip the BOM that sometimes sticks to the first header
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^0-9a-zA-Z]+", "_", name).strip("_").lower()


def normalize_columns(df: DataFrame) -> DataFrame:
    return df.toDF(*[normalize_name(c) for c in df.columns])


# canonical name -> source variants seen so far (after normalize_name)
ALIASES: dict[str, list[str]] = {
    # NOT "empresa_aerea": in the real files that column is the airline NAME, not its ICAO code
    "airline": ["sigla_icao_empresa_aerea", "icao_empresa_aerea"],
    "flight_number": ["numero_voo", "numero_do_voo"],
    "di_code": ["codigo_autorizacao_di", "codigo_di", "codigo_autorizacao"],
    "line_type": ["codigo_tipo_linha", "tipo_linha"],
    "origin": ["sigla_icao_aeroporto_origem", "icao_aerodromo_origem", "icao_aeroporto_origem"],
    "destination": ["sigla_icao_aeroporto_destino", "icao_aerodromo_destino", "icao_aeroporto_destino"],
    "scheduled_departure": ["partida_prevista"],
    "actual_departure": ["partida_real"],
    "scheduled_arrival": ["chegada_prevista"],
    "actual_arrival": ["chegada_real"],
    "status": ["situacao_voo", "situacao"],
    "justification_code": ["codigo_justificativa", "justificativa"],
    # Descriptive names, only in the newer layout (null for older months). Used for display, never as keys.
    "airline_name": ["empresa_aerea"],
    "origin_name": ["descricao_aeroporto_origem"],
    "destination_name": ["descricao_aeroporto_destino"],
    # ANAC's own delay category ("Pontual", "Atraso 30-60"...), used to cross-check our delay calculation
    "anac_departure_status": ["situacao_partida"],
    "anac_arrival_status": ["situacao_chegada"],
}

CANONICAL_COLUMNS = list(ALIASES)


def find_columns(columns: list[str], canonical: str) -> list[str]:
    """Return EVERY present column that maps to the canonical name.

    There can be more than one: after combining old and new months, Bronze holds both
    'sigla_icao_empresa_aerea' (filled only in old months) and 'icao_empresa_aerea'
    (filled only in new ones)."""
    return [alias for alias in ALIASES[canonical] if alias in columns]
