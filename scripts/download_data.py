"""Download the monthly VRA (Voo Regular Ativo) files from the ANAC website.

Usage:
    python scripts/download_data.py --year 2025                 # whole year
    python scripts/download_data.py --year 2026 --months 1-6    # some months
    python scripts/download_data.py --year 2026 --months 3,4
    python scripts/download_data.py --aerodromes                # ANAC's public aerodrome registry
    python scripts/download_data.py --year 2025 --aerodromes    # both

Files are saved to data/raw/vra/ and a manifest with the size and SHA-256 of each
file is written to data/raw/manifest.json (good for reproducibility).

If ANAC changes the URL, download the files manually from the ANAC open data page
(https://www.gov.br/anac/pt-br/acesso-a-informacao/dados-abertos) and save them to
data/raw/vra/ named VRA_YYYY_MM.csv.
"""

import argparse
import hashlib
import json
import urllib.error
import urllib.request
from pathlib import Path

URL = "https://siros.anac.gov.br/siros/registros/diversos/vra/{year}/VRA_{year}_{month:02d}.csv"
TARGET = Path("data/raw/vra")
MANIFEST = Path("data/raw/manifest.json")

# Registry of public aerodromes (name, city, state, coordinates). A single file that ANAC republishes
# about every 40 days; each download replaces the previous one.
AERODROMES_URL = (
    "https://sistemas.anac.gov.br/dadosabertos/Aerodromos/Aer%C3%B3dromos%20P%C3%BAblicos/"
    "Lista%20de%20aer%C3%B3dromos%20p%C3%BAblicos/AerodromosPublicos.csv"
)
AERODROMES_FILE = Path("data/raw/aerodromes/AerodromosPublicos.csv")


def parse_months(text: str) -> list[int]:
    """'1-3' -> [1, 2, 3]; '3,5' -> [3, 5]."""
    months: list[int] = []
    for part in text.split(","):
        if "-" in part:
            start, end = part.split("-")
            months.extend(range(int(start), int(end) + 1))
        else:
            months.append(int(part))
    return [m for m in months if 1 <= m <= 12]


def download(year: int, month: int) -> dict | None:
    url = URL.format(year=year, month=month)
    file = TARGET / f"VRA_{year}_{month:02d}.csv"
    if file.exists():
        print(f"  {file.name}: already downloaded, skipping")
    else:
        try:
            print(f"  downloading {url}")
            with urllib.request.urlopen(url, timeout=120) as response:
                file.write_bytes(response.read())
        except urllib.error.HTTPError as e:
            print(f"  {file.name}: not available (HTTP {e.code})")
            return None
    content = file.read_bytes()
    return {"file": file.name, "url": url, "bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()}


def download_aerodromes() -> dict:
    """Always downloads (no "already downloaded" skip): the registry is a snapshot that changes."""
    print(f"  downloading {AERODROMES_URL}")
    AERODROMES_FILE.parent.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(AERODROMES_URL, timeout=120) as response:
        content = response.read()
    AERODROMES_FILE.write_bytes(content)
    return {
        "file": AERODROMES_FILE.name,
        "url": AERODROMES_URL,
        "bytes": len(content),
        "sha256": hashlib.sha256(content).hexdigest(),
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--year", type=int, help="year of the monthly flight files")
    p.add_argument("--months", default="1-12")
    p.add_argument("--aerodromes", action="store_true", help="also download the public aerodrome registry")
    args = p.parse_args()
    if args.year is None and not args.aerodromes:
        p.error("give --year, --aerodromes or both")

    manifest = json.loads(MANIFEST.read_text()) if MANIFEST.exists() else {}
    if args.year is not None:
        TARGET.mkdir(parents=True, exist_ok=True)
        for month in parse_months(args.months):
            info = download(args.year, month)
            if info:
                manifest[info["file"]] = info
        print(f"Done. {len(list(TARGET.glob('*.csv')))} file(s) in {TARGET}/")
    if args.aerodromes:
        info = download_aerodromes()
        manifest[info["file"]] = info
        print(f"Done. Aerodrome registry in {AERODROMES_FILE}")
    MANIFEST.parent.mkdir(parents=True, exist_ok=True)
    MANIFEST.write_text(json.dumps(manifest, indent=2))


if __name__ == "__main__":
    main()
