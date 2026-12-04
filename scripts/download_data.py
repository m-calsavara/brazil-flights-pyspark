"""Download the monthly VRA (Voo Regular Ativo) files from the ANAC website.

Usage:
    python scripts/download_data.py --year 2025                 # whole year
    python scripts/download_data.py --year 2026 --months 1-6    # some months
    python scripts/download_data.py --year 2026 --months 3,4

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


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--year", type=int, required=True)
    p.add_argument("--months", default="1-12")
    args = p.parse_args()

    TARGET.mkdir(parents=True, exist_ok=True)
    manifest = json.loads(MANIFEST.read_text()) if MANIFEST.exists() else {}
    for month in parse_months(args.months):
        info = download(args.year, month)
        if info:
            manifest[info["file"]] = info
    MANIFEST.write_text(json.dumps(manifest, indent=2))
    print(f"Done. {len(list(TARGET.glob('*.csv')))} file(s) in {TARGET}/")


if __name__ == "__main__":
    main()
