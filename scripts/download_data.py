"""Download the monthly VRA (Voo Regular Ativo) files from the ANAC website.

Usage:
    python scripts/download_data.py --year 2025                 # whole year
    python scripts/download_data.py --year 2026 --months 1-6    # some months
    python scripts/download_data.py --year 2026 --months 3,4
    python scripts/download_data.py --aerodromes                # ANAC's public aerodrome registry
    python scripts/download_data.py --year 2025 --aerodromes    # both
    python scripts/download_data.py --sync                      # only new or changed months (see sync)

Files are saved to data/raw/vra/ and a manifest with the size and SHA-256 of each
file is written to data/raw/manifest.json (good for reproducibility). --root changes the
base folder (e.g. a Databricks volume: /Volumes/workspace/brazil_flights/files).

If ANAC changes the URL, download the files manually from the ANAC open data page
(https://www.gov.br/anac/pt-br/acesso-a-informacao/dados-abertos) and save them to
data/raw/vra/ named VRA_YYYY_MM.csv.
"""

import argparse
import hashlib
import json
import urllib.error
import urllib.request
from datetime import date
from pathlib import Path

URL = "https://siros.anac.gov.br/siros/registros/diversos/vra/{year}/VRA_{year}_{month:02d}.csv"

# Registry of public aerodromes (name, city, state, coordinates). A single file that ANAC republishes
# about every 40 days; each download replaces the previous one.
AERODROMES_URL = (
    "https://sistemas.anac.gov.br/dadosabertos/Aerodromos/Aer%C3%B3dromos%20P%C3%BAblicos/"
    "Lista%20de%20aer%C3%B3dromos%20p%C3%BAblicos/AerodromosPublicos.csv"
)


def vra_folder(root: Path) -> Path:
    return root / "raw" / "vra"


def manifest_file(root: Path) -> Path:
    return root / "raw" / "manifest.json"


def pending_manifest_file(root: Path) -> Path:
    """Manifest of a sync whose changes are not processed yet (see sync: defer_manifest)."""
    return root / "raw" / "manifest.pending.json"


def aerodromes_file(root: Path) -> Path:
    return root / "raw" / "aerodromes" / "AerodromosPublicos.csv"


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


def sha256(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def fetch(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as response:
        return response.read()


def remote_info(url: str) -> dict | None:
    """Last-Modified and size of a remote file, without downloading it (HTTP HEAD). None if missing."""
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="HEAD"), timeout=30) as response:
            headers = response.headers
            return {"last_modified": headers.get("Last-Modified"), "bytes": headers.get("Content-Length")}
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise


def read_manifest(root: Path) -> dict:
    path = manifest_file(root)
    return json.loads(path.read_text()) if path.exists() else {}


def write_manifest(root: Path, manifest: dict) -> None:
    path = manifest_file(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(manifest, indent=2, sort_keys=True))


def read_pending(root: Path) -> dict | None:
    """{"manifest": {...}, "months": [...]} of a sync whose changed months were not processed yet."""
    path = pending_manifest_file(root)
    return json.loads(path.read_text()) if path.exists() else None


def write_pending(root: Path, manifest: dict, months: list[str]) -> None:
    path = pending_manifest_file(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"months": months, "manifest": manifest}, indent=2, sort_keys=True))


def commit_pending_manifest(root: Path) -> bool:
    """Make the pending manifest the official one, once the changed months were processed."""
    pending = read_pending(root)
    if pending is None:
        return False
    write_manifest(root, pending["manifest"])
    pending_manifest_file(root).unlink()
    print(f"Manifest committed: {', '.join(pending['months'])} processed, not reported again")
    return True


def download(root: Path, year: int, month: int) -> dict | None:
    url = URL.format(year=year, month=month)
    file = vra_folder(root) / f"VRA_{year}_{month:02d}.csv"
    if file.exists():
        print(f"  {file.name}: already downloaded, skipping")
    else:
        try:
            print(f"  downloading {url}")
            file.write_bytes(fetch(url))
        except urllib.error.HTTPError as e:
            print(f"  {file.name}: not available (HTTP {e.code})")
            return None
    content = file.read_bytes()
    return {"file": file.name, "url": url, "bytes": len(content), "sha256": sha256(content)}


def sync(root: Path, years: list[int], defer_manifest: bool = False) -> list[str]:
    """Bring the local copy up to date and return the months whose CONTENT changed ('2026-03', ...).

    ANAC republishes past months (corrections) without notice: in late 2026, January to October were
    all re-uploaded within two months. So every month of the given years is checked, cheaply:
      1. HEAD request: if Last-Modified and size match the manifest, nothing was republished: skip;
      2. otherwise download it and compare the SHA-256 with the previous copy: a re-upload with the
         same bytes is recorded in the manifest but is NOT reported as a change.
    The pipeline then reprocesses only the reported months (incremental MERGE).

    defer_manifest=True (scheduled job): when something changed, the new manifest is written as PENDING and
    committed only after the pipeline succeeds (commit_pending_manifest). If the pipeline fails, the pending
    months are reported again by the next sync, together with any new change: no change is lost."""
    vra_folder(root).mkdir(parents=True, exist_ok=True)
    pending = read_pending(root) if defer_manifest else None
    # the files on disk match the pending manifest when there is one (downloaded, not yet processed)
    manifest = pending["manifest"] if pending else read_manifest(root)
    carried = pending["months"] if pending else []
    if carried:
        print(f"  not processed after the last sync (pipeline failed?): {', '.join(carried)}")
    changed = []
    for year in years:
        for month in range(1, 13):
            name = f"VRA_{year}_{month:02d}.csv"
            url = URL.format(year=year, month=month)
            remote = remote_info(url)
            if remote is None:  # not published (yet)
                continue
            file = vra_folder(root) / name
            known = manifest.get(name, {})
            same_upload = (
                known.get("last_modified") == remote["last_modified"]
                and str(known.get("bytes")) == str(remote["bytes"])
            )
            if same_upload and file.exists():
                continue
            content = fetch(url)
            new_hash = sha256(content)
            old_hash = known.get("sha256") or (sha256(file.read_bytes()) if file.exists() else None)
            if new_hash != old_hash:
                file.write_bytes(content)
                changed.append(f"{year}-{month:02d}")
                print(f"  {name}: {'changed' if old_hash else 'new'}")
            elif known:
                print(f"  {name}: re-uploaded by ANAC, same content")
            else:
                print(f"  {name}: already up to date (now recorded in the manifest)")
            manifest[name] = {
                "file": name,
                "url": url,
                "bytes": len(content),
                "sha256": new_hash,
                "last_modified": remote["last_modified"],
            }
    changed = sorted(set(changed) | set(carried))
    if defer_manifest and changed:
        write_pending(root, manifest, changed)
    else:
        write_manifest(root, manifest)
    print(f"Changed months: {', '.join(changed) or 'none'}")
    return changed


def download_aerodromes(root: Path) -> dict:
    """Always downloads (no "already downloaded" skip): the registry is a snapshot that changes."""
    print(f"  downloading {AERODROMES_URL}")
    file = aerodromes_file(root)
    file.parent.mkdir(parents=True, exist_ok=True)
    content = fetch(AERODROMES_URL)
    file.write_bytes(content)
    return {"file": file.name, "url": AERODROMES_URL, "bytes": len(content), "sha256": sha256(content)}


def sync_years(today: date | None = None) -> list[int]:
    """Previous and current year: republications reach back several months, across New Year."""
    year = (today or date.today()).year
    return [year - 1, year]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--year", type=int, help="year of the monthly flight files")
    p.add_argument("--months", default="1-12")
    p.add_argument("--aerodromes", action="store_true", help="also download the public aerodrome registry")
    p.add_argument("--sync", action="store_true", help="download only new or changed months of the last 2 years")
    p.add_argument("--root", type=Path, default=Path("data"), help="base folder (default: data)")
    args = p.parse_args()
    if args.year is None and not args.aerodromes and not args.sync:
        p.error("give --year, --aerodromes, --sync or a combination")

    root = args.root
    if args.sync:
        changed = sync(root, sync_years())
        if changed:
            print(f"Next: python -m flights.main --months {','.join(changed)}")
    manifest = read_manifest(root)
    if args.year is not None:
        vra_folder(root).mkdir(parents=True, exist_ok=True)
        for month in parse_months(args.months):
            info = download(root, args.year, month)
            if info:
                manifest[info["file"]] = {**manifest.get(info["file"], {}), **info}
        print(f"Done. {len(list(vra_folder(root).glob('*.csv')))} file(s) in {vra_folder(root)}/")
    if args.aerodromes:
        info = download_aerodromes(root)
        manifest[info["file"]] = info
        print(f"Done. Aerodrome registry in {aerodromes_file(root)}")
    write_manifest(root, manifest)


if __name__ == "__main__":
    main()
