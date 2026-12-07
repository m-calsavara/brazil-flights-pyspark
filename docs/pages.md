# Project page (GitHub Pages)

`docs/index.html` is a static page with the 2025 results: no framework, no build step, no external
libraries. It reads every number from `docs/data/summary_2025.json`, so the page holds no hand-typed figures.

```
Silver (data/silver) --summarize_year.py--> docs/data/summary_2025.json --fetch--> docs/index.html
```

## Regenerate the numbers

After running the pipeline:

```bash
python scripts/summarize_year.py --year 2025
```

With Docker, mount the data and docs folders:

```bash
docker run --rm -v "$PWD/data:/app/data" -v "$PWD/docs:/app/docs" brazil-flights-pyspark \
  python scripts/summarize_year.py --year 2025
```

The summary is aggregated from Silver with the same rules as the Gold tables (`flights/summary.py`).
Yearly rates are computed from all flights of the year, never averaged from monthly rates
(`tests/test_summary.py` checks exactly that).

## Preview locally

The page loads the JSON with `fetch`, which browsers block for files opened directly from disk. Serve the folder:

```bash
python -m http.server --directory docs
# open http://localhost:8000
```

## Publish

Once, on GitHub: **Settings â†’ Pages â†’ Build and deployment â†’ Deploy from a branch**, branch `main`,
folder `/docs`. After a minute the page is live at `https://<user>.github.io/brazil-flights-pyspark/`.
Every push to `main` that changes `docs/` updates it.

## Design choices

- **One color, no legend**: every chart shows a single measure (% delayed), so the chart title names it.
  The color was checked for contrast against the dark surface.
- **Accessible by default**: each chart has a hover/keyboard tooltip and a "Show data table" view;
  the page is always dark (colors validated against the dark surface).
- **Selective labels**: values are printed only where the story is (extremes, rankings), not on every point.
