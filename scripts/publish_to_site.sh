#!/usr/bin/env bash
# Copy the exported JSON from Databricks into your GitHub Pages repo and push.
# Usage: ./scripts/publish_to_site.sh ../lavanya6143.github.io
set -euo pipefail
SITE_DIR="${1:?path to your lavanya6143.github.io clone}"
DEST="$SITE_DIR/fuel/data"
mkdir -p "$DEST"
for f in fill_or_wait price_cycles day_of_week cheapest_suburbs brisbane_series; do
  databricks fs cp "dbfs:/Volumes/fuel_qld/gold/exports/$f.json" "$DEST/$f.json" --overwrite
done
cd "$SITE_DIR"
git add fuel/data
git commit -m "Update QLD fuel insights $(date +%F)" || echo "No changes"
git push
