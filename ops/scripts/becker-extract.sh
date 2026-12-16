#!/usr/bin/env bash
# Stream ONE table out of the Becker prediction-market snapshot
# (Jon-Becker/prediction-market-analysis data.tar.zst, 2026-02-05) into the
# staging dir, so disk use stays bounded to one raw table at a time.
#
# Methodology: "Prediction-Market Data — 2026-12-16" (methodology_log.md).
#
# Usage:
#   ops/scripts/becker-extract.sh <table> [staging_dir]
#   table ∈ kalshi/markets kalshi/trades polymarket/markets
#           polymarket/blocks polymarket/trades polymarket/legacy_trades
#
# Workflow per table (Kalshi first):
#   1. ops/scripts/becker-extract.sh kalshi/trades
#   2. scry import becker-kalshi-trades --input "$STAGE/data/kalshi/trades"
#      (exits non-zero unless every raw row converted and was accounted for)
#   3. rm -rf "$STAGE/data/kalshi/trades"
#   Polymarket order: markets, blocks, then trades (trades join blocks).
#
# The archive is third-party data. This script only decompresses and
# untars it; nothing inside is executed. macOS AppleDouble `._*` members
# are excluded. GNU tar has to read the whole stream to find a table's
# members, so each run decompresses all ~36 GB (minutes, not seconds).

set -euo pipefail

TABLE="${1:-}"
STAGE="${2:-$HOME/Library/Application Support/scryer/import-staging/becker-20260205}"
ARCHIVE="$STAGE/data.tar.zst"
ZSTD="${ZSTD:-/opt/homebrew/bin/zstd}"
TAR="${TAR:-tar}"
MIN_FREE_GIB="${MIN_FREE_GIB:-40}"

case "$TABLE" in
  kalshi/markets|kalshi/trades|polymarket/markets|polymarket/blocks|polymarket/trades|polymarket/legacy_trades) ;;
  *) echo "usage: $0 <kalshi/markets|kalshi/trades|polymarket/markets|polymarket/blocks|polymarket/trades|polymarket/legacy_trades> [staging_dir]" >&2; exit 2 ;;
esac

[[ -f "$ARCHIVE" ]] || { echo "missing $ARCHIVE" >&2; exit 1; }
[[ -f "$ARCHIVE.sha256" ]] || { echo "missing $ARCHIVE.sha256: download not verified yet" >&2; exit 1; }
if compgen -G "$STAGE/part.*" >/dev/null; then
  echo "part.* files still present in $STAGE: download/join not finished" >&2; exit 1
fi
"$TAR" --version 2>/dev/null | grep -q 'GNU tar' || { echo "need GNU tar (set TAR=gtar)" >&2; exit 1; }

free_gib=$(df -g "$STAGE" | awk 'NR==2 {print $4}')
if (( free_gib < MIN_FREE_GIB )); then
  echo "only ${free_gib} GiB free (< ${MIN_FREE_GIB}); delete the previous raw table first" >&2; exit 1
fi

dest="$STAGE/data/$TABLE"
if [[ -d "$dest" ]] && compgen -G "$dest/*.parquet" >/dev/null; then
  echo "$dest already has parquet files; import or remove them first" >&2; exit 1
fi

echo "extracting data/$TABLE/ from $ARCHIVE (free: ${free_gib} GiB)"
cd "$STAGE"
"$ZSTD" -dc --long=31 "$ARCHIVE" \
  | "$TAR" -xf - --no-same-owner --wildcards --wildcards-match-slash \
      --exclude='._*' --exclude='*/._*' \
      "data/$TABLE/*"

n=$(find "$dest" -maxdepth 1 -name '*.parquet' ! -name '._*' | wc -l | tr -d ' ')
echo "extracted $n parquet files into $dest ($(du -sh "$dest" | cut -f1))"
