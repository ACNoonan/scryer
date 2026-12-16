//! `scry import becker-*` — the Becker prediction-market snapshot
//! (`Jon-Becker/prediction-market-analysis`, 2026-02-05).
//!
//! Methodology: "Prediction-Market Data — 2026-12-16". Each subcommand
//! takes one or more files or directories (searched recursively for
//! `*.parquet`, skipping macOS `._*` members), streams them batch by
//! batch, and flushes to `Dataset::write` whenever `--buffer-rows` rows
//! are pending. Files are processed in numeric order of the first number
//! in their name (`trades_1000_2000.parquet` sorts before
//! `trades_10000_20000.parquet`), which keeps chunked tables roughly
//! time-ordered so each partition is rewritten few times.
//!
//! Every run checks that the rows it converted equal the row counts in
//! the raw parquet footers and that `rows_added + rows_deduped` equals
//! the rows it converted, and exits non-zero otherwise. That check is what
//! makes it safe to delete the extracted raw table afterwards.

use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};
use arrow_array::RecordBatch;
use clap::Parser;
use scryer_store::import::ImportOptions;
use scryer_store::import_becker::{
    collect_parquet, for_each_batch, kalshi_markets_from_batch, kalshi_trades_from_batch,
    parquet_row_count, polymarket_blocks_from_batch, polymarket_markets_from_batch,
    polymarket_trades_from_batch, BlockTimes, BECKER_SOURCE,
};
use scryer_store::{venue, Dataset, DatasetSchema, StoreError};

#[derive(Parser, Debug)]
pub struct BeckerArgs {
    /// Raw parquet files or directories (e.g. the staging
    /// `data/kalshi/trades/` directory). Directories are searched
    /// recursively.
    #[arg(long, required = true, num_args = 1..)]
    input: Vec<PathBuf>,
    /// `_source` label stamped on every row.
    #[arg(long, default_value = BECKER_SOURCE)]
    source: String,
    /// Flush to the dataset after this many converted rows. Bounds peak
    /// memory (~0.5–1 KiB per buffered row including the Arrow batch).
    #[arg(long, default_value_t = 2_000_000)]
    buffer_rows: usize,
    /// Parquet read batch size.
    #[arg(long, default_value_t = 65_536)]
    batch_size: usize,
    #[arg(long, env = "SCRYER_DATASET", default_value_os_t = crate::dataset_default::default_dataset_root())]
    dataset: PathBuf,
}

#[derive(Parser, Debug)]
pub struct BeckerTradesArgs {
    #[command(flatten)]
    common: BeckerArgs,
    /// Root of the canonical block table to join fills against. Defaults
    /// to `<dataset>/prediction_market.polymarket/block/v2`.
    #[arg(long)]
    blocks_root: Option<PathBuf>,
}

#[derive(Default)]
struct Totals {
    files: usize,
    raw_rows: i64,
    loaded: usize,
    added: usize,
    deduped: usize,
    partition_writes: usize,
    min_ts: Option<i64>,
    max_ts: Option<i64>,
}

fn first_number(p: &Path) -> u128 {
    let name = p.file_name().map(|s| s.to_string_lossy().to_string()).unwrap_or_default();
    let digits: String = name
        .chars()
        .skip_while(|c| !c.is_ascii_digit())
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().unwrap_or(u128::MAX)
}

fn list_inputs(inputs: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for i in inputs {
        collect_parquet(i, &mut files).with_context(|| format!("listing {}", i.display()))?;
    }
    files.sort_by(|a, b| first_number(a).cmp(&first_number(b)).then_with(|| a.cmp(b)));
    files.dedup();
    if files.is_empty() {
        bail!("no *.parquet files under {:?}", inputs);
    }
    Ok(files)
}

fn flush<S: DatasetSchema>(ds: &Dataset, venue: &str, buf: &mut Vec<S>, t: &mut Totals) -> Result<()> {
    if buf.is_empty() {
        return Ok(());
    }
    for r in buf.iter() {
        let ts = r.ts_unix_seconds();
        t.min_ts = Some(t.min_ts.map_or(ts, |m| m.min(ts)));
        t.max_ts = Some(t.max_ts.map_or(ts, |m| m.max(ts)));
    }
    let stats = ds
        .write::<S>(venue, None, buf)
        .with_context(|| format!("writing {} rows to {}", buf.len(), ds.root().display()))?;
    t.added += stats.rows_added;
    t.deduped += stats.rows_deduped;
    t.partition_writes += stats.partitions_written;
    tracing::info!(
        rows = buf.len(),
        added = stats.rows_added,
        deduped = stats.rows_deduped,
        partitions = stats.partitions_written,
        "flushed"
    );
    buf.clear();
    Ok(())
}

fn run_import<S, F>(table: &str, venue: &str, args: &BeckerArgs, mut convert: F) -> Result<()>
where
    S: DatasetSchema,
    F: FnMut(&RecordBatch, &ImportOptions) -> Result<Vec<S>, StoreError>,
{
    let files = list_inputs(&args.input)?;
    let ds = Dataset::new(&args.dataset);
    let mut t = Totals::default();
    let mut buf: Vec<S> = Vec::new();
    tracing::info!(table, files = files.len(), dataset = %args.dataset.display(), "becker import start");
    for (n, f) in files.iter().enumerate() {
        let raw = parquet_row_count(f).with_context(|| format!("footer of {}", f.display()))?;
        let opts = ImportOptions::from_file_mtime(f, &args.source)
            .with_context(|| format!("mtime of {}", f.display()))?;
        let mut loaded_here = 0usize;
        for_each_batch(f, args.batch_size, |b| {
            let rows = convert(b, &opts)?;
            loaded_here += rows.len();
            buf.extend(rows);
            Ok(())
        })
        .with_context(|| format!("reading {}", f.display()))?;
        if loaded_here as i64 != raw {
            bail!("{}: footer says {raw} rows, converted {loaded_here}", f.display());
        }
        t.files += 1;
        t.raw_rows += raw;
        t.loaded += loaded_here;
        if buf.len() >= args.buffer_rows {
            flush(&ds, venue, &mut buf, &mut t)?;
        }
        if (n + 1) % 500 == 0 {
            tracing::info!(files_done = n + 1, loaded = t.loaded, "progress");
        }
    }
    flush(&ds, venue, &mut buf, &mut t)?;
    let fmt_ts = |s: Option<i64>| {
        s.and_then(|s| chrono::DateTime::from_timestamp(s, 0))
            .map(|d| d.to_rfc3339())
            .unwrap_or_else(|| "-".into())
    };
    println!(
        "becker {table} imported: files={} raw_rows={} loaded={} rows_added={} rows_deduped={} \
         partition_writes={} partition_time=[{} .. {}] venue={venue}",
        t.files,
        t.raw_rows,
        t.loaded,
        t.added,
        t.deduped,
        t.partition_writes,
        fmt_ts(t.min_ts),
        fmt_ts(t.max_ts),
    );
    if t.added + t.deduped != t.loaded {
        bail!(
            "row accounting mismatch: added {} + deduped {} != loaded {}",
            t.added,
            t.deduped,
            t.loaded
        );
    }
    Ok(())
}

pub async fn run_kalshi_markets(a: BeckerArgs) -> Result<()> {
    run_import("kalshi markets", venue::PREDICTION_MARKET_KALSHI, &a, kalshi_markets_from_batch)
}

pub async fn run_kalshi_trades(a: BeckerArgs) -> Result<()> {
    run_import("kalshi trades", venue::PREDICTION_MARKET_KALSHI, &a, kalshi_trades_from_batch)
}

pub async fn run_polymarket_markets(a: BeckerArgs) -> Result<()> {
    run_import(
        "polymarket markets",
        venue::PREDICTION_MARKET_POLYMARKET,
        &a,
        polymarket_markets_from_batch,
    )
}

pub async fn run_polymarket_blocks(a: BeckerArgs) -> Result<()> {
    run_import(
        "polymarket blocks",
        venue::PREDICTION_MARKET_POLYMARKET,
        &a,
        polymarket_blocks_from_batch,
    )
}

pub async fn run_polymarket_trades(a: BeckerTradesArgs) -> Result<()> {
    let root = a.blocks_root.clone().unwrap_or_else(|| {
        a.common
            .dataset
            .join(venue::PREDICTION_MARKET_POLYMARKET)
            .join("block")
            .join("v2")
    });
    if !root.exists() {
        bail!(
            "block table not found at {}; run `scry import becker-polymarket-blocks` first",
            root.display()
        );
    }
    tracing::info!(root = %root.display(), "loading block times");
    let blocks = BlockTimes::load_canonical(&root)
        .with_context(|| format!("loading block times from {}", root.display()))?;
    let (lo, hi) = blocks.range().context("block table is empty")?;
    tracing::info!(blocks = blocks.len(), min_block = lo, max_block = hi, "block times loaded");
    run_import(
        "polymarket trades",
        venue::PREDICTION_MARKET_POLYMARKET,
        &a.common,
        |b, o| polymarket_trades_from_batch(b, o, &blocks),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_file_order() {
        let mut v = vec![
            PathBuf::from("trades_10000_20000.parquet"),
            PathBuf::from("trades_9000_10000.parquet"),
            PathBuf::from("trades_0_10000.parquet"),
        ];
        v.sort_by(|a, b| first_number(a).cmp(&first_number(b)).then_with(|| a.cmp(b)));
        assert_eq!(v[0], PathBuf::from("trades_0_10000.parquet"));
        assert_eq!(v[2], PathBuf::from("trades_10000_20000.parquet"));
    }
}
