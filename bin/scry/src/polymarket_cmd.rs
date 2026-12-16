//! `scry polymarket gamma-events` — Gamma `/events/keyset` sweep into
//! `prediction_market.polymarket.event_market.v2` (wishlist 63).
//!
//! Pacing and retry live in `scryer-fetch-polymarket`; this command only
//! orchestrates the sweep and batches writes.

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{Parser, ValueEnum};
use scryer_fetch_polymarket::{sweep, GammaClient, GammaConfig, GammaError, SweepStats};
use scryer_schema::prediction_market::polymarket_event_market::v2::Row;
use scryer_store::{venue, Dataset};

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum ClosedFilter {
    True,
    False,
    Both,
}

#[derive(Parser, Debug)]
pub struct GammaEventsArgs {
    /// Which `closed` value(s) to sweep. `both` runs closed=true then
    /// closed=false.
    #[arg(long, value_enum, default_value_t = ClosedFilter::Both)]
    closed: ClosedFilter,
    /// Minimum milliseconds between request starts (fetcher default 500).
    #[arg(long, default_value_t = 500)]
    min_interval_ms: u64,
    /// Write to the dataset every N rows.
    #[arg(long, default_value_t = 50_000)]
    flush_rows: usize,
    /// Stop after this many pages per `closed` value (smoke tests).
    #[arg(long)]
    max_pages: Option<u64>,
    /// Resume a failed sweep from this keyset cursor (the `after_cursor`
    /// value in the failing URL). Requires `--closed true` or `false`.
    #[arg(long)]
    after_cursor: Option<String>,
    #[arg(long, default_value = scryer_fetch_polymarket::DEFAULT_BASE_URL)]
    base_url: String,
    #[arg(long, env = "SCRYER_DATASET", default_value_os_t = crate::dataset_default::default_dataset_root())]
    dataset: PathBuf,
}

#[derive(Debug)]
enum StopOrErr {
    Stop,
    Err(anyhow::Error),
}

impl From<GammaError> for StopOrErr {
    fn from(e: GammaError) -> Self {
        Self::Err(e.into())
    }
}

pub async fn run_gamma_events(a: GammaEventsArgs) -> Result<()> {
    let cfg = GammaConfig {
        base_url: a.base_url.clone(),
        min_interval: std::time::Duration::from_millis(a.min_interval_ms),
        ..GammaConfig::default()
    };
    if a.after_cursor.is_some() && matches!(a.closed, ClosedFilter::Both) {
        anyhow::bail!("--after-cursor needs --closed true or --closed false");
    }
    let mut client = GammaClient::new(cfg)?;
    let ds = Dataset::new(&a.dataset);
    let fetched_at = chrono::Utc::now().timestamp();
    let passes: &[bool] = match a.closed {
        ClosedFilter::True => &[true],
        ClosedFilter::False => &[false],
        ClosedFilter::Both => &[true, false],
    };
    let (mut added, mut deduped, mut partition_writes) = (0usize, 0usize, 0usize);
    let mut all = SweepStats::default();
    for &closed in passes {
        let mut stats = SweepStats::default();
        let mut buf: Vec<Row> = Vec::new();
        let mut write = |buf: &mut Vec<Row>| -> Result<()> {
            if buf.is_empty() {
                return Ok(());
            }
            let s = ds
                .write::<Row>(venue::PREDICTION_MARKET_POLYMARKET, None, buf)
                .with_context(|| format!("writing {} rows", buf.len()))?;
            added += s.rows_added;
            deduped += s.rows_deduped;
            partition_writes += s.partitions_written;
            buf.clear();
            Ok(())
        };
        let res = sweep(
            &mut client,
            closed,
            a.after_cursor.clone(),
            fetched_at,
            &mut stats,
            |rows, st| {
                buf.extend(rows);
                if buf.len() >= a.flush_rows {
                    write(&mut buf).map_err(StopOrErr::Err)?;
                    // Every page before this one is now on disk; resuming
                    // here refetches only this page (dedup absorbs it).
                    tracing::info!(
                        closed,
                        pages = st.pages,
                        resume_after_cursor = st.cursor.as_deref().unwrap_or(""),
                        "gamma flushed"
                    );
                }
                if st.pages % 100 == 0 {
                    tracing::info!(
                        closed,
                        pages = st.pages,
                        events = st.events,
                        rows = st.rows,
                        "gamma sweep"
                    );
                }
                match a.max_pages {
                    Some(m) if st.pages >= m => Err(StopOrErr::Stop),
                    _ => Ok(()),
                }
            },
        )
        .await;
        match res {
            Ok(()) | Err(StopOrErr::Stop) => {}
            Err(StopOrErr::Err(e)) => {
                // Keep what was fetched before failing.
                write(&mut buf)?;
                return Err(e.context(format!(
                    "gamma sweep closed={closed} after {} pages",
                    stats.pages
                )));
            }
        }
        write(&mut buf)?;
        println!(
            "gamma closed={closed}: pages={} events={} events_without_markets={} \
             markets_without_id={} rows={} unparsed_times={}",
            stats.pages,
            stats.events,
            stats.events_without_markets,
            stats.markets_without_id,
            stats.rows,
            stats.unparsed_times
        );
        all.pages += stats.pages;
        all.events += stats.events;
        all.rows += stats.rows;
    }
    println!(
        "gamma event_market written: pages={} events={} rows={} rows_added={added} \
         rows_deduped={deduped} partition_writes={partition_writes} retries={}",
        all.pages, all.events, all.rows, client.retries
    );
    Ok(())
}
