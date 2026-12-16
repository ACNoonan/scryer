//! `scryer-store` — partition layout, parquet writer, dedup enforcement.
//!
//! The only crate that writes to `dataset/`. Owns the canonical layouts
//! - keyed: `dataset/{venue}/{data_type}/v{N}/{prefix}={key}/year=Y/month=M/day=D.parquet`
//! - event-stream: `dataset/{venue}/{data_type}/v{N}/year=Y/month=M/day=D.parquet`
//!
//! and enforces per-schema `_dedup_key` semantics at write time:
//! re-fetching an already-pulled window produces identical parquet
//! content modulo `_fetched_at` (which is preserved per-row from the
//! existing partition for any row whose `_dedup_key` is already there).
//!
//! Operational decisions — read-modify-write dedup, sort-by-`_dedup_key`,
//! atomic tempfile + rename, UTC-day partitioning — are locked in
//! `methodology_log.md`'s "Storage layer operational policy" section.
//!
//! # Generic API
//!
//! ```no_run
//! use scryer_store::{venue, Dataset};
//! use scryer_schema::swap::v1::Swap;
//!
//! let ds = Dataset::new("./dataset");
//! let rows: Vec<Swap> = vec![/* ... */];
//! // Keyed schema (swap.v1 expects pool=...):
//! let _ = ds.write::<Swap>(venue::SOLANA_RAYDIUM_V4, Some("POOL_ADDR"), &rows);
//!
//! use scryer_schema::pyth::v1::Reading as PythReading;
//! let pyth_rows: Vec<PythReading> = vec![/* ... */];
//! // Event-stream schema (pyth.v1 is no-key):
//! let _ = ds.write::<PythReading>(venue::PYTH, None, &pyth_rows);
//! ```

pub mod error;
pub mod import;
pub mod import_becker;
mod partition;
pub mod schema;

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array::RecordBatch;
use fs4::fs_std::FileExt;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

pub use error::StoreError;
pub use partition::{UtcDay, UtcHour};
pub use schema::{DatasetSchema, PartitionGranularity, PartitionTime};

/// Venue-string conventions for v0.1. Fetcher crates pass these to
/// `Dataset::write`; future venues add new constants here rather than
/// inventing their own at the call site.
pub mod venue {
    pub const SOLANA_RAYDIUM_V4: &str = "solana_raydium_v4";
    pub const KRAKEN: &str = "kraken";
    pub const KAMINO_SCOPE: &str = "kamino_scope";
    pub const PYTH: &str = "pyth";
    pub const REDSTONE: &str = "redstone";
    pub const YAHOO: &str = "yahoo";
    pub const BACKED: &str = "backed";
    pub const NASDAQ: &str = "nasdaq";
    pub const KAMINO: &str = "kamino";
    pub const JUPITER_LEND: &str = "jupiter_lend";
    pub const JUPITER: &str = "jupiter";
    pub const DRIFT: &str = "drift";
    pub const SOLANA: &str = "solana";
    pub const MANGO_V4: &str = "mango_v4";
    pub const MARGINFI: &str = "marginfi";
    pub const DERIBIT: &str = "deribit";
    pub const CBOE: &str = "cboe";
    pub const RAYDIUM: &str = "raydium";
    pub const XSTOCK: &str = "xstock";
    pub const SEC: &str = "sec";
    /// Cross-chain EVM venue. Rows distinguish chain via the
    /// `chain` column inside the row + the `chain={X}` partition
    /// key. Aave V3 (Ethereum/Arbitrum) and Spark (Ethereum) live
    /// here; future EVM-protocol venues (Compound, Morpho) join.
    pub const EVM: &str = "evm";
    pub const CEX_PERP_FUNDING: &str = "cex_perp_funding";
    pub const CEX_STOCK_PERP: &str = "cex_stock_perp";
    pub const CEX_AGGREGATE: &str = "cex.aggregate";
    /// Chainlink Data Streams reports observed on Solana via the
    /// Verifier program. Single venue covers all schema versions
    /// (v10, v11, future) — the row's `schema_id` column distinguishes.
    pub const CHAINLINK: &str = "chainlink";
    pub const GECKOTERMINAL: &str = "geckoterminal";
    pub const JITO: &str = "jito";
    pub const LOOPSCALE: &str = "loopscale";
    pub const FRED: &str = "fred";
    pub const CME: &str = "cme";
    /// Blue Ocean ATS overnight US-equity venue (Databento
    /// `OCEA.MEMOIR`). Operates Sun-Thu 8 PM – 4 AM ET. Schema id
    /// `bo_intraday_1m.v1`. Distinct from `cme` (futures, 23/5) and
    /// from `yahoo`/`databento` daily bars — the venue + schedule
    /// semantics matter at the partition level.
    pub const BLUE_OCEAN: &str = "blue_ocean";
    /// Databento-sourced equity bars. Distinct from `yahoo` venue
    /// (Stooq-sourced) so cross-source validation can compare both
    /// without collision in the same parquet file.
    pub const DATABENTO: &str = "databento";
    /// Cross-DEX xStock swap prints — venue catches every DEX
    /// touching xStock mints regardless of which program executed
    /// the swap (Orca, Meteora, Phoenix, Raydium variants,
    /// aggregator-routed). Keyed by xstock symbol.
    pub const DEX_XSTOCK: &str = "dex_xstock";
    /// Cross-source oracle context derived from joining the
    /// kamino_scope / pyth / v5_tape / redstone tapes against the
    /// liquidation panels.
    pub const ORACLE_CONTEXT: &str = "oracle_context";
    /// Per-epoch Solana leader→client mapping for `validator_client.v1`
    /// (wishlist 51b). Distinct from the `solana` venue (priority-fees,
    /// scope tape) because client-label data is per-validator metadata,
    /// not per-slot/per-block.
    pub const SOLANA_VALIDATOR: &str = "solana_validator";
    /// Per-(pool, slot) tick/bin state for CLMM/DLMM pools touching
    /// xStock mints (`clmm_pool_state.v1` + `dlmm_pool_state.v1`,
    /// wishlist 51c/51d). Distinct from `dex_xstock` (per-tx swap
    /// prints) because pool-state captures live alongside the
    /// liquidity-side snapshot, not the trade flow.
    pub const SOLANA_DEX: &str = "solana_dex";
    /// Soothsayer experiment v5 (Chainlink + Jupiter joined tape).
    /// Per the methodology log "Soothsayer venue versioning" section,
    /// each soothsayer experiment iteration gets its own venue
    /// (`soothsayer_v5`, `soothsayer_v6`, ...) so iterations can run
    /// in parallel without colliding.
    pub const SOOTHSAYER_V5: &str = "soothsayer_v5";

    /// First v2-namespace venue: domain-plus-source for the runner
    /// checkpoint schema. The dot-form mirrors the canonical schema
    /// id `internal.scryer.workflow_run.v2` so the dataset path is
    /// `dataset/internal.scryer/workflow_run/v2/...`. Other v2
    /// schemas will follow this `<domain>.<source>` venue convention
    /// once Wave-1 migrations land (M2.3).
    pub const INTERNAL_SCRYER: &str = "internal.scryer";

    /// Free Yahoo Finance options venue for the
    /// `volatility.yahoo.single_stock_iv.v2` schema (wishlist
    /// item 52). Per-venue split: paid backfill venues
    /// (`volatility.tradier`, `volatility.optionmetrics`,
    /// `volatility.cboe`) land as separate constants under their own
    /// schema ids.
    pub const VOLATILITY_YAHOO: &str = "volatility.yahoo";

    /// Soothsayer M6_REFACTOR Phase A4+ on-chain `PriceUpdate` mirror
    /// venue (wishlist item 54). Schema id
    /// `oracle.soothsayer_v6.band_tape.v2`; one venue across both
    /// Lending and AMM profiles, partitioned by `profile=lending|amm`
    /// at write time. Source segment encodes the experiment iteration
    /// per the "Soothsayer venue versioning" methodology lock.
    pub const ORACLE_SOOTHSAYER_V6: &str = "oracle.soothsayer_v6";

    /// Pyth Lazer (formerly Pyth Pro) WebSocket-streamed price tape
    /// venue (wishlist row "Pyth Lazer fetcher", added 2026-05-10).
    /// Schema id `oracle.pyth_lazer.tape.v2`. Distinct from the
    /// existing `pyth` venue's `pyth.v1` Hermes tape — Hermes is REST/
    /// SSE pull at slot cadence; Lazer is WebSocket push at sub-
    /// second cadence with Ed25519-signed payloads. Two surfaces, two
    /// venues, no co-mingling.
    pub const ORACLE_PYTH_LAZER: &str = "oracle.pyth_lazer";
    /// Chainlink Data Feeds round history read on-chain via
    /// `getRoundData` (schema `oracle.chainlink_feeds.round.v2`, added
    /// 2026-10-19). Multi-chain: the `chain` column disambiguates.
    pub const ORACLE_CHAINLINK_FEEDS: &str = "oracle.chainlink_feeds";
    /// v2-namespace venue for the hourly-partitioned bundle tape
    /// (`solana.jito.bundle_tape.v2`). Distinct from the v1 [`JITO`]
    /// venue, which keeps the frozen daily root — the two must never
    /// share a `v{N}/` root, since a mixed daily/hourly layout is
    /// unreadable to DuckDB. See the "High-Volume Tape Partition
    /// Granularity — 2026-08-03" methodology entry.
    pub const SOLANA_JITO: &str = "solana.jito";
    /// Kalshi markets and trades (domain `prediction_market`). See the
    /// "Prediction-Market Data — 2026-12-16" methodology entry.
    pub const PREDICTION_MARKET_KALSHI: &str = "prediction_market.kalshi";
    /// Polymarket markets, OrderFilled fills, block times and Gamma
    /// event→market mapping (domain `prediction_market`).
    pub const PREDICTION_MARKET_POLYMARKET: &str = "prediction_market.polymarket";
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WriteStats {
    pub partitions_written: usize,
    pub rows_added: usize,
    pub rows_deduped: usize,
}

pub struct Dataset {
    root: PathBuf,
}

impl Dataset {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Write rows of any [`DatasetSchema`] to per-day partitions under
    /// `{root}/{venue}/{S::DATA_TYPE}/v{S::SCHEMA_MAJOR}/...`. The
    /// `partition_key` argument is required if `S::PARTITION_KEY_PREFIX`
    /// is `Some(_)`, must be `None` otherwise; mismatches return
    /// [`StoreError::PartitionKeyMismatch`]. Same read-modify-write
    /// dedup semantics regardless of partition shape.
    pub fn write<S: DatasetSchema>(
        &self,
        venue: &str,
        partition_key: Option<&str>,
        rows: &[S],
    ) -> Result<WriteStats, StoreError> {
        validate_partition_key::<S>(partition_key)?;
        if rows.is_empty() {
            return Ok(WriteStats::default());
        }
        let by_partition = group_by_partition::<S, _>(rows, |r| r.ts_unix_seconds())?;
        let mut stats = WriteStats::default();
        for (pt, part_rows) in by_partition {
            let path = partition_path_for::<S>(&self.root, venue, partition_key, pt);
            let new_count = part_rows.len();
            // Hold the per-partition flock across the entire
            // read → merge → tmp-write → rename cycle. Two concurrent
            // writers (e.g. `scryer-runner` ticks targeting the shared
            // `internal.scryer/workflow_run/v2/...` partition) would
            // otherwise both read the same N-row state and race on
            // rename, silently dropping rows or producing parquet with
            // a doubled PAR1 footer.
            let _guard = PartitionLock::acquire(&path)?;
            let existing = read_partition::<S>(&path)?;
            let (merged, deduped) = merge_dedup(existing, part_rows, |r| r.dedup_key());
            let batch = S::to_record_batch(&merged)?;
            write_batch_atomic(&path, &batch)?;
            stats.partitions_written += 1;
            stats.rows_added += new_count - deduped;
            stats.rows_deduped += deduped;
        }
        Ok(stats)
    }

    /// Read all rows from a single partition file. Returns an empty
    /// vec if the file does not exist. Useful for consumers that want
    /// to load a specific partition in Rust (Python consumers should
    /// use pyarrow directly).
    ///
    /// `time`'s variant must match `S::PARTITION_GRANULARITY`. A
    /// `UtcDay` auto-converts via `From` for `Daily` schemas:
    /// `ds.read::<Swap>(venue, key, day.into())`.
    pub fn read<S: DatasetSchema>(
        &self,
        venue: &str,
        partition_key: Option<&str>,
        time: impl Into<PartitionTime>,
    ) -> Result<Vec<S>, StoreError> {
        validate_partition_key::<S>(partition_key)?;
        let pt = time.into();
        if pt.granularity() != S::PARTITION_GRANULARITY {
            return Err(StoreError::Arrow(arrow_schema::ArrowError::ComputeError(
                format!(
                    "schema `{}` is {:?}-granular but read was passed {:?} time",
                    std::any::type_name::<S>(),
                    S::PARTITION_GRANULARITY,
                    pt.granularity(),
                ),
            )));
        }
        let path = partition_path_for::<S>(&self.root, venue, partition_key, pt);
        read_partition::<S>(&path)
    }
}

fn validate_partition_key<S: DatasetSchema>(provided: Option<&str>) -> Result<(), StoreError> {
    match (S::PARTITION_KEY_PREFIX, provided) {
        (Some(_), Some(_)) | (None, None) => Ok(()),
        _ => Err(StoreError::PartitionKeyMismatch {
            schema: std::any::type_name::<S>(),
            expected_prefix: S::PARTITION_KEY_PREFIX,
            provided_key: provided.is_some(),
        }),
    }
}

fn partition_path_for<S: DatasetSchema>(
    root: &Path,
    venue: &str,
    partition_key: Option<&str>,
    time: PartitionTime,
) -> PathBuf {
    match (S::PARTITION_KEY_PREFIX, partition_key, time) {
        (Some(prefix), Some(key), PartitionTime::Daily(day)) => {
            partition::partition_path(root, venue, S::DATA_TYPE, S::SCHEMA_MAJOR, prefix, key, day)
        }
        (Some(prefix), Some(key), PartitionTime::Monthly { year, month }) => {
            partition::partition_path_keyed_monthly(
                root,
                venue,
                S::DATA_TYPE,
                S::SCHEMA_MAJOR,
                prefix,
                key,
                year,
                month,
            )
        }
        (Some(prefix), Some(key), PartitionTime::Yearly(year)) => {
            partition::partition_path_keyed_yearly(
                root,
                venue,
                S::DATA_TYPE,
                S::SCHEMA_MAJOR,
                prefix,
                key,
                year,
            )
        }
        (Some(prefix), Some(key), PartitionTime::Hourly(hour)) => {
            // Keyed + Hourly: not yet used by any schema (the first
            // hourly schema, solana.jito::bundle_tape, is event-stream).
            // Kept so the dispatch stays total.
            root.join(venue)
                .join(S::DATA_TYPE)
                .join(format!("v{}", S::SCHEMA_MAJOR))
                .join(format!("{}={}", prefix, key))
                .join(hour.relative_parquet_path())
        }
        (None, _, PartitionTime::Hourly(hour)) => partition::partition_path_no_key_hourly(
            root,
            venue,
            S::DATA_TYPE,
            S::SCHEMA_MAJOR,
            hour,
        ),
        (None, _, PartitionTime::Daily(day)) => {
            partition::partition_path_no_key(root, venue, S::DATA_TYPE, S::SCHEMA_MAJOR, day)
        }
        (None, _, PartitionTime::Monthly { year, month }) => {
            partition::partition_path_no_key_monthly(
                root,
                venue,
                S::DATA_TYPE,
                S::SCHEMA_MAJOR,
                year,
                month,
            )
        }
        (None, _, PartitionTime::Yearly(year)) => {
            // No-key + Yearly: dataset/{venue}/{data_type}/v{N}/year=YYYY.parquet.
            // Not yet used but keeping the dispatch complete.
            root.join(venue)
                .join(S::DATA_TYPE)
                .join(format!("v{}", S::SCHEMA_MAJOR))
                .join(format!("year={:04}.parquet", year))
        }
        // Keyed schema called without a key — caught by validate_partition_key.
        (Some(_), None, _) => unreachable!("validate_partition_key ensures keyed schema has key"),
    }
}

fn read_partition<S: DatasetSchema>(path: &Path) -> Result<Vec<S>, StoreError> {
    let Some(reader) = open_parquet_reader(path)? else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for batch in reader {
        let batch = batch.map_err(parquet::errors::ParquetError::from)?;
        out.extend(S::from_record_batch(&batch)?);
    }
    Ok(out)
}

/// Bucket rows by their partition time according to the schema's
/// `PARTITION_GRANULARITY`. Dispatches at compile time via the trait
/// const; per-row cost is one `chrono::DateTime` parse plus a
/// `BTreeMap` insert.
fn group_by_partition<S, F>(
    rows: &[S],
    get_ts: F,
) -> Result<BTreeMap<PartitionTime, Vec<S>>, StoreError>
where
    S: DatasetSchema,
    F: Fn(&S) -> i64,
{
    let mut by: BTreeMap<PartitionTime, Vec<S>> = BTreeMap::new();
    for r in rows {
        let ts = get_ts(r);
        let pt = match S::PARTITION_GRANULARITY {
            PartitionGranularity::Hourly => {
                let hour = UtcHour::from_unix_seconds(ts).ok_or_else(|| {
                    StoreError::Arrow(arrow_schema::ArrowError::ComputeError(format!(
                        "timestamp {ts} (unix seconds) out of representable range for UTC hour"
                    )))
                })?;
                PartitionTime::Hourly(hour)
            }
            PartitionGranularity::Daily => {
                let day = UtcDay::from_unix_seconds(ts).ok_or_else(|| {
                    StoreError::Arrow(arrow_schema::ArrowError::ComputeError(format!(
                        "timestamp {ts} (unix seconds) out of representable range for UTC date"
                    )))
                })?;
                PartitionTime::Daily(day)
            }
            PartitionGranularity::Monthly => {
                let dt =
                    chrono::DateTime::<chrono::Utc>::from_timestamp(ts, 0).ok_or_else(|| {
                        StoreError::Arrow(arrow_schema::ArrowError::ComputeError(format!(
                            "timestamp {ts} (unix seconds) out of representable range for month"
                        )))
                    })?;
                use chrono::Datelike;
                PartitionTime::Monthly {
                    year: dt.year(),
                    month: dt.month(),
                }
            }
            PartitionGranularity::Yearly => {
                let dt =
                    chrono::DateTime::<chrono::Utc>::from_timestamp(ts, 0).ok_or_else(|| {
                        StoreError::Arrow(arrow_schema::ArrowError::ComputeError(format!(
                            "timestamp {ts} (unix seconds) out of representable range for year"
                        )))
                    })?;
                use chrono::Datelike;
                PartitionTime::Yearly(dt.year())
            }
        };
        by.entry(pt).or_default().push(r.clone());
    }
    Ok(by)
}

/// Merge `new` rows into `existing` keyed by `_dedup_key`. Existing rows
/// win on collision — preserving their original `_fetched_at` /
/// `_source`. Returns the merged vec (sorted by `_dedup_key` ascending,
/// per the operational policy) and the count of new rows that were
/// dropped because their key already existed.
fn merge_dedup<T, F>(existing: Vec<T>, new: Vec<T>, key: F) -> (Vec<T>, usize)
where
    F: Fn(&T) -> String,
{
    let mut by_key: BTreeMap<String, T> = BTreeMap::new();
    for t in existing {
        let k = key(&t);
        by_key.insert(k, t);
    }
    let mut deduped = 0;
    for t in new {
        let k = key(&t);
        if by_key.contains_key(&k) {
            deduped += 1;
        } else {
            by_key.insert(k, t);
        }
    }
    (by_key.into_values().collect(), deduped)
}

fn open_parquet_reader(
    path: &Path,
) -> Result<Option<parquet::arrow::arrow_reader::ParquetRecordBatchReader>, StoreError> {
    if !path.exists() {
        return Ok(None);
    }
    let file = File::open(path).map_err(|e| StoreError::Io {
        path: path.to_path_buf(),
        source: e,
    })?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    Ok(Some(builder.build()?))
}

/// Atomic write: serialize `batch` to a per-process unique tempfile
/// (parquet, snappy), fsync, then rename into place. A `scry` process
/// killed between `create` and `rename` leaves any prior version of
/// `path` intact.
///
/// The tempfile name is `{path}.{pid}.{counter}.tmp` so two concurrent
/// writers — even if one is unlocked, e.g. a stale process from a
/// prior run — never share a tmp filename. Cross-writer correctness
/// across the read-modify-write cycle is the responsibility of
/// [`PartitionLock`]; the unique tmp name is a defense-in-depth guard
/// against the doubled-PAR1-footer corruption that bit Phase-B runners.
fn write_batch_atomic(path: &Path, batch: &RecordBatch) -> Result<(), StoreError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| StoreError::Io {
            path: parent.to_path_buf(),
            source: e,
        })?;
    }
    let tmp_path = tmp_path_for(path);
    {
        let file = File::create(&tmp_path).map_err(|e| StoreError::Io {
            path: tmp_path.clone(),
            source: e,
        })?;
        let props = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .build();
        let mut writer = ArrowWriter::try_new(file, batch.schema(), Some(props))?;
        writer.write(batch)?;
        writer.close()?;
    }
    {
        let file = File::open(&tmp_path).map_err(|e| StoreError::Io {
            path: tmp_path.clone(),
            source: e,
        })?;
        file.sync_all().map_err(|e| StoreError::Io {
            path: tmp_path.clone(),
            source: e,
        })?;
    }
    std::fs::rename(&tmp_path, path).map_err(|e| StoreError::Io {
        path: path.to_path_buf(),
        source: e,
    })?;
    Ok(())
}

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

fn tmp_path_for(path: &Path) -> PathBuf {
    let pid = std::process::id();
    let n = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut s = path.as_os_str().to_owned();
    s.push(format!(".{pid}.{n}.tmp"));
    PathBuf::from(s)
}

/// Exclusive `flock(2)` (BSD on macOS, `LockFileEx` on Windows) held
/// on a sidecar `<partition>.lock` file across the whole RMW cycle in
/// [`Dataset::write`]. Concurrent writers targeting the same partition
/// — e.g. the Phase-B `scryer-runner` ticks that all checkpoint into
/// `internal.scryer/workflow_run/v2/...` — block here instead of
/// trampling each other's reads or renames.
///
/// The lock file is created once per partition and never deleted; it
/// has zero rows and zero impact on parquet readers (extension filter)
/// and on disk usage. The lock is released when `_guard` drops at the
/// end of the per-partition iteration.
struct PartitionLock {
    file: File,
}

impl PartitionLock {
    fn acquire(partition_path: &Path) -> Result<Self, StoreError> {
        if let Some(parent) = partition_path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| StoreError::Io {
                path: parent.to_path_buf(),
                source: e,
            })?;
        }
        let lock_path = lock_path_for(partition_path);
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(|e| StoreError::Io {
                path: lock_path.clone(),
                source: e,
            })?;
        FileExt::lock_exclusive(&file).map_err(|e| StoreError::Io {
            path: lock_path,
            source: e,
        })?;
        Ok(Self { file })
    }
}

impl Drop for PartitionLock {
    fn drop(&mut self) {
        // Releasing the lock explicitly is cheap and makes the
        // lifecycle obvious; closing the fd would also release it.
        let _ = FileExt::unlock(&self.file);
    }
}

fn lock_path_for(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(".lock");
    PathBuf::from(s)
}

/// Read `(signature, slot, block_time)` triples from one parquet file
/// or every `*.parquet` file under a directory tree. Both liquidation
/// schemas (`kamino_liquidation.v1`, `jupiter_lend_liquidation.v1`)
/// share these exact columns, so a single reader works as the input
/// surface for the Jito enrichment pass.
///
/// Skips files that don't carry all three columns (e.g. accidentally
/// pointing at a different schema's parquet).
pub fn read_signature_slot_block_time(path: &Path) -> Result<Vec<(String, u64, i64)>, StoreError> {
    use arrow_array::{Int64Array, LargeStringArray};

    let mut files: Vec<PathBuf> = Vec::new();
    if path.is_dir() {
        collect_parquet_files(path, &mut files)?;
    } else if path.exists() {
        files.push(path.to_path_buf());
    } else {
        return Err(StoreError::Io {
            path: path.to_path_buf(),
            source: std::io::Error::new(std::io::ErrorKind::NotFound, "path does not exist"),
        });
    }

    let mut out: Vec<(String, u64, i64)> = Vec::new();
    for file in &files {
        let Some(reader) = open_parquet_reader(file)? else {
            continue;
        };
        for batch in reader {
            let batch = batch.map_err(parquet::errors::ParquetError::from)?;
            let schema = batch.schema();
            let (Some(_), Some(_), Some(_)) = (
                schema.index_of("signature").ok(),
                schema.index_of("slot").ok(),
                schema.index_of("block_time").ok(),
            ) else {
                continue;
            };
            let sig_idx = schema.index_of("signature").unwrap();
            let slot_idx = schema.index_of("slot").unwrap();
            let bt_idx = schema.index_of("block_time").unwrap();
            let Some(sig) = batch
                .column(sig_idx)
                .as_any()
                .downcast_ref::<LargeStringArray>()
            else {
                continue;
            };
            let Some(slot) = batch.column(slot_idx).as_any().downcast_ref::<Int64Array>() else {
                continue;
            };
            let Some(bt) = batch.column(bt_idx).as_any().downcast_ref::<Int64Array>() else {
                continue;
            };
            for i in 0..batch.num_rows() {
                out.push((sig.value(i).to_string(), slot.value(i) as u64, bt.value(i)));
            }
        }
    }
    Ok(out)
}

/// One liquidation event, with the relevant symbols on both sides.
/// Source-of-truth for the oracle_context join — handles both
/// kamino_liquidation.v1 and jupiter_lend_liquidation.v1 files
/// transparently (column-set sniffing).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LiquidationEvent {
    pub signature: String,
    pub slot: u64,
    pub block_time: i64,
    /// Symbols quoted by the oracles in this event. For Kamino:
    /// `[repay_symbol, withdraw_symbol]`. For Jupiter Lend:
    /// `[supply_symbol, borrow_symbol]`. `"?"` symbols are filtered
    /// out (the upstream symbol-map didn't recognize the reserve).
    pub symbols: Vec<String>,
}

/// Read `LiquidationEvent`s from one parquet file or every
/// `*.parquet` file under a directory tree. Sniffs which liquidation
/// schema produced the file via column presence
/// (`repay_symbol`/`withdraw_symbol` for Kamino,
/// `supply_symbol`/`borrow_symbol` for Jupiter Lend).
pub fn read_liquidation_events(path: &Path) -> Result<Vec<LiquidationEvent>, StoreError> {
    use arrow_array::{Int64Array, LargeStringArray};

    let mut files: Vec<PathBuf> = Vec::new();
    if path.is_dir() {
        collect_parquet_files(path, &mut files)?;
    } else if path.exists() {
        files.push(path.to_path_buf());
    } else {
        return Err(StoreError::Io {
            path: path.to_path_buf(),
            source: std::io::Error::new(std::io::ErrorKind::NotFound, "path does not exist"),
        });
    }

    let mut out: Vec<LiquidationEvent> = Vec::new();
    for file in &files {
        let Some(reader) = open_parquet_reader(file)? else {
            continue;
        };
        for batch in reader {
            let batch = batch.map_err(parquet::errors::ParquetError::from)?;
            let schema = batch.schema();
            let (Some(_), Some(_), Some(_)) = (
                schema.index_of("signature").ok(),
                schema.index_of("slot").ok(),
                schema.index_of("block_time").ok(),
            ) else {
                continue;
            };
            let sig = batch
                .column(schema.index_of("signature").unwrap())
                .as_any()
                .downcast_ref::<LargeStringArray>();
            let slot = batch
                .column(schema.index_of("slot").unwrap())
                .as_any()
                .downcast_ref::<Int64Array>();
            let bt = batch
                .column(schema.index_of("block_time").unwrap())
                .as_any()
                .downcast_ref::<Int64Array>();
            let (Some(sig), Some(slot), Some(bt)) = (sig, slot, bt) else {
                continue;
            };
            // Sniff symbol columns: kamino uses repay/withdraw,
            // jupiter_lend uses supply/borrow.
            let sym_a = schema
                .index_of("repay_symbol")
                .ok()
                .or_else(|| schema.index_of("supply_symbol").ok())
                .and_then(|i| batch.column(i).as_any().downcast_ref::<LargeStringArray>());
            let sym_b = schema
                .index_of("withdraw_symbol")
                .ok()
                .or_else(|| schema.index_of("borrow_symbol").ok())
                .and_then(|i| batch.column(i).as_any().downcast_ref::<LargeStringArray>());
            for i in 0..batch.num_rows() {
                let mut symbols: Vec<String> = Vec::new();
                if let Some(a) = sym_a {
                    let s = a.value(i);
                    if !s.is_empty() && s != "?" {
                        symbols.push(s.to_string());
                    }
                }
                if let Some(b) = sym_b {
                    let s = b.value(i);
                    if !s.is_empty() && s != "?" && !symbols.iter().any(|x| x == s) {
                        symbols.push(s.to_string());
                    }
                }
                out.push(LiquidationEvent {
                    signature: sig.value(i).to_string(),
                    slot: slot.value(i) as u64,
                    block_time: bt.value(i),
                    symbols,
                });
            }
        }
    }
    Ok(out)
}

/// Read `(reserve_pda, symbol, decimals)` triples from a
/// `kamino_reserve.v1` parquet file (or directory tree). Used by the
/// kamino-obligations CLI to build the `(reserve_pda → symbol+decimals)`
/// resolution map for per-position rows.
pub fn read_kamino_reserve_symbol_map(
    path: &Path,
) -> Result<Vec<(String, String, u8)>, StoreError> {
    use arrow_array::{Int64Array, LargeStringArray};

    let mut files: Vec<PathBuf> = Vec::new();
    if path.is_dir() {
        collect_parquet_files(path, &mut files)?;
    } else if path.exists() {
        files.push(path.to_path_buf());
    } else {
        return Err(StoreError::Io {
            path: path.to_path_buf(),
            source: std::io::Error::new(std::io::ErrorKind::NotFound, "path does not exist"),
        });
    }

    let mut out: Vec<(String, String, u8)> = Vec::new();
    for file in &files {
        let Some(reader) = open_parquet_reader(file)? else {
            continue;
        };
        for batch in reader {
            let batch = batch.map_err(parquet::errors::ParquetError::from)?;
            let schema = batch.schema();
            let (Some(_), Some(_), Some(_)) = (
                schema.index_of("reserve_pda").ok(),
                schema.index_of("symbol").ok(),
                schema.index_of("liquidity_mint_decimals").ok(),
            ) else {
                continue;
            };
            let pda = batch
                .column(schema.index_of("reserve_pda").unwrap())
                .as_any()
                .downcast_ref::<LargeStringArray>();
            let sym = batch
                .column(schema.index_of("symbol").unwrap())
                .as_any()
                .downcast_ref::<LargeStringArray>();
            let dec = batch
                .column(schema.index_of("liquidity_mint_decimals").unwrap())
                .as_any()
                .downcast_ref::<Int64Array>();
            let (Some(pda), Some(sym), Some(dec)) = (pda, sym, dec) else {
                continue;
            };
            for i in 0..batch.num_rows() {
                let decimals = dec.value(i).clamp(0, u8::MAX as i64) as u8;
                out.push((pda.value(i).to_string(), sym.value(i).to_string(), decimals));
            }
        }
    }
    Ok(out)
}

/// Per-bank snapshot row read from `marginfi_reserve.v1` parquet —
/// the subset that the `marginfi-liquidations` CLI needs to enrich
/// each row with `asset_symbol`, `asset_decimals`, the primary oracle
/// pubkey, and the `insurance_vault_authority` PDA bump (for native-
/// unit `insurance_fund_fee_paid` derivation downstream).
#[derive(Clone, Debug, PartialEq)]
pub struct MarginfiBankEntry {
    pub bank: String,
    pub asset_mint: String,
    pub asset_symbol: String,
    pub asset_decimals: u8,
    /// First non-empty entry from the `oracle_keys` comma-joined
    /// column (per `marginfi_reserve.v1`'s on-disk encoding).
    /// Empty string when the bank has no populated oracle keys.
    pub primary_oracle: String,
    /// `Bank.insurance_vault_authority_bump` byte at body offset 179
    /// (= raw_account byte 8+179). Caller derives the authority PDA
    /// via `Pubkey::create_program_address(&[b"insurance_vault_auth",
    /// bank.as_ref(), &[bump]], &MARGINFI_PROGRAM_ID)`.
    /// `None` when the row's `raw_account_b64` is missing or
    /// truncated.
    pub insurance_vault_authority_bump: Option<u8>,
    /// `Bank.liquidity_vault_authority_bump` byte at body offset 145
    /// (= raw_account byte 8+145). Same derivation, seed
    /// `b"liquidity_vault_auth"`. Captured even though v1
    /// `marginfi_liquidation` doesn't yet use it — keeps the
    /// follow-on path open with a single read.
    pub liquidity_vault_authority_bump: Option<u8>,
}

/// Read the latest `MarginfiBankEntry` per bank from a
/// `marginfi_reserve.v1` parquet file or directory tree. When the
/// same `bank` appears in multiple snapshots, the row with the
/// largest `_fetched_at` wins. Used by the `marginfi-liquidations`
/// CLI to build its `BankRegistry` for per-row symbol/oracle
/// enrichment.
pub fn read_marginfi_bank_registry(path: &Path) -> Result<Vec<MarginfiBankEntry>, StoreError> {
    use arrow_array::{Int64Array, LargeStringArray, UInt8Array};
    use std::collections::HashMap;

    let mut files: Vec<PathBuf> = Vec::new();
    if path.is_dir() {
        collect_parquet_files(path, &mut files)?;
    } else if path.exists() {
        files.push(path.to_path_buf());
    } else {
        return Err(StoreError::Io {
            path: path.to_path_buf(),
            source: std::io::Error::new(std::io::ErrorKind::NotFound, "path does not exist"),
        });
    }

    // Offsets are absolute (from start of account, including the
    // 8-byte Anchor disc) — see the layout block in
    // `crates/scryer-schema/src/marginfi_reserve.rs` whose first
    // entry is `8  mint: pubkey`. raw_account_b64 holds the full
    // account, so we index directly.
    const RAW_LIQUIDITY_VAULT_AUTHORITY_BUMP: usize = 145;
    const RAW_INSURANCE_VAULT_AUTHORITY_BUMP: usize = 179;
    use base64::engine::general_purpose::STANDARD as B64;
    use base64::Engine;

    let mut latest: HashMap<String, (i64, MarginfiBankEntry)> = HashMap::new();
    for file in &files {
        let Some(reader) = open_parquet_reader(file)? else {
            continue;
        };
        for batch in reader {
            let batch = batch.map_err(parquet::errors::ParquetError::from)?;
            let schema = batch.schema();
            let (Some(i_bank), Some(i_mint), Some(i_sym), Some(i_dec), Some(i_oracle), Some(i_fa)) = (
                schema.index_of("bank").ok(),
                schema.index_of("asset_mint").ok(),
                schema.index_of("asset_symbol").ok(),
                schema.index_of("asset_decimals").ok(),
                schema.index_of("oracle_keys").ok(),
                schema.index_of("_fetched_at").ok(),
            ) else {
                continue;
            };
            let bank = batch
                .column(i_bank)
                .as_any()
                .downcast_ref::<LargeStringArray>();
            let mint = batch
                .column(i_mint)
                .as_any()
                .downcast_ref::<LargeStringArray>();
            let sym = batch
                .column(i_sym)
                .as_any()
                .downcast_ref::<LargeStringArray>();
            let dec = batch.column(i_dec).as_any().downcast_ref::<UInt8Array>();
            let okeys = batch
                .column(i_oracle)
                .as_any()
                .downcast_ref::<LargeStringArray>();
            let fa = batch.column(i_fa).as_any().downcast_ref::<Int64Array>();
            let (Some(bank), Some(mint), Some(sym), Some(dec), Some(okeys), Some(fa)) =
                (bank, mint, sym, dec, okeys, fa)
            else {
                continue;
            };
            // raw_account_b64 is optional — older partitions may lack it.
            let raw = schema.index_of("raw_account_b64").ok().and_then(|idx| {
                batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<LargeStringArray>()
            });
            for i in 0..batch.num_rows() {
                let bank_pda = bank.value(i).to_string();
                let primary_oracle = okeys
                    .value(i)
                    .split(',')
                    .find(|s| !s.is_empty())
                    .unwrap_or("")
                    .to_string();
                let (lv_bump, iv_bump) = match raw {
                    Some(arr) => {
                        let s = arr.value(i);
                        if s.is_empty() {
                            (None, None)
                        } else {
                            match B64.decode(s) {
                                Ok(bytes) => (
                                    bytes.get(RAW_LIQUIDITY_VAULT_AUTHORITY_BUMP).copied(),
                                    bytes.get(RAW_INSURANCE_VAULT_AUTHORITY_BUMP).copied(),
                                ),
                                Err(_) => (None, None),
                            }
                        }
                    }
                    None => (None, None),
                };
                let entry = MarginfiBankEntry {
                    bank: bank_pda.clone(),
                    asset_mint: mint.value(i).to_string(),
                    asset_symbol: sym.value(i).to_string(),
                    asset_decimals: dec.value(i),
                    primary_oracle,
                    insurance_vault_authority_bump: iv_bump,
                    liquidity_vault_authority_bump: lv_bump,
                };
                let fetched = fa.value(i);
                match latest.get(&bank_pda) {
                    Some((seen, _)) if *seen >= fetched => {}
                    _ => {
                        latest.insert(bank_pda, (fetched, entry));
                    }
                }
            }
        }
    }
    Ok(latest.into_values().map(|(_, e)| e).collect())
}

fn collect_parquet_files(dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), StoreError> {
    let entries = std::fs::read_dir(dir).map_err(|e| StoreError::Io {
        path: dir.to_path_buf(),
        source: e,
    })?;
    for entry in entries {
        let entry = entry.map_err(|e| StoreError::Io {
            path: dir.to_path_buf(),
            source: e,
        })?;
        let p = entry.path();
        if p.is_dir() {
            collect_parquet_files(&p, out)?;
        } else if p.extension().and_then(|s| s.to_str()) == Some("parquet") {
            out.push(p);
        }
    }
    Ok(())
}
