//! Readers for the Becker prediction-market snapshot
//! (`Jon-Becker/prediction-market-analysis`, `data.tar.zst`, 2026-02-05).
//!
//! Methodology: "Prediction-Market Data — 2026-12-16". Schemas:
//! `scryer_schema::prediction_market`.
//!
//! The snapshot is pandas/pyarrow output, so the physical encoding of a
//! documented column can vary between files (nullable ints become
//! float64, an all-null column becomes Arrow `Null`, strings may be
//! `Utf8` or `LargeUtf8`, timestamps may be naive or tz-aware in any
//! unit). The column readers here accept every such encoding and fail
//! loudly on anything else; they never guess a unit for a bare integer
//! time column. Naive timestamps are read as UTC (checked against the
//! Polymarket markets table on 2026-12-16).
//!
//! Each `*_from_batch` function converts one Arrow batch. Callers stream
//! files with [`for_each_batch`] so a table never has to fit in memory.

use std::fs::File;
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Float32Type, Float64Type, Int16Type, Int32Type, Int64Type, Int8Type, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt16Type,
    UInt32Type, UInt64Type, UInt8Type,
};
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{ArrowError, DataType, TimeUnit};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use scryer_schema::prediction_market::{
    kalshi_market, kalshi_trade, polymarket_block, polymarket_market, polymarket_order_filled,
};
use scryer_schema::Meta;

use crate::error::StoreError;
use crate::import::ImportOptions;

/// `_source` label for every row imported from this snapshot.
pub const BECKER_SOURCE: &str = "import:becker:20260205";

fn bad(msg: impl Into<String>) -> StoreError {
    StoreError::Arrow(ArrowError::ComputeError(msg.into()))
}

/// Row count from the parquet footer (no data pages read). Used to check
/// an import loaded every raw row.
pub fn parquet_row_count(path: &Path) -> Result<i64, StoreError> {
    let file = File::open(path).map_err(|e| StoreError::Io {
        path: path.to_path_buf(),
        source: e,
    })?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    Ok(builder.metadata().file_metadata().num_rows())
}

/// Stream a parquet file batch by batch.
pub fn for_each_batch<F>(path: &Path, batch_size: usize, mut f: F) -> Result<(), StoreError>
where
    F: FnMut(&RecordBatch) -> Result<(), StoreError>,
{
    let file = File::open(path).map_err(|e| StoreError::Io {
        path: path.to_path_buf(),
        source: e,
    })?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?
        .with_batch_size(batch_size)
        .build()?;
    for batch in reader {
        f(&batch?)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------
// Tolerant column readers
// ---------------------------------------------------------------------

/// A column that may be absent (treated as all-null) or present in any of
/// the encodings pandas/pyarrow produce for the logical type.
struct Col<'a> {
    name: &'static str,
    arr: Option<&'a ArrayRef>,
}

fn col<'a>(b: &'a RecordBatch, name: &'static str) -> Col<'a> {
    let arr = b.schema().index_of(name).ok().map(|i| b.column(i));
    Col { name, arr }
}

fn required<'a>(b: &'a RecordBatch, name: &'static str) -> Result<Col<'a>, StoreError> {
    let c = col(b, name);
    if c.arr.is_none() {
        return Err(bad(format!("becker: required column `{name}` is missing")));
    }
    Ok(c)
}

impl Col<'_> {
    fn null_at(&self, i: usize) -> bool {
        match self.arr {
            None => true,
            Some(a) => a.data_type() == &DataType::Null || a.is_null(i),
        }
    }

    fn opt_str(&self, i: usize) -> Result<Option<String>, StoreError> {
        if self.null_at(i) {
            return Ok(None);
        }
        let a = self.arr.expect("checked by null_at");
        let v = match a.data_type() {
            DataType::Utf8 => a.as_string::<i32>().value(i),
            DataType::LargeUtf8 => a.as_string::<i64>().value(i),
            DataType::Utf8View => a.as_string_view().value(i),
            other => {
                return Err(bad(format!(
                    "becker: column `{}` has type {other}, expected a string",
                    self.name
                )))
            }
        };
        Ok(Some(v.to_string()))
    }

    fn req_str(&self, i: usize) -> Result<String, StoreError> {
        self.opt_str(i)?
            .ok_or_else(|| bad(format!("becker: null in required column `{}` (row {i})", self.name)))
    }

    fn opt_i64(&self, i: usize) -> Result<Option<i64>, StoreError> {
        if self.null_at(i) {
            return Ok(None);
        }
        let a = self.arr.expect("checked by null_at");
        let v = match a.data_type() {
            DataType::Int64 => a.as_primitive::<Int64Type>().value(i),
            DataType::Int32 => a.as_primitive::<Int32Type>().value(i) as i64,
            DataType::Int16 => a.as_primitive::<Int16Type>().value(i) as i64,
            DataType::Int8 => a.as_primitive::<Int8Type>().value(i) as i64,
            DataType::UInt32 => a.as_primitive::<UInt32Type>().value(i) as i64,
            DataType::UInt16 => a.as_primitive::<UInt16Type>().value(i) as i64,
            DataType::UInt8 => a.as_primitive::<UInt8Type>().value(i) as i64,
            DataType::UInt64 => {
                let u = a.as_primitive::<UInt64Type>().value(i);
                i64::try_from(u).map_err(|_| {
                    bad(format!("becker: `{}` value {u} overflows i64", self.name))
                })?
            }
            DataType::Float64 | DataType::Float32 => {
                let f = if a.data_type() == &DataType::Float64 {
                    a.as_primitive::<Float64Type>().value(i)
                } else {
                    a.as_primitive::<Float32Type>().value(i) as f64
                };
                // pandas stores nullable ints as float64. Accept only
                // exact integers inside the f64-exact range.
                if f.is_nan() {
                    return Ok(None);
                }
                if f.fract() != 0.0 || f.abs() > 9.007_199_254_740_992e15 {
                    return Err(bad(format!(
                        "becker: `{}` float value {f} is not an exact integer",
                        self.name
                    )));
                }
                f as i64
            }
            other => {
                return Err(bad(format!(
                    "becker: column `{}` has type {other}, expected an integer",
                    self.name
                )))
            }
        };
        Ok(Some(v))
    }

    fn req_i64(&self, i: usize) -> Result<i64, StoreError> {
        self.opt_i64(i)?
            .ok_or_else(|| bad(format!("becker: null in required column `{}` (row {i})", self.name)))
    }

    fn opt_f64(&self, i: usize) -> Result<Option<f64>, StoreError> {
        if self.null_at(i) {
            return Ok(None);
        }
        let a = self.arr.expect("checked by null_at");
        match a.data_type() {
            DataType::Float64 => Ok(Some(a.as_primitive::<Float64Type>().value(i))),
            DataType::Float32 => Ok(Some(a.as_primitive::<Float32Type>().value(i) as f64)),
            _ => self.opt_i64(i).map(|o| o.map(|v| v as f64)),
        }
    }

    fn opt_bool(&self, i: usize) -> Result<Option<bool>, StoreError> {
        if self.null_at(i) {
            return Ok(None);
        }
        let a = self.arr.expect("checked by null_at");
        match a.data_type() {
            DataType::Boolean => Ok(Some(a.as_boolean().value(i))),
            other => Err(bad(format!(
                "becker: column `{}` has type {other}, expected bool",
                self.name
            ))),
        }
    }

    /// Unix microseconds. Accepts Arrow timestamps (any unit, naive or
    /// tz-aware; naive = UTC) and ISO-8601 / RFC 3339 strings.
    fn opt_ts_us(&self, i: usize) -> Result<Option<i64>, StoreError> {
        if self.null_at(i) {
            return Ok(None);
        }
        let a = self.arr.expect("checked by null_at");
        let v = match a.data_type() {
            DataType::Timestamp(TimeUnit::Nanosecond, _) => a
                .as_primitive::<TimestampNanosecondType>()
                .value(i)
                .div_euclid(1_000),
            DataType::Timestamp(TimeUnit::Microsecond, _) => {
                a.as_primitive::<TimestampMicrosecondType>().value(i)
            }
            DataType::Timestamp(TimeUnit::Millisecond, _) => {
                a.as_primitive::<TimestampMillisecondType>().value(i) * 1_000
            }
            DataType::Timestamp(TimeUnit::Second, _) => {
                a.as_primitive::<TimestampSecondType>().value(i) * 1_000_000
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
                let s = self.req_str(i)?;
                parse_iso_us(&s).ok_or_else(|| {
                    bad(format!("becker: `{}` value {s:?} is not ISO-8601", self.name))
                })?
            }
            other => {
                return Err(bad(format!(
                    "becker: column `{}` has type {other}, expected a timestamp",
                    self.name
                )))
            }
        };
        Ok(Some(v))
    }

    fn req_ts_us(&self, i: usize) -> Result<i64, StoreError> {
        self.opt_ts_us(i)?
            .ok_or_else(|| bad(format!("becker: null in required column `{}` (row {i})", self.name)))
    }
}

/// RFC 3339 (`2024-01-15T12:30:00Z`, `…+00:00`, fractional seconds), or a
/// naive `YYYY-MM-DDTHH:MM:SS[.f]` / space-separated form read as UTC.
pub fn parse_iso_us(s: &str) -> Option<i64> {
    let s = s.trim();
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(dt.timestamp_micros());
    }
    for fmt in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S"] {
        if let Ok(n) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Some(n.and_utc().timestamp_micros());
        }
    }
    None
}

fn meta(version: &str, opts: &ImportOptions) -> Meta {
    Meta::new(version, opts.fetched_at, opts.source_label.clone())
}

// ---------------------------------------------------------------------
// Per-table converters
// ---------------------------------------------------------------------

/// `data/kalshi/markets/*.parquet` → `prediction_market.kalshi.market.v2`.
pub fn kalshi_markets_from_batch(
    b: &RecordBatch,
    opts: &ImportOptions,
) -> Result<Vec<kalshi_market::v2::Row>, StoreError> {
    let ticker = required(b, "ticker")?;
    let event_ticker = col(b, "event_ticker");
    let market_type = col(b, "market_type");
    let title = col(b, "title");
    let yes_sub = col(b, "yes_sub_title");
    let no_sub = col(b, "no_sub_title");
    let status = col(b, "status");
    let (yes_bid, yes_ask, no_bid, no_ask, last) = (
        col(b, "yes_bid"),
        col(b, "yes_ask"),
        col(b, "no_bid"),
        col(b, "no_ask"),
        col(b, "last_price"),
    );
    let (volume, volume_24h, oi) = (col(b, "volume"), col(b, "volume_24h"), col(b, "open_interest"));
    let result = col(b, "result");
    let (created, open, close) = (col(b, "created_time"), col(b, "open_time"), col(b, "close_time"));
    let upf = required(b, "_fetched_at")?;
    let s_or_empty = |c: &Col, i| c.opt_str(i).map(Option::unwrap_or_default);
    (0..b.num_rows())
        .map(|i| {
            Ok(kalshi_market::v2::Row {
                ticker: ticker.req_str(i)?,
                event_ticker: s_or_empty(&event_ticker, i)?,
                market_type: s_or_empty(&market_type, i)?,
                title: s_or_empty(&title, i)?,
                yes_sub_title: s_or_empty(&yes_sub, i)?,
                no_sub_title: s_or_empty(&no_sub, i)?,
                status: s_or_empty(&status, i)?,
                yes_bid: yes_bid.opt_i64(i)?,
                yes_ask: yes_ask.opt_i64(i)?,
                no_bid: no_bid.opt_i64(i)?,
                no_ask: no_ask.opt_i64(i)?,
                last_price: last.opt_i64(i)?,
                volume: volume.opt_i64(i)?,
                volume_24h: volume_24h.opt_i64(i)?,
                open_interest: oi.opt_i64(i)?,
                result: result.opt_str(i)?,
                created_time: created.opt_ts_us(i)?,
                open_time: open.opt_ts_us(i)?,
                close_time: close.opt_ts_us(i)?,
                upstream_fetched_at: upf.req_ts_us(i)?,
                meta: meta(kalshi_market::v2::SCHEMA_VERSION, opts),
            })
        })
        .collect()
}

/// `data/kalshi/trades/*.parquet` → `prediction_market.kalshi.trade.v2`.
pub fn kalshi_trades_from_batch(
    b: &RecordBatch,
    opts: &ImportOptions,
) -> Result<Vec<kalshi_trade::v2::Row>, StoreError> {
    let trade_id = required(b, "trade_id")?;
    let ticker = required(b, "ticker")?;
    let count = required(b, "count")?;
    let yes = required(b, "yes_price")?;
    let no = required(b, "no_price")?;
    let side = col(b, "taker_side");
    let created = required(b, "created_time")?;
    let upf = required(b, "_fetched_at")?;
    (0..b.num_rows())
        .map(|i| {
            Ok(kalshi_trade::v2::Row {
                trade_id: trade_id.req_str(i)?,
                ticker: ticker.req_str(i)?,
                count: count.req_i64(i)?,
                yes_price: yes.req_i64(i)?,
                no_price: no.req_i64(i)?,
                taker_side: side.opt_str(i)?.unwrap_or_default(),
                created_time: created.req_ts_us(i)?,
                upstream_fetched_at: upf.req_ts_us(i)?,
                meta: meta(kalshi_trade::v2::SCHEMA_VERSION, opts),
            })
        })
        .collect()
}

/// `data/polymarket/markets/*.parquet` → `prediction_market.polymarket.market.v2`.
pub fn polymarket_markets_from_batch(
    b: &RecordBatch,
    opts: &ImportOptions,
) -> Result<Vec<polymarket_market::v2::Row>, StoreError> {
    let id = required(b, "id")?;
    let (cond, q, slug) = (col(b, "condition_id"), col(b, "question"), col(b, "slug"));
    let (outc, outp, clob) = (col(b, "outcomes"), col(b, "outcome_prices"), col(b, "clob_token_ids"));
    let (vol, liq) = (col(b, "volume"), col(b, "liquidity"));
    let (active, closed) = (col(b, "active"), col(b, "closed"));
    let (end, created) = (col(b, "end_date"), col(b, "created_at"));
    let mm = col(b, "market_maker_address");
    let upf = required(b, "_fetched_at")?;
    (0..b.num_rows())
        .map(|i| {
            Ok(polymarket_market::v2::Row {
                id: id.req_str(i)?,
                condition_id: cond.opt_str(i)?,
                question: q.opt_str(i)?,
                slug: slug.opt_str(i)?,
                outcomes: outc.opt_str(i)?,
                outcome_prices: outp.opt_str(i)?,
                clob_token_ids: clob.opt_str(i)?,
                volume: vol.opt_f64(i)?,
                liquidity: liq.opt_f64(i)?,
                active: active.opt_bool(i)?,
                closed: closed.opt_bool(i)?,
                end_date: end.opt_ts_us(i)?,
                created_at: created.opt_ts_us(i)?,
                market_maker_address: mm.opt_str(i)?,
                upstream_fetched_at: upf.req_ts_us(i)?,
                meta: meta(polymarket_market::v2::SCHEMA_VERSION, opts),
            })
        })
        .collect()
}

/// `data/polymarket/blocks/*.parquet` → `prediction_market.polymarket.block.v2`.
pub fn polymarket_blocks_from_batch(
    b: &RecordBatch,
    opts: &ImportOptions,
) -> Result<Vec<polymarket_block::v2::Row>, StoreError> {
    let bn = required(b, "block_number")?;
    let ts = required(b, "timestamp")?;
    let upf = col(b, "_fetched_at");
    (0..b.num_rows())
        .map(|i| {
            Ok(polymarket_block::v2::Row {
                block_number: bn.req_i64(i)?,
                timestamp: ts.req_ts_us(i)?,
                upstream_fetched_at: upf.opt_ts_us(i)?,
                meta: meta(polymarket_block::v2::SCHEMA_VERSION, opts),
            })
        })
        .collect()
}

/// Dense block-number → unix-seconds map for joining fills to time.
/// Stored as `u32` seconds offset by `base` (Polygon block times fit
/// until 2106); `0` means "absent".
#[derive(Default)]
pub struct BlockTimes {
    base: i64,
    secs: Vec<u32>,
    len: usize,
}

impl BlockTimes {
    pub fn insert(&mut self, block: i64, unix_secs: i64) -> Result<(), StoreError> {
        if block < 0 || !(1..=u32::MAX as i64).contains(&unix_secs) {
            return Err(bad(format!("block {block} / ts {unix_secs} out of range")));
        }
        if self.secs.is_empty() {
            self.base = block;
        }
        if block < self.base {
            let shift = (self.base - block) as usize;
            let mut v = vec![0u32; shift];
            v.extend_from_slice(&self.secs);
            self.secs = v;
            self.base = block;
        }
        let idx = (block - self.base) as usize;
        if idx >= self.secs.len() {
            self.secs.resize(idx + 1, 0);
        }
        if self.secs[idx] == 0 {
            self.len += 1;
        }
        self.secs[idx] = unix_secs as u32;
        Ok(())
    }

    pub fn get(&self, block: i64) -> Option<i64> {
        if block < self.base {
            return None;
        }
        let v = *self.secs.get((block - self.base) as usize)?;
        (v != 0).then_some(v as i64)
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// (min, max) block present, if any.
    pub fn range(&self) -> Option<(i64, i64)> {
        let first = self.secs.iter().position(|&v| v != 0)?;
        let last = self.secs.iter().rposition(|&v| v != 0)?;
        Some((self.base + first as i64, self.base + last as i64))
    }

    /// Load from canonical `prediction_market.polymarket.block.v2` parquet
    /// files (any layout under `root`).
    pub fn load_canonical(root: &Path) -> Result<Self, StoreError> {
        let mut out = Self::default();
        let mut files = Vec::new();
        collect_parquet(root, &mut files)?;
        files.sort();
        for f in files {
            for_each_batch(&f, 65_536, |b| {
                let bn = required(b, "block_number")?;
                let ts = required(b, "timestamp")?;
                for i in 0..b.num_rows() {
                    out.insert(bn.req_i64(i)?, ts.req_ts_us(i)?.div_euclid(1_000_000))?;
                }
                Ok(())
            })?;
        }
        Ok(out)
    }
}

/// Every `*.parquet` under `dir`, recursively, skipping macOS AppleDouble
/// `._*` files (the Becker tar carries them).
pub fn collect_parquet(dir: &Path, out: &mut Vec<std::path::PathBuf>) -> Result<(), StoreError> {
    if dir.is_file() {
        out.push(dir.to_path_buf());
        return Ok(());
    }
    let rd = std::fs::read_dir(dir).map_err(|e| StoreError::Io {
        path: dir.to_path_buf(),
        source: e,
    })?;
    for entry in rd {
        let entry = entry.map_err(|e| StoreError::Io {
            path: dir.to_path_buf(),
            source: e,
        })?;
        let p = entry.path();
        let name = entry.file_name().to_string_lossy().to_string();
        if name.starts_with("._") || name.ends_with(".lock") {
            continue;
        }
        if p.is_dir() {
            collect_parquet(&p, out)?;
        } else if name.ends_with(".parquet") {
            out.push(p);
        }
    }
    Ok(())
}

/// `data/polymarket/trades/*.parquet` → `prediction_market.polymarket.order_filled.v2`.
/// Fails on the first fill whose block has no time in `blocks`.
pub fn polymarket_trades_from_batch(
    b: &RecordBatch,
    opts: &ImportOptions,
    blocks: &BlockTimes,
) -> Result<Vec<polymarket_order_filled::v2::Row>, StoreError> {
    let bn = required(b, "block_number")?;
    let txh = required(b, "transaction_hash")?;
    let li = required(b, "log_index")?;
    let oh = required(b, "order_hash")?;
    let (maker, taker) = (required(b, "maker")?, required(b, "taker")?);
    let (mai, tai) = (required(b, "maker_asset_id")?, required(b, "taker_asset_id")?);
    let (ma, ta, fee) = (
        required(b, "maker_amount")?,
        required(b, "taker_amount")?,
        required(b, "fee")?,
    );
    let contract = required(b, "_contract")?;
    let uts = col(b, "timestamp");
    let upf = required(b, "_fetched_at")?;
    (0..b.num_rows())
        .map(|i| {
            let block_number = bn.req_i64(i)?;
            let secs = blocks.get(block_number).ok_or_else(|| {
                bad(format!(
                    "becker: no block time for block {block_number} (fill {}:{}); import the blocks table first",
                    txh.req_str(i).unwrap_or_default(),
                    li.req_i64(i).unwrap_or_default()
                ))
            })?;
            Ok(polymarket_order_filled::v2::Row {
                block_number,
                block_timestamp: secs * 1_000_000,
                transaction_hash: txh.req_str(i)?,
                log_index: li.req_i64(i)?,
                order_hash: oh.req_str(i)?,
                maker: maker.req_str(i)?,
                taker: taker.req_str(i)?,
                maker_asset_id: asset_id(&mai, i)?,
                taker_asset_id: asset_id(&tai, i)?,
                maker_amount: ma.req_i64(i)?,
                taker_amount: ta.req_i64(i)?,
                fee: fee.req_i64(i)?,
                contract: contract.req_str(i)?,
                upstream_timestamp: uts.opt_i64(i)?,
                upstream_fetched_at: upf.req_ts_us(i)?,
                meta: meta(polymarket_order_filled::v2::SCHEMA_VERSION, opts),
            })
        })
        .collect()
}

/// Asset ids are uint256. Strings pass through verbatim; an integer
/// encoding (as the upstream doc claims) is accepted only when it is
/// non-negative, since a negative value means it already overflowed.
fn asset_id(c: &Col, i: usize) -> Result<String, StoreError> {
    let a = c.arr.expect("required");
    match a.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => c.req_str(i),
        _ => {
            let v = c.req_i64(i)?;
            if v < 0 {
                return Err(bad(format!("becker: `{}` = {v} looks overflowed", c.name)));
            }
            Ok(v.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_array::{
        BooleanArray, Float64Array, Int32Array, Int64Array, NullArray, StringArray,
        TimestampNanosecondArray,
    };
    use arrow_schema::{Field, Schema};

    fn opts() -> ImportOptions {
        ImportOptions {
            source_label: BECKER_SOURCE.into(),
            fetched_at: 1_770_000_000,
        }
    }

    fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
        let fields: Vec<Field> = cols
            .iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true))
            .collect();
        RecordBatch::try_new(
            Arc::new(Schema::new(fields)),
            cols.into_iter().map(|(_, a)| a).collect(),
        )
        .unwrap()
    }

    // 2026-01-31T00:56:03.918750Z, tz-naive ns, as in the Becker trades file.
    const FETCHED_NS: i64 = 1_769_820_963_918_750_000;

    #[test]
    fn iso_parsing_variants() {
        assert_eq!(parse_iso_us("2024-01-15T12:30:00Z"), Some(1_705_321_800_000_000));
        assert_eq!(parse_iso_us("2024-01-15T12:30:00+00:00"), Some(1_705_321_800_000_000));
        assert_eq!(parse_iso_us("2024-01-15T09:30:00.5-03:00"), Some(1_705_321_800_500_000));
        assert_eq!(parse_iso_us("2024-01-15 12:30:00"), Some(1_705_321_800_000_000));
        assert_eq!(parse_iso_us("not a date"), None);
    }

    #[test]
    fn polymarket_trades_fixture_shape() {
        // Mirrors trades_144750000_144760000.parquet: string asset ids,
        // all-null `timestamp`, naive-ns `_fetched_at`, no-0x hashes.
        let big = "59071626703440956767260142476119529879913700538746487627202120248806376898623";
        let b = batch(vec![
            ("block_number", Arc::new(Int64Array::from(vec![76_955_758, 76_955_759]))),
            (
                "transaction_hash",
                Arc::new(StringArray::from(vec![
                    "63326fb40211916bafb74224e50a9a0a1b3ce13f26800f15267ca68afde524a7",
                    "0556db91fcb08b795d4e3fa43d6ce6c32aabff99dc789b8993ed47ee021d3c19",
                ])),
            ),
            ("log_index", Arc::new(Int64Array::from(vec![222, 229]))),
            ("order_hash", Arc::new(StringArray::from(vec!["aa", "bb"]))),
            ("maker", Arc::new(StringArray::from(vec!["0xA", "0xB"]))),
            ("taker", Arc::new(StringArray::from(vec!["0xC", "0xD"]))),
            ("maker_asset_id", Arc::new(StringArray::from(vec!["0", big]))),
            ("taker_asset_id", Arc::new(StringArray::from(vec![big, "0"]))),
            ("maker_amount", Arc::new(Int64Array::from(vec![2_999_995, 6_006_006]))),
            ("taker_amount", Arc::new(Int64Array::from(vec![3_614_452, 5_999_999]))),
            ("fee", Arc::new(Int64Array::from(vec![0, 0]))),
            ("timestamp", Arc::new(NullArray::new(2))),
            (
                "_fetched_at",
                Arc::new(TimestampNanosecondArray::from(vec![FETCHED_NS, FETCHED_NS])),
            ),
            (
                "_contract",
                Arc::new(StringArray::from(vec!["CTF Exchange", "NegRisk CTF Exchange"])),
            ),
        ]);
        let mut blocks = BlockTimes::default();
        blocks.insert(76_955_758, 1_752_000_000).unwrap();
        // Missing block → hard error naming the block.
        let err = polymarket_trades_from_batch(&b, &opts(), &blocks).unwrap_err();
        assert!(err.to_string().contains("76955759"), "{err}");
        blocks.insert(76_955_759, 1_752_000_002).unwrap();
        let rows = polymarket_trades_from_batch(&b, &opts(), &blocks).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].taker_asset_id, big);
        assert_eq!(rows[1].maker_asset_id, big);
        assert_eq!(rows[1].block_timestamp, 1_752_000_002_000_000);
        assert_eq!(rows[0].upstream_timestamp, None);
        assert_eq!(rows[0].upstream_fetched_at, FETCHED_NS / 1_000);
        assert_eq!(rows[1].contract, "NegRisk CTF Exchange");
        assert_eq!(rows[0].meta.source, BECKER_SOURCE);
        assert_eq!(
            rows[0].dedup_key(),
            "63326fb40211916bafb74224e50a9a0a1b3ce13f26800f15267ca68afde524a7:222"
        );
    }

    #[test]
    fn integer_encoded_asset_id_negative_is_rejected() {
        let b = batch(vec![("maker_asset_id", Arc::new(Int64Array::from(vec![-5])) as ArrayRef)]);
        let c = required(&b, "maker_asset_id").unwrap();
        assert!(asset_id(&c, 0).is_err());
    }

    #[test]
    fn kalshi_trades_accepts_float_ints_and_tz_timestamps() {
        let created = TimestampNanosecondArray::from(vec![1_705_321_800_123_456_000])
            .with_timezone("UTC");
        let b = batch(vec![
            ("trade_id", Arc::new(StringArray::from(vec!["t-1"]))),
            ("ticker", Arc::new(StringArray::from(vec!["KX-1"]))),
            ("count", Arc::new(Float64Array::from(vec![10.0]))),
            ("yes_price", Arc::new(Int32Array::from(vec![65]))),
            ("no_price", Arc::new(Int64Array::from(vec![35]))),
            ("taker_side", Arc::new(StringArray::from(vec!["yes"]))),
            ("created_time", Arc::new(created)),
            ("_fetched_at", Arc::new(TimestampNanosecondArray::from(vec![FETCHED_NS]))),
        ]);
        let rows = kalshi_trades_from_batch(&b, &opts()).unwrap();
        assert_eq!(rows[0].count, 10);
        assert_eq!(rows[0].yes_price, 65);
        assert_eq!(rows[0].created_time, 1_705_321_800_123_456);
        assert_eq!(rows[0].dedup_key(), "t-1");

        let b2 = batch(vec![
            ("trade_id", Arc::new(StringArray::from(vec!["t-2"]))),
            ("ticker", Arc::new(StringArray::from(vec!["KX-1"]))),
            ("count", Arc::new(Float64Array::from(vec![10.5]))),
            ("yes_price", Arc::new(Int32Array::from(vec![65]))),
            ("no_price", Arc::new(Int64Array::from(vec![35]))),
            ("created_time", Arc::new(StringArray::from(vec!["2024-01-15T12:30:00Z"]))),
            ("_fetched_at", Arc::new(TimestampNanosecondArray::from(vec![FETCHED_NS]))),
        ]);
        assert!(kalshi_trades_from_batch(&b2, &opts()).is_err(), "fractional count must fail");
    }

    #[test]
    fn kalshi_markets_nullable_prices_and_missing_optional_columns() {
        let b = batch(vec![
            ("ticker", Arc::new(StringArray::from(vec!["PRES-2024-DJT"]))),
            ("event_ticker", Arc::new(StringArray::from(vec!["PRES-2024"]))),
            ("status", Arc::new(StringArray::from(vec!["finalized"]))),
            ("yes_bid", Arc::new(Float64Array::from(vec![f64::NAN]))),
            ("last_price", Arc::new(Float64Array::from(vec![Some(99.0)]))),
            ("volume", Arc::new(Int64Array::from(vec![1_000]))),
            ("result", Arc::new(StringArray::from(vec!["yes"]))),
            ("created_time", Arc::new(NullArray::new(1))),
            ("_fetched_at", Arc::new(TimestampNanosecondArray::from(vec![FETCHED_NS]))),
        ]);
        let rows = kalshi_markets_from_batch(&b, &opts()).unwrap();
        let r = &rows[0];
        assert_eq!(r.yes_bid, None);
        assert_eq!(r.last_price, Some(99));
        assert_eq!(r.market_type, "");
        assert_eq!(r.created_time, None);
        assert_eq!(r.partition_secs(), FETCHED_NS / 1_000_000_000);
    }

    #[test]
    fn polymarket_markets_and_blocks() {
        let b = batch(vec![
            ("id", Arc::new(StringArray::from(vec!["12"]))),
            ("condition_id", Arc::new(StringArray::from(vec!["0xe3b4"]))),
            ("clob_token_ids", Arc::new(StringArray::from(vec!["[\"1\", \"2\"]"]))),
            ("volume", Arc::new(Float64Array::from(vec![32257.445115]))),
            ("active", Arc::new(BooleanArray::from(vec![true]))),
            (
                "created_at",
                Arc::new(TimestampNanosecondArray::from(vec![1_601_655_001_467_000_000]).with_timezone("UTC")),
            ),
            ("_fetched_at", Arc::new(TimestampNanosecondArray::from(vec![FETCHED_NS]))),
        ]);
        let r = &polymarket_markets_from_batch(&b, &opts()).unwrap()[0];
        assert_eq!(r.created_at, Some(1_601_655_001_467_000));
        assert_eq!(r.clob_token_ids.as_deref(), Some("[\"1\", \"2\"]"));
        assert_eq!(r.market_maker_address, None);

        let bb = batch(vec![
            ("block_number", Arc::new(Int64Array::from(vec![100, 101]))),
            (
                "timestamp",
                Arc::new(StringArray::from(vec!["2024-01-15T12:30:00Z", "2024-01-15T12:30:02Z"])),
            ),
        ]);
        let rows = polymarket_blocks_from_batch(&bb, &opts()).unwrap();
        assert_eq!(rows[1].timestamp, 1_705_321_802_000_000);
        assert_eq!(rows[0].upstream_fetched_at, None);
    }

    #[test]
    fn block_times_grows_both_ways() {
        let mut bt = BlockTimes::default();
        bt.insert(1_000, 10).unwrap();
        bt.insert(998, 8).unwrap();
        bt.insert(1_005, 15).unwrap();
        bt.insert(1_000, 10).unwrap();
        assert_eq!(bt.len(), 3);
        assert_eq!(bt.get(998), Some(8));
        assert_eq!(bt.get(999), None);
        assert_eq!(bt.get(1_005), Some(15));
        assert_eq!(bt.get(5_000), None);
        assert_eq!(bt.range(), Some((998, 1_005)));
    }
}
