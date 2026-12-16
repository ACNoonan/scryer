//! Prediction-market schemas (domain `prediction_market`).
//!
//! Methodology lock: `methodology_log.md` "Prediction-Market Data —
//! 2026-12-16". Schema doc: `docs/schemas.md` "# Prediction markets".
//!
//! Five tables come from the Becker snapshot
//! (`Jon-Becker/prediction-market-analysis`, 2026-02-05) through
//! `scry import becker-*`; one (`event_market`) comes from the Polymarket
//! Gamma `/events/keyset` sweep.
//!
//! Every timestamp column is Arrow `Timestamp(Microsecond, "UTC")`, held
//! in Rust as unix microseconds. Becker's own `_fetched_at` is kept as
//! `upstream_fetched_at`; the scryer `_fetched_at` audit column lives in
//! [`Meta`] as usual.

use std::sync::Arc;

use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, LargeStringArray, RecordBatch,
    TimestampMicrosecondArray,
};
use arrow_schema::{ArrowError, DataType, Field, Schema, TimeUnit};

use crate::downcast_column;
use crate::error::FromArrowError;
use crate::meta::Meta;

/// Unix microseconds → the schema's partition seconds.
pub fn us_to_secs(us: i64) -> i64 {
    us.div_euclid(1_000_000)
}

// ---------------------------------------------------------------------
// Column helpers shared by every table in this module.
// ---------------------------------------------------------------------

fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn f_str(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::LargeUtf8, nullable)
}
fn f_i64(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::Int64, nullable)
}
fn f_f64(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::Float64, nullable)
}
fn f_bool(name: &str, nullable: bool) -> Field {
    Field::new(name, DataType::Boolean, nullable)
}
fn f_ts(name: &str, nullable: bool) -> Field {
    Field::new(name, ts_type(), nullable)
}

fn meta_fields() -> Vec<Field> {
    vec![
        f_str("_schema_version", false),
        f_i64("_fetched_at", false),
        f_str("_source", false),
        f_str("_dedup_key", false),
    ]
}

fn with_meta(mut fields: Vec<Field>) -> Schema {
    fields.extend(meta_fields());
    Schema::new(fields)
}

type Col = Arc<dyn Array>;

fn c_str<T>(rows: &[T], f: impl Fn(&T) -> &str) -> Col {
    Arc::new(LargeStringArray::from_iter_values(rows.iter().map(f)))
}
fn c_ostr<T>(rows: &[T], f: impl Fn(&T) -> Option<&str>) -> Col {
    Arc::new(LargeStringArray::from_iter(rows.iter().map(f)))
}
fn c_i64<T>(rows: &[T], f: impl Fn(&T) -> i64) -> Col {
    Arc::new(Int64Array::from_iter_values(rows.iter().map(f)))
}
fn c_oi64<T>(rows: &[T], f: impl Fn(&T) -> Option<i64>) -> Col {
    Arc::new(Int64Array::from_iter(rows.iter().map(f)))
}
fn c_of64<T>(rows: &[T], f: impl Fn(&T) -> Option<f64>) -> Col {
    Arc::new(Float64Array::from_iter(rows.iter().map(f)))
}
fn c_obool<T>(rows: &[T], f: impl Fn(&T) -> Option<bool>) -> Col {
    Arc::new(BooleanArray::from_iter(rows.iter().map(f)))
}
fn c_ts<T>(rows: &[T], f: impl Fn(&T) -> i64) -> Col {
    Arc::new(TimestampMicrosecondArray::from_iter_values(rows.iter().map(f)).with_timezone("UTC"))
}
fn c_ots<T>(rows: &[T], f: impl Fn(&T) -> Option<i64>) -> Col {
    Arc::new(TimestampMicrosecondArray::from_iter(rows.iter().map(f)).with_timezone("UTC"))
}

fn meta_cols<T>(rows: &[T], meta: impl Fn(&T) -> &Meta, key: impl Fn(&T) -> String) -> Vec<Col> {
    vec![
        c_str(rows, |r| meta(r).schema_version.as_str()),
        c_i64(rows, |r| meta(r).fetched_at),
        c_str(rows, |r| meta(r).source.as_str()),
        Arc::new(LargeStringArray::from_iter_values(rows.iter().map(key))),
    ]
}

/// Typed column accessors for decoding. Each wraps a downcast array and
/// yields owned values for row `i`.
struct Str<'a>(&'a LargeStringArray);
impl Str<'_> {
    fn get(&self, i: usize) -> String {
        self.0.value(i).to_string()
    }
    fn opt(&self, i: usize) -> Option<String> {
        (!self.0.is_null(i)).then(|| self.0.value(i).to_string())
    }
}
struct I64<'a>(&'a Int64Array);
impl I64<'_> {
    fn get(&self, i: usize) -> i64 {
        self.0.value(i)
    }
    fn opt(&self, i: usize) -> Option<i64> {
        (!self.0.is_null(i)).then(|| self.0.value(i))
    }
}
struct F64<'a>(&'a Float64Array);
impl F64<'_> {
    fn opt(&self, i: usize) -> Option<f64> {
        (!self.0.is_null(i)).then(|| self.0.value(i))
    }
}
struct Bool<'a>(&'a BooleanArray);
impl Bool<'_> {
    fn opt(&self, i: usize) -> Option<bool> {
        (!self.0.is_null(i)).then(|| self.0.value(i))
    }
}
struct Ts<'a>(&'a TimestampMicrosecondArray);
impl Ts<'_> {
    fn get(&self, i: usize) -> i64 {
        self.0.value(i)
    }
    fn opt(&self, i: usize) -> Option<i64> {
        (!self.0.is_null(i)).then(|| self.0.value(i))
    }
}

fn s<'a>(b: &'a RecordBatch, n: &'static str) -> Result<Str<'a>, FromArrowError> {
    downcast_column::<LargeStringArray>(b, n).map(Str)
}
fn i64c<'a>(b: &'a RecordBatch, n: &'static str) -> Result<I64<'a>, FromArrowError> {
    downcast_column::<Int64Array>(b, n).map(I64)
}
fn f64c<'a>(b: &'a RecordBatch, n: &'static str) -> Result<F64<'a>, FromArrowError> {
    downcast_column::<Float64Array>(b, n).map(F64)
}
fn boolc<'a>(b: &'a RecordBatch, n: &'static str) -> Result<Bool<'a>, FromArrowError> {
    downcast_column::<BooleanArray>(b, n).map(Bool)
}
fn tsc<'a>(b: &'a RecordBatch, n: &'static str) -> Result<Ts<'a>, FromArrowError> {
    downcast_column::<TimestampMicrosecondArray>(b, n).map(Ts)
}

struct MetaCols<'a> {
    sver: Str<'a>,
    fetched: I64<'a>,
    source: Str<'a>,
}
impl<'a> MetaCols<'a> {
    fn new(b: &'a RecordBatch) -> Result<Self, FromArrowError> {
        Ok(Self {
            sver: s(b, "_schema_version")?,
            fetched: i64c(b, "_fetched_at")?,
            source: s(b, "_source")?,
        })
    }
    fn get(&self, i: usize, expected: &'static str) -> Result<Meta, FromArrowError> {
        let v = self.sver.0.value(i);
        if v != expected {
            return Err(FromArrowError::SchemaVersionMismatch {
                expected,
                found: v.to_string(),
            });
        }
        Ok(Meta {
            schema_version: v.to_string(),
            fetched_at: self.fetched.get(i),
            source: self.source.get(i),
        })
    }
}

// ---------------------------------------------------------------------
// Kalshi markets
// ---------------------------------------------------------------------

pub mod kalshi_market {
    pub mod v2 {
        use super::super::*;
        use serde::{Deserialize, Serialize};

        pub const SCHEMA_VERSION: &str = "prediction_market.kalshi.market.v2";

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
        pub struct Row {
            pub ticker: String,
            pub event_ticker: String,
            pub market_type: String,
            pub title: String,
            pub yes_sub_title: String,
            pub no_sub_title: String,
            pub status: String,
            pub yes_bid: Option<i64>,
            pub yes_ask: Option<i64>,
            pub no_bid: Option<i64>,
            pub no_ask: Option<i64>,
            pub last_price: Option<i64>,
            pub volume: Option<i64>,
            pub volume_24h: Option<i64>,
            pub open_interest: Option<i64>,
            pub result: Option<String>,
            /// Unix microseconds.
            pub created_time: Option<i64>,
            pub open_time: Option<i64>,
            pub close_time: Option<i64>,
            /// Becker's `_fetched_at`, unix microseconds.
            pub upstream_fetched_at: i64,
            #[serde(flatten)]
            pub meta: Meta,
        }

        impl Row {
            pub fn dedup_key(&self) -> String {
                self.ticker.clone()
            }
            /// Partition time: creation, else the snapshot time.
            pub fn partition_secs(&self) -> i64 {
                us_to_secs(self.created_time.unwrap_or(self.upstream_fetched_at))
            }
        }

        pub fn arrow_schema() -> Schema {
            with_meta(vec![
                f_str("ticker", false),
                f_str("event_ticker", false),
                f_str("market_type", false),
                f_str("title", false),
                f_str("yes_sub_title", false),
                f_str("no_sub_title", false),
                f_str("status", false),
                f_i64("yes_bid", true),
                f_i64("yes_ask", true),
                f_i64("no_bid", true),
                f_i64("no_ask", true),
                f_i64("last_price", true),
                f_i64("volume", true),
                f_i64("volume_24h", true),
                f_i64("open_interest", true),
                f_str("result", true),
                f_ts("created_time", true),
                f_ts("open_time", true),
                f_ts("close_time", true),
                f_ts("upstream_fetched_at", false),
            ])
        }

        pub fn to_record_batch(rows: &[Row]) -> Result<RecordBatch, ArrowError> {
            let mut cols = vec![
                c_str(rows, |r| r.ticker.as_str()),
                c_str(rows, |r| r.event_ticker.as_str()),
                c_str(rows, |r| r.market_type.as_str()),
                c_str(rows, |r| r.title.as_str()),
                c_str(rows, |r| r.yes_sub_title.as_str()),
                c_str(rows, |r| r.no_sub_title.as_str()),
                c_str(rows, |r| r.status.as_str()),
                c_oi64(rows, |r| r.yes_bid),
                c_oi64(rows, |r| r.yes_ask),
                c_oi64(rows, |r| r.no_bid),
                c_oi64(rows, |r| r.no_ask),
                c_oi64(rows, |r| r.last_price),
                c_oi64(rows, |r| r.volume),
                c_oi64(rows, |r| r.volume_24h),
                c_oi64(rows, |r| r.open_interest),
                c_ostr(rows, |r| r.result.as_deref()),
                c_ots(rows, |r| r.created_time),
                c_ots(rows, |r| r.open_time),
                c_ots(rows, |r| r.close_time),
                c_ts(rows, |r| r.upstream_fetched_at),
            ];
            cols.extend(meta_cols(rows, |r| &r.meta, Row::dedup_key));
            RecordBatch::try_new(Arc::new(arrow_schema()), cols)
        }

        pub fn from_record_batch(b: &RecordBatch) -> Result<Vec<Row>, FromArrowError> {
            let (ticker, event_ticker, market_type) =
                (s(b, "ticker")?, s(b, "event_ticker")?, s(b, "market_type")?);
            let (title, yes_sub, no_sub, status) = (
                s(b, "title")?,
                s(b, "yes_sub_title")?,
                s(b, "no_sub_title")?,
                s(b, "status")?,
            );
            let (yes_bid, yes_ask, no_bid, no_ask, last_price) = (
                i64c(b, "yes_bid")?,
                i64c(b, "yes_ask")?,
                i64c(b, "no_bid")?,
                i64c(b, "no_ask")?,
                i64c(b, "last_price")?,
            );
            let (volume, volume_24h, oi) =
                (i64c(b, "volume")?, i64c(b, "volume_24h")?, i64c(b, "open_interest")?);
            let result = s(b, "result")?;
            let (created, open, close, upf) = (
                tsc(b, "created_time")?,
                tsc(b, "open_time")?,
                tsc(b, "close_time")?,
                tsc(b, "upstream_fetched_at")?,
            );
            let m = MetaCols::new(b)?;
            (0..b.num_rows())
                .map(|i| {
                    Ok(Row {
                        ticker: ticker.get(i),
                        event_ticker: event_ticker.get(i),
                        market_type: market_type.get(i),
                        title: title.get(i),
                        yes_sub_title: yes_sub.get(i),
                        no_sub_title: no_sub.get(i),
                        status: status.get(i),
                        yes_bid: yes_bid.opt(i),
                        yes_ask: yes_ask.opt(i),
                        no_bid: no_bid.opt(i),
                        no_ask: no_ask.opt(i),
                        last_price: last_price.opt(i),
                        volume: volume.opt(i),
                        volume_24h: volume_24h.opt(i),
                        open_interest: oi.opt(i),
                        result: result.opt(i),
                        created_time: created.opt(i),
                        open_time: open.opt(i),
                        close_time: close.opt(i),
                        upstream_fetched_at: upf.get(i),
                        meta: m.get(i, SCHEMA_VERSION)?,
                    })
                })
                .collect()
        }
    }
}

// ---------------------------------------------------------------------
// Kalshi trades
// ---------------------------------------------------------------------

pub mod kalshi_trade {
    pub mod v2 {
        use super::super::*;
        use serde::{Deserialize, Serialize};

        pub const SCHEMA_VERSION: &str = "prediction_market.kalshi.trade.v2";

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
        pub struct Row {
            pub trade_id: String,
            pub ticker: String,
            pub count: i64,
            /// Cents.
            pub yes_price: i64,
            /// Cents; upstream defines it as `100 - yes_price`.
            pub no_price: i64,
            pub taker_side: String,
            /// Unix microseconds.
            pub created_time: i64,
            pub upstream_fetched_at: i64,
            #[serde(flatten)]
            pub meta: Meta,
        }

        impl Row {
            pub fn dedup_key(&self) -> String {
                self.trade_id.clone()
            }
            pub fn partition_secs(&self) -> i64 {
                us_to_secs(self.created_time)
            }
        }

        pub fn arrow_schema() -> Schema {
            with_meta(vec![
                f_str("trade_id", false),
                f_str("ticker", false),
                f_i64("count", false),
                f_i64("yes_price", false),
                f_i64("no_price", false),
                f_str("taker_side", false),
                f_ts("created_time", false),
                f_ts("upstream_fetched_at", false),
            ])
        }

        pub fn to_record_batch(rows: &[Row]) -> Result<RecordBatch, ArrowError> {
            let mut cols = vec![
                c_str(rows, |r| r.trade_id.as_str()),
                c_str(rows, |r| r.ticker.as_str()),
                c_i64(rows, |r| r.count),
                c_i64(rows, |r| r.yes_price),
                c_i64(rows, |r| r.no_price),
                c_str(rows, |r| r.taker_side.as_str()),
                c_ts(rows, |r| r.created_time),
                c_ts(rows, |r| r.upstream_fetched_at),
            ];
            cols.extend(meta_cols(rows, |r| &r.meta, Row::dedup_key));
            RecordBatch::try_new(Arc::new(arrow_schema()), cols)
        }

        pub fn from_record_batch(b: &RecordBatch) -> Result<Vec<Row>, FromArrowError> {
            let (trade_id, ticker, taker_side) =
                (s(b, "trade_id")?, s(b, "ticker")?, s(b, "taker_side")?);
            let (count, yes, no) = (i64c(b, "count")?, i64c(b, "yes_price")?, i64c(b, "no_price")?);
            let (created, upf) = (tsc(b, "created_time")?, tsc(b, "upstream_fetched_at")?);
            let m = MetaCols::new(b)?;
            (0..b.num_rows())
                .map(|i| {
                    Ok(Row {
                        trade_id: trade_id.get(i),
                        ticker: ticker.get(i),
                        count: count.get(i),
                        yes_price: yes.get(i),
                        no_price: no.get(i),
                        taker_side: taker_side.get(i),
                        created_time: created.get(i),
                        upstream_fetched_at: upf.get(i),
                        meta: m.get(i, SCHEMA_VERSION)?,
                    })
                })
                .collect()
        }
    }
}

// ---------------------------------------------------------------------
// Polymarket markets
// ---------------------------------------------------------------------

pub mod polymarket_market {
    pub mod v2 {
        use super::super::*;
        use serde::{Deserialize, Serialize};

        pub const SCHEMA_VERSION: &str = "prediction_market.polymarket.market.v2";

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
        pub struct Row {
            pub id: String,
            pub condition_id: Option<String>,
            pub question: Option<String>,
            pub slug: Option<String>,
            /// JSON list, verbatim.
            pub outcomes: Option<String>,
            pub outcome_prices: Option<String>,
            /// JSON list of uint256 decimal strings, verbatim.
            pub clob_token_ids: Option<String>,
            pub volume: Option<f64>,
            pub liquidity: Option<f64>,
            pub active: Option<bool>,
            pub closed: Option<bool>,
            pub end_date: Option<i64>,
            pub created_at: Option<i64>,
            pub market_maker_address: Option<String>,
            pub upstream_fetched_at: i64,
            #[serde(flatten)]
            pub meta: Meta,
        }

        impl Row {
            pub fn dedup_key(&self) -> String {
                self.id.clone()
            }
            pub fn partition_secs(&self) -> i64 {
                us_to_secs(self.created_at.unwrap_or(self.upstream_fetched_at))
            }
        }

        pub fn arrow_schema() -> Schema {
            with_meta(vec![
                f_str("id", false),
                f_str("condition_id", true),
                f_str("question", true),
                f_str("slug", true),
                f_str("outcomes", true),
                f_str("outcome_prices", true),
                f_str("clob_token_ids", true),
                f_f64("volume", true),
                f_f64("liquidity", true),
                f_bool("active", true),
                f_bool("closed", true),
                f_ts("end_date", true),
                f_ts("created_at", true),
                f_str("market_maker_address", true),
                f_ts("upstream_fetched_at", false),
            ])
        }

        pub fn to_record_batch(rows: &[Row]) -> Result<RecordBatch, ArrowError> {
            let mut cols = vec![
                c_str(rows, |r| r.id.as_str()),
                c_ostr(rows, |r| r.condition_id.as_deref()),
                c_ostr(rows, |r| r.question.as_deref()),
                c_ostr(rows, |r| r.slug.as_deref()),
                c_ostr(rows, |r| r.outcomes.as_deref()),
                c_ostr(rows, |r| r.outcome_prices.as_deref()),
                c_ostr(rows, |r| r.clob_token_ids.as_deref()),
                c_of64(rows, |r| r.volume),
                c_of64(rows, |r| r.liquidity),
                c_obool(rows, |r| r.active),
                c_obool(rows, |r| r.closed),
                c_ots(rows, |r| r.end_date),
                c_ots(rows, |r| r.created_at),
                c_ostr(rows, |r| r.market_maker_address.as_deref()),
                c_ts(rows, |r| r.upstream_fetched_at),
            ];
            cols.extend(meta_cols(rows, |r| &r.meta, Row::dedup_key));
            RecordBatch::try_new(Arc::new(arrow_schema()), cols)
        }

        pub fn from_record_batch(b: &RecordBatch) -> Result<Vec<Row>, FromArrowError> {
            let (id, cond, q, slug) =
                (s(b, "id")?, s(b, "condition_id")?, s(b, "question")?, s(b, "slug")?);
            let (outc, outp, clob, mm) = (
                s(b, "outcomes")?,
                s(b, "outcome_prices")?,
                s(b, "clob_token_ids")?,
                s(b, "market_maker_address")?,
            );
            let (vol, liq) = (f64c(b, "volume")?, f64c(b, "liquidity")?);
            let (active, closed) = (boolc(b, "active")?, boolc(b, "closed")?);
            let (end, created, upf) =
                (tsc(b, "end_date")?, tsc(b, "created_at")?, tsc(b, "upstream_fetched_at")?);
            let m = MetaCols::new(b)?;
            (0..b.num_rows())
                .map(|i| {
                    Ok(Row {
                        id: id.get(i),
                        condition_id: cond.opt(i),
                        question: q.opt(i),
                        slug: slug.opt(i),
                        outcomes: outc.opt(i),
                        outcome_prices: outp.opt(i),
                        clob_token_ids: clob.opt(i),
                        volume: vol.opt(i),
                        liquidity: liq.opt(i),
                        active: active.opt(i),
                        closed: closed.opt(i),
                        end_date: end.opt(i),
                        created_at: created.opt(i),
                        market_maker_address: mm.opt(i),
                        upstream_fetched_at: upf.get(i),
                        meta: m.get(i, SCHEMA_VERSION)?,
                    })
                })
                .collect()
        }
    }
}

// ---------------------------------------------------------------------
// Polymarket OrderFilled (CTF Exchange + NegRisk CTF Exchange)
// ---------------------------------------------------------------------

pub mod polymarket_order_filled {
    pub mod v2 {
        use super::super::*;
        use serde::{Deserialize, Serialize};

        pub const SCHEMA_VERSION: &str = "prediction_market.polymarket.order_filled.v2";

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
        pub struct Row {
            pub block_number: i64,
            /// Unix microseconds, joined from the (interpolated) Becker
            /// block table.
            pub block_timestamp: i64,
            /// Verbatim (no `0x` in the Becker snapshot).
            pub transaction_hash: String,
            pub log_index: i64,
            pub order_hash: String,
            pub maker: String,
            pub taker: String,
            /// uint256 decimal string; `"0"` = USDC.
            pub maker_asset_id: String,
            pub taker_asset_id: String,
            pub maker_amount: i64,
            pub taker_amount: i64,
            pub fee: i64,
            /// Upstream `_contract` (`"CTF Exchange"` | `"NegRisk CTF Exchange"`).
            pub contract: String,
            /// Upstream `timestamp` (all-null in observed files).
            pub upstream_timestamp: Option<i64>,
            pub upstream_fetched_at: i64,
            #[serde(flatten)]
            pub meta: Meta,
        }

        impl Row {
            pub fn dedup_key(&self) -> String {
                format!("{}:{}", self.transaction_hash, self.log_index)
            }
            pub fn partition_secs(&self) -> i64 {
                us_to_secs(self.block_timestamp)
            }
        }

        pub fn arrow_schema() -> Schema {
            with_meta(vec![
                f_i64("block_number", false),
                f_ts("block_timestamp", false),
                f_str("transaction_hash", false),
                f_i64("log_index", false),
                f_str("order_hash", false),
                f_str("maker", false),
                f_str("taker", false),
                f_str("maker_asset_id", false),
                f_str("taker_asset_id", false),
                f_i64("maker_amount", false),
                f_i64("taker_amount", false),
                f_i64("fee", false),
                f_str("contract", false),
                f_i64("upstream_timestamp", true),
                f_ts("upstream_fetched_at", false),
            ])
        }

        pub fn to_record_batch(rows: &[Row]) -> Result<RecordBatch, ArrowError> {
            let mut cols = vec![
                c_i64(rows, |r| r.block_number),
                c_ts(rows, |r| r.block_timestamp),
                c_str(rows, |r| r.transaction_hash.as_str()),
                c_i64(rows, |r| r.log_index),
                c_str(rows, |r| r.order_hash.as_str()),
                c_str(rows, |r| r.maker.as_str()),
                c_str(rows, |r| r.taker.as_str()),
                c_str(rows, |r| r.maker_asset_id.as_str()),
                c_str(rows, |r| r.taker_asset_id.as_str()),
                c_i64(rows, |r| r.maker_amount),
                c_i64(rows, |r| r.taker_amount),
                c_i64(rows, |r| r.fee),
                c_str(rows, |r| r.contract.as_str()),
                c_oi64(rows, |r| r.upstream_timestamp),
                c_ts(rows, |r| r.upstream_fetched_at),
            ];
            cols.extend(meta_cols(rows, |r| &r.meta, Row::dedup_key));
            RecordBatch::try_new(Arc::new(arrow_schema()), cols)
        }

        pub fn from_record_batch(b: &RecordBatch) -> Result<Vec<Row>, FromArrowError> {
            let (bn, bts, txh, li) = (
                i64c(b, "block_number")?,
                tsc(b, "block_timestamp")?,
                s(b, "transaction_hash")?,
                i64c(b, "log_index")?,
            );
            let (oh, maker, taker, mai, tai) = (
                s(b, "order_hash")?,
                s(b, "maker")?,
                s(b, "taker")?,
                s(b, "maker_asset_id")?,
                s(b, "taker_asset_id")?,
            );
            let (ma, ta, fee) =
                (i64c(b, "maker_amount")?, i64c(b, "taker_amount")?, i64c(b, "fee")?);
            let (contract, uts, upf) = (
                s(b, "contract")?,
                i64c(b, "upstream_timestamp")?,
                tsc(b, "upstream_fetched_at")?,
            );
            let m = MetaCols::new(b)?;
            (0..b.num_rows())
                .map(|i| {
                    Ok(Row {
                        block_number: bn.get(i),
                        block_timestamp: bts.get(i),
                        transaction_hash: txh.get(i),
                        log_index: li.get(i),
                        order_hash: oh.get(i),
                        maker: maker.get(i),
                        taker: taker.get(i),
                        maker_asset_id: mai.get(i),
                        taker_asset_id: tai.get(i),
                        maker_amount: ma.get(i),
                        taker_amount: ta.get(i),
                        fee: fee.get(i),
                        contract: contract.get(i),
                        upstream_timestamp: uts.opt(i),
                        upstream_fetched_at: upf.get(i),
                        meta: m.get(i, SCHEMA_VERSION)?,
                    })
                })
                .collect()
        }
    }
}

// ---------------------------------------------------------------------
// Polymarket (Polygon) block → timestamp map, Becker-interpolated
// ---------------------------------------------------------------------

pub mod polymarket_block {
    pub mod v2 {
        use super::super::*;
        use serde::{Deserialize, Serialize};

        pub const SCHEMA_VERSION: &str = "prediction_market.polymarket.block.v2";

        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
        pub struct Row {
            pub block_number: i64,
            /// Unix microseconds (second resolution upstream).
            pub timestamp: i64,
            pub upstream_fetched_at: Option<i64>,
            #[serde(flatten)]
            pub meta: Meta,
        }

        impl Row {
            pub fn dedup_key(&self) -> String {
                self.block_number.to_string()
            }
            pub fn partition_secs(&self) -> i64 {
                us_to_secs(self.timestamp)
            }
        }

        pub fn arrow_schema() -> Schema {
            with_meta(vec![
                f_i64("block_number", false),
                f_ts("timestamp", false),
                f_ts("upstream_fetched_at", true),
            ])
        }

        pub fn to_record_batch(rows: &[Row]) -> Result<RecordBatch, ArrowError> {
            let mut cols = vec![
                c_i64(rows, |r| r.block_number),
                c_ts(rows, |r| r.timestamp),
                c_ots(rows, |r| r.upstream_fetched_at),
            ];
            cols.extend(meta_cols(rows, |r| &r.meta, Row::dedup_key));
            RecordBatch::try_new(Arc::new(arrow_schema()), cols)
        }

        pub fn from_record_batch(b: &RecordBatch) -> Result<Vec<Row>, FromArrowError> {
            let (bn, ts, upf) = (
                i64c(b, "block_number")?,
                tsc(b, "timestamp")?,
                tsc(b, "upstream_fetched_at")?,
            );
            let m = MetaCols::new(b)?;
            (0..b.num_rows())
                .map(|i| {
                    Ok(Row {
                        block_number: bn.get(i),
                        timestamp: ts.get(i),
                        upstream_fetched_at: upf.opt(i),
                        meta: m.get(i, SCHEMA_VERSION)?,
                    })
                })
                .collect()
        }
    }
}

// ---------------------------------------------------------------------
// Polymarket Gamma event → market mapping
// ---------------------------------------------------------------------

pub mod polymarket_event_market {
    pub mod v2 {
        use super::super::*;
        use serde::{Deserialize, Serialize};

        pub const SCHEMA_VERSION: &str = "prediction_market.polymarket.event_market.v2";

        /// One row per (Gamma event, member market).
        #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
        pub struct Row {
            pub event_id: String,
            pub event_slug: Option<String>,
            pub event_title: Option<String>,
            pub event_ticker: Option<String>,
            pub neg_risk: Option<bool>,
            pub enable_neg_risk: Option<bool>,
            pub neg_risk_augmented: Option<bool>,
            pub neg_risk_market_id: Option<String>,
            pub event_start_date: Option<i64>,
            pub event_end_date: Option<i64>,
            pub event_created_at: Option<i64>,
            pub event_closed: Option<bool>,
            pub market_id: String,
            pub market_slug: Option<String>,
            pub condition_id: Option<String>,
            pub question_id: Option<String>,
            pub clob_token_ids: Option<String>,
            pub outcomes: Option<String>,
            pub group_item_title: Option<String>,
            pub market_neg_risk: Option<bool>,
            pub market_neg_risk_market_id: Option<String>,
            pub neg_risk_request_id: Option<String>,
            pub neg_risk_other: Option<bool>,
            pub market_closed: Option<bool>,
            #[serde(flatten)]
            pub meta: Meta,
        }

        impl Row {
            pub fn dedup_key(&self) -> String {
                format!("{}:{}", self.event_id, self.market_id)
            }
            /// Event creation, else event start, else the sweep time.
            pub fn partition_secs(&self) -> i64 {
                match self.event_created_at.or(self.event_start_date) {
                    Some(us) => us_to_secs(us),
                    None => self.meta.fetched_at,
                }
            }
        }

        pub fn arrow_schema() -> Schema {
            with_meta(vec![
                f_str("event_id", false),
                f_str("event_slug", true),
                f_str("event_title", true),
                f_str("event_ticker", true),
                f_bool("neg_risk", true),
                f_bool("enable_neg_risk", true),
                f_bool("neg_risk_augmented", true),
                f_str("neg_risk_market_id", true),
                f_ts("event_start_date", true),
                f_ts("event_end_date", true),
                f_ts("event_created_at", true),
                f_bool("event_closed", true),
                f_str("market_id", false),
                f_str("market_slug", true),
                f_str("condition_id", true),
                f_str("question_id", true),
                f_str("clob_token_ids", true),
                f_str("outcomes", true),
                f_str("group_item_title", true),
                f_bool("market_neg_risk", true),
                f_str("market_neg_risk_market_id", true),
                f_str("neg_risk_request_id", true),
                f_bool("neg_risk_other", true),
                f_bool("market_closed", true),
            ])
        }

        pub fn to_record_batch(rows: &[Row]) -> Result<RecordBatch, ArrowError> {
            let mut cols = vec![
                c_str(rows, |r| r.event_id.as_str()),
                c_ostr(rows, |r| r.event_slug.as_deref()),
                c_ostr(rows, |r| r.event_title.as_deref()),
                c_ostr(rows, |r| r.event_ticker.as_deref()),
                c_obool(rows, |r| r.neg_risk),
                c_obool(rows, |r| r.enable_neg_risk),
                c_obool(rows, |r| r.neg_risk_augmented),
                c_ostr(rows, |r| r.neg_risk_market_id.as_deref()),
                c_ots(rows, |r| r.event_start_date),
                c_ots(rows, |r| r.event_end_date),
                c_ots(rows, |r| r.event_created_at),
                c_obool(rows, |r| r.event_closed),
                c_str(rows, |r| r.market_id.as_str()),
                c_ostr(rows, |r| r.market_slug.as_deref()),
                c_ostr(rows, |r| r.condition_id.as_deref()),
                c_ostr(rows, |r| r.question_id.as_deref()),
                c_ostr(rows, |r| r.clob_token_ids.as_deref()),
                c_ostr(rows, |r| r.outcomes.as_deref()),
                c_ostr(rows, |r| r.group_item_title.as_deref()),
                c_obool(rows, |r| r.market_neg_risk),
                c_ostr(rows, |r| r.market_neg_risk_market_id.as_deref()),
                c_ostr(rows, |r| r.neg_risk_request_id.as_deref()),
                c_obool(rows, |r| r.neg_risk_other),
                c_obool(rows, |r| r.market_closed),
            ];
            cols.extend(meta_cols(rows, |r| &r.meta, Row::dedup_key));
            RecordBatch::try_new(Arc::new(arrow_schema()), cols)
        }

        pub fn from_record_batch(b: &RecordBatch) -> Result<Vec<Row>, FromArrowError> {
            let (eid, eslug, etitle, eticker) = (
                s(b, "event_id")?,
                s(b, "event_slug")?,
                s(b, "event_title")?,
                s(b, "event_ticker")?,
            );
            let (nr, enr, nra, nrmid) = (
                boolc(b, "neg_risk")?,
                boolc(b, "enable_neg_risk")?,
                boolc(b, "neg_risk_augmented")?,
                s(b, "neg_risk_market_id")?,
            );
            let (esd, eed, eca, ecl) = (
                tsc(b, "event_start_date")?,
                tsc(b, "event_end_date")?,
                tsc(b, "event_created_at")?,
                boolc(b, "event_closed")?,
            );
            let (mid, mslug, cond, qid, clob, outc, git) = (
                s(b, "market_id")?,
                s(b, "market_slug")?,
                s(b, "condition_id")?,
                s(b, "question_id")?,
                s(b, "clob_token_ids")?,
                s(b, "outcomes")?,
                s(b, "group_item_title")?,
            );
            let (mnr, mnrmid, nrrid, nro, mcl) = (
                boolc(b, "market_neg_risk")?,
                s(b, "market_neg_risk_market_id")?,
                s(b, "neg_risk_request_id")?,
                boolc(b, "neg_risk_other")?,
                boolc(b, "market_closed")?,
            );
            let m = MetaCols::new(b)?;
            (0..b.num_rows())
                .map(|i| {
                    Ok(Row {
                        event_id: eid.get(i),
                        event_slug: eslug.opt(i),
                        event_title: etitle.opt(i),
                        event_ticker: eticker.opt(i),
                        neg_risk: nr.opt(i),
                        enable_neg_risk: enr.opt(i),
                        neg_risk_augmented: nra.opt(i),
                        neg_risk_market_id: nrmid.opt(i),
                        event_start_date: esd.opt(i),
                        event_end_date: eed.opt(i),
                        event_created_at: eca.opt(i),
                        event_closed: ecl.opt(i),
                        market_id: mid.get(i),
                        market_slug: mslug.opt(i),
                        condition_id: cond.opt(i),
                        question_id: qid.opt(i),
                        clob_token_ids: clob.opt(i),
                        outcomes: outc.opt(i),
                        group_item_title: git.opt(i),
                        market_neg_risk: mnr.opt(i),
                        market_neg_risk_market_id: mnrmid.opt(i),
                        neg_risk_request_id: nrrid.opt(i),
                        neg_risk_other: nro.opt(i),
                        market_closed: mcl.opt(i),
                        meta: m.get(i, SCHEMA_VERSION)?,
                    })
                })
                .collect()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta(v: &str) -> Meta {
        Meta::new(v, 1_770_000_000, "import:becker:20260205")
    }

    const T0: i64 = 1_738_368_000_000_000; // 2025-02-01T00:00:00Z in µs

    #[test]
    fn kalshi_market_round_trip_and_partition_fallback() {
        use kalshi_market::v2::*;
        let mut r = Row {
            ticker: "PRES-2024-DJT".into(),
            event_ticker: "PRES-2024".into(),
            market_type: "binary".into(),
            title: "t".into(),
            yes_sub_title: "y".into(),
            no_sub_title: "n".into(),
            status: "finalized".into(),
            yes_bid: Some(1),
            yes_ask: None,
            no_bid: Some(98),
            no_ask: None,
            last_price: Some(99),
            volume: Some(1_000_000),
            volume_24h: Some(0),
            open_interest: None,
            result: Some("yes".into()),
            created_time: Some(T0),
            open_time: None,
            close_time: Some(T0 + 1),
            upstream_fetched_at: T0 + 5_000_000,
            meta: meta(SCHEMA_VERSION),
        };
        let b = to_record_batch(std::slice::from_ref(&r)).unwrap();
        assert_eq!(from_record_batch(&b).unwrap(), vec![r.clone()]);
        assert_eq!(r.dedup_key(), "PRES-2024-DJT");
        assert_eq!(r.partition_secs(), T0 / 1_000_000);
        r.created_time = None;
        assert_eq!(r.partition_secs(), T0 / 1_000_000 + 5);
    }

    #[test]
    fn kalshi_trade_round_trip() {
        use kalshi_trade::v2::*;
        let r = Row {
            trade_id: "c1f3e2a0-0000-4000-8000-000000000001".into(),
            ticker: "KXNFLGAME-26DEC13LASF-SF".into(),
            count: 10,
            yes_price: 65,
            no_price: 35,
            taker_side: "yes".into(),
            created_time: T0 + 123_456,
            upstream_fetched_at: T0,
            meta: meta(SCHEMA_VERSION),
        };
        let b = to_record_batch(std::slice::from_ref(&r)).unwrap();
        assert_eq!(from_record_batch(&b).unwrap(), vec![r.clone()]);
        assert_eq!(r.dedup_key(), "c1f3e2a0-0000-4000-8000-000000000001");
    }

    #[test]
    fn polymarket_market_round_trip() {
        use polymarket_market::v2::*;
        let r = Row {
            id: "12".into(),
            condition_id: Some("0xe3b4".into()),
            question: Some("q".into()),
            slug: None,
            outcomes: Some("[\"Yes\", \"No\"]".into()),
            outcome_prices: Some("[\"0\", \"0\"]".into()),
            clob_token_ids: Some("[\"531350724629078801914001407064408677530449899363044335831317867539495997187\"]".into()),
            volume: Some(32257.445115),
            liquidity: None,
            active: Some(true),
            closed: Some(true),
            end_date: None,
            created_at: None,
            market_maker_address: Some("0x8BD6".into()),
            upstream_fetched_at: T0,
            meta: meta(SCHEMA_VERSION),
        };
        let b = to_record_batch(std::slice::from_ref(&r)).unwrap();
        assert_eq!(from_record_batch(&b).unwrap(), vec![r.clone()]);
        assert_eq!(r.partition_secs(), T0 / 1_000_000);
    }

    #[test]
    fn order_filled_round_trip_keeps_uint256_ids() {
        use polymarket_order_filled::v2::*;
        let big = "59071626703440956767260142476119529879913700538746487627202120248806376898623";
        let r = Row {
            block_number: 76_955_758,
            block_timestamp: T0,
            transaction_hash: "63326fb40211916bafb74224e50a9a0a1b3ce13f26800f15267ca68afde524a7".into(),
            log_index: 222,
            order_hash: "1557".into(),
            maker: "0xa32f5A206EdB028FbB917Eb2219Ef579C8735458".into(),
            taker: "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E".into(),
            maker_asset_id: "0".into(),
            taker_asset_id: big.into(),
            maker_amount: 2_999_995,
            taker_amount: 3_614_452,
            fee: 0,
            contract: "CTF Exchange".into(),
            upstream_timestamp: None,
            upstream_fetched_at: T0,
            meta: meta(SCHEMA_VERSION),
        };
        let b = to_record_batch(std::slice::from_ref(&r)).unwrap();
        let back = from_record_batch(&b).unwrap();
        assert_eq!(back, vec![r.clone()]);
        assert_eq!(back[0].taker_asset_id, big);
        assert_eq!(
            r.dedup_key(),
            "63326fb40211916bafb74224e50a9a0a1b3ce13f26800f15267ca68afde524a7:222"
        );
    }

    #[test]
    fn block_round_trip() {
        use polymarket_block::v2::*;
        let r = Row {
            block_number: 76_955_758,
            timestamp: T0,
            upstream_fetched_at: None,
            meta: meta(SCHEMA_VERSION),
        };
        let b = to_record_batch(std::slice::from_ref(&r)).unwrap();
        assert_eq!(from_record_batch(&b).unwrap(), vec![r.clone()]);
        assert_eq!(r.dedup_key(), "76955758");
    }

    #[test]
    fn event_market_round_trip_and_wrong_version() {
        use polymarket_event_market::v2::*;
        let mut r = Row {
            event_id: "903".into(),
            event_slug: Some("presidential-election-winner-2024".into()),
            event_title: Some("t".into()),
            event_ticker: None,
            neg_risk: Some(true),
            enable_neg_risk: Some(true),
            neg_risk_augmented: Some(false),
            neg_risk_market_id: Some("0xe3b1".into()),
            event_start_date: Some(T0),
            event_end_date: None,
            event_created_at: None,
            event_closed: Some(true),
            market_id: "253591".into(),
            market_slug: None,
            condition_id: Some("0xdd22".into()),
            question_id: Some("0xe3b1".into()),
            clob_token_ids: None,
            outcomes: None,
            group_item_title: Some("Trump".into()),
            market_neg_risk: Some(true),
            market_neg_risk_market_id: Some("0xe3b1".into()),
            neg_risk_request_id: None,
            neg_risk_other: Some(false),
            market_closed: Some(true),
            meta: meta(SCHEMA_VERSION),
        };
        let b = to_record_batch(std::slice::from_ref(&r)).unwrap();
        assert_eq!(from_record_batch(&b).unwrap(), vec![r.clone()]);
        assert_eq!(r.dedup_key(), "903:253591");
        assert_eq!(r.partition_secs(), T0 / 1_000_000);
        r.meta.schema_version = "prediction_market.polymarket.event_market.v3".into();
        let b = to_record_batch(std::slice::from_ref(&r)).unwrap();
        assert!(matches!(
            from_record_batch(&b),
            Err(FromArrowError::SchemaVersionMismatch { .. })
        ));
    }
}
