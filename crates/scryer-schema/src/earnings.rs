//! Earnings calendar schemas.
//!
//! `v1` is locked. Field set drawn from soothsayer's
//! `earnings_*.parquet` cache files: per-symbol earnings-announcement
//! dates pulled from yfinance's Ticker.earnings_dates / get_earnings_dates
//! API. Used by the calibration pipeline's "earnings_next_week" feature.
//!
//! `v2` adds session timing (`session`: bmo/amc/dmh/unknown) plus a
//! best-effort `session_confirmed` flag, so soothsayer can map each
//! earnings event to the single overnight gap it drives (an `amc` on
//! day D fires after D's close; a `bmo` on day D fires before D's
//! open). Timing is relative to the row's `earnings_date` in
//! US/Eastern. `v1` partitions stay readable; the one-time cutover
//! migrates v1 rows into v2 with `session=unknown`.

pub mod v1 {
    use std::sync::Arc;

    use arrow_array::{Array, Date32Array, Int64Array, LargeStringArray, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use serde::{Deserialize, Serialize};

    use crate::downcast_column;
    use crate::error::FromArrowError;
    use crate::meta::Meta;

    pub const SCHEMA_VERSION: &str = "earnings.v1";

    /// One scheduled-or-historical earnings announcement.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub struct Event {
        pub symbol: String,
        /// Days since unix epoch (1970-01-01). Wire type:
        /// arrow `Date32`.
        pub earnings_date: i32,
        #[serde(flatten)]
        pub meta: Meta,
    }

    impl Event {
        /// Stable per-row dedup identifier. `(symbol, earnings_date)`
        /// is unique — yfinance returns at most one entry per
        /// announcement per symbol.
        pub fn dedup_key(&self) -> String {
            format!("earnings:{}:{}", self.symbol, self.earnings_date)
        }

        pub fn meta(&self) -> &Meta {
            &self.meta
        }
    }

    pub fn arrow_schema() -> Schema {
        Schema::new(vec![
            Field::new("symbol", DataType::LargeUtf8, false),
            Field::new("earnings_date", DataType::Date32, false),
            Field::new("_schema_version", DataType::LargeUtf8, false),
            Field::new("_fetched_at", DataType::Int64, false),
            Field::new("_source", DataType::LargeUtf8, false),
            Field::new("_dedup_key", DataType::LargeUtf8, false),
        ])
    }

    pub fn to_record_batch(rows: &[Event]) -> Result<RecordBatch, arrow_schema::ArrowError> {
        let symbol = LargeStringArray::from_iter_values(rows.iter().map(|r| r.symbol.as_str()));
        let earnings_date =
            Date32Array::from_iter_values(rows.iter().map(|r| r.earnings_date));
        let schema_version =
            LargeStringArray::from_iter_values(rows.iter().map(|r| r.meta.schema_version.as_str()));
        let fetched_at = Int64Array::from_iter_values(rows.iter().map(|r| r.meta.fetched_at));
        let source = LargeStringArray::from_iter_values(rows.iter().map(|r| r.meta.source.as_str()));
        let dedup_key = LargeStringArray::from_iter_values(rows.iter().map(|r| r.dedup_key()));

        let arrays: Vec<Arc<dyn Array>> = vec![
            Arc::new(symbol),
            Arc::new(earnings_date),
            Arc::new(schema_version),
            Arc::new(fetched_at),
            Arc::new(source),
            Arc::new(dedup_key),
        ];
        RecordBatch::try_new(Arc::new(arrow_schema()), arrays)
    }

    pub fn from_record_batch(batch: &RecordBatch) -> Result<Vec<Event>, FromArrowError> {
        let symbol = downcast_column::<LargeStringArray>(batch, "symbol")?;
        let earnings_date = downcast_column::<Date32Array>(batch, "earnings_date")?;
        let schema_version = downcast_column::<LargeStringArray>(batch, "_schema_version")?;
        let fetched_at = downcast_column::<Int64Array>(batch, "_fetched_at")?;
        let source = downcast_column::<LargeStringArray>(batch, "_source")?;

        let mut out = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let sver = schema_version.value(i);
            if sver != SCHEMA_VERSION {
                return Err(FromArrowError::SchemaVersionMismatch {
                    expected: SCHEMA_VERSION,
                    found: sver.to_string(),
                });
            }
            out.push(Event {
                symbol: symbol.value(i).to_string(),
                earnings_date: earnings_date.value(i),
                meta: Meta {
                    schema_version: sver.to_string(),
                    fetched_at: fetched_at.value(i),
                    source: source.value(i).to_string(),
                },
            });
        }
        Ok(out)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn sample(symbol: &str, days: i32) -> Event {
            Event {
                symbol: symbol.to_string(),
                earnings_date: days,
                meta: Meta::new(SCHEMA_VERSION, 1_777_300_000, "yfinance:earnings_dates"),
            }
        }

        #[test]
        fn dedup_key_uses_symbol_and_date() {
            let r = sample("AAPL", 20_578); // 2026-04-29
            assert_eq!(r.dedup_key(), "earnings:AAPL:20578");
        }

        #[test]
        fn schema_version_constant_is_correct() {
            assert_eq!(SCHEMA_VERSION, "earnings.v1");
        }

        #[test]
        fn round_trip_preserves_all_fields() {
            let rows = vec![sample("AAPL", 20_578), sample("GOOGL", 20_578)];
            let batch = to_record_batch(&rows).expect("encode");
            assert_eq!(batch.num_rows(), 2);
            assert_eq!(batch.num_columns(), 6);
            let recovered = from_record_batch(&batch).expect("decode");
            assert_eq!(rows, recovered);
        }

        #[test]
        fn rejects_wrong_schema_version_on_decode() {
            let mut row = sample("AAPL", 20_578);
            row.meta.schema_version = "earnings.v2".to_string();
            let batch = to_record_batch(&[row]).expect("encode");
            let err = from_record_batch(&batch).unwrap_err();
            assert!(matches!(err, FromArrowError::SchemaVersionMismatch { .. }));
        }
    }
}

pub mod v2 {
    //! `earnings.v2` = `earnings.v1` + session timing.
    //!
    //! `session` is the trading-session bucket the release fires in,
    //! relative to `earnings_date` in **US/Eastern**:
    //! - `bmo` — before market open (fires before the 09:30 ET open)
    //! - `amc` — after market close (fires after the 16:00 ET close)
    //! - `dmh` — during market hours
    //! - `unknown` — timing unavailable (legacy rows, or a source that
    //!   declined to classify)
    //!
    //! `session_confirmed` is a best-effort flag: `Some(true)` when the
    //! report has already occurred (so the session is historical fact),
    //! `Some(false)` for a forward/scheduled estimate, `None` when the
    //! source doesn't let us tell. Consumers may down-weight
    //! unconfirmed-timing rows.
    use std::sync::Arc;

    use arrow_array::{
        Array, BooleanArray, Date32Array, Int64Array, LargeStringArray, RecordBatch,
    };
    use arrow_schema::{DataType, Field, Schema};
    use serde::{Deserialize, Serialize};

    use crate::downcast_column;
    use crate::error::FromArrowError;
    use crate::meta::Meta;

    pub const SCHEMA_VERSION: &str = "earnings.v2";

    /// Trading session an earnings release fires in, relative to the
    /// row's `earnings_date` in US/Eastern. Serializes to the stable
    /// lowercase tokens `bmo`/`amc`/`dmh`/`unknown`.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Session {
        Bmo,
        Amc,
        Dmh,
        Unknown,
    }

    impl Session {
        /// Canonical wire token persisted in the `session` column.
        pub fn as_str(&self) -> &'static str {
            match self {
                Session::Bmo => "bmo",
                Session::Amc => "amc",
                Session::Dmh => "dmh",
                Session::Unknown => "unknown",
            }
        }

        /// Parse a `session` token back into the enum. Anything outside
        /// the four canonical tokens decodes to `Unknown` rather than
        /// erroring — the column is a closed enum by construction, but
        /// being lenient on read keeps a stray upstream value from
        /// poisoning a whole partition.
        pub fn from_token(s: &str) -> Session {
            match s.trim().to_ascii_lowercase().as_str() {
                "bmo" => Session::Bmo,
                "amc" => Session::Amc,
                "dmh" => Session::Dmh,
                _ => Session::Unknown,
            }
        }
    }

    /// One scheduled-or-historical earnings announcement with session
    /// timing.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub struct Event {
        pub symbol: String,
        /// Days since unix epoch (1970-01-01). Wire type: arrow
        /// `Date32`. This is the US/Eastern calendar date of the
        /// announcement; `session` qualifies where in that day it fires.
        pub earnings_date: i32,
        pub session: Session,
        /// `Some(true)` if the release already happened (session is
        /// historical fact), `Some(false)` if forward/estimated, `None`
        /// if the source can't say. Nullable in parquet.
        pub session_confirmed: Option<bool>,
        #[serde(flatten)]
        pub meta: Meta,
    }

    impl Event {
        /// Stable per-row dedup identifier. Identity is `(symbol,
        /// earnings_date)` — identical to v1, because `session` is an
        /// *attribute* of an announcement, not part of its identity. A
        /// later fetch that learns the real timing for a date already
        /// present must not create a second row.
        pub fn dedup_key(&self) -> String {
            format!("earnings:{}:{}", self.symbol, self.earnings_date)
        }

        pub fn meta(&self) -> &Meta {
            &self.meta
        }
    }

    pub fn arrow_schema() -> Schema {
        Schema::new(vec![
            Field::new("symbol", DataType::LargeUtf8, false),
            Field::new("earnings_date", DataType::Date32, false),
            Field::new("session", DataType::LargeUtf8, false),
            Field::new("session_confirmed", DataType::Boolean, true),
            Field::new("_schema_version", DataType::LargeUtf8, false),
            Field::new("_fetched_at", DataType::Int64, false),
            Field::new("_source", DataType::LargeUtf8, false),
            Field::new("_dedup_key", DataType::LargeUtf8, false),
        ])
    }

    pub fn to_record_batch(rows: &[Event]) -> Result<RecordBatch, arrow_schema::ArrowError> {
        let symbol = LargeStringArray::from_iter_values(rows.iter().map(|r| r.symbol.as_str()));
        let earnings_date =
            Date32Array::from_iter_values(rows.iter().map(|r| r.earnings_date));
        let session =
            LargeStringArray::from_iter_values(rows.iter().map(|r| r.session.as_str()));
        let session_confirmed =
            BooleanArray::from_iter(rows.iter().map(|r| r.session_confirmed));
        let schema_version =
            LargeStringArray::from_iter_values(rows.iter().map(|r| r.meta.schema_version.as_str()));
        let fetched_at = Int64Array::from_iter_values(rows.iter().map(|r| r.meta.fetched_at));
        let source = LargeStringArray::from_iter_values(rows.iter().map(|r| r.meta.source.as_str()));
        let dedup_key = LargeStringArray::from_iter_values(rows.iter().map(|r| r.dedup_key()));

        let arrays: Vec<Arc<dyn Array>> = vec![
            Arc::new(symbol),
            Arc::new(earnings_date),
            Arc::new(session),
            Arc::new(session_confirmed),
            Arc::new(schema_version),
            Arc::new(fetched_at),
            Arc::new(source),
            Arc::new(dedup_key),
        ];
        RecordBatch::try_new(Arc::new(arrow_schema()), arrays)
    }

    pub fn from_record_batch(batch: &RecordBatch) -> Result<Vec<Event>, FromArrowError> {
        let symbol = downcast_column::<LargeStringArray>(batch, "symbol")?;
        let earnings_date = downcast_column::<Date32Array>(batch, "earnings_date")?;
        let session = downcast_column::<LargeStringArray>(batch, "session")?;
        let session_confirmed = downcast_column::<BooleanArray>(batch, "session_confirmed")?;
        let schema_version = downcast_column::<LargeStringArray>(batch, "_schema_version")?;
        let fetched_at = downcast_column::<Int64Array>(batch, "_fetched_at")?;
        let source = downcast_column::<LargeStringArray>(batch, "_source")?;

        let mut out = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let sver = schema_version.value(i);
            if sver != SCHEMA_VERSION {
                return Err(FromArrowError::SchemaVersionMismatch {
                    expected: SCHEMA_VERSION,
                    found: sver.to_string(),
                });
            }
            let confirmed = if session_confirmed.is_null(i) {
                None
            } else {
                Some(session_confirmed.value(i))
            };
            out.push(Event {
                symbol: symbol.value(i).to_string(),
                earnings_date: earnings_date.value(i),
                session: Session::from_token(session.value(i)),
                session_confirmed: confirmed,
                meta: Meta {
                    schema_version: sver.to_string(),
                    fetched_at: fetched_at.value(i),
                    source: source.value(i).to_string(),
                },
            });
        }
        Ok(out)
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn sample(symbol: &str, days: i32, session: Session, confirmed: Option<bool>) -> Event {
            Event {
                symbol: symbol.to_string(),
                earnings_date: days,
                session,
                session_confirmed: confirmed,
                meta: Meta::new(SCHEMA_VERSION, 1_777_300_000, "finnhub:earnings:runner"),
            }
        }

        #[test]
        fn session_tokens_are_stable() {
            assert_eq!(Session::Bmo.as_str(), "bmo");
            assert_eq!(Session::Amc.as_str(), "amc");
            assert_eq!(Session::Dmh.as_str(), "dmh");
            assert_eq!(Session::Unknown.as_str(), "unknown");
            assert_eq!(Session::from_token("AMC"), Session::Amc);
            assert_eq!(Session::from_token(" bmo "), Session::Bmo);
            assert_eq!(Session::from_token("tas"), Session::Unknown);
        }

        #[test]
        fn dedup_key_matches_v1_identity() {
            let r = sample("AAPL", 20_578, Session::Amc, Some(true));
            assert_eq!(r.dedup_key(), "earnings:AAPL:20578");
        }

        #[test]
        fn schema_version_constant_is_correct() {
            assert_eq!(SCHEMA_VERSION, "earnings.v2");
            assert_eq!(arrow_schema().fields().len(), 8);
        }

        #[test]
        fn round_trip_preserves_session_and_confirmed() {
            let rows = vec![
                sample("AAPL", 20_578, Session::Amc, Some(true)),
                sample("TSLA", 20_579, Session::Bmo, Some(false)),
                sample("HOOD", 20_580, Session::Unknown, None),
            ];
            let batch = to_record_batch(&rows).expect("encode");
            assert_eq!(batch.num_rows(), 3);
            assert_eq!(batch.num_columns(), 8);
            let recovered = from_record_batch(&batch).expect("decode");
            assert_eq!(rows, recovered);
        }

        #[test]
        fn rejects_wrong_schema_version_on_decode() {
            let mut row = sample("AAPL", 20_578, Session::Amc, Some(true));
            row.meta.schema_version = "earnings.v1".to_string();
            let batch = to_record_batch(&[row]).expect("encode");
            let err = from_record_batch(&batch).unwrap_err();
            assert!(matches!(err, FromArrowError::SchemaVersionMismatch { .. }));
        }
    }
}

pub mod v3 {
    //! `earnings.v3` — per-field provenance, stable event identity.
    //!
    //! v2 is unrepairable in place. Three defects, and the first is
    //! structural:
    //!
    //! 1. **First-writer-wins freezes the worst claim.** v2 keys on
    //!    `(symbol, earnings_date)` and deliberately omits `session`,
    //!    on the reasoning that session is an *attribute* of an
    //!    announcement rather than part of its identity. The intent was
    //!    right, but `merge_dedup` keeps the **first** row on a
    //!    collision — so a later fetch that learns real timing is
    //!    discarded, not applied. `earnings-migrate` (2026-04-27) ran
    //!    before `earnings-backfill` (2026-05-25), inverting the
    //!    documented mandatory ordering, and 20 legacy
    //!    `session=unknown` rows permanently shadow 2025-07 → 2026-04.
    //! 2. **Date revisions manufacture phantom events.** With
    //!    `earnings_date` in the identity, a Finnhub date revision
    //!    appends a second row rather than superseding the first.
    //!    Measured 2026-08-25: the window 2026-04-24 → 2026-08-17 holds
    //!    **17 v2 rows for 6 true events**.
    //! 3. **`_source` cannot express per-field provenance.** After
    //!    EDGAR the *date* may come from Finnhub while the *session*
    //!    comes from an 8-K acceptance timestamp. One row-level
    //!    `_source` must lie about one of them.
    //!
    //! v3 fixes all three without touching shared store semantics.
    //! `symbol + fiscal_period` is the stable identity, so a revised
    //! date supersedes rather than duplicates. `session_source` is in
    //! the dedup key, so **every source states its claim exactly once**
    //! and first-writer-wins becomes harmless — nobody is trying to
    //! overwrite anybody. Resolution moves to read time; use
    //! [`resolve`], never a hand-rolled reducer. Divergent hand-rolled
    //! resolution across two consumers is how the 2026-07 outage stayed
    //! invisible for 14 months.
    //!
    //! `session` semantics are unchanged from v2 and remain the
    //! consumer contract: for an overnight gap close(D0)→open(D1), an
    //! event belongs to that gap iff it is `amc` dated D0 or `bmo`
    //! dated D1.
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arrow_array::{
        Array, BooleanArray, Date32Array, Int64Array, LargeStringArray, RecordBatch,
    };
    use arrow_schema::{DataType, Field, Schema};
    use serde::{Deserialize, Serialize};

    use crate::downcast_column;
    use crate::error::FromArrowError;
    use crate::meta::Meta;

    pub use super::v2::Session;

    pub const SCHEMA_VERSION: &str = "earnings.v3";

    /// Where a field's claim came from. Ordered worst→best so that
    /// `Ord` doubles as the read-time session precedence.
    #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    pub enum Provenance {
        /// Finnhub's `hour` field. An **estimate**, never confirmation.
        Finnhub,
        /// Yahoo's earnings-visualization backfill. Authoritative
        /// timing, but the upstream terminated Apr–Jun 2025.
        YahooBackfill,
        /// SEC EDGAR item-2.02 8-K acceptance timestamp. Authoritative
        /// and still live.
        Edgar8k,
    }

    impl Provenance {
        pub fn as_str(&self) -> &'static str {
            match self {
                Provenance::Finnhub => "finnhub",
                Provenance::YahooBackfill => "yahoo_backfill",
                Provenance::Edgar8k => "edgar_8k",
            }
        }

        /// Lenient parse; an unrecognised token decodes to `Finnhub`,
        /// the least-trusted source, so a stray upstream value can
        /// never be mistaken for confirmation.
        pub fn from_token(s: &str) -> Provenance {
            match s.trim().to_ascii_lowercase().as_str() {
                "edgar_8k" => Provenance::Edgar8k,
                "yahoo_backfill" => Provenance::YahooBackfill,
                _ => Provenance::Finnhub,
            }
        }

        /// Whether this source *confirms* a session, as opposed to
        /// estimating it. Finnhub's `hour` is an estimate and is not
        /// confirmation — this distinction is the whole defect.
        pub fn confirms(&self) -> bool {
            matches!(self, Provenance::Edgar8k | Provenance::YahooBackfill)
        }
    }

    /// One source's claim about one earnings event.
    ///
    /// A single event typically has several rows — one per source that
    /// spoke about it. Never consume these directly; call [`resolve`].
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub struct Event {
        pub symbol: String,
        /// Stable identity of the announcement, e.g. `2026Q1`. Survives
        /// a date revision, which is the point.
        pub fiscal_period: String,
        /// Days since unix epoch. Wire type: arrow `Date32`. US/Eastern
        /// calendar date.
        pub earnings_date: i32,
        pub earnings_date_source: Provenance,
        pub session: Session,
        /// `None` only when no source has spoken to timing at all.
        pub session_source: Option<Provenance>,
        /// DERIVED from `session_source`; never set independently.
        pub session_confirmed: bool,
        /// UTC. Populated iff `session_source == Edgar8k`.
        pub filing_ts: Option<i64>,
        /// The 8-K that supplied the timing. Populated iff
        /// `session_source == Edgar8k`.
        pub accession_number: Option<String>,
        #[serde(flatten)]
        pub meta: Meta,
    }

    impl Event {
        /// Build a row with `session_confirmed` derived, so it can
        /// never disagree with `session_source`.
        #[allow(clippy::too_many_arguments)]
        pub fn new(
            symbol: impl Into<String>,
            fiscal_period: impl Into<String>,
            earnings_date: i32,
            earnings_date_source: Provenance,
            session: Session,
            session_source: Option<Provenance>,
            filing_ts: Option<i64>,
            accession_number: Option<String>,
            meta: Meta,
        ) -> Event {
            Event {
                symbol: symbol.into(),
                fiscal_period: fiscal_period.into(),
                earnings_date,
                earnings_date_source,
                session,
                session_source,
                session_confirmed: session_source.map(|p| p.confirms()).unwrap_or(false),
                filing_ts,
                accession_number,
                meta,
            }
        }

        /// Identity is `(symbol, fiscal_period, earnings_date,
        /// session_source)`. `session_source` is in the key so every
        /// source states its claim exactly once and first-writer-wins
        /// never discards a better one.
        pub fn dedup_key(&self) -> String {
            format!(
                "earnings3:{}:{}:{}:{}",
                self.symbol,
                self.fiscal_period,
                self.earnings_date,
                self.session_source.map(|p| p.as_str()).unwrap_or("none")
            )
        }

        pub fn meta(&self) -> &Meta {
            &self.meta
        }
    }

    /// The live view of one earnings event, after read-time resolution.
    #[derive(Clone, Debug, PartialEq)]
    pub struct Resolved {
        pub symbol: String,
        pub fiscal_period: String,
        pub earnings_date: i32,
        pub session: Session,
        pub session_source: Option<Provenance>,
        pub session_confirmed: bool,
        pub filing_ts: Option<i64>,
        pub accession_number: Option<String>,
    }

    /// Collapse raw per-source claims into one row per event.
    ///
    /// **Use this; do not hand-roll it.** Resolution order:
    ///
    /// - `session` — `edgar_8k` > `yahoo_backfill` > `finnhub`. Ties
    ///   break on later `_fetched_at`.
    /// - `earnings_date` — an **EDGAR-confirmed date wins outright**;
    ///   failing that, the latest `_fetched_at` in the
    ///   `(symbol, fiscal_period)` group, so a revision supersedes the
    ///   date it replaces instead of sitting beside it.
    ///
    /// The two are resolved independently: the winning date may come
    /// from Finnhub while the winning session comes from an 8-K. That
    /// is exactly the case one row-level `_source` could not express.
    ///
    /// **Amendment to the drafted v3 spec (2026-08-25).** The draft
    /// resolved the date on `_fetched_at` alone. That is undefined for
    /// the rows that need it most: Yahoo's backfill wrote every row in
    /// one pass, so a real date and a schedule estimate that never
    /// happened carry the *same* `_fetched_at`. Three such estimates
    /// sit in the 2025 data — GOOGL 2025-06-06, HOOD 2025-06-26, NVDA
    /// 2025-06-26 — each within a quarter of the real release, and
    /// under the draft rule which one wins is arbitrary. An 8-K is
    /// proof the company filed results that day; an unbacked date is a
    /// calendar guess. So confirmation outranks recency.
    pub fn resolve(rows: &[Event]) -> Vec<Resolved> {
        let mut groups: BTreeMap<(&str, &str), Vec<&Event>> = BTreeMap::new();
        for r in rows {
            groups
                .entry((r.symbol.as_str(), r.fiscal_period.as_str()))
                .or_default()
                .push(r);
        }
        let mut out = Vec::with_capacity(groups.len());
        for ((symbol, fiscal_period), g) in groups {
            // Winning date: a date with an 8-K behind it wins outright;
            // otherwise the latest fetch wins, so a revision supersedes.
            let date_winner = g
                .iter()
                .max_by_key(|r| {
                    (
                        r.session_source == Some(Provenance::Edgar8k),
                        r.meta.fetched_at,
                        r.earnings_date,
                    )
                })
                .expect("group is non-empty");
            // Winning session: best source wins, later fetch breaks ties.
            // Rows with no session_source cannot win.
            let session_winner = g
                .iter()
                .filter(|r| r.session_source.is_some())
                .max_by_key(|r| (r.session_source, r.meta.fetched_at));
            match session_winner {
                Some(w) => out.push(Resolved {
                    symbol: symbol.to_string(),
                    fiscal_period: fiscal_period.to_string(),
                    earnings_date: date_winner.earnings_date,
                    session: w.session,
                    session_source: w.session_source,
                    session_confirmed: w.session_confirmed,
                    filing_ts: w.filing_ts,
                    accession_number: w.accession_number.clone(),
                }),
                None => out.push(Resolved {
                    symbol: symbol.to_string(),
                    fiscal_period: fiscal_period.to_string(),
                    earnings_date: date_winner.earnings_date,
                    session: Session::Unknown,
                    session_source: None,
                    session_confirmed: false,
                    filing_ts: None,
                    accession_number: None,
                }),
            }
        }
        out
    }

    pub fn arrow_schema() -> Schema {
        Schema::new(vec![
            Field::new("symbol", DataType::LargeUtf8, false),
            Field::new("fiscal_period", DataType::LargeUtf8, false),
            Field::new("earnings_date", DataType::Date32, false),
            Field::new("earnings_date_source", DataType::LargeUtf8, false),
            Field::new("session", DataType::LargeUtf8, false),
            Field::new("session_source", DataType::LargeUtf8, true),
            Field::new("session_confirmed", DataType::Boolean, false),
            Field::new("filing_ts", DataType::Int64, true),
            Field::new("accession_number", DataType::LargeUtf8, true),
            Field::new("_schema_version", DataType::LargeUtf8, false),
            Field::new("_fetched_at", DataType::Int64, false),
            Field::new("_source", DataType::LargeUtf8, false),
            Field::new("_dedup_key", DataType::LargeUtf8, false),
        ])
    }

    pub fn to_record_batch(rows: &[Event]) -> Result<RecordBatch, arrow_schema::ArrowError> {
        let symbol = LargeStringArray::from_iter_values(rows.iter().map(|r| r.symbol.as_str()));
        let fiscal_period =
            LargeStringArray::from_iter_values(rows.iter().map(|r| r.fiscal_period.as_str()));
        let earnings_date = Date32Array::from_iter_values(rows.iter().map(|r| r.earnings_date));
        let earnings_date_source =
            LargeStringArray::from_iter_values(rows.iter().map(|r| r.earnings_date_source.as_str()));
        let session = LargeStringArray::from_iter_values(rows.iter().map(|r| r.session.as_str()));
        let session_source =
            LargeStringArray::from_iter(rows.iter().map(|r| r.session_source.map(|p| p.as_str())));
        let session_confirmed =
            BooleanArray::from_iter(rows.iter().map(|r| Some(r.session_confirmed)));
        let filing_ts = Int64Array::from_iter(rows.iter().map(|r| r.filing_ts));
        let accession_number =
            LargeStringArray::from_iter(rows.iter().map(|r| r.accession_number.as_deref()));
        let schema_version =
            LargeStringArray::from_iter_values(rows.iter().map(|r| r.meta.schema_version.as_str()));
        let fetched_at = Int64Array::from_iter_values(rows.iter().map(|r| r.meta.fetched_at));
        let source = LargeStringArray::from_iter_values(rows.iter().map(|r| r.meta.source.as_str()));
        let dedup_key = LargeStringArray::from_iter_values(rows.iter().map(|r| r.dedup_key()));

        let arrays: Vec<Arc<dyn Array>> = vec![
            Arc::new(symbol),
            Arc::new(fiscal_period),
            Arc::new(earnings_date),
            Arc::new(earnings_date_source),
            Arc::new(session),
            Arc::new(session_source),
            Arc::new(session_confirmed),
            Arc::new(filing_ts),
            Arc::new(accession_number),
            Arc::new(schema_version),
            Arc::new(fetched_at),
            Arc::new(source),
            Arc::new(dedup_key),
        ];
        RecordBatch::try_new(Arc::new(arrow_schema()), arrays)
    }

    pub fn from_record_batch(batch: &RecordBatch) -> Result<Vec<Event>, FromArrowError> {
        let symbol = downcast_column::<LargeStringArray>(batch, "symbol")?;
        let fiscal_period = downcast_column::<LargeStringArray>(batch, "fiscal_period")?;
        let earnings_date = downcast_column::<Date32Array>(batch, "earnings_date")?;
        let earnings_date_source =
            downcast_column::<LargeStringArray>(batch, "earnings_date_source")?;
        let session = downcast_column::<LargeStringArray>(batch, "session")?;
        let session_source = downcast_column::<LargeStringArray>(batch, "session_source")?;
        let session_confirmed = downcast_column::<BooleanArray>(batch, "session_confirmed")?;
        let filing_ts = downcast_column::<Int64Array>(batch, "filing_ts")?;
        let accession_number = downcast_column::<LargeStringArray>(batch, "accession_number")?;
        let schema_version = downcast_column::<LargeStringArray>(batch, "_schema_version")?;
        let fetched_at = downcast_column::<Int64Array>(batch, "_fetched_at")?;
        let source = downcast_column::<LargeStringArray>(batch, "_source")?;

        let mut out = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let sver = schema_version.value(i);
            if sver != SCHEMA_VERSION {
                return Err(FromArrowError::SchemaVersionMismatch {
                    expected: SCHEMA_VERSION,
                    found: sver.to_string(),
                });
            }
            let ssrc = if session_source.is_null(i) {
                None
            } else {
                Some(Provenance::from_token(session_source.value(i)))
            };
            out.push(Event {
                symbol: symbol.value(i).to_string(),
                fiscal_period: fiscal_period.value(i).to_string(),
                earnings_date: earnings_date.value(i),
                earnings_date_source: Provenance::from_token(earnings_date_source.value(i)),
                session: Session::from_token(session.value(i)),
                session_source: ssrc,
                session_confirmed: session_confirmed.value(i),
                filing_ts: if filing_ts.is_null(i) {
                    None
                } else {
                    Some(filing_ts.value(i))
                },
                accession_number: if accession_number.is_null(i) {
                    None
                } else {
                    Some(accession_number.value(i).to_string())
                },
                meta: Meta {
                    schema_version: sver.to_string(),
                    fetched_at: fetched_at.value(i),
                    source: source.value(i).to_string(),
                },
            });
        }
        Ok(out)
    }
}
