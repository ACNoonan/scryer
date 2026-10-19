//! Chainlink Data Feeds (push-model `AggregatorV3Interface`) round
//! history, read on-chain via `getRoundData`.
//!
//! Methodology lock: `methodology_log.md` "Chainlink Data Feeds Round
//! Walk — 2026-10-19". Schema doc: `docs/schemas.md#oraclechainlink_feedsroundv2`.
//!
//! Distinct from `chainlink_data_streams.v1` (the pull-model Data
//! Streams reports decoded from Solana Verifier transactions). Data
//! Feeds are the on-chain aggregators lending markets read directly;
//! the first consumer is the Robinhood Chain stock-token feeds, which
//! Chainlink publishes `us_equities_24/5`, so the round history shows
//! exactly how long each weekend freezes the price a market reads.
//!
//! One row per (chain, feed proxy, round id). A round is immutable
//! once written on-chain, so re-walking a window reproduces identical
//! rows except `_fetched_at`.

pub mod v2 {
    use std::sync::Arc;

    use arrow_array::{Array, Float64Array, Int64Array, LargeStringArray, RecordBatch, UInt32Array, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};
    use serde::{Deserialize, Serialize};

    use crate::downcast_column;
    use crate::error::FromArrowError;
    use crate::meta::Meta;

    pub const SCHEMA_VERSION: &str = "oracle.chainlink_feeds.round.v2";

    /// One aggregator round as returned by the proxy's
    /// `getRoundData(roundId)`.
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub struct Row {
        /// Short chain label (e.g. `"robinhood"`).
        pub chain: String,
        /// EIP-155 chain id (Robinhood Chain mainnet = 4663).
        pub chain_id: u64,
        /// Feed proxy address, lowercase `0x`-prefixed, full length.
        /// The proxy is what consumers (Morpho oracles, etc.) point at.
        pub feed_proxy: String,
        /// The feed's on-chain `description()` (e.g. `"RHNVDA / USD"`).
        pub feed_description: String,
        /// The feed's `decimals()`.
        pub decimals: u32,
        /// Proxy phase id (upper 16 bits of the 80-bit round id).
        pub phase_id: u32,
        /// Aggregator-local round id (lower 64 bits of the round id).
        pub aggregator_round_id: u64,
        /// Full 80-bit proxy round id as a decimal string (does not fit
        /// in u64).
        pub round_id: String,
        /// Raw `int256` answer as a decimal string, upstream bytes
        /// preserved exactly.
        pub answer_raw: String,
        /// Float view: `answer_raw / 10^decimals`.
        pub price: f64,
        /// Unix seconds the round started.
        pub started_at: i64,
        /// Unix seconds the round was last updated. This is the
        /// timestamp a consumer's staleness check compares against.
        pub updated_at: i64,
        /// `answeredInRound` as a decimal string.
        pub answered_in_round: String,
        #[serde(flatten)]
        pub meta: Meta,
    }

    impl Row {
        /// `chainlink_feeds:{chain_id}:{feed_proxy}:{round_id}`.
        pub fn dedup_key(&self) -> String {
            format!(
                "chainlink_feeds:{}:{}:{}",
                self.chain_id, self.feed_proxy, self.round_id
            )
        }

        pub fn meta(&self) -> &Meta {
            &self.meta
        }
    }

    pub fn arrow_schema() -> Schema {
        Schema::new(vec![
            Field::new("chain", DataType::LargeUtf8, false),
            Field::new("chain_id", DataType::UInt64, false),
            Field::new("feed_proxy", DataType::LargeUtf8, false),
            Field::new("feed_description", DataType::LargeUtf8, false),
            Field::new("decimals", DataType::UInt32, false),
            Field::new("phase_id", DataType::UInt32, false),
            Field::new("aggregator_round_id", DataType::UInt64, false),
            Field::new("round_id", DataType::LargeUtf8, false),
            Field::new("answer_raw", DataType::LargeUtf8, false),
            Field::new("price", DataType::Float64, false),
            Field::new("started_at", DataType::Int64, false),
            Field::new("updated_at", DataType::Int64, false),
            Field::new("answered_in_round", DataType::LargeUtf8, false),
            Field::new("_schema_version", DataType::LargeUtf8, false),
            Field::new("_fetched_at", DataType::Int64, false),
            Field::new("_source", DataType::LargeUtf8, false),
            Field::new("_dedup_key", DataType::LargeUtf8, false),
        ])
    }

    pub fn to_record_batch(rows: &[Row]) -> Result<RecordBatch, arrow_schema::ArrowError> {
        let s = |f: fn(&Row) -> &str| LargeStringArray::from_iter_values(rows.iter().map(f));
        let arrays: Vec<Arc<dyn Array>> = vec![
            Arc::new(s(|r| r.chain.as_str())),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.chain_id))),
            Arc::new(s(|r| r.feed_proxy.as_str())),
            Arc::new(s(|r| r.feed_description.as_str())),
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.decimals))),
            Arc::new(UInt32Array::from_iter_values(rows.iter().map(|r| r.phase_id))),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.aggregator_round_id))),
            Arc::new(s(|r| r.round_id.as_str())),
            Arc::new(s(|r| r.answer_raw.as_str())),
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.price))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.started_at))),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.updated_at))),
            Arc::new(s(|r| r.answered_in_round.as_str())),
            Arc::new(s(|r| r.meta.schema_version.as_str())),
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.meta.fetched_at))),
            Arc::new(s(|r| r.meta.source.as_str())),
            Arc::new(LargeStringArray::from_iter_values(rows.iter().map(|r| r.dedup_key()))),
        ];
        RecordBatch::try_new(Arc::new(arrow_schema()), arrays)
    }

    pub fn from_record_batch(batch: &RecordBatch) -> Result<Vec<Row>, FromArrowError> {
        let chain = downcast_column::<LargeStringArray>(batch, "chain")?;
        let chain_id = downcast_column::<UInt64Array>(batch, "chain_id")?;
        let feed_proxy = downcast_column::<LargeStringArray>(batch, "feed_proxy")?;
        let feed_description = downcast_column::<LargeStringArray>(batch, "feed_description")?;
        let decimals = downcast_column::<UInt32Array>(batch, "decimals")?;
        let phase_id = downcast_column::<UInt32Array>(batch, "phase_id")?;
        let aggregator_round_id = downcast_column::<UInt64Array>(batch, "aggregator_round_id")?;
        let round_id = downcast_column::<LargeStringArray>(batch, "round_id")?;
        let answer_raw = downcast_column::<LargeStringArray>(batch, "answer_raw")?;
        let price = downcast_column::<Float64Array>(batch, "price")?;
        let started_at = downcast_column::<Int64Array>(batch, "started_at")?;
        let updated_at = downcast_column::<Int64Array>(batch, "updated_at")?;
        let answered_in_round = downcast_column::<LargeStringArray>(batch, "answered_in_round")?;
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
            out.push(Row {
                chain: chain.value(i).to_string(),
                chain_id: chain_id.value(i),
                feed_proxy: feed_proxy.value(i).to_string(),
                feed_description: feed_description.value(i).to_string(),
                decimals: decimals.value(i),
                phase_id: phase_id.value(i),
                aggregator_round_id: aggregator_round_id.value(i),
                round_id: round_id.value(i).to_string(),
                answer_raw: answer_raw.value(i).to_string(),
                price: price.value(i),
                started_at: started_at.value(i),
                updated_at: updated_at.value(i),
                answered_in_round: answered_in_round.value(i).to_string(),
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

        fn sample() -> Row {
            Row {
                chain: "robinhood".to_string(),
                chain_id: 4663,
                feed_proxy: "0x379ec4f7c378f34a1b47e4f3cbebcbac3e8e9f15".to_string(),
                feed_description: "RHNVDA / USD".to_string(),
                decimals: 8,
                phase_id: 1,
                aggregator_round_id: 0x4f1,
                round_id: "18446744073709552881".to_string(),
                answer_raw: "21458620000".to_string(),
                price: 214.5862,
                started_at: 1_792_174_860,
                updated_at: 1_792_174_860,
                answered_in_round: "18446744073709552881".to_string(),
                meta: Meta::new(SCHEMA_VERSION, 1_792_400_000, "rpc:getRoundData"),
            }
        }

        #[test]
        fn schema_version_constant_is_correct() {
            assert_eq!(SCHEMA_VERSION, "oracle.chainlink_feeds.round.v2");
        }

        #[test]
        fn dedup_key_uses_chain_proxy_and_round() {
            assert_eq!(
                sample().dedup_key(),
                "chainlink_feeds:4663:0x379ec4f7c378f34a1b47e4f3cbebcbac3e8e9f15:18446744073709552881"
            );
        }

        #[test]
        fn round_trip_full_row() {
            let row = sample();
            let batch = to_record_batch(std::slice::from_ref(&row)).expect("encode");
            assert_eq!(batch.num_columns(), 17);
            assert_eq!(from_record_batch(&batch).expect("decode"), vec![row]);
        }

        #[test]
        fn rejects_wrong_schema_version_on_decode() {
            let mut row = sample();
            row.meta.schema_version = "oracle.chainlink_feeds.round.v3".to_string();
            let batch = to_record_batch(std::slice::from_ref(&row)).expect("encode");
            let err = from_record_batch(&batch).unwrap_err();
            assert!(matches!(err, FromArrowError::SchemaVersionMismatch { .. }));
        }
    }
}
