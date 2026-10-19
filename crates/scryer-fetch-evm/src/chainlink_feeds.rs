//! Chainlink Data Feeds round walker (`AggregatorV3Interface`).
//!
//! Reads a feed proxy's `latestRoundData()` and then steps backwards
//! through `getRoundData(roundId)` until it passes `since`. Rounds are
//! stored on-chain forever, so this needs no archive node: a plain
//! public RPC answers every historical round with `eth_call` at
//! `latest`.
//!
//! First use is the Robinhood Chain stock-token feeds. Chainlink
//! publishes them `us_equities_24/5`: the 24h heartbeat pauses from
//! Friday's last deviation update until Sunday 8pm ET, so the round
//! history records exactly what a lending market read all weekend.
//! Methodology lock: "Chainlink Data Feeds Round Walk — 2026-10-19".

use std::time::Duration;

use scryer_schema::oracle_chainlink_feeds_round::v2::Row;
use scryer_schema::Meta;

use crate::{body_head, FetchError, PollConfig};

pub const SOURCE_LABEL: &str = "rpc:getRoundData";

/// Robinhood Chain mainnet.
pub const ROBINHOOD_CHAIN_ID: u64 = 4663;
/// Robinhood's public RPC. Rate-limited but sufficient for the hourly
/// walk; it serves no historical state, which the round walk doesn't
/// need.
pub const ROBINHOOD_PUBLIC_RPC: &str = "https://rpc.mainnet.chain.robinhood.com";

/// `latestRoundData()`
const SEL_LATEST_ROUND_DATA: &str = "0xfeaf968c";
/// `getRoundData(uint80)`
const SEL_GET_ROUND_DATA: &str = "0x9a6fc8f5";
/// `decimals()`
const SEL_DECIMALS: &str = "0x313ce567";
/// `description()`
const SEL_DESCRIPTION: &str = "0x7284e416";

#[derive(Clone, Copy, Debug)]
pub struct Feed {
    pub label: &'static str,
    pub proxy: &'static str,
}

// Generated 2026-10-19 from Chainlink's directory
// (reference-data-directory.vercel.app/feeds-robinhood-mainnet.json):
// every feed named "Robinhood …", all `marketHours = us_equities_24/5`,
// heartbeat 86400s, deviation threshold 0.5%. Regenerate rather than
// hand-edit when Chainlink adds tokens.
pub const ROBINHOOD_STOCK_FEEDS: &[Feed] = &[
    Feed { label: "Robinhood AAPL / USD", proxy: "0x6B22A786bAa607d76728168703a39Ea9C99f2cD0" },
    Feed { label: "Robinhood AMD / USD", proxy: "0x943A29E7ae51A4798823ca9eEd2ed533B2A22C72" },
    Feed { label: "Robinhood AMZN / USD", proxy: "0xD5a1508ceD74c084eBf3cBe853e2C968fB2a651C" },
    Feed { label: "Robinhood ASML / USD", proxy: "0xB4106147E8cce40b7d46124090d373A71b70f87D" },
    Feed { label: "Robinhood BABA / USD", proxy: "0x62Cc8F9b5f56a33c9C8A60c8B92779f523c4E984" },
    Feed { label: "Robinhood CLSK / USD", proxy: "0x810c12D3a554Bc47fd39597Fe3b3AAC4941F50eF" },
    Feed { label: "Robinhood COIN / USD", proxy: "0xA3a468A452940B7D6b69991207B508c609a98Ef2" },
    Feed { label: "Robinhood CRCL / USD", proxy: "0x6652eDf64bA3731C4F2D3ce821A0Fb1f1f6b482a" },
    Feed { label: "Robinhood CRWV / USD", proxy: "0xe1b3aABCAFAd1c94708dc1367dcfF8Aa4407487C" },
    Feed { label: "Robinhood DELL-USD", proxy: "0x1C6c8cADBe02E19129c39dDB92281cE4c0bf206b" },
    Feed { label: "Robinhood EWY / USD", proxy: "0xEFdf54610B62A7753Ec30bDc380847c12D32e1D1" },
    Feed { label: "Robinhood GME / USD", proxy: "0x27C71df6A64fB476468EdF256CF72c038baB5B67" },
    Feed { label: "Robinhood GOOGL / USD", proxy: "0xF6f373a037c30F0e5010d854385cA89185AE638b" },
    Feed { label: "Robinhood INTC / USD", proxy: "0x3f390C5C24628Ac7C489515402235FeAD71D1913" },
    Feed { label: "Robinhood IONQ / USD", proxy: "0x22EfeC4919baf55F360E0EDee4AbEB26DE4971eb" },
    Feed { label: "Robinhood META / USD", proxy: "0x7C38C00C30BEe9378381E7B6135d7283356D71b1" },
    Feed { label: "Robinhood MSFT / USD", proxy: "0x45C3C877C15E6BA2EBB19eA114Ea508d14C1Af2E" },
    Feed { label: "Robinhood MSTR / USD", proxy: "0x396118bdFB181e6240E74D243F266B061c0edc3D" },
    Feed { label: "Robinhood MU / USD", proxy: "0x425EEFdCf05ed6526C3cE61Af99429A228a6d596" },
    Feed { label: "Robinhood NBIS / USD", proxy: "0xE1D87B116Ba0fe898998f1D140339D1fA1E09705" },
    Feed { label: "Robinhood NVDA / USD", proxy: "0x379EC4f7C378F34a1B47E4F3cbeBCbAC3E8E9F15" },
    Feed { label: "Robinhood ORCL / USD", proxy: "0x0e6a64a2B58A6693a531E6c555f3A5d042eEA844" },
    Feed { label: "Robinhood PLTR / USD", proxy: "0x820ABedFF239034956B7A9d2F0a331f9F075eB4c" },
    Feed { label: "Robinhood QQQ / USD", proxy: "0x80901d846d5D7B030F26B480776EE3b29374C2ae" },
    Feed { label: "Robinhood RGTI / USD", proxy: "0x2A045cF1C49c61c166C036d2f06FA2D2d984f765" },
    Feed { label: "Robinhood RKLB / USD", proxy: "0x045477BF65Aef6f4F2386ad0164579e48381CC74" },
    Feed { label: "Robinhood SGOV-USD", proxy: "0xa0DF4ee0fFf975306345875E3548Fcc519577A11" },
    Feed { label: "Robinhood SLV / USD", proxy: "0x209b73908e92Ae021826eD79609845451Ecba2ce" },
    Feed { label: "Robinhood SNDK / USD", proxy: "0xfb133Fa4B7b385802B693a293606682Df47109A3" },
    Feed { label: "Robinhood SPCX / USD", proxy: "0xB265810950ba6c5C0Ff821c9963014a56fD8Bffb" },
    Feed { label: "Robinhood SPY / USD", proxy: "0x319724394D3A0e3669269846abE664Cd621f9f6A" },
    Feed { label: "Robinhood TSLA / USD", proxy: "0x4A1166a659A55625345e9515b32adECea5547C38" },
    Feed { label: "Robinhood TSM / USD", proxy: "0x874cF94aa8eC88Fd9560094dD065f2fB3E41Fc2F" },
    Feed { label: "Robinhood USAR-USD", proxy: "0xA994d3684e8400A6c8078226925779FdeE682DD9" },
    Feed { label: "Robinhood USO / USD", proxy: "0x75a9c76Ef439e2C7c2E5a34Ab105EcFe3766431c" },
];
pub const ROBINHOOD_USDG_USD: Feed = Feed { label: "USDG / USD", proxy: "0x61B7e5650328764B076A108EFF5fa7282a1B9aD2" };

/// Every Robinhood Chain feed the walker polls by default: the stock
/// feeds plus USDG/USD, which the Morpho stock/USDG oracles read as
/// their quote leg.
pub fn robinhood_default_feeds() -> Vec<Feed> {
    let mut v = ROBINHOOD_STOCK_FEEDS.to_vec();
    v.push(ROBINHOOD_USDG_USD);
    v
}

/// One decoded `(roundId, answer, startedAt, updatedAt, answeredInRound)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoundData {
    pub round_id: u128,
    pub answer: i128,
    pub started_at: i64,
    pub updated_at: i64,
    pub answered_in_round: u128,
}

/// Decode the five-word return of `latestRoundData` / `getRoundData`.
pub fn decode_round_data(hex: &str) -> Result<RoundData, FetchError> {
    let h = hex.trim_start_matches("0x");
    if h.len() < 64 * 5 {
        return Err(FetchError::MalformedBody(format!("round data too short: {} hex chars", h.len())));
    }
    let word = |i: usize| &h[64 * i..64 * (i + 1)];
    let uint = |w: &str| -> Result<u128, FetchError> {
        if w[..32].chars().any(|c| c != '0') {
            return Err(FetchError::MalformedBody(format!("uint exceeds 128 bits: {w}")));
        }
        u128::from_str_radix(&w[32..], 16).map_err(|e| FetchError::MalformedBody(e.to_string()))
    };
    Ok(RoundData {
        round_id: uint(word(0))?,
        answer: decode_int256_as_i128(word(1))?,
        started_at: uint(word(2))? as i64,
        updated_at: uint(word(3))? as i64,
        answered_in_round: uint(word(4))?,
    })
}

/// Two's-complement int256 word to i128, rejecting values outside the
/// i128 range.
pub fn decode_int256_as_i128(w: &str) -> Result<i128, FetchError> {
    let (hi, lo) = w.split_at(32);
    let lo = u128::from_str_radix(lo, 16).map_err(|e| FetchError::MalformedBody(e.to_string()))?;
    let v = lo as i128;
    let ok = (hi.chars().all(|c| c == '0') && v >= 0) || (hi.chars().all(|c| c == 'f') && v < 0);
    if !ok {
        return Err(FetchError::MalformedBody(format!("int256 outside i128 range: {w}")));
    }
    Ok(v)
}

/// Decode an ABI-encoded `string` return.
pub fn decode_abi_string(hex: &str) -> Result<String, FetchError> {
    let h = hex.trim_start_matches("0x");
    if h.len() < 128 {
        return Err(FetchError::MalformedBody("abi string too short".to_string()));
    }
    let len = usize::from_str_radix(&h[64..128], 16).map_err(|e| FetchError::MalformedBody(e.to_string()))?;
    let end = 128 + 2 * len;
    if h.len() < end {
        return Err(FetchError::MalformedBody("abi string truncated".to_string()));
    }
    let bytes: Result<Vec<u8>, _> = (128..end).step_by(2).map(|i| u8::from_str_radix(&h[i..i + 2], 16)).collect();
    String::from_utf8(bytes.map_err(|e| FetchError::MalformedBody(e.to_string()))?)
        .map_err(|e| FetchError::MalformedBody(e.to_string()))
}

/// Result of one `eth_call`: `Ok(Some(hex))` on success, `Ok(None)` when
/// the call reverted (e.g. `getRoundData` past a phase boundary).
async fn eth_call(client: &reqwest::Client, cfg: &PollConfig, to: &str, data: &str) -> Result<Option<String>, FetchError> {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_call",
        "params": [{"to": to, "data": data}, "latest"],
    });
    let mut last_err: Option<FetchError> = None;
    for _attempt in 0..cfg.retry_max.max(1) {
        let resp = match client.post(&cfg.rpc_url).json(&body).timeout(cfg.request_timeout).send().await {
            Ok(r) => r,
            Err(e) => {
                last_err = Some(FetchError::Transport(e));
                tokio::time::sleep(cfg.retry_delay).await;
                continue;
            }
        };
        let status = resp.status().as_u16();
        let text = resp.text().await.map_err(FetchError::Transport)?;
        if status == 429 || status >= 500 {
            tracing::warn!(status, "eth_call transient error; backing off");
            last_err = Some(FetchError::UpstreamStatus { status, body_head: body_head(&text) });
            tokio::time::sleep(cfg.retry_delay).await;
            continue;
        }
        if status >= 400 {
            return Err(FetchError::UpstreamStatus { status, body_head: body_head(&text) });
        }
        let v: serde_json::Value =
            serde_json::from_str(&text).map_err(|e| FetchError::MalformedBody(format!("non-json: {e}")))?;
        if let Some(err) = v.get("error") {
            // JSON-RPC code 3 is "execution reverted".
            if err.get("code").and_then(|c| c.as_i64()) == Some(3) {
                return Ok(None);
            }
            return Err(FetchError::RpcError(err.to_string()));
        }
        return Ok(v.get("result").and_then(|r| r.as_str()).map(str::to_string));
    }
    Err(last_err.unwrap_or_else(|| FetchError::RpcError("retries exhausted".to_string())))
}

async fn pace(cfg: &PollConfig) {
    if cfg.rate_limit_delay > Duration::ZERO {
        tokio::time::sleep(cfg.rate_limit_delay).await;
    }
}

/// Walk one feed's rounds from the latest back to the first round
/// updated before `since_unix`, which is kept: it is the price in
/// force at `since`. Stops early at a phase boundary (the proxy
/// reverts below aggregator round 1) or after `max_rounds`.
pub async fn walk_rounds(
    client: &reqwest::Client,
    cfg: &PollConfig,
    chain: &str,
    chain_id: u64,
    proxy: &str,
    since_unix: i64,
    max_rounds: usize,
    meta: &Meta,
) -> Result<Vec<Row>, FetchError> {
    let proxy_lc = proxy.to_ascii_lowercase();
    let description = match eth_call(client, cfg, &proxy_lc, SEL_DESCRIPTION).await? {
        Some(h) => decode_abi_string(&h)?,
        None => return Err(FetchError::RpcError(format!("{proxy_lc}: description() reverted"))),
    };
    pace(cfg).await;
    let decimals = match eth_call(client, cfg, &proxy_lc, SEL_DECIMALS).await? {
        Some(h) => u32::from_str_radix(h.trim_start_matches("0x").trim_start_matches('0'), 16).unwrap_or(0),
        None => return Err(FetchError::RpcError(format!("{proxy_lc}: decimals() reverted"))),
    };
    pace(cfg).await;
    let latest = match eth_call(client, cfg, &proxy_lc, SEL_LATEST_ROUND_DATA).await? {
        Some(h) => decode_round_data(&h)?,
        None => return Err(FetchError::RpcError(format!("{proxy_lc}: latestRoundData() reverted"))),
    };

    let scale = 10f64.powi(decimals as i32);
    let to_row = |rd: &RoundData| Row {
        chain: chain.to_string(),
        chain_id,
        feed_proxy: proxy_lc.clone(),
        feed_description: description.clone(),
        decimals,
        phase_id: (rd.round_id >> 64) as u32,
        aggregator_round_id: rd.round_id as u64,
        round_id: rd.round_id.to_string(),
        answer_raw: rd.answer.to_string(),
        price: rd.answer as f64 / scale,
        started_at: rd.started_at,
        updated_at: rd.updated_at,
        answered_in_round: rd.answered_in_round.to_string(),
        meta: meta.clone(),
    };

    let mut rows = vec![to_row(&latest)];
    let mut rid = latest.round_id;
    let mut oldest = latest.updated_at;
    while oldest >= since_unix && rows.len() < max_rounds {
        if (rid as u64) <= 1 {
            break;
        }
        rid -= 1;
        pace(cfg).await;
        let Some(h) = eth_call(client, cfg, &proxy_lc, &format!("{SEL_GET_ROUND_DATA}{rid:064x}")).await? else {
            break;
        };
        let rd = decode_round_data(&h)?;
        if rd.updated_at == 0 {
            break;
        }
        oldest = rd.updated_at;
        rows.push(to_row(&rd));
    }
    rows.reverse();
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    // NVDA round 0x4f1, read from Robinhood Chain on 2026-10-19:
    // Fri 2026-10-16 18:21 UTC, answer 214.58620000.
    fn word(n: u128) -> String {
        format!("{n:064x}")
    }

    #[test]
    fn decodes_round_data() {
        let rid: u128 = (1u128 << 64) | 0x4f1;
        let hex = format!("0x{}{}{}{}{}", word(rid), word(21_458_620_000), word(1_792_174_860), word(1_792_174_860), word(rid));
        let rd = decode_round_data(&hex).unwrap();
        assert_eq!(rd.round_id, rid);
        assert_eq!(rd.answer, 21_458_620_000);
        assert_eq!(rd.updated_at, 1_792_174_860);
        assert_eq!((rd.round_id >> 64) as u32, 1);
        assert_eq!(rd.round_id as u64, 0x4f1);
    }

    #[test]
    fn decodes_negative_int256() {
        let minus_one = "f".repeat(64);
        assert_eq!(decode_int256_as_i128(&minus_one).unwrap(), -1);
    }

    #[test]
    fn rejects_int256_beyond_i128() {
        let big = format!("{}{}", "0".repeat(31), "1".repeat(33));
        assert!(decode_int256_as_i128(&big).is_err());
    }

    #[test]
    fn rejects_short_round_data() {
        assert!(decode_round_data("0x1234").is_err());
    }

    #[test]
    fn decodes_abi_string() {
        // "RHNVDA / USD" as returned by description().
        let s = "RHNVDA / USD";
        let mut hex = String::from("0x");
        hex.push_str(&word(32));
        hex.push_str(&word(s.len() as u128));
        let mut data: String = s.bytes().map(|b| format!("{b:02x}")).collect();
        while data.len() % 64 != 0 {
            data.push('0');
        }
        hex.push_str(&data);
        assert_eq!(decode_abi_string(&hex).unwrap(), s);
    }

    #[test]
    fn default_feed_list_is_35_stocks_plus_usdg() {
        assert_eq!(ROBINHOOD_STOCK_FEEDS.len(), 35);
        let all = robinhood_default_feeds();
        assert_eq!(all.len(), 36);
        assert!(all.iter().all(|f| f.proxy.len() == 42 && f.proxy.starts_with("0x")));
    }
}
