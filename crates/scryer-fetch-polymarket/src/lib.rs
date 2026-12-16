//! Polymarket Gamma API fetcher.
//!
//! Methodology: "Prediction-Market Data — 2026-12-16" (wishlist 63).
//! Schema: `prediction_market.polymarket.event_market.v2`.
//!
//! Walks `GET {base}/events/keyset?limit=100&closed={true|false}` and
//! follows `next_cursor` via `after_cursor=`. Facts verified 2026-12-16:
//!
//! - `/events?offset=` is capped (`422 offset too large, use
//!   /events/keyset for deeper pagination`), so a full sweep must use
//!   keyset pagination.
//! - Page size is capped at 100 even when a larger `limit` is sent.
//! - Pages are served gzip-only; an uncompressed request for 100 rows
//!   returns `406`. The client always sends `Accept-Encoding: gzip`.
//!
//! Provider policy (Hard Rule 5) lives here: requests are paced to at
//! most one per `min_interval` (default 500 ms, i.e. 2 req/s), and 429,
//! 5xx, transport errors and undecodable bodies are retried with
//! exponential backoff (1 s doubling to 60 s, `Retry-After` honoured,
//! 8 attempts total, ~2 min of backoff). Other 4xx are permanent.
//! A sweep can resume from the `after_cursor` printed in a failed
//! request's URL.

use std::time::{Duration, Instant};

use reqwest::StatusCode;
use scryer_schema::prediction_market::polymarket_event_market::v2::{Row, SCHEMA_VERSION};
use scryer_schema::Meta;
use serde_json::Value;

pub const DEFAULT_BASE_URL: &str = "https://gamma-api.polymarket.com";
pub const SOURCE_LABEL: &str = "gamma:events_keyset";

#[derive(Debug, thiserror::Error)]
pub enum GammaError {
    #[error("transport: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("gamma returned {status} for {url}: {body}")]
    Status {
        status: StatusCode,
        url: String,
        body: String,
    },
    #[error("gamma gave up after {attempts} attempts on {url}: {last}")]
    Exhausted {
        attempts: u32,
        url: String,
        last: String,
    },
    #[error("unexpected gamma payload: {0}")]
    Payload(String),
    #[error("keyset cursor repeated ({0}); refusing to loop")]
    CursorLoop(String),
}

#[derive(Clone, Debug)]
pub struct GammaConfig {
    pub base_url: String,
    /// Rows per page. Gamma caps this at 100.
    pub page_limit: u32,
    /// Minimum gap between request starts.
    pub min_interval: Duration,
    /// Total attempts per page, including the first.
    pub max_attempts: u32,
    pub backoff_initial: Duration,
    pub backoff_max: Duration,
    pub request_timeout: Duration,
}

impl Default for GammaConfig {
    fn default() -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_string(),
            page_limit: 100,
            min_interval: Duration::from_millis(500),
            max_attempts: 8,
            backoff_initial: Duration::from_secs(1),
            backoff_max: Duration::from_secs(60),
            request_timeout: Duration::from_secs(60),
        }
    }
}

/// One keyset page: raw event objects plus the cursor for the next page.
#[derive(Debug)]
pub struct Page {
    pub events: Vec<Value>,
    pub next_cursor: Option<String>,
}

pub struct GammaClient {
    http: reqwest::Client,
    cfg: GammaConfig,
    last_start: Option<Instant>,
    /// Retries spent across the client's lifetime (for run summaries).
    pub retries: u64,
}

impl GammaClient {
    pub fn new(cfg: GammaConfig) -> Result<Self, GammaError> {
        let http = reqwest::Client::builder()
            .gzip(true)
            .timeout(cfg.request_timeout)
            .user_agent("scryer/0.1")
            .build()?;
        Ok(Self {
            http,
            cfg,
            last_start: None,
            retries: 0,
        })
    }

    async fn pace(&mut self) {
        if let Some(t) = self.last_start {
            let elapsed = t.elapsed();
            if elapsed < self.cfg.min_interval {
                tokio::time::sleep(self.cfg.min_interval - elapsed).await;
            }
        }
        self.last_start = Some(Instant::now());
    }

    fn backoff(&self, attempt: u32) -> Duration {
        let exp = self
            .cfg
            .backoff_initial
            .saturating_mul(1u32 << attempt.saturating_sub(1).min(16));
        exp.min(self.cfg.backoff_max)
    }

    /// Fetch one `/events/keyset` page with pacing and retry.
    pub async fn keyset_page(
        &mut self,
        closed: bool,
        after_cursor: Option<&str>,
    ) -> Result<Page, GammaError> {
        let mut url = format!(
            "{}/events/keyset?limit={}&closed={}",
            self.cfg.base_url.trim_end_matches('/'),
            self.cfg.page_limit,
            closed
        );
        if let Some(c) = after_cursor {
            url.push_str("&after_cursor=");
            url.push_str(c);
        }
        let mut last = String::new();
        for attempt in 1..=self.cfg.max_attempts.max(1) {
            if attempt > 1 {
                self.retries += 1;
            }
            self.pace().await;
            let resp = self.http.get(&url).send().await;
            let wait = match resp {
                Err(e) => {
                    last = format!("transport: {e}");
                    self.backoff(attempt)
                }
                Ok(r) => {
                    let status = r.status();
                    let retry_after = r
                        .headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .map(Duration::from_secs);
                    if status.is_success() {
                        match r.text().await {
                            Ok(body) => match parse_page(&body) {
                                Ok(p) => return Ok(p),
                                Err(e) => {
                                    last = format!("decode: {e}");
                                    self.backoff(attempt)
                                }
                            },
                            Err(e) => {
                                last = format!("body: {e}");
                                self.backoff(attempt)
                            }
                        }
                    } else if status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
                        last = format!("http {status}");
                        retry_after
                            .unwrap_or_else(|| self.backoff(attempt))
                            .min(self.cfg.backoff_max)
                    } else {
                        let body = r.text().await.unwrap_or_default();
                        return Err(GammaError::Status {
                            status,
                            url,
                            body: body.chars().take(300).collect(),
                        });
                    }
                }
            };
            if attempt < self.cfg.max_attempts {
                tracing::warn!(attempt, wait_ms = wait.as_millis() as u64, %last, "gamma retry");
                tokio::time::sleep(wait).await;
            }
        }
        Err(GammaError::Exhausted {
            attempts: self.cfg.max_attempts,
            url,
            last,
        })
    }
}

/// Parse a `/events/keyset` body: `{"events": [...], "next_cursor": "..."}`.
pub fn parse_page(body: &str) -> Result<Page, GammaError> {
    let v: Value = serde_json::from_str(body).map_err(|e| GammaError::Payload(e.to_string()))?;
    let events = v
        .get("events")
        .and_then(Value::as_array)
        .ok_or_else(|| GammaError::Payload("missing `events` array".into()))?
        .clone();
    let next_cursor = v
        .get("next_cursor")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    Ok(Page {
        events,
        next_cursor,
    })
}

fn get_str(v: &Value, k: &str) -> Option<String> {
    match v.get(k)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn get_bool(v: &Value, k: &str) -> Option<bool> {
    v.get(k)?.as_bool()
}

/// JSON-list fields (`clobTokenIds`, `outcomes`) arrive as a JSON string;
/// keep that string verbatim. If Gamma ever sends a real array, serialise
/// it so the column stays a JSON string.
fn get_json_list(v: &Value, k: &str) -> Option<String> {
    match v.get(k)? {
        Value::String(s) if !s.is_empty() => Some(s.clone()),
        a @ Value::Array(_) => Some(a.to_string()),
        _ => None,
    }
}

/// RFC 3339, or a naive date-time / bare date read as UTC. Unix µs.
pub fn parse_time_us(s: &str) -> Option<i64> {
    let s = s.trim();
    if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(s) {
        return Some(dt.timestamp_micros());
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f",
        "%Y-%m-%d %H:%M:%S%.f%#z",
    ] {
        if let Ok(n) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Some(n.and_utc().timestamp_micros());
        }
    }
    if let Ok(dt) = chrono::DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z") {
        return Some(dt.timestamp_micros());
    }
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|n| n.and_utc().timestamp_micros())
}

fn get_time(v: &Value, k: &str, unparsed: &mut u64) -> Option<i64> {
    let s = v.get(k)?.as_str()?;
    if s.is_empty() {
        return None;
    }
    let out = parse_time_us(s);
    if out.is_none() {
        *unparsed += 1;
    }
    out
}

/// Counters for one sweep.
#[derive(Clone, Debug, Default)]
pub struct SweepStats {
    pub pages: u64,
    pub events: u64,
    pub events_without_markets: u64,
    pub markets_without_id: u64,
    pub rows: u64,
    pub unparsed_times: u64,
    /// Cursor of the page just processed (`None` on the first page).
    /// Pass to `--after-cursor` to resume after an interruption.
    pub cursor: Option<String>,
}

/// Flatten one Gamma event object into (event, market) rows.
pub fn rows_from_event(ev: &Value, fetched_at: i64, stats: &mut SweepStats) -> Vec<Row> {
    stats.events += 1;
    let Some(event_id) = get_str(ev, "id") else {
        return Vec::new();
    };
    let markets = ev.get("markets").and_then(Value::as_array);
    let Some(markets) = markets.filter(|m| !m.is_empty()) else {
        stats.events_without_markets += 1;
        return Vec::new();
    };
    let mut unparsed = 0u64;
    let event_start = get_time(ev, "startDate", &mut unparsed);
    let event_end = get_time(ev, "endDate", &mut unparsed);
    let event_created = get_time(ev, "createdAt", &mut unparsed)
        .or_else(|| get_time(ev, "creationDate", &mut unparsed));
    let mut out = Vec::with_capacity(markets.len());
    for m in markets {
        let Some(market_id) = get_str(m, "id") else {
            stats.markets_without_id += 1;
            continue;
        };
        out.push(Row {
            event_id: event_id.clone(),
            event_slug: get_str(ev, "slug"),
            event_title: get_str(ev, "title"),
            event_ticker: get_str(ev, "ticker"),
            neg_risk: get_bool(ev, "negRisk"),
            enable_neg_risk: get_bool(ev, "enableNegRisk"),
            neg_risk_augmented: get_bool(ev, "negRiskAugmented"),
            neg_risk_market_id: get_str(ev, "negRiskMarketID"),
            event_start_date: event_start,
            event_end_date: event_end,
            event_created_at: event_created,
            event_closed: get_bool(ev, "closed"),
            market_id,
            market_slug: get_str(m, "slug"),
            condition_id: get_str(m, "conditionId"),
            question_id: get_str(m, "questionID"),
            clob_token_ids: get_json_list(m, "clobTokenIds"),
            outcomes: get_json_list(m, "outcomes"),
            group_item_title: get_str(m, "groupItemTitle"),
            market_neg_risk: get_bool(m, "negRisk"),
            market_neg_risk_market_id: get_str(m, "negRiskMarketID"),
            neg_risk_request_id: get_str(m, "negRiskRequestID"),
            neg_risk_other: get_bool(m, "negRiskOther"),
            market_closed: get_bool(m, "closed"),
            meta: Meta::new(SCHEMA_VERSION, fetched_at, SOURCE_LABEL),
        });
    }
    stats.unparsed_times += unparsed;
    stats.rows += out.len() as u64;
    out
}

/// Walk every keyset page for one `closed` value, starting after
/// `start_cursor` when resuming. `on_rows` receives each
/// page's rows; it returns an error to abort the sweep.
pub async fn sweep<F, E>(
    client: &mut GammaClient,
    closed: bool,
    start_cursor: Option<String>,
    fetched_at: i64,
    stats: &mut SweepStats,
    mut on_rows: F,
) -> Result<(), E>
where
    F: FnMut(Vec<Row>, &SweepStats) -> Result<(), E>,
    E: From<GammaError>,
{
    let mut cursor: Option<String> = start_cursor;
    let mut seen = std::collections::HashSet::new();
    loop {
        let page = client.keyset_page(closed, cursor.as_deref()).await?;
        stats.pages += 1;
        stats.cursor.clone_from(&cursor);
        let mut rows = Vec::new();
        for ev in &page.events {
            rows.extend(rows_from_event(ev, fetched_at, stats));
        }
        on_rows(rows, stats)?;
        match page.next_cursor {
            Some(c) if !page.events.is_empty() => {
                if !seen.insert(c.clone()) {
                    return Err(GammaError::CursorLoop(c).into());
                }
                cursor = Some(c);
            }
            _ => return Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Trimmed from a live `/events?slug=presidential-election-winner-2024`
    // response (2026-12-16) plus a no-market event and a numeric id.
    const PAGE: &str = r#"{
      "events": [
        {
          "id": "903",
          "ticker": "presidential-election-winner-2024",
          "slug": "presidential-election-winner-2024",
          "title": "Presidential Election Winner 2024",
          "startDate": "2024-01-04T22:58:00Z",
          "endDate": "2024-11-05T12:00:00Z",
          "createdAt": "2024-01-04T22:57:29.506Z",
          "closed": true,
          "negRisk": true,
          "enableNegRisk": true,
          "negRiskAugmented": false,
          "negRiskMarketID": "0xe3b1bc389210504ebcb9cffe4b0ed06ccac50561e0f24abb6379984cec030f00",
          "markets": [
            {
              "id": "253591",
              "slug": "will-donald-trump-win-the-2024-us-presidential-election",
              "conditionId": "0xdd22472e552920b8438158ea7238bfadfa4f736aa4cee91a6b86c39ead110917",
              "questionID": "0xe3b1bc389210504ebcb9cffe4b0ed06ccac50561e0f24abb6379984cec030f00",
              "clobTokenIds": "[\"21742633143463906290569050155826241533067272736897614950488156847949938836455\", \"48331043336612883890938759509493159234755048973500640148014422747788308965732\"]",
              "outcomes": "[\"Yes\", \"No\"]",
              "groupItemTitle": "Donald Trump",
              "negRisk": true,
              "negRiskMarketID": "0xe3b1bc389210504ebcb9cffe4b0ed06ccac50561e0f24abb6379984cec030f00",
              "negRiskRequestID": "0xc2d6714f691eacd6ec494c7d6e5eaaf7dfba8907dcaf55b2dd93e7b479da1605",
              "negRiskOther": false,
              "closed": true
            },
            { "slug": "no-id-market" }
          ]
        },
        { "id": 2890, "slug": "empty-event", "markets": [] }
      ],
      "next_cursor": "abc"
    }"#;

    #[test]
    fn parses_page_and_flattens_event_markets() {
        let page = parse_page(PAGE).unwrap();
        assert_eq!(page.next_cursor.as_deref(), Some("abc"));
        assert_eq!(page.events.len(), 2);
        let mut st = SweepStats::default();
        let rows: Vec<Row> = page
            .events
            .iter()
            .flat_map(|e| rows_from_event(e, 1_800_000_000, &mut st))
            .collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(st.events, 2);
        assert_eq!(st.events_without_markets, 1);
        assert_eq!(st.markets_without_id, 1);
        let r = &rows[0];
        assert_eq!(r.dedup_key(), "903:253591");
        assert_eq!(r.neg_risk, Some(true));
        assert_eq!(
            r.neg_risk_market_id.as_deref(),
            Some("0xe3b1bc389210504ebcb9cffe4b0ed06ccac50561e0f24abb6379984cec030f00")
        );
        assert!(r.clob_token_ids.as_deref().unwrap().contains(
            "21742633143463906290569050155826241533067272736897614950488156847949938836455"
        ));
        assert_eq!(r.group_item_title.as_deref(), Some("Donald Trump"));
        assert_eq!(r.event_created_at, Some(1_704_409_049_506_000));
        assert_eq!(r.partition_secs(), 1_704_409_049);
        assert_eq!(r.meta.source, SOURCE_LABEL);
    }

    #[test]
    fn terminal_page_has_no_cursor() {
        let p = parse_page(r#"{"events": [], "next_cursor": ""}"#).unwrap();
        assert!(p.next_cursor.is_none());
        assert!(parse_page(r#"{"error": "x"}"#).is_err());
    }

    #[test]
    fn time_formats() {
        assert_eq!(
            parse_time_us("2021-12-04T00:00:00Z"),
            Some(1_638_576_000_000_000)
        );
        assert_eq!(parse_time_us("2021-12-04"), Some(1_638_576_000_000_000));
        assert_eq!(
            parse_time_us("2026-12-16T18:33:41.591233Z"),
            Some(1_797_446_021_591_233)
        );
        assert_eq!(
            parse_time_us("2021-12-04 00:00:00+00"),
            Some(1_638_576_000_000_000)
        );
        assert_eq!(parse_time_us("garbage"), None);
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let c = GammaClient::new(GammaConfig::default()).unwrap();
        assert_eq!(c.backoff(1), Duration::from_secs(1));
        assert_eq!(c.backoff(3), Duration::from_secs(4));
        assert_eq!(c.backoff(10), Duration::from_secs(60));
    }
}
