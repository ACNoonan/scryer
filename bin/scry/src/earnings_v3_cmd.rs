//! `scry equities earnings-migrate-v3` — build `earnings.v3` from the
//! `earnings.v2` date history plus SEC EDGAR item-2.02 acceptance
//! timestamps.
//!
//! Why this exists: `earnings.v2` went dark for confirmed sessions when
//! Yahoo's earnings-visualization upstream terminated Apr–Jun 2025, and
//! its `(symbol, earnings_date)` identity turns every Finnhub date
//! revision into a second row rather than a supersede. See the
//! `earnings::v3` module docs for the three defects in full.
//!
//! **EDGAR is a timing oracle, never a date-discovery source.** An
//! item-2.02 8-K is joined only where its US/Eastern filing date already
//! matches a known earnings date. A naive "item 2.02 implies earnings"
//! rule adds 8 phantom events across 2025-05-29..2026-04-23 alone —
//! TSLA's quarterly *delivery* reports file at ~09:0x ET under the same
//! item, and MSTR/HOOD file other 2.02s. That rule is encoded here
//! rather than left to be remembered.

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{Context, Result};
use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Timelike, Utc};
use chrono_tz::US::Eastern;
use clap::Parser;
use scryer_schema::{earnings, edgar_8k, Meta};
use scryer_store::{venue, Dataset, PartitionTime};

use crate::equities_cmd::read_partition_years;

/// Two earnings dates this far apart or closer are revisions of ONE
/// event; further apart they are separate events. Real quarters are
/// ~90 days apart and observed revisions span at most ~10 days, so the
/// gap is wide.
const EVENT_CLUSTER_GAP_DAYS: i32 = 30;

/// 09:30 ET open, in minutes past midnight.
const OPEN_MINUTES: u32 = 9 * 60 + 30;
/// 16:00 ET close, in minutes past midnight. A filing stamped exactly
/// 16:00:00 is after the close, so the comparison is `>=`. MSTR's
/// 2026-07-30 8-K lands exactly here; a `>` test silently calls it
/// `dmh` and moves the event to the wrong overnight gap.
const CLOSE_MINUTES: u32 = 16 * 60;

#[derive(Parser, Debug)]
pub struct EarningsMigrateV3Args {
    /// Comma-separated tickers to migrate into v3.
    #[arg(long, value_delimiter = ',', required = true)]
    pub symbols: Vec<String>,
    #[arg(long, env = "SCRYER_DATASET", default_value_os_t = crate::dataset_default::default_dataset_root())]
    pub dataset: PathBuf,
    /// Venue holding the earnings partitions.
    #[arg(long, default_value = venue::YAHOO)]
    pub venue: String,
    /// Venue holding the EDGAR 8-K partitions.
    #[arg(long, default_value = venue::SEC)]
    pub sec_venue: String,
    /// Print the plan without writing anything.
    #[arg(long)]
    pub dry_run: bool,
}

/// One EDGAR item-2.02 filing, reduced to what the join needs.
#[derive(Clone, Debug)]
struct Item202 {
    /// US/Eastern calendar date of acceptance.
    et_date: NaiveDate,
    session: earnings::v2::Session,
    filing_ts: i64,
    accession_number: String,
}

fn days_to_date(days: i32) -> NaiveDate {
    DateTime::from_timestamp(days as i64 * 86_400, 0)
        .expect("date32 in range")
        .date_naive()
}

fn date_to_days(d: NaiveDate) -> i32 {
    (d.and_hms_opt(0, 0, 0).expect("midnight").and_utc().timestamp() / 86_400) as i32
}

/// Classify a UTC acceptance timestamp into an ET trading session.
fn session_for(filing_ts: i64) -> (NaiveDate, earnings::v2::Session) {
    let utc = Utc
        .timestamp_opt(filing_ts, 0)
        .single()
        .expect("filing_ts in range");
    let et = utc.with_timezone(&Eastern);
    let minutes = et.hour() * 60 + et.minute();
    let session = if minutes < OPEN_MINUTES {
        earnings::v2::Session::Bmo
    } else if minutes >= CLOSE_MINUTES {
        earnings::v2::Session::Amc
    } else {
        earnings::v2::Session::Dmh
    };
    (et.date_naive(), session)
}

/// Map a v2 row's `_source` label onto a provenance token.
fn provenance_of(source: &str) -> earnings::v3::Provenance {
    let s = source.to_ascii_lowercase();
    if s.contains("finnhub") {
        earnings::v3::Provenance::Finnhub
    } else {
        // Yahoo backfill and the legacy yfinance import both trace back
        // to Yahoo's earnings history.
        earnings::v3::Provenance::YahooBackfill
    }
}

/// Calendar quarter of `d`, e.g. `2026Q3`.
///
/// This is the event's stable *identity*, not a fiscal-calendar claim —
/// AAPL's July release is fiscal Q3 and lands here as `Q3` only by
/// coincidence. All it has to do is survive a date revision, and a
/// revision moves a date by days while quarters are 90 apart.
fn quarter_label(d: NaiveDate) -> String {
    format!("{}Q{}", d.year(), (d.month() - 1) / 3 + 1)
}

/// Group a symbol's known earnings dates into events. Dates within
/// `EVENT_CLUSTER_GAP_DAYS` of the running cluster are revisions of the
/// same announcement.
fn cluster_events(mut dates: Vec<NaiveDate>) -> Vec<Vec<NaiveDate>> {
    dates.sort_unstable();
    dates.dedup();
    let mut out: Vec<Vec<NaiveDate>> = Vec::new();
    for d in dates {
        match out.last_mut() {
            Some(cur)
                if (d - *cur.last().expect("cluster non-empty")).num_days()
                    <= EVENT_CLUSTER_GAP_DAYS as i64 =>
            {
                cur.push(d)
            }
            _ => out.push(vec![d]),
        }
    }
    out
}

fn load_item_202(
    ds: &Dataset,
    sec_venue: &str,
    dataset_root: &PathBuf,
    ticker: &str,
) -> Result<Vec<Item202>> {
    let dir = dataset_root
        .join(sec_venue)
        .join("filings_8k")
        .join("v1")
        .join(format!("ticker={ticker}"));
    let years = match read_partition_years(&dir) {
        Ok(y) => y,
        Err(_) => return Ok(Vec::new()),
    };
    let mut out = Vec::new();
    for year in years {
        let rows = ds
            .read::<edgar_8k::v1::Filing>(sec_venue, Some(ticker), PartitionTime::Yearly(year))
            .with_context(|| format!("read edgar_8k {ticker} year={year}"))?;
        for f in rows {
            let is_202 = f
                .items
                .split(',')
                .any(|i| i.trim() == "2.02");
            if !is_202 {
                continue;
            }
            let (et_date, session) = session_for(f.filing_ts);
            out.push(Item202 {
                et_date,
                session,
                filing_ts: f.filing_ts,
                accession_number: f.accession_number.clone(),
            });
        }
    }
    Ok(out)
}

pub async fn run(args: EarningsMigrateV3Args) -> Result<()> {
    let ds = Dataset::new(&args.dataset);
    let now = Utc::now().timestamp();

    let mut tot_events = 0usize;
    let mut tot_rows = 0usize;
    let mut tot_added = 0usize;
    let mut tot_deduped = 0usize;
    let mut tot_partitions = 0usize;
    let mut tot_edgar_joined = 0usize;
    let mut tot_phantoms_avoided = 0usize;
    let mut tot_revisions_collapsed = 0usize;
    let mut tot_still_dark = 0usize;
    let mut tot_label_collisions = 0usize;

    for symbol in &args.symbols {
        let v2_dir = args
            .dataset
            .join(&args.venue)
            .join("earnings")
            .join("v2")
            .join(format!("symbol={symbol}"));
        let years = match read_partition_years(&v2_dir) {
            Ok(y) => y,
            Err(e) => {
                tracing::warn!(symbol, dir = %v2_dir.display(), error = %e, "no v2 partitions; skipping");
                continue;
            }
        };
        let mut v2_rows: Vec<earnings::v2::Event> = Vec::new();
        for year in years {
            let rows = ds
                .read::<earnings::v2::Event>(&args.venue, Some(symbol), PartitionTime::Yearly(year))
                .with_context(|| format!("read v2 earnings {symbol} year={year}"))?;
            v2_rows.extend(rows);
        }
        if v2_rows.is_empty() {
            continue;
        }

        let filings = load_item_202(&ds, &args.sec_venue, &args.dataset, symbol)?;

        let clusters = cluster_events(v2_rows.iter().map(|r| days_to_date(r.earnings_date)).collect());
        // Every known date maps to the label of its cluster.
        let mut label_of: BTreeMap<NaiveDate, String> = BTreeMap::new();
        for c in &clusters {
            let label = quarter_label(*c.first().expect("cluster non-empty"));
            for d in c {
                label_of.insert(*d, label.clone());
            }
        }
        tot_events += clusters.len();
        tot_revisions_collapsed += v2_rows.len().saturating_sub(clusters.len());

        // A calendar quarter is a stable identity only while a symbol
        // reports once per quarter. Two clusters sharing a label are two
        // real events being merged, which would silently drop one — say
        // so rather than let it pass as a revision.
        let mut seen: BTreeMap<String, &Vec<NaiveDate>> = BTreeMap::new();
        for c in &clusters {
            let label = quarter_label(*c.first().expect("cluster non-empty"));
            if let Some(prev) = seen.insert(label.clone(), c) {
                tot_label_collisions += 1;
                tracing::warn!(
                    symbol,
                    label = %label,
                    first = %prev.first().expect("non-empty"),
                    second = %c.first().expect("non-empty"),
                    "two distinct earnings clusters share one fiscal_period; \
                     resolution keeps the EDGAR-confirmed date and drops the other"
                );
            }
        }

        let mut out: Vec<earnings::v3::Event> = Vec::new();

        // 1. One row per v2 claim, re-expressed with per-field provenance.
        for r in &v2_rows {
            let d = days_to_date(r.earnings_date);
            let label = label_of.get(&d).expect("every known date is clustered");
            let prov = provenance_of(&r.meta.source);
            let session_source = match r.session {
                earnings::v2::Session::Unknown => None,
                // Finnhub's `hour` is an estimate, so a Finnhub-sourced
                // session is recorded but does not confirm.
                _ => Some(prov),
            };
            out.push(earnings::v3::Event::new(
                symbol.clone(),
                label.clone(),
                r.earnings_date,
                prov,
                r.session,
                session_source,
                None,
                None,
                Meta::new(
                    earnings::v3::SCHEMA_VERSION,
                    r.meta.fetched_at,
                    &r.meta.source,
                ),
            ));
        }

        // 2. One row per EDGAR item-2.02 that lands on a KNOWN date.
        //    Anything else is a phantom and is dropped, loudly.
        for f in &filings {
            match label_of.get(&f.et_date) {
                Some(label) => {
                    tot_edgar_joined += 1;
                    out.push(earnings::v3::Event::new(
                        symbol.clone(),
                        label.clone(),
                        date_to_days(f.et_date),
                        // EDGAR supplies timing only; it never claims a
                        // date it did not already find here.
                        earnings::v3::Provenance::Edgar8k,
                        f.session,
                        Some(earnings::v3::Provenance::Edgar8k),
                        Some(f.filing_ts),
                        Some(f.accession_number.clone()),
                        Meta::new(earnings::v3::SCHEMA_VERSION, now, "sec:edgar_8k:item_2.02"),
                    ));
                }
                None => {
                    tot_phantoms_avoided += 1;
                    tracing::debug!(
                        symbol,
                        et_date = %f.et_date,
                        accession = %f.accession_number,
                        "item-2.02 filing on a date with no known earnings event; not a date-discovery source, dropping"
                    );
                }
            }
        }

        let resolved = earnings::v3::resolve(&out);
        let dark = resolved.iter().filter(|r| !r.session_confirmed).count();
        tot_still_dark += dark;
        tot_rows += out.len();

        tracing::info!(
            symbol,
            v2_rows = v2_rows.len(),
            events = clusters.len(),
            v3_rows = out.len(),
            confirmed = resolved.len() - dark,
            unconfirmed = dark,
            "built v3"
        );

        if args.dry_run {
            continue;
        }
        let stats = ds
            .write::<earnings::v3::Event>(&args.venue, Some(symbol), &out)
            .with_context(|| format!("Dataset::write v3 earnings for {symbol}"))?;
        tot_added += stats.rows_added;
        tot_deduped += stats.rows_deduped;
        tot_partitions += stats.partitions_written;
    }

    println!(
        "equities earnings-migrate-v3{}: events={} v3_rows={} rows_added={} rows_deduped={} partitions_written={} edgar_sessions_joined={} phantoms_avoided={} date_revisions_collapsed={} label_collisions={} events_still_unconfirmed={}",
        if args.dry_run { " (dry-run)" } else { "" },
        tot_events,
        tot_rows,
        tot_added,
        tot_deduped,
        tot_partitions,
        tot_edgar_joined,
        tot_phantoms_avoided,
        tot_revisions_collapsed,
        tot_label_collisions,
        tot_still_dark,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn close_boundary_is_after_close() {
        // MSTR 2026-07-30 16:00:00 ET == 20:00:00 UTC (EDT, UTC-4).
        let ts = Utc
            .with_ymd_and_hms(2026, 7, 30, 20, 0, 0)
            .single()
            .expect("valid")
            .timestamp();
        let (d, s) = session_for(ts);
        assert_eq!(d, NaiveDate::from_ymd_opt(2026, 7, 30).expect("valid"));
        assert_eq!(s, earnings::v2::Session::Amc, "16:00:00 ET is after the close");
    }

    #[test]
    fn dst_is_honoured_on_both_sides_of_the_switch() {
        // 16:05 ET in July is 20:05 UTC (EDT); in November it is 21:05
        // UTC (EST). A fixed offset gets one of these wrong and flips
        // the session to dmh.
        let july = Utc.with_ymd_and_hms(2025, 7, 30, 20, 5, 0).single().expect("valid").timestamp();
        let nov = Utc.with_ymd_and_hms(2025, 11, 5, 21, 5, 0).single().expect("valid").timestamp();
        assert_eq!(session_for(july).1, earnings::v2::Session::Amc);
        assert_eq!(session_for(nov).1, earnings::v2::Session::Amc);
    }

    #[test]
    fn tsla_delivery_filing_is_bmo_not_amc() {
        // TSLA 2026-04-02 09:07 ET — a quarterly *delivery* 8-K, also
        // item 2.02. It classifies as bmo, and the date join is what
        // keeps it out of the earnings panel entirely.
        let ts = Utc.with_ymd_and_hms(2026, 4, 2, 13, 7, 0).single().expect("valid").timestamp();
        assert_eq!(session_for(ts).1, earnings::v2::Session::Bmo);
    }

    #[test]
    fn revisions_collapse_but_quarters_do_not() {
        let d = |y, m, day| NaiveDate::from_ymd_opt(y, m, day).expect("valid");
        // MSTR: three revisions of one event, then the next quarter.
        let c = cluster_events(vec![
            d(2026, 7, 29),
            d(2026, 7, 30),
            d(2026, 8, 4),
            d(2026, 10, 30),
        ]);
        assert_eq!(c.len(), 2, "three revisions are one event");
        assert_eq!(c[0].len(), 3);
        assert_eq!(quarter_label(c[0][0]), "2026Q3");
        assert_eq!(quarter_label(c[1][0]), "2026Q4");
    }

    #[test]
    fn resolution_prefers_edgar_over_finnhub_for_session() {
        let meta = |t| Meta::new(earnings::v3::SCHEMA_VERSION, t, "test");
        let rows = vec![
            earnings::v3::Event::new(
                "AAPL", "2026Q3", 20_664,
                earnings::v3::Provenance::Finnhub,
                earnings::v2::Session::Amc,
                Some(earnings::v3::Provenance::Finnhub),
                None, None, meta(100),
            ),
            earnings::v3::Event::new(
                "AAPL", "2026Q3", 20_665,
                earnings::v3::Provenance::Edgar8k,
                earnings::v2::Session::Amc,
                Some(earnings::v3::Provenance::Edgar8k),
                Some(1_234), Some("0000320193-26-000018".to_string()), meta(50),
            ),
        ];
        let r = earnings::v3::resolve(&rows);
        assert_eq!(r.len(), 1, "two claims, one event");
        // The 8-K proves the company reported on 20_665. A Finnhub row
        // stamped later is a stale schedule, not a correction to it.
        assert_eq!(r[0].earnings_date, 20_665);
        assert_eq!(r[0].session_source, Some(earnings::v3::Provenance::Edgar8k));
        assert!(r[0].session_confirmed);
        assert_eq!(r[0].accession_number.as_deref(), Some("0000320193-26-000018"));
    }

    #[test]
    fn without_an_8k_a_later_revision_supersedes_the_date() {
        // The case the draft's recency rule was written for: earnings
        // still ahead, no filing yet, Finnhub moves the date. Recency
        // must still win here or a revision would never take effect.
        let meta = |t| Meta::new(earnings::v3::SCHEMA_VERSION, t, "finnhub:earnings:runner");
        let rows = vec![
            earnings::v3::Event::new(
                "MSTR", "2026Q3", 20_663,
                earnings::v3::Provenance::Finnhub,
                earnings::v2::Session::Amc,
                Some(earnings::v3::Provenance::Finnhub),
                None, None, meta(100),
            ),
            earnings::v3::Event::new(
                "MSTR", "2026Q3", 20_664,
                earnings::v3::Provenance::Finnhub,
                earnings::v2::Session::Amc,
                Some(earnings::v3::Provenance::Finnhub),
                None, None, meta(200),
            ),
        ];
        let r = earnings::v3::resolve(&rows);
        assert_eq!(r.len(), 1);
        assert_eq!(r[0].earnings_date, 20_664, "later fetch supersedes");
        assert!(!r[0].session_confirmed, "Finnhub still never confirms");
    }

    #[test]
    fn an_unbacked_estimate_never_beats_an_edgar_date() {
        // The real GOOGL 2025Q2 release (2025-04-24, 8-K on file) and a
        // schedule estimate that never happened (2025-06-06) were both
        // written by Yahoo's backfill in ONE pass, so they carry the
        // SAME _fetched_at. Under a recency-only rule the winner is
        // arbitrary; here the estimate is also given a LATER stamp, so
        // recency alone would pick it.
        let rows = vec![
            earnings::v3::Event::new(
                "GOOGL", "2025Q2", 20_202,
                earnings::v3::Provenance::YahooBackfill,
                earnings::v2::Session::Amc,
                Some(earnings::v3::Provenance::Edgar8k),
                Some(1_745_530_000), Some("0001652044-25-000048".to_string()),
                Meta::new(earnings::v3::SCHEMA_VERSION, 100, "sec:edgar_8k:item_2.02"),
            ),
            earnings::v3::Event::new(
                "GOOGL", "2025Q2", 20_245,
                earnings::v3::Provenance::YahooBackfill,
                earnings::v2::Session::Unknown,
                None, None, None,
                Meta::new(earnings::v3::SCHEMA_VERSION, 999, "yahoo:earnings:visualization"),
            ),
        ];
        let r = earnings::v3::resolve(&rows);
        assert_eq!(r.len(), 1);
        assert_eq!(
            r[0].earnings_date, 20_202,
            "an 8-K-backed date must outrank a later-stamped calendar guess"
        );
        assert!(r[0].session_confirmed);
    }

    #[test]
    fn finnhub_alone_never_confirms() {
        let rows = vec![earnings::v3::Event::new(
            "GOOGL", "2026Q3", 20_650,
            earnings::v3::Provenance::Finnhub,
            earnings::v2::Session::Amc,
            Some(earnings::v3::Provenance::Finnhub),
            None, None,
            Meta::new(earnings::v3::SCHEMA_VERSION, 1, "finnhub:earnings:runner"),
        )];
        let r = earnings::v3::resolve(&rows);
        assert!(!r[0].session_confirmed, "an estimate is not a confirmation");
    }
}
