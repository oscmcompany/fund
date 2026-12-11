//! One page of Alpaca's historical quotes or trades as served, cast row by row into ticks: every row filed under any
//! ticker kept, an absent field kept absent, and a value that does not cast stored absent and counted. The raw tee
//! keeps every byte served, so the parsed form carries the named fields only and drops any other.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::Deserialize;

use crate::common::market::ticks::{AlpacaQuoteTick, AlpacaTradeTick, Millionths, RefusedCasts};

/// Why a page was not cast: only a page that is not the JSON a tick page holds, since a value that does not cast is
/// kept absent.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum CleanRefusal {
    #[error("the page is not the JSON a tick page holds: {reason}")]
    Json { reason: String },
}

/// A page's ticks, with how many values of each column did not cast.
#[derive(Debug, Clone, PartialEq)]
pub struct Cleaned<Tick> {
    pub ticks: Vec<Tick>,
    pub refused: RefusedCasts,
}

#[derive(Deserialize)]
struct QuotesPage {
    quotes: Option<BTreeMap<String, Vec<WireQuote>>>,
}

#[derive(Deserialize)]
struct TradesPage {
    trades: Option<BTreeMap<String, Vec<WireTrade>>>,
}

/// One quote as a page or the stream spells it, every field optional so an absence is kept rather than refused.
#[derive(Deserialize)]
pub(crate) struct WireQuote {
    t: Option<String>,
    bp: Option<f64>,
    bs: Option<f64>,
    ap: Option<f64>,
    #[serde(rename = "as")]
    ask_size: Option<f64>,
    bx: Option<String>,
    ax: Option<String>,
    c: Option<Vec<String>>,
    z: Option<String>,
}

/// One trade as a page or the stream spells it, every field optional so an absence is kept rather than refused.
#[derive(Deserialize)]
pub(crate) struct WireTrade {
    pub(crate) t: Option<String>,
    pub(crate) p: Option<f64>,
    pub(crate) s: Option<f64>,
    pub(crate) c: Option<Vec<String>>,
    pub(crate) x: Option<String>,
    pub(crate) z: Option<String>,
    pub(crate) i: Option<u64>,
    pub(crate) u: Option<String>,
}

fn json(error: serde_json::Error) -> CleanRefusal {
    CleanRefusal::Json {
        reason: error.to_string(),
    }
}

/// The stamp as a UTC instant, or absent and counted when it is not an RFC 3339 instant a nanosecond count holds.
fn stamp(raw: Option<String>, refused: &mut RefusedCasts) -> Option<DateTime<Utc>> {
    let raw = raw?;
    match DateTime::parse_from_rfc3339(&raw)
        .ok()
        .filter(|instant| instant.timestamp_nanos_opt().is_some())
    {
        Some(instant) => Some(instant.with_timezone(&Utc)),
        None => {
            refused.note("timestamp");
            None
        }
    }
}

/// The value in millionths, or absent and counted when it does not cast. JSON carries no NaN or infinity, so a page
/// reaches only two refusals: a magnitude past what a signed 64-bit count of millionths holds, and one so large that
/// scaling it overflows to infinity.
fn millionths(
    column: &'static str,
    value: Option<f64>,
    refused: &mut RefusedCasts,
) -> Option<Millionths> {
    value.and_then(|value| refused.kept(column, Millionths::from_float(column, value)))
}

/// One quote filed under `ticker` cast, the casts that refused counted into `refused`; a page and the stream both
/// cast through here.
pub(crate) fn quote_tick(
    ticker: String,
    quote: WireQuote,
    refused: &mut RefusedCasts,
) -> AlpacaQuoteTick {
    AlpacaQuoteTick {
        timestamp: stamp(quote.t, refused),
        bid_price: millionths("bid_price", quote.bp, refused),
        bid_size: millionths("bid_size", quote.bs, refused),
        ask_price: millionths("ask_price", quote.ap, refused),
        ask_size: millionths("ask_size", quote.ask_size, refused),
        bid_exchange: quote.bx,
        ask_exchange: quote.ax,
        conditions: quote.c,
        tape: quote.z,
        ticker,
    }
}

/// One trade filed under `ticker` cast, as `quote_tick` casts a quote.
pub(crate) fn trade_tick(
    ticker: String,
    trade: WireTrade,
    refused: &mut RefusedCasts,
) -> AlpacaTradeTick {
    AlpacaTradeTick {
        timestamp: stamp(trade.t, refused),
        price: millionths("price", trade.p, refused),
        size: millionths("size", trade.s, refused),
        conditions: trade.c,
        exchange: trade.x,
        tape: trade.z,
        id: trade.i,
        update: trade.u,
        ticker,
    }
}

/// Every quote of a page under the ticker it was filed under, ticker by ticker, each ticker's in the page's order.
pub fn quote_ticks(body: &[u8]) -> Result<Cleaned<AlpacaQuoteTick>, CleanRefusal> {
    let page: QuotesPage = serde_json::from_slice(body).map_err(json)?;
    let (mut ticks, mut refused) = (Vec::new(), RefusedCasts::default());
    for (ticker, quotes) in page.quotes.unwrap_or_default() {
        for quote in quotes {
            ticks.push(quote_tick(ticker.clone(), quote, &mut refused));
        }
    }
    Ok(Cleaned { ticks, refused })
}

/// Every trade of a page under the ticker it was filed under, ticker by ticker, each ticker's in the page's order.
pub fn trade_ticks(body: &[u8]) -> Result<Cleaned<AlpacaTradeTick>, CleanRefusal> {
    let page: TradesPage = serde_json::from_slice(body).map_err(json)?;
    let (mut ticks, mut refused) = (Vec::new(), RefusedCasts::default());
    for (ticker, trades) in page.trades.unwrap_or_default() {
        for trade in trades {
            ticks.push(trade_tick(ticker.clone(), trade, &mut refused));
        }
    }
    Ok(Cleaned { ticks, refused })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(raw: &str) -> Option<DateTime<Utc>> {
        Some(raw.parse().unwrap())
    }

    /// Every row is kept under the ticker it was filed under, an absent field stays absent and an empty list stays
    /// empty.
    #[test]
    fn test_a_quote_page_keeps_every_row_and_every_absence() {
        let body = br#"{"quotes":{"AAA":[{"t":"2026-12-04T14:30:00.123456789Z","bp":10.5,"bs":2,"ap":10.51,"as":3,"bx":"P","ax":"Q","c":["R"],"z":"C"},{"t":"2026-12-04T14:30:01Z","bp":0,"bs":0,"ap":10.52,"as":1,"c":[]}],"BBB":[{"t":"2026-12-04T14:31:00Z","ap":7.0000005}]},"next_page_token":null}"#;
        let cleaned = quote_ticks(body).unwrap();
        assert!(cleaned.refused.is_empty());
        let ticks = cleaned.ticks;
        assert_eq!(
            ticks
                .iter()
                .map(|tick| (tick.ticker.as_str(), tick.timestamp))
                .collect::<Vec<_>>(),
            [
                ("AAA", at("2026-12-04T14:30:00.123456789Z")),
                ("AAA", at("2026-12-04T14:30:01Z")),
                ("BBB", at("2026-12-04T14:31:00Z")),
            ]
        );
        assert_eq!(ticks[0].bid_price.map(Millionths::value), Some(10_500_000));
        assert_eq!(ticks[0].conditions, Some(vec!["R".to_string()]));
        assert_eq!(ticks[1].bid_price.map(Millionths::value), Some(0));
        assert_eq!(ticks[1].conditions, Some(Vec::new()));
        assert_eq!(ticks[1].bid_exchange, None);
        assert_eq!(ticks[2].bid_price, None);
        assert_eq!(ticks[2].conditions, None);
        assert_eq!(ticks[2].ask_price.map(Millionths::value), Some(7_000_001));
    }

    #[test]
    fn test_a_trade_page_keeps_every_field() {
        let body = br#"{"trades":{"AAA":[{"t":"2026-12-04T14:30:00Z","p":10.5,"s":100,"c":["@","I"],"x":"V","z":"C","i":52983525029461,"u":"canceled"}]},"next_page_token":"x"}"#;
        assert_eq!(
            trade_ticks(body).unwrap().ticks,
            [AlpacaTradeTick {
                ticker: "AAA".to_string(),
                timestamp: at("2026-12-04T14:30:00Z"),
                price: Some(Millionths::from_scaled("price", 10_500_000).unwrap()),
                size: Some(Millionths::from_scaled("size", 100_000_000).unwrap()),
                conditions: Some(vec!["@".to_string(), "I".to_string()]),
                exchange: Some("V".to_string()),
                tape: Some("C".to_string()),
                id: Some(52_983_525_029_461),
                update: Some("canceled".to_string()),
            }]
        );
    }

    #[test]
    fn test_an_empty_page_holds_no_ticks() {
        let empty = Cleaned {
            ticks: Vec::new(),
            refused: RefusedCasts::default(),
        };
        assert_eq!(
            quote_ticks(br#"{"quotes":null,"next_page_token":null}"#),
            Ok(empty.clone())
        );
        assert_eq!(
            trade_ticks(br#"{"trades":{},"next_page_token":null}"#),
            Ok(Cleaned {
                ticks: Vec::new(),
                refused: RefusedCasts::default(),
            })
        );
    }

    /// A stamp or value that does not cast is kept absent and counted, the row and the page kept; only a page that is
    /// not JSON is refused.
    #[test]
    fn test_a_value_that_does_not_cast_is_kept_absent_and_counted() {
        let trades = trade_ticks(
            br#"{"trades":{"AAA":[{"t":"yesterday","p":1,"s":1},{"t":"2026-12-04T14:30:00Z","p":1e303,"s":2}]}}"#,
        )
        .unwrap();
        assert_eq!(trades.ticks.len(), 2);
        assert_eq!(trades.ticks[0].timestamp, None);
        assert_eq!(
            trades.ticks[0].price.map(Millionths::value),
            Some(1_000_000)
        );
        assert_eq!(trades.ticks[1].price, None);
        assert_eq!(trades.ticks[1].size.map(Millionths::value), Some(2_000_000));
        assert_eq!(
            trades.refused.counts(),
            &BTreeMap::from([("price".to_string(), 1), ("timestamp".to_string(), 1)])
        );
        let quotes =
            quote_ticks(br#"{"quotes":{"AAA":[{"t":"2263-01-01T00:00:00Z","bp":1}]}}"#).unwrap();
        assert_eq!(quotes.ticks[0].timestamp, None);
        assert_eq!(
            quotes.refused.counts(),
            &BTreeMap::from([("timestamp".to_string(), 1)])
        );
        let past = trade_ticks(
            br#"{"trades":{"AAA":[{"t":"2026-12-04T14:30:00Z","p":1,"s":10000000000000}]}}"#,
        )
        .unwrap();
        assert_eq!(past.ticks[0].size, None);
        assert_eq!(past.ticks[0].price.map(Millionths::value), Some(1_000_000));
        assert_eq!(
            past.refused.counts(),
            &BTreeMap::from([("size".to_string(), 1)])
        );
        assert!(matches!(
            quote_ticks(b"not json"),
            Err(CleanRefusal::Json { .. })
        ));
    }
}
