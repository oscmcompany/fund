//! One page of Alpaca's historical quotes or trades as served, cast row by row into ticks: every row filed under any
//! ticker kept, an absent field kept absent, and a field that does not cast refusing the page.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::Deserialize;

use crate::common::market::ticks::{AlpacaQuoteTick, AlpacaTradeTick, CastRefusal, Millionths};

/// Why a page was not cast.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum CleanRefusal {
    #[error("the page is not the JSON a tick page holds: {reason}")]
    Json { reason: String },
    #[error("{ticker}'s stamp `{raw}` is not an RFC 3339 instant a nanosecond count holds")]
    Stamp { ticker: String, raw: String },
    #[error("{0}")]
    Cast(CastRefusal),
}

#[derive(Deserialize)]
struct QuotesPage {
    quotes: Option<BTreeMap<String, Vec<WireQuote>>>,
}

#[derive(Deserialize)]
struct TradesPage {
    trades: Option<BTreeMap<String, Vec<WireTrade>>>,
}

#[derive(Deserialize)]
struct WireQuote {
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

#[derive(Deserialize)]
struct WireTrade {
    t: Option<String>,
    p: Option<f64>,
    s: Option<f64>,
    c: Option<Vec<String>>,
    x: Option<String>,
    z: Option<String>,
    i: Option<u64>,
    u: Option<String>,
}

fn json(error: serde_json::Error) -> CleanRefusal {
    CleanRefusal::Json {
        reason: error.to_string(),
    }
}

fn stamp(ticker: &str, raw: Option<String>) -> Result<Option<DateTime<Utc>>, CleanRefusal> {
    raw.map(|raw| {
        // A stamp past what nanoseconds since the epoch hold would be stored as no stamp, so it is refused.
        match DateTime::parse_from_rfc3339(&raw)
            .ok()
            .filter(|instant| instant.timestamp_nanos_opt().is_some())
        {
            Some(instant) => Ok(instant.with_timezone(&Utc)),
            None => Err(CleanRefusal::Stamp {
                ticker: ticker.to_string(),
                raw,
            }),
        }
    })
    .transpose()
}

fn millionths(
    column: &'static str,
    value: Option<f64>,
) -> Result<Option<Millionths>, CleanRefusal> {
    value
        .map(|value| Millionths::from_float(column, value))
        .transpose()
        .map_err(CleanRefusal::Cast)
}

/// Every quote of a page under the ticker it was filed under, ticker by ticker, each ticker's in the page's order.
pub fn quote_ticks(body: &[u8]) -> Result<Vec<AlpacaQuoteTick>, CleanRefusal> {
    let page: QuotesPage = serde_json::from_slice(body).map_err(json)?;
    let mut ticks = Vec::new();
    for (ticker, quotes) in page.quotes.unwrap_or_default() {
        for quote in quotes {
            ticks.push(AlpacaQuoteTick {
                timestamp: stamp(&ticker, quote.t)?,
                bid_price: millionths("bid_price", quote.bp)?,
                bid_size: millionths("bid_size", quote.bs)?,
                ask_price: millionths("ask_price", quote.ap)?,
                ask_size: millionths("ask_size", quote.ask_size)?,
                bid_exchange: quote.bx,
                ask_exchange: quote.ax,
                conditions: quote.c,
                tape: quote.z,
                ticker: ticker.clone(),
            });
        }
    }
    Ok(ticks)
}

/// Every trade of a page under the ticker it was filed under, ticker by ticker, each ticker's in the page's order.
pub fn trade_ticks(body: &[u8]) -> Result<Vec<AlpacaTradeTick>, CleanRefusal> {
    let page: TradesPage = serde_json::from_slice(body).map_err(json)?;
    let mut ticks = Vec::new();
    for (ticker, trades) in page.trades.unwrap_or_default() {
        for trade in trades {
            ticks.push(AlpacaTradeTick {
                timestamp: stamp(&ticker, trade.t)?,
                price: millionths("price", trade.p)?,
                size: millionths("size", trade.s)?,
                conditions: trade.c,
                exchange: trade.x,
                tape: trade.z,
                id: trade.i,
                update: trade.u,
                ticker: ticker.clone(),
            });
        }
    }
    Ok(ticks)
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
        let ticks = quote_ticks(body).unwrap();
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
            trade_ticks(body).unwrap(),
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
        assert_eq!(
            quote_ticks(br#"{"quotes":null,"next_page_token":null}"#),
            Ok(Vec::new())
        );
        assert_eq!(
            trade_ticks(br#"{"trades":{},"next_page_token":null}"#),
            Ok(Vec::new())
        );
    }

    /// A stamp or value that does not cast refuses the page, as DuckDB fails the whole session on it.
    #[test]
    fn test_a_value_that_does_not_cast_refuses_the_page() {
        assert_eq!(
            trade_ticks(br#"{"trades":{"AAA":[{"t":"yesterday","p":1,"s":1}]}}"#),
            Err(CleanRefusal::Stamp {
                ticker: "AAA".to_string(),
                raw: "yesterday".to_string()
            })
        );
        assert!(matches!(
            trade_ticks(br#"{"trades":{"AAA":[{"t":"2026-12-04T14:30:00Z","p":1e303,"s":1}]}}"#),
            Err(CleanRefusal::Cast(CastRefusal::NotFinite {
                column: "price",
                ..
            }))
        ));
        assert_eq!(
            quote_ticks(br#"{"quotes":{"AAA":[{"t":"2263-01-01T00:00:00Z"}]}}"#),
            Err(CleanRefusal::Stamp {
                ticker: "AAA".to_string(),
                raw: "2263-01-01T00:00:00Z".to_string()
            })
        );
        assert!(matches!(
            quote_ticks(b"not json"),
            Err(CleanRefusal::Json { .. })
        ));
    }
}
