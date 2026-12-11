//! Alpaca's SIP stream: each frame read into the quote and trade outcomes its REST pages read into, and a connection
//! that authenticates, subscribes and then hands on each frame it receives.

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio_tungstenite::tungstenite::Message as Frame;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use super::ticks::{WireQuote, WireTrade, quote_tick, trade_tick};
use super::{Alpaca, AlpacaTrade, AlpacaTradeOutcome, trade_outcome};
use crate::common::market::Symbol;
use crate::common::market::ticks::{AlpacaQuoteTick, AlpacaTradeTick, RefusedCasts};
use crate::ingest::{RefusedRow, RowRefusal};

const SIP_STREAM_URL: &str = "wss://stream.data.alpaca.markets/v2/sip";
/// How long the connection, authentication and subscription together may take before the attempt is abandoned.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(30);
/// How often the connection is pinged; a connection that sends no frame between two pings is taken as lost.
const HEARTBEAT: Duration = Duration::from_secs(15);

/// One message of a frame as the stream spells it; a frame is an array of them.
#[derive(Deserialize)]
#[serde(tag = "T")]
enum Wire {
    #[serde(rename = "success")]
    Success {
        #[serde(rename = "msg")]
        message: String,
    },
    #[serde(rename = "error")]
    Error {
        code: u16,
        #[serde(rename = "msg")]
        message: String,
    },
    #[serde(rename = "subscription")]
    Subscription {},
    #[serde(rename = "q")]
    Quote {
        #[serde(rename = "S")]
        ticker: String,
        #[serde(flatten)]
        row: WireQuote,
    },
    #[serde(rename = "t")]
    Trade {
        #[serde(rename = "S")]
        ticker: String,
        #[serde(flatten)]
        row: WireTrade,
    },
    /// A trade corrected: the original's id and the corrected record's fields, probed live on 2026-12-10.
    #[serde(rename = "c")]
    Correction {
        #[serde(rename = "S")]
        ticker: String,
        #[serde(rename = "oi")]
        original: Option<u64>,
        #[serde(rename = "ci")]
        id: Option<u64>,
        #[serde(rename = "cp")]
        price: Option<f64>,
        #[serde(rename = "cs")]
        size: Option<f64>,
        #[serde(rename = "cc")]
        conditions: Option<Vec<String>>,
        #[serde(rename = "x")]
        exchange: Option<String>,
        #[serde(rename = "z")]
        tape: Option<String>,
        #[serde(rename = "t")]
        timestamp: Option<String>,
    },
    /// A trade canceled or in error, by its id; the action code was seen as `C` and `1` in the 2026-12-10 probe.
    #[serde(rename = "x")]
    Cancel {
        #[serde(rename = "S")]
        ticker: String,
        #[serde(rename = "i")]
        id: Option<u64>,
        #[serde(rename = "x")]
        exchange: Option<String>,
        #[serde(rename = "a")]
        action: Option<String>,
        #[serde(rename = "z")]
        tape: Option<String>,
        #[serde(rename = "t")]
        timestamp: Option<String>,
    },
    /// A kind read nowhere here.
    #[serde(other)]
    Unread,
}

/// A streamed quote cast as the archive casts a REST row, absences kept, with the casts that refused counted as the
/// page counts them.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamedQuote {
    pub tick: AlpacaQuoteTick,
    pub refused: RefusedCasts,
}

/// A streamed trade, cast for the fold as the archive casts a REST row, with the casts that refused counted, and read
/// for the minute bars into the outcome its REST row would be.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamedTrade {
    pub tick: AlpacaTradeTick,
    pub refused: RefusedCasts,
    pub outcome: AlpacaTradeOutcome,
}

/// A correction of the trade `original` (by its id) into `corrected`, whose stamp is the correction's.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamedCorrection {
    pub ticker: String,
    pub original: Option<u64>,
    pub corrected: StreamedTrade,
}

/// A cancel or error withdrawing the trade `id` printed on `exchange`, with the stream's action code, tape and stamp as
/// sent, the stamp absent when it is not an RFC 3339 instant.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamedCancel {
    pub ticker: String,
    pub id: Option<u64>,
    pub exchange: Option<String>,
    pub action: Option<String>,
    pub tape: Option<String>,
    pub timestamp: Option<chrono::DateTime<chrono::Utc>>,
}

/// `raw` as a UTC instant, absent when it is not an RFC 3339 one.
fn instant_of(raw: Option<&str>) -> Option<chrono::DateTime<chrono::Utc>> {
    raw.and_then(|raw| chrono::DateTime::parse_from_rfc3339(raw).ok())
        .map(|instant| instant.with_timezone(&chrono::Utc))
}

/// `trade` filed under `ticker`, cast and read as a REST row; a row REST could not have served (a field it requires
/// absent) reads as refused for the bars and stays cast, its absences kept, for the fold.
fn streamed_trade(ticker: String, trade: WireTrade) -> StreamedTrade {
    let refused = |cause| {
        AlpacaTradeOutcome::Refused(RefusedRow {
            ticker: ticker.clone(),
            cause,
        })
    };
    let timestamp = instant_of(trade.t.as_deref());
    let outcome = match (Symbol::new(&ticker), timestamp, trade.p, trade.s, &trade.z) {
        (Err(cause), ..) => refused(RowRefusal::Symbol(cause)),
        (Ok(_), None, ..) => refused(RowRefusal::Undated),
        (Ok(_), Some(_), None, ..) => refused(RowRefusal::Missing { field: "p" }),
        (Ok(_), Some(_), Some(_), None, _) => refused(RowRefusal::Missing { field: "s" }),
        (Ok(_), Some(_), Some(_), Some(_), None) => refused(RowRefusal::Missing { field: "z" }),
        (Ok(symbol), Some(timestamp), Some(price), Some(size), Some(tape)) => trade_outcome(
            &symbol,
            &AlpacaTrade {
                timestamp,
                price,
                size,
                conditions: trade.c.clone().unwrap_or_default(),
                tape: tape.clone(),
                update: trade.u.clone(),
                exchange: trade.x.clone(),
                id: trade.i,
            },
        ),
    };
    let mut refused = RefusedCasts::default();
    StreamedTrade {
        tick: trade_tick(ticker, trade, &mut refused),
        refused,
        outcome,
    }
}

/// What one message of a frame became.
#[derive(Debug, Clone, PartialEq)]
pub enum StreamMessage {
    /// The connection or the authentication accepted, as the stream words it.
    Success {
        message: String,
    },
    /// A refusal, such as failed authentication or a connection over the account's limit.
    Error {
        code: u16,
        message: String,
    },
    Subscription,
    Quote(StreamedQuote),
    Trade(StreamedTrade),
    Correction(StreamedCorrection),
    Cancel(StreamedCancel),
    Unread,
}

/// Each message of a frame in the order sent; a frame that is not an array of messages is refused whole.
pub fn read_frame(text: &str) -> Result<Vec<StreamMessage>, StreamError> {
    let messages: Vec<Wire> =
        serde_json::from_str(text).map_err(|error| StreamError::Malformed {
            reason: error.to_string(),
        })?;
    Ok(messages
        .into_iter()
        .map(|message| match message {
            Wire::Success { message } => StreamMessage::Success { message },
            Wire::Error { code, message } => StreamMessage::Error { code, message },
            Wire::Subscription {} => StreamMessage::Subscription,
            Wire::Quote { ticker, row } => {
                let mut refused = RefusedCasts::default();
                let tick = quote_tick(ticker, row, &mut refused);
                StreamMessage::Quote(StreamedQuote { tick, refused })
            }
            Wire::Trade { ticker, row } => StreamMessage::Trade(streamed_trade(ticker, row)),
            Wire::Correction {
                ticker,
                original,
                id,
                price,
                size,
                conditions,
                exchange,
                tape,
                timestamp,
            } => StreamMessage::Correction(StreamedCorrection {
                original,
                corrected: streamed_trade(
                    ticker.clone(),
                    WireTrade {
                        t: timestamp,
                        p: price,
                        s: size,
                        c: conditions,
                        x: exchange,
                        z: tape,
                        i: id,
                        u: None,
                    },
                ),
                ticker,
            }),
            Wire::Cancel {
                ticker,
                id,
                exchange,
                action,
                tape,
                timestamp,
            } => StreamMessage::Cancel(StreamedCancel {
                ticker,
                id,
                exchange,
                action,
                tape,
                timestamp: instant_of(timestamp.as_deref()),
            }),
            Wire::Unread => StreamMessage::Unread,
        })
        .collect())
}

/// Why the stream stopped or never started.
#[derive(Debug, thiserror::Error)]
pub enum StreamError {
    #[error("the socket failed: {0}")]
    Socket(Box<tokio_tungstenite::tungstenite::Error>),
    #[error("the stream refused with {code}: {message}")]
    Refused { code: u16, message: String },
    /// The handshake received a frame other than the one its step awaits.
    #[error("awaiting {awaiting}, received {received:?}")]
    Unexpected {
        awaiting: &'static str,
        received: Vec<StreamMessage>,
    },
    #[error("a frame did not read: {reason}")]
    Malformed { reason: String },
    #[error("the stream closed")]
    Closed,
    #[error("the handshake did not finish within {0:?}")]
    HandshakeTimedOut(Duration),
    /// No frame, not even the pong, arrived within one heartbeat of a ping, as a half-open connection leaves it.
    #[error("no frame arrived within {0:?} of a ping")]
    Silent(Duration),
}

impl From<tokio_tungstenite::tungstenite::Error> for StreamError {
    fn from(error: tokio_tungstenite::tungstenite::Error) -> Self {
        Self::Socket(Box::new(error))
    }
}

/// An authenticated connection to the SIP stream, subscribed to its symbols.
pub struct SipStream {
    socket: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
    /// Messages a handshake frame carried beside its reply, handed on by the first `next`.
    held: Vec<StreamMessage>,
    heartbeat: tokio::time::Interval,
    /// Whether a ping has gone unanswered by any frame.
    pinged: bool,
}

impl Alpaca {
    /// Connects to the SIP stream and subscribes to the quotes of `quotes` and the trades of `trades`, refused when the
    /// handshake takes longer than `HANDSHAKE_TIMEOUT`.
    // Alpaca allows one SIP connection per account, so a live probe or test during a session takes the trader's.
    pub async fn stream(
        &self,
        quotes: &[Symbol],
        trades: &[Symbol],
    ) -> Result<SipStream, StreamError> {
        tokio::time::timeout(HANDSHAKE_TIMEOUT, self.handshake(quotes, trades))
            .await
            .map_err(|_elapsed| StreamError::HandshakeTimedOut(HANDSHAKE_TIMEOUT))?
    }

    async fn handshake(
        &self,
        quotes: &[Symbol],
        trades: &[Symbol],
    ) -> Result<SipStream, StreamError> {
        let (socket, _) = tokio_tungstenite::connect_async(SIP_STREAM_URL).await?;
        let mut stream = SipStream::new(socket, HEARTBEAT);
        stream.await_reply("the connection", |message| {
            matches!(message, StreamMessage::Success { message } if message == "connected")
        })
        .await?;
        let authenticate = serde_json::json!({
            "action": "auth",
            "key": self.credentials.key_id.expose(),
            "secret": self.credentials.secret.expose(),
        });
        stream.send(&authenticate).await?;
        stream
            .await_reply("the authentication", |message| {
                matches!(message, StreamMessage::Success { message } if message == "authenticated")
            })
            .await?;
        let tickers = |symbols: &[Symbol]| -> Vec<String> {
            symbols
                .iter()
                .map(|symbol| symbol.as_str().to_string())
                .collect()
        };
        let subscribe = serde_json::json!({
            "action": "subscribe",
            "quotes": tickers(quotes),
            "trades": tickers(trades),
        });
        stream.send(&subscribe).await?;
        stream
            .await_reply("the subscription", |message| {
                matches!(message, StreamMessage::Subscription)
            })
            .await?;
        Ok(stream)
    }
}

impl SipStream {
    fn new(
        socket: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
        heartbeat: Duration,
    ) -> Self {
        let mut heartbeat =
            tokio::time::interval_at(tokio::time::Instant::now() + heartbeat, heartbeat);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        Self {
            socket,
            held: Vec::new(),
            heartbeat,
            pinged: false,
        }
    }

    /// The messages of the next frame carrying any; an error message from the stream is returned as its refusal, and a
    /// connection silent through a heartbeat after a ping as `Silent`.
    pub async fn next(&mut self) -> Result<Vec<StreamMessage>, StreamError> {
        match self.held.is_empty() {
            true => self.receive().await,
            false => Ok(std::mem::take(&mut self.held)),
        }
    }

    /// The messages of the next frame read from the socket, past any `held`.
    async fn receive(&mut self) -> Result<Vec<StreamMessage>, StreamError> {
        loop {
            // A frame already waiting is read before a due heartbeat, so a slow reader is not taken as a silent stream.
            let received = tokio::select! {
                biased;
                received = self.socket.next() => received,
                _ = self.heartbeat.tick() => {
                    match self.pinged {
                        true => return Err(StreamError::Silent(self.heartbeat.period())),
                        false => {
                            self.socket.send(Frame::Ping(Default::default())).await?;
                            self.pinged = true;
                            continue;
                        }
                    }
                }
            };
            self.pinged = false;
            let text = match received {
                None => return Err(StreamError::Closed),
                Some(frame) => match frame? {
                    Frame::Text(text) => text,
                    Frame::Close(_) => return Err(StreamError::Closed),
                    Frame::Binary(bytes) => {
                        return Err(StreamError::Malformed {
                            reason: format!("a binary frame of {} bytes", bytes.len()),
                        });
                    }
                    Frame::Ping(_) | Frame::Pong(_) | Frame::Frame(_) => continue,
                },
            };
            let messages = read_frame(text.as_str())?;
            let mut unread = false;
            for message in &messages {
                match message {
                    StreamMessage::Error { code, message } => {
                        return Err(StreamError::Refused {
                            code: *code,
                            message: message.clone(),
                        });
                    }
                    StreamMessage::Unread => unread = true,
                    StreamMessage::Success { .. }
                    | StreamMessage::Subscription
                    | StreamMessage::Quote(_)
                    | StreamMessage::Trade(_)
                    | StreamMessage::Correction(_)
                    | StreamMessage::Cancel(_) => {}
                }
            }
            // Logged whole, so a kind not read here shows the payload a reader would be typed against.
            if unread {
                tracing::warn!(frame = text.as_str(), "Stream message unread");
            }
            return Ok(messages);
        }
    }

    async fn send(&mut self, message: &serde_json::Value) -> Result<(), StreamError> {
        Ok(self.socket.send(Frame::text(message.to_string())).await?)
    }

    /// Reads the next frame, refused unless it holds the reply `expected` accepts; the frame's other messages are kept
    /// for `next` to hand on.
    async fn await_reply(
        &mut self,
        awaiting: &'static str,
        expected: impl Fn(&StreamMessage) -> bool,
    ) -> Result<(), StreamError> {
        let received = self.receive().await?;
        self.held.extend(past_reply(awaiting, received, expected)?);
        Ok(())
    }
}

/// The messages of a handshake frame other than the reply `expected` accepts, refused when it holds no such reply.
fn past_reply(
    awaiting: &'static str,
    received: Vec<StreamMessage>,
    expected: impl Fn(&StreamMessage) -> bool,
) -> Result<Vec<StreamMessage>, StreamError> {
    match received.iter().position(expected) {
        Some(reply) => {
            let mut rest = received;
            rest.remove(reply);
            Ok(rest)
        }
        None => Err(StreamError::Unexpected { awaiting, received }),
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};

    use super::*;
    use crate::common::market::ticks::Millionths;
    use crate::common::market::trade_bars::{ConditionLetter, Correction, Print, Tape};
    use crate::common::market::{Price, Shares};
    use crate::ingest::PrintOrigin;

    /// A synthetic frame shaped as the live stream sends one: a quote, a trade, a correction, a quote under a ticker
    /// that does not read, a crossed quote, a cancel and a trade with no tape.
    const FRAME: &str = r#"[
        {"T":"q","S":"ABC","bx":"V","bp":12.29,"bs":280,"ax":"Q","ap":12.33,"as":40,"c":["R"],"z":"C","t":"2026-10-07T16:40:08.837526736Z"},
        {"T":"t","S":"ABC","i":304931,"x":"D","p":12.3,"s":7,"c":["@","I"],"z":"C","t":"2026-10-07T16:40:08.695744094Z"},
        {"T":"c","S":"ABC","x":"D","oi":304931,"op":12.3,"os":7,"oc":["@"],"ci":304932,"cp":12.31,"cs":7,"cc":["@"],"z":"C","t":"2026-10-07T16:40:09Z"},
        {"T":"q","S":"abc","bx":"V","bp":1,"bs":1,"ax":"V","ap":2,"as":1,"c":["R"],"z":"C","t":"2026-10-07T16:40:09Z"},
        {"T":"q","S":"XYZ","bx":"V","bp":3,"bs":1,"ax":"V","ap":2,"as":1,"c":["R"],"z":"A","t":"2026-10-07T16:40:09Z"},
        {"T":"x","S":"ABC","i":304931,"x":"D","p":12.3,"s":7,"a":"C","z":"C","t":"2026-10-07T16:40:10Z"},
        {"T":"t","S":"ABC","i":304933,"x":"D","p":12.3,"s":7,"c":["@"],"t":"2026-10-07T16:40:11Z"}
    ]"#;

    fn instant(text: &str) -> DateTime<Utc> {
        text.parse().unwrap()
    }

    fn millionths(column: &'static str, scaled: i128) -> Option<Millionths> {
        Some(Millionths::from_scaled(column, scaled).unwrap())
    }

    /// Each message reads in order: a quote cast as the archive casts its REST row, a trade cast and read into the
    /// outcome its REST row would be, a correction and a cancel by the ids they name, and a trade REST would not have
    /// served refused for the bars with its cast kept.
    #[test]
    fn test_a_frame_reads_each_message_in_order() {
        let abc = Symbol::new("ABC").unwrap();
        let messages = read_frame(FRAME).unwrap();
        assert_eq!(messages.len(), 7);
        assert_eq!(
            messages[0],
            StreamMessage::Quote(StreamedQuote {
                tick: AlpacaQuoteTick {
                    ticker: "ABC".to_string(),
                    timestamp: Some(instant("2026-10-07T16:40:08.837526736Z")),
                    bid_price: millionths("bid_price", 12_290_000),
                    bid_size: millionths("bid_size", 280_000_000),
                    ask_price: millionths("ask_price", 12_330_000),
                    ask_size: millionths("ask_size", 40_000_000),
                    bid_exchange: Some("V".to_string()),
                    ask_exchange: Some("Q".to_string()),
                    conditions: Some(vec!["R".to_string()]),
                    tape: Some("C".to_string()),
                },
                refused: RefusedCasts::default(),
            })
        );
        let traded = AlpacaTradeTick {
            ticker: "ABC".to_string(),
            timestamp: Some(instant("2026-10-07T16:40:08.695744094Z")),
            price: millionths("price", 12_300_000),
            size: millionths("size", 7_000_000),
            conditions: Some(vec!["@".to_string(), "I".to_string()]),
            exchange: Some("D".to_string()),
            tape: Some("C".to_string()),
            id: Some(304_931),
            update: None,
        };
        assert_eq!(
            messages[1],
            StreamMessage::Trade(StreamedTrade {
                tick: traded,
                refused: RefusedCasts::default(),
                outcome: AlpacaTradeOutcome::Print {
                    print: Print::new(
                        abc.clone(),
                        instant("2026-10-07T16:40:08.695744094Z"),
                        Price::from_ticks(12_300_000).unwrap(),
                        Shares::whole(7).unwrap()
                    ),
                    tape: Tape::UnlistedTrading,
                    letters: vec![ConditionLetter::of('@'), ConditionLetter::of('I')],
                    correction: Correction::Stands,
                    origin: PrintOrigin {
                        exchange: Some("D".to_string()),
                        tape: "C".to_string(),
                        id: Some("304931".to_string()),
                    },
                },
            })
        );
        let StreamMessage::Correction(correction) = &messages[2] else {
            panic!("{:?}", messages[2]);
        };
        assert_eq!(correction.ticker, "ABC");
        assert_eq!(correction.original, Some(304_931));
        assert_eq!(correction.corrected.tick.id, Some(304_932));
        assert_eq!(
            correction.corrected.tick.price,
            millionths("price", 12_310_000)
        );
        assert!(matches!(
            &correction.corrected.outcome,
            AlpacaTradeOutcome::Print { print, correction: Correction::Stands, .. }
                if print.price() == Price::from_ticks(12_310_000).unwrap()
        ));
        assert!(matches!(&messages[3], StreamMessage::Quote(quote) if quote.tick.ticker == "abc"));
        assert!(matches!(&messages[4], StreamMessage::Quote(quote) if quote.tick.ticker == "XYZ"));
        assert_eq!(
            messages[5],
            StreamMessage::Cancel(StreamedCancel {
                ticker: "ABC".to_string(),
                id: Some(304_931),
                exchange: Some("D".to_string()),
                action: Some("C".to_string()),
                tape: Some("C".to_string()),
                timestamp: Some(instant("2026-10-07T16:40:10Z")),
            })
        );
        let StreamMessage::Trade(untaped) = &messages[6] else {
            panic!("{:?}", messages[6]);
        };
        assert_eq!(untaped.tick.tape, None);
        assert!(matches!(
            &untaped.outcome,
            AlpacaTradeOutcome::Refused(row) if *row.cause() == RowRefusal::Missing { field: "z" }
        ));
    }

    /// A trade read from the stream is read into the outcome the same row read from a REST page is, and cast as the
    /// page's row is cast.
    #[test]
    fn test_a_streamed_trade_reads_as_its_rest_row() {
        let row = r#""t":"2026-10-07T16:40:08.695744094Z","p":12.3,"s":7,"c":["@","I"],"z":"C","x":"D","i":304931,"u":"canceled""#;
        let page = format!(r#"{{"trades":{{"ABC":[{{{row}}}]}},"next_page_token":null}}"#);
        let (rest, _) =
            super::super::trade_page(&Symbol::new("ABC").unwrap(), page.as_bytes()).unwrap();
        let frame = format!(r#"[{{"T":"t","S":"ABC",{row}}}]"#);
        let StreamMessage::Trade(streamed) = &read_frame(&frame).unwrap()[0] else {
            panic!("not a trade");
        };
        assert_eq!(rest, std::slice::from_ref(&streamed.outcome));
        let cast = super::super::ticks::trade_ticks(page.as_bytes())
            .unwrap()
            .ticks;
        assert_eq!(cast, std::slice::from_ref(&streamed.tick));
    }

    /// A price past what millionths hold is kept absent and counted, on a streamed quote and trade as on a page's row.
    #[test]
    fn test_a_streamed_cast_refusal_is_counted() {
        let messages = read_frame(
            r#"[{"T":"q","S":"ABC","bp":1e300,"ap":12.33},{"T":"t","S":"ABC","p":1e300,"s":7}]"#,
        )
        .unwrap();
        let counted: Vec<(bool, Vec<(String, u64)>)> = messages
            .iter()
            .map(|message| match message {
                StreamMessage::Quote(quote) => (
                    quote.tick.bid_price.is_none(),
                    quote.refused.counts().clone().into_iter().collect(),
                ),
                StreamMessage::Trade(trade) => (
                    trade.tick.price.is_none(),
                    trade.refused.counts().clone().into_iter().collect(),
                ),
                other @ (StreamMessage::Success { .. }
                | StreamMessage::Error { .. }
                | StreamMessage::Subscription
                | StreamMessage::Correction(_)
                | StreamMessage::Cancel(_)
                | StreamMessage::Unread) => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(
            counted,
            [
                (true, vec![("bid_price".to_string(), 1)]),
                (true, vec![("price".to_string(), 1)]),
            ]
        );
    }

    /// The handshake's replies read as the live stream words them, a refusal with its code.
    #[test]
    fn test_the_handshake_replies_read_as_sent() {
        assert_eq!(
            read_frame(r#"[{"T":"success","msg":"authenticated"}]"#).unwrap(),
            [StreamMessage::Success {
                message: "authenticated".to_string()
            }]
        );
        assert_eq!(
            read_frame(r#"[{"T":"error","code":402,"msg":"auth failed"}]"#).unwrap(),
            [StreamMessage::Error {
                code: 402,
                message: "auth failed".to_string()
            }]
        );
        assert_eq!(
            read_frame(
                r#"[{"T":"subscription","trades":[],"quotes":["ABC"],"corrections":[],"cancelErrors":[]}]"#
            )
            .unwrap(),
            [StreamMessage::Subscription]
        );
    }

    /// A handshake reply batched with other messages is accepted, those messages kept in order, and a frame without the
    /// reply is refused.
    #[test]
    fn test_a_reply_batched_with_quotes_is_accepted_and_the_quotes_kept() {
        let subscribed = |message: &StreamMessage| matches!(message, StreamMessage::Subscription);
        let batched = read_frame(&format!(
            r#"[{{"T":"subscription","quotes":["ABC"]}},{},{}]"#,
            r#"{"T":"q","S":"ABC","bx":"V","bp":1,"bs":1,"ax":"V","ap":2,"as":1,"c":["R"],"z":"C","t":"2026-10-07T16:40:09Z"}"#,
            r#"{"T":"q","S":"ABC","bx":"V","bp":1,"bs":2,"ax":"V","ap":2,"as":1,"c":["R"],"z":"C","t":"2026-10-07T16:40:10Z"}"#,
        ))
        .unwrap();
        assert_eq!(batched.len(), 3);
        assert_eq!(
            past_reply("the subscription", batched.clone(), subscribed).unwrap(),
            batched[1..]
        );
        assert_eq!(
            past_reply("the subscription", batched[..1].to_vec(), subscribed).unwrap(),
            []
        );
        assert!(matches!(
            past_reply("the subscription", batched[1..].to_vec(), subscribed),
            Err(StreamError::Unexpected { awaiting: "the subscription", received }) if received.len() == 2
        ));
    }

    /// A connection to a local server that answers the handshake and then reads frames only when `answers_pings`.
    async fn local_stream(answers_pings: bool) -> SipStream {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (connection, _) = listener.accept().await.unwrap();
            let mut server = tokio_tungstenite::accept_async(connection).await.unwrap();
            // Reading is what answers a ping, so a server that never reads is a half-open connection's far end.
            match answers_pings {
                true => while let Some(Ok(_)) = server.next().await {},
                false => std::future::pending::<()>().await,
            }
        });
        let (socket, _) = tokio_tungstenite::connect_async(format!("ws://{address}"))
            .await
            .unwrap();
        SipStream::new(socket, Duration::from_millis(50))
    }

    /// A message batched with an early handshake reply waits behind the later replies, which are still read in turn.
    #[tokio::test]
    async fn test_a_message_batched_with_an_early_reply_waits_for_the_handshake() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (connection, _) = listener.accept().await.unwrap();
            let mut server = tokio_tungstenite::accept_async(connection).await.unwrap();
            for frame in [
                r#"[{"T":"success","msg":"connected"},{"T":"subscription"}]"#,
                r#"[{"T":"success","msg":"authenticated"}]"#,
            ] {
                server.send(Frame::text(frame)).await.unwrap();
            }
            while let Some(Ok(_)) = server.next().await {}
        });
        let (socket, _) = tokio_tungstenite::connect_async(format!("ws://{address}"))
            .await
            .unwrap();
        let mut stream = SipStream::new(socket, Duration::from_secs(5));
        let success = |expected: &'static str| move |message: &StreamMessage| matches!(message, StreamMessage::Success { message } if message == expected);
        stream
            .await_reply("the connection", success("connected"))
            .await
            .unwrap();
        stream
            .await_reply("the authentication", success("authenticated"))
            .await
            .unwrap();
        assert!(matches!(
            stream.next().await.unwrap().as_slice(),
            [StreamMessage::Subscription]
        ));
    }

    /// A connection whose far end stops answering is reported silent within two heartbeats rather than read forever.
    #[tokio::test]
    async fn test_a_connection_that_stops_answering_is_silent() {
        let mut stream = local_stream(false).await;
        let read = tokio::time::timeout(Duration::from_secs(5), stream.next()).await;
        assert!(
            matches!(read, Ok(Err(StreamError::Silent(heartbeat))) if heartbeat == Duration::from_millis(50)),
            "{read:?}"
        );
    }

    /// A connection that answers its pings but sends nothing, as a quiet symbol's would, stays open.
    #[tokio::test]
    async fn test_a_quiet_connection_that_answers_pings_stays_open() {
        let mut stream = local_stream(true).await;
        let read = tokio::time::timeout(Duration::from_millis(500), stream.next()).await;
        assert!(read.is_err(), "{read:?}");
    }

    /// A frame that is not an array of whole messages is refused whole rather than read in part, while a quote
    /// missing its fields is cast with them absent, as a page's row is.
    #[test]
    fn test_a_frame_that_is_not_an_array_is_malformed() {
        for frame in [r#"{"T":"q"}"#, "[{", r#"[{"T":"q"}]"#] {
            assert!(
                matches!(read_frame(frame), Err(StreamError::Malformed { .. })),
                "{frame}"
            );
        }
        assert!(matches!(
            &read_frame(r#"[{"T":"q","S":"ABC"}]"#).unwrap()[..],
            [StreamMessage::Quote(quote)] if quote.tick.timestamp.is_none() && quote.tick.bid_price.is_none()
        ));
    }

    /// Opens the SIP stream on the paper keys and reads quotes of a liquid name; places no order.
    #[tokio::test]
    #[ignore = "opens Alpaca's SIP stream during market hours; run deliberately under secretspec"]
    async fn live_the_sip_stream_sends_quotes() {
        let alpaca = Alpaca::from_environment(reqwest::Client::new()).unwrap();
        let spy = Symbol::new("SPY").unwrap();
        let mut stream = alpaca
            .stream(std::slice::from_ref(&spy), &[])
            .await
            .unwrap();
        let mut quotes = 0;
        while quotes < 10 {
            let messages = tokio::time::timeout(std::time::Duration::from_secs(30), stream.next())
                .await
                .unwrap()
                .unwrap();
            for message in messages {
                match message {
                    StreamMessage::Quote(quote) => {
                        assert_eq!(quote.tick.ticker, spy.as_str());
                        quotes += 1;
                    }
                    other @ (StreamMessage::Success { .. }
                    | StreamMessage::Error { .. }
                    | StreamMessage::Subscription
                    | StreamMessage::Trade(_)
                    | StreamMessage::Correction(_)
                    | StreamMessage::Cancel(_)
                    | StreamMessage::Unread) => panic!("{other:?}"),
                }
            }
        }
    }
}
