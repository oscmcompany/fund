//! One session's cleaned quotes in scratch read as the fold's events: the provider's spelling decoded here rather than
//! in SQL, the members' rows inside the session kept, and each instant's updates in the order the event table numbers
//! them.

use std::collections::BTreeMap;

use arrow_array::{Array, Decimal128Array, RecordBatch, StringArray, TimestampNanosecondArray};
use arrow_schema::DataType;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::statistics::Statistics;

use super::depth::Refusals;
use crate::common::fold::event::{QuoteSides, QuoteUpdate};
use crate::common::fold::{FoldEvent, Members};
use crate::common::market::{Price, Shares, Symbol};
use crate::common::storage::{ObjectKey, TickKey, TickKind, TickProvider};
use crate::common::time::calendar::TradingSession;
use crate::storage::{Bucket, BucketError};

/// The scale of the cleaned ticks' decimals: millionths, which a `Price`'s ticks and a `Shares`' units also count.
const DECIMAL_SCALE: i8 = 6;

/// The quote columns every provider spells alike, in the order an instant's updates are put in.
const SIDES: [&str; 4] = ["bid_price", "ask_price", "bid_size", "ask_size"];

/// The columns a provider's cleaned quotes stamp each row in: the SIP's, and the participant's where it is kept.
fn stamps(provider: TickProvider) -> (&'static str, Option<&'static str>) {
    match provider {
        TickProvider::Massive => ("sip_timestamp", Some("participant_timestamp")),
        TickProvider::Alpaca => ("timestamp", None),
    }
}

/// Why a session's tape was not read, with the column or row at fault.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TapeRefusal {
    #[error(transparent)]
    Bucket(#[from] BucketError),
    #[error("no cleaned ticks are stored at {path}")]
    Absent { path: String },
    #[error("the file is not readable Parquet: {reason}")]
    Parquet { reason: String },
    #[error("the column `{name}` is absent or holds {found}, not {expected}")]
    Column {
        name: String,
        expected: &'static str,
        found: String,
    },
}

fn parquet(error: impl std::fmt::Display) -> TapeRefusal {
    TapeRefusal::Parquet {
        reason: error.to_string(),
    }
}

/// Why a member's row was not read as an event, with the row's values at fault.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RowRefusal {
    #[error("a row of {symbol} has no SIP stamp")]
    NoSipStamp { symbol: Symbol },
    #[error("a row of {symbol} known at {known_at} has no size in `{column}`")]
    NoSize {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        column: &'static str,
    },
}

/// A participant stamp the tape could not take as the venue's, so the SIP's stamp stands in for it, with the stamp as
/// read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StampRepaired {
    Absent {
        symbol: Symbol,
        known_at: DateTime<Utc>,
    },
    Zero {
        symbol: Symbol,
        known_at: DateTime<Utc>,
    },
    AfterSip {
        symbol: Symbol,
        known_at: DateTime<Utc>,
        participant: DateTime<Utc>,
    },
}

/// The repaired stamps, counted per cause with the first of each.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct StampRepairs {
    absent: Refusals<StampRepaired>,
    zero: Refusals<StampRepaired>,
    after_sip: Refusals<StampRepaired>,
}

impl StampRepairs {
    fn note(&mut self, repaired: StampRepaired) {
        match repaired {
            StampRepaired::Absent { .. } => self.absent.note(repaired),
            StampRepaired::Zero { .. } => self.zero.note(repaired),
            StampRepaired::AfterSip { .. } => self.after_sip.note(repaired),
        }
    }

    pub fn absent(&self) -> &Refusals<StampRepaired> {
        &self.absent
    }

    pub fn zero(&self) -> &Refusals<StampRepaired> {
        &self.zero
    }

    pub fn after_sip(&self) -> &Refusals<StampRepaired> {
        &self.after_sip
    }
}

/// Whether a session tape carries only quotes or a full merged event stream with prints.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TapeContents {
    QuotesOnly,
    Complete,
}

/// A session's events in fold order, ending with a `Clock` at the close, and the rows refused as events.
#[derive(Debug, Clone, PartialEq)]
pub struct SessionTape {
    events: Vec<FoldEvent>,
    contents: TapeContents,
    refused: Refusals<RowRefusal>,
    repaired: StampRepairs,
}

impl SessionTape {
    /// A tape built directly from fold events, as synthetic recovery and tests pass to `walk`.
    pub fn from_events(events: Vec<FoldEvent>) -> Self {
        Self {
            events,
            contents: TapeContents::Complete,
            refused: Refusals::default(),
            repaired: StampRepairs::default(),
        }
    }

    pub fn contents(&self) -> TapeContents {
        self.contents
    }

    pub fn events(&self) -> &[FoldEvent] {
        &self.events
    }

    pub fn refused(&self) -> &Refusals<RowRefusal> {
        &self.refused
    }

    pub fn repaired(&self) -> &StampRepairs {
        &self.repaired
    }
}

/// `provider`'s cleaned quotes of `members` over `session`, read from scratch.
pub async fn session_tape(
    scratch: &Bucket,
    provider: TickProvider,
    session: &TradingSession,
    members: &Members,
) -> Result<SessionTape, TapeRefusal> {
    let key = TickKey::new(TickKind::Quotes, provider, session.date());
    let file = scratch
        .get(&key)
        .await?
        .ok_or_else(|| TapeRefusal::Absent { path: key.path() })?;
    quote_tape(Bytes::from(file), provider, session, members)
}

/// A column of `batch` downcast to `T`, refused by name when absent or of another type.
fn typed<'a, T: Array + 'static>(
    batch: &'a RecordBatch,
    name: &str,
    expected: &'static str,
) -> Result<&'a T, TapeRefusal> {
    let refused = |found: String| TapeRefusal::Column {
        name: name.into(),
        expected,
        found,
    };
    let array = batch
        .column_by_name(name)
        .ok_or_else(|| refused("nothing".into()))?;
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| refused(array.data_type().to_string()))
}

/// A decimal column counted in millionths.
fn millionths<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Decimal128Array, TapeRefusal> {
    let expected = "a decimal of six places";
    let array = typed::<Decimal128Array>(batch, name, expected)?;
    if !matches!(array.data_type(), DataType::Decimal128(_, DECIMAL_SCALE)) {
        return Err(TapeRefusal::Column {
            name: name.into(),
            expected,
            found: array.data_type().to_string(),
        });
    }
    Ok(array)
}

/// Whether ticker statistics may hold one of `names`: only an exact max and a min can bound a group out.
fn may_hold(statistics: Option<&Statistics>, names: &BTreeMap<&str, &Symbol>) -> bool {
    let bounds = statistics
        .filter(|each| each.max_is_exact())
        .and_then(|each| each.min_bytes_opt().zip(each.max_bytes_opt()));
    match bounds {
        Some((least, most)) => names
            .keys()
            .any(|name| (least..=most).contains(&name.as_bytes())),
        None => true,
    }
}

/// The row groups whose ticker statistics may hold a member.
fn holding(metadata: &ParquetMetaData, names: &BTreeMap<&str, &Symbol>) -> Vec<usize> {
    let ticker = metadata
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|column| column.path().string() == "ticker");
    (0..metadata.num_row_groups())
        .filter(|group| {
            let statistics =
                ticker.and_then(|column| metadata.row_group(*group).column(column).statistics());
            may_hold(statistics, names)
        })
        .collect()
}

/// The participant's stamp as a row holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ParticipantStamp {
    /// The provider keeps none, so the SIP's stamp is the venue's.
    NotKept,
    Read(Option<DateTime<Utc>>),
}

/// A member's quote as read, each side's raw millionths kept to order an instant's updates.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct QuoteRow<'a> {
    known_at: DateTime<Utc>,
    symbol: &'a Symbol,
    sides: [Option<i128>; 4],
    participant: ParticipantStamp,
}

impl QuoteRow<'_> {
    /// The venue's stamp: the participant's where it is usable, else the SIP's, with the repair made.
    fn venue_time(&self) -> (DateTime<Utc>, Option<StampRepaired>) {
        let (symbol, known_at) = (self.symbol, self.known_at);
        match self.participant {
            ParticipantStamp::NotKept => (known_at, None),
            ParticipantStamp::Read(None) => (
                known_at,
                Some(StampRepaired::Absent {
                    symbol: symbol.clone(),
                    known_at,
                }),
            ),
            ParticipantStamp::Read(Some(participant)) if participant == DateTime::UNIX_EPOCH => (
                known_at,
                Some(StampRepaired::Zero {
                    symbol: symbol.clone(),
                    known_at,
                }),
            ),
            ParticipantStamp::Read(Some(participant)) if participant > known_at => (
                known_at,
                Some(StampRepaired::AfterSip {
                    symbol: symbol.clone(),
                    known_at,
                    participant,
                }),
            ),
            ParticipantStamp::Read(Some(participant)) => (participant, None),
        }
    }

    /// The row as an update, its sides classified as live classifies them, with any repair of its venue stamp.
    fn update(self) -> Result<(QuoteUpdate, Option<StampRepaired>), RowRefusal> {
        let [bid, ask, bid_size, ask_size] = self.sides;
        let sized = |raw, column| {
            size(raw).ok_or_else(|| RowRefusal::NoSize {
                symbol: self.symbol.clone(),
                known_at: self.known_at,
                column,
            })
        };
        let sides = QuoteSides::of(
            price(bid),
            price(ask),
            sized(bid_size, SIDES[2])?,
            sized(ask_size, SIDES[3])?,
        );
        let (venue_time, repaired) = self.venue_time();
        let update = QuoteUpdate::new(self.symbol.clone(), self.known_at, venue_time, sides)
            .expect("a venue stamp after the SIP's is repaired to it");
        Ok((update, repaired))
    }
}

/// A side's price, absent where the row holds none or one no `Price` can be, zero and negative included.
fn price(raw: Option<i128>) -> Option<Price> {
    raw.and_then(|raw| i64::try_from(raw).ok())
        .and_then(|ticks| Price::from_ticks(ticks).ok())
}

/// A side's size as quoted, zero included, absent where the row holds none or a negative one.
fn size(raw: Option<i128>) -> Option<Shares> {
    raw.and_then(|raw| u64::try_from(raw).ok())
        .map(Shares::from_units)
}

/// The quotes of `members` stamped inside `session`'s hours, from a cleaned quotes file in `provider`'s spelling, each
/// known at the SIP's stamp and stamped by the venue at the participant's where one is kept and usable (else the
/// SIP's), an instant's updates in the event table's order (bid, ask, bid size, ask size), closed by a `Clock` at the
/// close.
pub fn quote_tape(
    file: Bytes,
    provider: TickProvider,
    session: &TradingSession,
    members: &Members,
) -> Result<SessionTape, TapeRefusal> {
    let names: BTreeMap<&str, &Symbol> = members
        .names()
        .map(|symbol| (symbol.as_str(), symbol))
        .collect();
    let (known_at_column, participant) = stamps(provider);
    let builder = ParquetRecordBatchReaderBuilder::try_new(file).map_err(parquet)?;
    let groups = holding(builder.metadata(), &names);
    let columns = ["ticker", known_at_column]
        .into_iter()
        .chain(participant)
        .chain(SIDES);
    let mask = ProjectionMask::columns(builder.parquet_schema(), columns);
    let reader = builder
        .with_row_groups(groups)
        .with_projection(mask)
        .build()
        .map_err(parquet)?;
    let (open, close) = session.hours();
    let mut rows = Vec::new();
    let mut refused = Refusals::default();
    for batch in reader {
        let batch = batch.map_err(parquet)?;
        let tickers = typed::<StringArray>(&batch, "ticker", "a string")?;
        let known = typed::<TimestampNanosecondArray>(&batch, known_at_column, "a timestamp")?;
        let venue = participant
            .map(|name| typed::<TimestampNanosecondArray>(&batch, name, "a timestamp"))
            .transpose()?;
        let sides = [
            millionths(&batch, SIDES[0])?,
            millionths(&batch, SIDES[1])?,
            millionths(&batch, SIDES[2])?,
            millionths(&batch, SIDES[3])?,
        ];
        let at = |array: &TimestampNanosecondArray, row: usize| {
            array
                .is_valid(row)
                .then(|| DateTime::from_timestamp_nanos(array.value(row)))
        };
        for row in 0..batch.num_rows() {
            let member = tickers
                .is_valid(row)
                .then(|| tickers.value(row))
                .and_then(|ticker| names.get(ticker).copied());
            let Some(symbol) = member else {
                continue;
            };
            let Some(known_at) = at(known, row) else {
                refused.note(RowRefusal::NoSipStamp {
                    symbol: symbol.clone(),
                });
                continue;
            };
            if known_at < open || known_at >= close {
                continue;
            }
            rows.push(QuoteRow {
                known_at,
                symbol,
                sides: sides.map(|array| array.is_valid(row).then(|| array.value(row))),
                participant: venue.map_or(ParticipantStamp::NotKept, |venue| {
                    ParticipantStamp::Read(at(venue, row))
                }),
            });
        }
    }
    rows.sort_unstable();
    let mut tape = SessionTape {
        events: Vec::with_capacity(rows.len() + 1),
        contents: TapeContents::QuotesOnly,
        refused,
        repaired: StampRepairs::default(),
    };
    for row in rows {
        match row.update() {
            Ok((update, repaired)) => {
                tape.events.push(FoldEvent::Quote(update));
                if let Some(repaired) = repaired {
                    tape.repaired.note(repaired);
                }
            }
            Err(refusal) => tape.refused.note(refusal),
        }
    }
    tape.events.push(FoldEvent::Clock(close));
    Ok(tape)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::num::NonZeroU16;
    use std::sync::Arc;

    use arrow_array::ArrayRef;
    use arrow_schema::{Field, Schema, TimeUnit};
    use chrono::{NaiveDate, NaiveTime, TimeDelta, TimeZone};
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::properties::WriterProperties;

    use super::*;
    use parquet::data_type::ByteArray;
    use parquet::file::statistics::ValueStatistics;

    use crate::common::fold::EventFold;
    use crate::common::fold::context::{SessionContext, weekdays_before};
    use crate::common::fold::market::market_set;
    use crate::common::fold::timing::{EntryWindow, KnownAtSource, PointInTime, ReadDelay};
    use crate::common::laboratory::forward::Horizon;
    use crate::common::market::industry::Industry;
    use crate::common::order::DecisionQuote;
    use crate::common::time::SessionDate;

    /// 2026-03-02, 09:30 to 16:00 Eastern, which is 14:30 to 21:00 UTC.
    fn session() -> TradingSession {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let at = |hour, minute| NaiveTime::from_hms_opt(hour, minute, 0).unwrap();
        TradingSession::new(date, at(9, 30), at(16, 0)).unwrap()
    }

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// AAA and BBB traded, ranked in order with no daily closes, and the market set.
    fn members() -> Members {
        let contexts = (1..).zip(["AAA", "BBB"]).map(|(rank, raw)| {
            SessionContext::new(
                &weekdays_before(session().date()),
                &symbol(raw),
                NonZeroU16::new(rank).unwrap(),
                Industry::Other,
                &BTreeMap::new(),
                &BTreeMap::new(),
            )
            .unwrap()
        });
        Members::new(contexts, market_set(&["AAA", "BBB"]))
    }

    /// A cleaned quote row: ticker, SIP and participant milliseconds after the open, and bid, ask and sizes in cents
    /// and whole shares, scaled to millionths as the file stores them.
    pub(crate) type Row = (&'static str, Option<i64>, Option<i64>, [Option<i64>; 4]);

    /// The milliseconds after the open a stored stamp of zero nanoseconds lies at, 2026-03-02 14:30 UTC before 1970.
    const ZERO_STAMP: i64 = -1_772_461_800_000;

    /// `rows` in `provider`'s spelling with its decimals at `scale` places, zstd-compressed in row groups of two.
    pub(crate) fn file(provider: TickProvider, rows: &[Row], scale: i8) -> Bytes {
        let (known_at_column, participant) = match provider {
            TickProvider::Massive => ("sip_timestamp", Some("participant_timestamp")),
            TickProvider::Alpaca => ("timestamp", None),
        };
        let nanoseconds = |milliseconds: i64| instant(milliseconds).timestamp_nanos_opt().unwrap();
        let timestamps = |values: Vec<Option<i64>>| -> ArrayRef {
            Arc::new(TimestampNanosecondArray::from(values))
        };
        let mut fields = vec![
            Field::new("ticker", DataType::Utf8, true),
            Field::new(
                known_at_column,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ),
            Field::new("conditions", DataType::Utf8, true),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(
                rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            )),
            timestamps(rows.iter().map(|row| row.1.map(nanoseconds)).collect()),
            Arc::new(StringArray::from(vec!["R"; rows.len()])),
        ];
        if let Some(participant) = participant {
            fields.push(Field::new(
                participant,
                DataType::Timestamp(TimeUnit::Nanosecond, None),
                true,
            ));
            columns.push(timestamps(
                rows.iter().map(|row| row.2.map(nanoseconds)).collect(),
            ));
        }
        for (index, (name, precision, per_unit)) in [
            ("bid_price", 18, 10_000),
            ("ask_price", 18, 10_000),
            ("bid_size", 20, 1_000_000),
            ("ask_size", 20, 1_000_000),
        ]
        .into_iter()
        .enumerate()
        {
            let scaled = rows
                .iter()
                .map(|row| row.3[index].map(|value| i128::from(value * per_unit)));
            fields.push(Field::new(
                name,
                DataType::Decimal128(precision, scale),
                true,
            ));
            columns.push(Arc::new(
                Decimal128Array::from(scaled.collect::<Vec<_>>())
                    .with_precision_and_scale(precision, scale)
                    .unwrap(),
            ));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(ZstdLevel::default()))
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut writer =
            ArrowWriter::try_new(Vec::new(), batch.schema(), Some(properties)).unwrap();
        writer.write(&batch).unwrap();
        Bytes::from(writer.into_inner().unwrap())
    }

    fn quote(raw: &str, known_at: i64, venue_time: i64, sides: QuoteSides) -> FoldEvent {
        FoldEvent::Quote(
            QuoteUpdate::new(symbol(raw), instant(known_at), instant(venue_time), sides).unwrap(),
        )
    }

    fn cents(cents: i64) -> Price {
        Price::from_ticks(cents * 10_000).unwrap()
    }

    fn two_sided(bid: i64, ask: i64, bid_size: u64, ask_size: u64) -> QuoteSides {
        let sides = QuoteSides::of(
            Some(cents(bid)),
            Some(cents(ask)),
            Shares::from_units(bid_size * 1_000_000),
            Shares::from_units(ask_size * 1_000_000),
        );
        assert!(matches!(sides, QuoteSides::TwoSided(_)), "{sides:?}");
        sides
    }

    fn crossed(bid: i64, ask: i64, bid_size: u64, ask_size: u64) -> QuoteSides {
        let sides = QuoteSides::of(
            Some(cents(bid)),
            Some(cents(ask)),
            Shares::from_units(bid_size * 1_000_000),
            Shares::from_units(ask_size * 1_000_000),
        );
        assert!(matches!(sides, QuoteSides::Crossed(_)), "{sides:?}");
        sides
    }

    #[test]
    fn test_massive_quotes_become_the_members_events_in_the_event_tables_order() {
        let rows: [Row; 17] = [
            // At the open, so inside the session.
            (
                "AAA",
                Some(0),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            // An instant's three updates, stored out of order: the event table numbers them by bid, then ask.
            (
                "AAA",
                Some(1_000),
                Some(999),
                [Some(1001), Some(1003), Some(100), Some(200)],
            ),
            (
                "AAA",
                Some(1_000),
                Some(999),
                [Some(1000), Some(1003), Some(100), Some(200)],
            ),
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1000), Some(1002), Some(300), Some(200)],
            ),
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1000), Some(1002), Some(100), Some(200)],
            ),
            (
                "BBB",
                Some(500),
                Some(400),
                [Some(2000), Some(2000), Some(100), Some(100)],
            ),
            (
                "BBB",
                Some(2_000),
                None,
                [Some(0), Some(2001), Some(100), Some(100)],
            ),
            (
                "BBB",
                Some(2_000),
                None,
                [Some(2000), Some(2001), Some(100), Some(0)],
            ),
            // Crossed with a zero size, which stays crossed.
            (
                "BBB",
                Some(3_000),
                None,
                [Some(2005), Some(2004), Some(0), Some(100)],
            ),
            (
                "SPY",
                Some(1_000),
                None,
                [Some(50_000), None, Some(100), Some(100)],
            ),
            (
                "ZZZ",
                Some(1_000),
                None,
                [Some(100), Some(101), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(-1),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(23_400_000),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            // Stamped by the participant after the SIP, so the SIP's stamp stands for the venue's.
            (
                "AAA",
                Some(4_000),
                Some(4_001),
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            // No ask size, so refused.
            (
                "AAA",
                Some(5_000),
                None,
                [Some(1000), Some(1001), Some(100), None],
            ),
            // A participant stamp of zero, which the SIP's stamp also replaces.
            (
                "AAA",
                Some(6_000),
                Some(ZERO_STAMP),
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
            // No SIP stamp, so refused.
            (
                "BBB",
                None,
                Some(6_000),
                [Some(2000), Some(2001), Some(100), Some(100)],
            ),
        ];
        let tape = quote_tape(
            file(TickProvider::Massive, &rows, 6),
            TickProvider::Massive,
            &session(),
            &members(),
        )
        .unwrap();
        assert_eq!(
            tape.events(),
            [
                quote("AAA", 0, 0, two_sided(1000, 1001, 100, 100)),
                quote("BBB", 500, 400, two_sided(2000, 2000, 100, 100)),
                quote("AAA", 1_000, 1_000, two_sided(1000, 1002, 100, 200)),
                quote("AAA", 1_000, 1_000, two_sided(1000, 1002, 300, 200)),
                quote("AAA", 1_000, 999, two_sided(1000, 1003, 100, 200)),
                quote("AAA", 1_000, 999, two_sided(1001, 1003, 100, 200)),
                quote("SPY", 1_000, 1_000, QuoteSides::OneSided),
                quote("BBB", 2_000, 2_000, QuoteSides::OneSided),
                quote("BBB", 2_000, 2_000, two_sided(2000, 2001, 100, 0)),
                quote("BBB", 3_000, 3_000, crossed(2005, 2004, 0, 100)),
                quote("AAA", 4_000, 4_000, two_sided(1000, 1001, 100, 100)),
                quote("AAA", 6_000, 6_000, two_sided(1000, 1001, 100, 100)),
                FoldEvent::Clock(instant(23_400_000)),
            ]
        );
        assert_eq!(tape.refused().count(), 2);
        assert_eq!(
            tape.refused().first(),
            Some(&RowRefusal::NoSipStamp {
                symbol: symbol("BBB")
            })
        );
        // The seven kept Massive rows with no participant stamp, the stamp after the SIP's and the zero one.
        let repaired = tape.repaired();
        assert_eq!(
            [repaired.absent(), repaired.zero(), repaired.after_sip()].map(Refusals::count),
            [7, 1, 1]
        );
        assert_eq!(
            repaired.absent().first(),
            Some(&StampRepaired::Absent {
                symbol: symbol("AAA"),
                known_at: instant(0)
            })
        );
    }

    #[test]
    fn test_alpaca_quotes_are_known_and_stamped_at_the_sip() {
        let rows: [Row; 2] = [
            (
                "BBB",
                Some(2_000),
                None,
                [Some(2000), Some(2001), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(2_000),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            ),
        ];
        let tape = quote_tape(
            file(TickProvider::Alpaca, &rows, 6),
            TickProvider::Alpaca,
            &session(),
            &members(),
        )
        .unwrap();
        assert_eq!(
            tape.events(),
            [
                quote("AAA", 2_000, 2_000, two_sided(1000, 1001, 100, 100)),
                quote("BBB", 2_000, 2_000, two_sided(2000, 2001, 100, 100)),
                FoldEvent::Clock(instant(23_400_000)),
            ]
        );
        assert_eq!(tape.refused().count(), 0);
        let repaired = tape.repaired();
        assert_eq!(
            [repaired.absent(), repaired.zero(), repaired.after_sip()].map(Refusals::count),
            [0, 0, 0]
        );
    }

    #[test]
    fn test_each_unusable_participant_stamp_is_tallied_by_its_cause() {
        let tally = |participant, sizes: [Option<i64>; 2]| {
            let row: Row = (
                "AAA",
                Some(2_000),
                participant,
                [Some(1000), Some(1001), sizes[0], sizes[1]],
            );
            quote_tape(
                file(TickProvider::Massive, &[row], 6),
                TickProvider::Massive,
                &session(),
                &members(),
            )
            .unwrap()
        };
        let usable = [Some(100), Some(200)];
        // The first repair under each cause: absent, zero, after the SIP's.
        let kept = |tape: &SessionTape| {
            let repaired = tape.repaired();
            [repaired.absent(), repaired.zero(), repaired.after_sip()]
                .map(|tally| tally.first().cloned())
        };
        assert_eq!(kept(&tally(Some(1_999), usable)), [None, None, None]);
        assert_eq!(
            kept(&tally(None, usable)),
            [
                Some(StampRepaired::Absent {
                    symbol: symbol("AAA"),
                    known_at: instant(2_000)
                }),
                None,
                None
            ]
        );
        assert_eq!(
            kept(&tally(Some(ZERO_STAMP), usable)),
            [
                None,
                Some(StampRepaired::Zero {
                    symbol: symbol("AAA"),
                    known_at: instant(2_000)
                }),
                None
            ]
        );
        assert_eq!(
            kept(&tally(Some(2_001), usable)),
            [
                None,
                None,
                Some(StampRepaired::AfterSip {
                    symbol: symbol("AAA"),
                    known_at: instant(2_000),
                    participant: instant(2_001)
                })
            ]
        );
        let negative = tally(Some(1_999), [Some(100), Some(-200)]);
        assert_eq!(negative.events(), [FoldEvent::Clock(instant(23_400_000))]);
        assert_eq!(
            negative.refused().first(),
            Some(&RowRefusal::NoSize {
                symbol: symbol("AAA"),
                known_at: instant(2_000),
                column: "ask_size"
            })
        );
    }

    #[test]
    fn test_a_file_of_another_spelling_or_scale_is_refused_by_column() {
        let rows: [Row; 1] = [(
            "AAA",
            Some(2_000),
            None,
            [Some(1000), Some(1001), Some(100), Some(100)],
        )];
        assert_eq!(
            quote_tape(
                file(TickProvider::Massive, &rows, 4),
                TickProvider::Massive,
                &session(),
                &members()
            ),
            Err(TapeRefusal::Column {
                name: "bid_price".into(),
                expected: "a decimal of six places",
                found: "Decimal128(18, 4)".into()
            })
        );
        assert_eq!(
            quote_tape(
                file(TickProvider::Alpaca, &rows, 6),
                TickProvider::Massive,
                &session(),
                &members()
            ),
            Err(TapeRefusal::Column {
                name: "sip_timestamp".into(),
                expected: "a timestamp",
                found: "nothing".into()
            })
        );
    }

    #[test]
    fn test_only_row_groups_whose_tickers_may_hold_a_member_are_read() {
        let row = |ticker| {
            (
                ticker,
                Some(2_000),
                None,
                [Some(1000), Some(1001), Some(100), Some(100)],
            )
        };
        let rows: [Row; 6] = [
            row("AAA"),
            row("AAB"),
            row("ABC"),
            row("ABD"),
            row("BBB"),
            row("QQQ"),
        ];
        let bytes = file(TickProvider::Massive, &rows, 6);
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
        let members = members();
        let names: BTreeMap<&str, &Symbol> = members
            .names()
            .map(|symbol| (symbol.as_str(), symbol))
            .collect();
        assert_eq!(holding(builder.metadata(), &names), vec![0, 2]);
    }

    /// The event table's SQL drops a locked or crossed quote, and the fold holds both, so where one sorts last at its
    /// instant the fold's read differs from the SQL's `quote_states`, which keeps the update before it: a declared
    /// parity difference, so a parity check joins on (ticker, instant), never on the quote number.
    #[test]
    fn test_an_instants_last_update_may_be_one_the_sql_drops() {
        let rows: [Row; 5] = [
            (
                "AAA",
                Some(0),
                None,
                [Some(1000), Some(1002), Some(100), Some(200)],
            ),
            // The locked bid is above the kept one, so it sorts last and is the touch; the SQL reads 10.00 by 10.02.
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1001), Some(1001), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(1_000),
                None,
                [Some(1000), Some(1002), Some(100), Some(200)],
            ),
            // The crossed bid sorts last, so the read touches it crossed; the SQL drops it and reads 10.00 by 10.03.
            (
                "AAA",
                Some(2_000),
                None,
                [Some(1004), Some(1003), Some(100), Some(100)],
            ),
            (
                "AAA",
                Some(2_000),
                None,
                [Some(1000), Some(1003), Some(100), Some(200)],
            ),
        ];
        let tape = quote_tape(
            file(TickProvider::Massive, &rows, 6),
            TickProvider::Massive,
            &session(),
            &members(),
        )
        .unwrap();
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(500),
            EntryWindow::new(0, 389),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let mut fold = EventFold::open(&session(), point_in_time, members()).unwrap();
        let mut reads = Vec::new();
        for event in tape.events() {
            fold.apply(event, |read| reads.push(read)).unwrap();
        }
        fold.close(|read| reads.push(read));
        assert_eq!(
            reads
                .iter()
                .map(|read| (read.at(), read.quote().get()))
                .collect::<Vec<_>>(),
            [(instant(500), 1), (instant(1_500), 3), (instant(2_500), 4)]
        );
        let touches = reads
            .iter()
            .map(|read| match read.touch() {
                DecisionQuote::Quoted(last) => Some((last.bid(), last.ask())),
                DecisionQuote::Crossed { bid, ask, .. } => Some((bid, ask)),
                DecisionQuote::OneSided { .. } | DecisionQuote::Unquoted { .. } => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            touches,
            [
                Some((cents(1000), cents(1002))),
                Some((cents(1001), cents(1001))),
                Some((cents(1004), cents(1003))),
            ]
        );
        assert!(matches!(reads[2].touch(), DecisionQuote::Crossed { .. }));
    }

    #[test]
    fn test_a_group_is_bounded_out_only_by_an_exact_max() {
        let members = members();
        let names: BTreeMap<&str, &Symbol> = members
            .names()
            .map(|symbol| (symbol.as_str(), symbol))
            .collect();
        // A writer that truncates a max without raising it can store `AB` for a group holding `ABZ`.
        let bounded = |max_is_exact| {
            Statistics::ByteArray(
                ValueStatistics::new(
                    Some(ByteArray::from("AAB")),
                    Some(ByteArray::from("AB")),
                    None,
                    Some(0),
                    false,
                )
                .with_max_is_exact(max_is_exact),
            )
        };
        assert!(!may_hold(Some(&bounded(true)), &names));
        assert!(may_hold(Some(&bounded(false)), &names));
        assert!(may_hold(None, &names));
    }
}
