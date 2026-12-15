//! The live record's reading of a series of session returns on capital: the mean, the share of sessions lost, the worst
//! session, the deepest drawdown, and the Sharpe beside the index's over the same sessions with the margin's block
//! error. It is descriptive and gates nothing: unlike `risk`, the pre-trade guard, it never blocks a trade.

use std::num::NonZeroU32;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::common::capital::LedgerRow;
use crate::common::laboratory::blocks::{
    BlocksRefusal, Clustered, Observations, QuotedRefusal, coarsen,
};
use crate::common::laboratory::haircut::Haircut;
use crate::common::laboratory::series::{Series, SeriesRefusal};
use crate::common::laboratory::sharpe::{
    BesideIndex, BesideIndexRefusal, IndexReading, SESSIONS_PER_YEAR, beside_index,
};
use crate::common::time::SessionDate;

/// A session's return on capital, the change in the price per unit from `previous` to `row`, so a flow, which moves
/// the count of units and not their price, is never read as a gain; `None` when either row prices no unit.
pub fn session_return(previous: &LedgerRow, row: &LedgerRow) -> Option<f64> {
    let (equity, units) = (row.equity().units(), row.units().millionths());
    let (previous_equity, previous_units) =
        (previous.equity().units(), previous.units().millionths());
    // (E_T / U_T) / (E_{T-1} / U_{T-1}) − 1 cross-multiplied, exact in integers until the one division.
    let (later, earlier) = (equity * previous_units, previous_equity * units);
    (previous_equity > 0 && previous_units > 0 && units > 0)
        .then(|| (later - earlier) as f64 / earlier as f64)
}

/// Each session's return after the first of `rows`, the one series every metric reads, whichever records built it.
pub fn returns(rows: &[LedgerRow]) -> Result<Series, SeriesRefusal> {
    Series::new(rows.windows(2).map(|pair| {
        let (previous, row) = (&pair[0], &pair[1]);
        (row.session(), session_return(previous, row))
    }))
}

/// The deepest fall of the compounded returns from a peak, or that they never fell.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Drawdown {
    Never,
    From {
        trough: SessionDate,
        /// The fall as a fraction of the peak, negative.
        depth: f64,
        recovery: Recovery,
    },
}

/// Whether the compounded returns climbed back to the deepest drawdown's peak, and on which session.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Recovery {
    Recovered(SessionDate),
    Open,
}

/// The worst session's return and when it fell.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct WorstSession {
    session: SessionDate,
    reading: f64,
}

/// The live record over the measured sessions: drawdown and the descriptive readings from the second session, the
/// Sharpe beside the index only from `MINIMUM_SESSIONS`, its refusal carrying why.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LiveRecord {
    /// The last session read, measured or not.
    through: SessionDate,
    sessions: usize,
    /// Sessions read but unmeasured, left out of every reading.
    undefined: usize,
    mean_return: f64,
    /// The share of measured sessions with a negative return; a flat session is not a loss.
    losing_share: f64,
    worst: WorstSession,
    drawdown: Drawdown,
    margin: MarginReading,
}

/// The Sharpe beside the index's and the margin's block error, the error refused with its cause, or why the Sharpe
/// beside the index was never read.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarginReading {
    Read {
        beside: BesideIndex,
        error: Clustered,
    },
    Unerrored {
        beside: BesideIndex,
        cause: MarginErrorRefusal,
    },
    Refused {
        cause: BesideIndexRefusal,
    },
}

/// Why the margin carries no block error though both Sharpes were read.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum MarginErrorRefusal {
    #[error("the margin's reading for {session} is out of range: {value}")]
    OutOfRange { session: SessionDate, value: f64 },
    #[error("{measured} measured sessions cannot carry an error")]
    TooFewMeasured { measured: u64 },
    #[error(
        "no grouping of the margin's readings reaches the quoted block count; the most is {most_blocks}"
    )]
    TooFewBlocks { most_blocks: u64 },
}

/// The margin over the index's Sharpe and the interval its block error spans at a single test's bar.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MarginInterval {
    margin: f64,
    standard_error: f64,
    half_width: f64,
}

impl MarginInterval {
    pub fn margin(self) -> f64 {
        self.margin
    }

    pub fn standard_error(self) -> f64 {
        self.standard_error
    }

    pub fn lower(self) -> f64 {
        self.margin - self.half_width
    }

    pub fn upper(self) -> f64 {
        self.margin + self.half_width
    }
}

/// The live record the trader read as it kept the books, stamped with the instant its inputs were read.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveRecordRead {
    known_at: DateTime<Utc>,
    reading: LiveRecordReading,
}

impl LiveRecordRead {
    pub fn new(known_at: DateTime<Utc>, reading: LiveRecordReading) -> Self {
        Self { known_at, reading }
    }

    pub fn known_at(&self) -> DateTime<Utc> {
        self.known_at
    }

    pub fn reading(&self) -> &LiveRecordReading {
        &self.reading
    }
}

/// The live record, or why it was not read: from its inputs, or because the index or the rate could not be fetched.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveRecordReading {
    Read(Box<LiveRecord>),
    Unread { cause: LiveRecordUnread },
    IndexUnread { cause: String },
    RiskFreeUnread { cause: String },
}

/// Why a live record carries no interval on its margin.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum IntervalUnread {
    #[error("no Sharpe beside the index: {0}")]
    Index(BesideIndexRefusal),
    #[error("no error on the margin: {0}")]
    Error(MarginErrorRefusal),
}

/// Why no live record could be read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum LiveRecordRefusal {
    #[error("no session has a measured return, of {undefined} read")]
    NoSessions { undefined: usize },
}

/// The live record of `returns`, the Sharpe beside `index` over exactly the sessions measured, both over `risk_free`.
pub fn live_record(
    returns: &Series,
    index: &Series,
    risk_free: &Series,
) -> Result<LiveRecord, LiveRecordRefusal> {
    let measured: Vec<(SessionDate, f64)> = returns
        .readings()
        .iter()
        .filter_map(|(session, reading)| reading.map(|reading| (*session, reading)))
        .collect();
    let undefined = returns.readings().len() - measured.len();
    let worst = measured
        .iter()
        .fold(
            None::<WorstSession>,
            |worst, (session, reading)| match worst {
                Some(worst) if worst.reading <= *reading => Some(worst),
                Some(_) | None => Some(WorstSession {
                    session: *session,
                    reading: *reading,
                }),
            },
        )
        .ok_or(LiveRecordRefusal::NoSessions { undefined })?;
    let count = measured.len() as f64;
    let losing = measured
        .iter()
        .filter(|(_, reading)| *reading < 0.0)
        .count();
    let through = *returns
        .readings()
        .keys()
        .next_back()
        .expect("a measured session was read");
    Ok(LiveRecord {
        through,
        sessions: measured.len(),
        undefined,
        mean_return: measured.iter().map(|(_, reading)| reading).sum::<f64>() / count,
        losing_share: losing as f64 / count,
        worst,
        drawdown: drawdown(&measured),
        margin: match beside_index(returns, index, risk_free) {
            Ok(beside) => match margin_error(returns, index, risk_free) {
                Ok(error) => MarginReading::Read { beside, error },
                Err(cause) => MarginReading::Unerrored { beside, cause },
            },
            Err(cause) => MarginReading::Refused { cause },
        },
    })
}

/// The live record of the ledger's `rows` through the last session `index` reads, since the index's newest session
/// is archived only after the run that keeps the books ends; an interior session the index lacks is still refused.
pub fn recorded(
    rows: &[LedgerRow],
    index: &Series,
    risk_free: &Series,
) -> Result<LiveRecord, LiveRecordUnread> {
    let through = index
        .readings()
        .keys()
        .next_back()
        .copied()
        .ok_or(LiveRecordUnread::NoIndex)?;
    let kept: Vec<LedgerRow> = rows
        .iter()
        .filter(|row| row.session() <= through)
        .cloned()
        .collect();
    let returns = returns(&kept).map_err(LiveRecordUnread::Series)?;
    live_record(&returns, index, risk_free).map_err(LiveRecordUnread::Record)
}

/// Why `recorded` read no live record.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum LiveRecordUnread {
    #[error("the index has no session to read the record through")]
    NoIndex,
    #[error("the ledger's returns were refused: {0}")]
    Series(SeriesRefusal),
    #[error("{0}")]
    Record(LiveRecordRefusal),
}

/// The block error of the annualized margin from each session's influence on it, the excess return's influence on its
/// Sharpe (`(x − μ)/σ − S/2 · ((x − μ)²/σ² − 1)`) less the index's, read by `coarsen` as a mean's error.
fn margin_error(
    returns: &Series,
    index: &Series,
    risk_free: &Series,
) -> Result<Clustered, MarginErrorRefusal> {
    // `beside_index` read both, so every measured session has an index return and a rate.
    let excess: Vec<(SessionDate, f64, f64)> = returns
        .readings()
        .iter()
        .filter_map(|(session, reading)| {
            let rate = risk_free.readings().get(session).copied().flatten()?;
            let index = index.readings().get(session).copied().flatten()?;
            reading.map(|reading| (*session, reading - rate, index - rate))
        })
        .collect();
    let result = influences(excess.iter().map(|(_, result, _)| *result));
    let index = influences(excess.iter().map(|(_, _, index)| *index));
    let readings =
        excess
            .iter()
            .zip(result.iter().zip(&index))
            .map(|((session, ..), (result, index))| {
                (
                    session.regular_close(),
                    Some((result - index) * SESSIONS_PER_YEAR.sqrt()),
                )
            });
    let observations = Observations::book(readings).map_err(blocks_refused)?;
    let coarsening = coarsen(&observations).map_err(blocks_refused)?;
    coarsening.quoted().map_err(|refusal| match refusal {
        QuotedRefusal::TooFewBlocks { most_blocks } => {
            MarginErrorRefusal::TooFewBlocks { most_blocks }
        }
    })
}

/// A refusal of the margin's readings as the cause the record carries; a one-way refusal holds them in one block.
fn blocks_refused(refusal: BlocksRefusal) -> MarginErrorRefusal {
    match refusal {
        BlocksRefusal::OutOfRange { at, value, .. } => MarginErrorRefusal::OutOfRange {
            session: SessionDate::at(at),
            value,
        },
        BlocksRefusal::TooFewMeasured { measured } => {
            MarginErrorRefusal::TooFewMeasured { measured }
        }
        BlocksRefusal::NotOneWay { .. } | BlocksRefusal::OneBlock { .. } => {
            MarginErrorRefusal::TooFewBlocks { most_blocks: 1 }
        }
    }
}

/// Each daily excess return's influence on the daily Sharpe of all of them, over their sample deviation.
fn influences(excess: impl Iterator<Item = f64> + Clone) -> Vec<f64> {
    let count = excess.clone().count() as f64;
    let mean = excess.clone().sum::<f64>() / count;
    let variance = excess
        .clone()
        .map(|value| (value - mean).powi(2))
        .sum::<f64>()
        / (count - 1.0);
    let deviation = variance.sqrt();
    let sharpe = mean / deviation;
    excess
        .map(|value| {
            let standardized = (value - mean) / deviation;
            standardized - sharpe / 2.0 * (standardized * standardized - 1.0)
        })
        .collect()
}

/// The deepest drawdown of `measured` compounded from the starting capital, and the first session it climbed back to
/// that drawdown's peak.
fn drawdown(measured: &[(SessionDate, f64)]) -> Drawdown {
    let mut compounded = Vec::with_capacity(measured.len());
    let (mut value, mut peak) = (1.0_f64, 1.0_f64);
    let mut deepest: Option<(usize, f64, f64)> = None;
    for (index, (_, reading)) in measured.iter().enumerate() {
        value *= 1.0 + reading;
        peak = peak.max(value);
        compounded.push(value);
        let depth = value / peak - 1.0;
        match deepest {
            Some((_, deepest, _)) if deepest <= depth => {}
            Some(_) | None if depth < 0.0 => deepest = Some((index, depth, peak)),
            Some(_) | None => {}
        }
    }
    match deepest {
        None => Drawdown::Never,
        Some((trough, depth, peak)) => Drawdown::From {
            trough: measured[trough].0,
            depth,
            recovery: compounded
                .iter()
                .enumerate()
                .skip(trough + 1)
                .find(|(_, value)| **value >= peak)
                .map_or(Recovery::Open, |(index, _)| {
                    Recovery::Recovered(measured[index].0)
                }),
        },
    }
}

impl WorstSession {
    pub fn session(self) -> SessionDate {
        self.session
    }

    pub fn reading(self) -> f64 {
        self.reading
    }
}

impl LiveRecord {
    pub fn through(self) -> SessionDate {
        self.through
    }

    pub fn sessions(self) -> usize {
        self.sessions
    }

    pub fn undefined(self) -> usize {
        self.undefined
    }

    pub fn mean_return(self) -> f64 {
        self.mean_return
    }

    pub fn losing_share(self) -> f64 {
        self.losing_share
    }

    pub fn worst(self) -> WorstSession {
        self.worst
    }

    pub fn drawdown(self) -> Drawdown {
        self.drawdown
    }

    /// The Sharpe beside the index, or why it was never read.
    pub fn index(self) -> IndexReading {
        match self.margin {
            MarginReading::Read { beside, .. } | MarginReading::Unerrored { beside, .. } => {
                IndexReading::Read(beside)
            }
            MarginReading::Refused { cause } => IndexReading::Refused { cause },
        }
    }

    pub fn margin(self) -> MarginReading {
        self.margin
    }

    /// The margin's interval at one test's two-sided bar against its block error's degrees of freedom.
    pub fn interval(self) -> Result<MarginInterval, IntervalUnread> {
        match self.margin {
            MarginReading::Read { beside, error } => Ok(MarginInterval {
                margin: beside.margin(),
                standard_error: error.standard_error(),
                half_width: Haircut::new(NonZeroU32::MIN)
                    .required_standard_errors(error.degrees_of_freedom())
                    * error.standard_error(),
            }),
            MarginReading::Unerrored { cause, .. } => Err(IntervalUnread::Error(cause)),
            MarginReading::Refused { cause } => Err(IntervalUnread::Index(cause)),
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::NaiveDate;

    use super::*;
    use crate::common::book::Cash;
    use crate::common::capital::Units;
    use crate::common::laboratory::sharpe::{BesideIndexRefusal, SharpeRefusal};

    fn day(of: u64) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2027, 1, 1).unwrap() + chrono::Days::new(of))
    }

    fn dollars(amount: i128) -> Cash {
        Cash::from_units(amount * Cash::PER_DOLLAR)
    }

    /// A ledger row of `equity` and `flow` dollars and `units` millionths of a unit.
    fn row(of: u64, equity: i128, flow: i128, units: i128) -> LedgerRow {
        LedgerRow::new(
            day(of),
            dollars(equity),
            dollars(flow),
            Units::from_millionths(units),
        )
    }

    fn series(readings: &[f64]) -> Series {
        Series::new(
            readings
                .iter()
                .enumerate()
                .map(|(index, reading)| (day(index as u64), Some(*reading))),
        )
        .unwrap()
    }

    fn close(left: f64, right: f64) -> bool {
        (left - right).abs() < 1e-12
    }

    /// A flat account that receives a $10,000 deposit earned nothing, though its equity rose half again.
    #[test]
    fn test_a_deposit_into_a_flat_account_is_no_return() {
        let previous = row(0, 20_000, 0, 200_000_000);
        assert_eq!(
            session_return(&previous, &row(1, 30_000, 10_000, 300_000_000)),
            Some(0.0)
        );
        assert_eq!(
            session_return(&previous, &row(1, 19_000, -1_000, 190_000_000)),
            Some(0.0)
        );
        let earned = session_return(&previous, &row(1, 20_200, 0, 200_000_000)).unwrap();
        assert!(close(earned, 0.01), "{earned}");
        assert_eq!(
            session_return(&row(0, 0, 0, 0), &row(1, 100, 100, 1_000_000)),
            None
        );
        assert_eq!(
            session_return(&row(0, -5, 0, 1_000_000), &row(1, 100, 0, 1_000_000)),
            None
        );
        assert_eq!(session_return(&previous, &row(1, 0, -20_000, 0)), None);
    }

    /// A $100 deposit on a session that earned 10% buys 0.909091 units at $110, rounded up a millionth, so the price
    /// per unit, and the return the metrics read, rises a hair less than 10%.
    #[test]
    fn test_a_return_is_the_price_per_unit_after_its_flows_rounding() {
        let reading = session_return(
            &row(0, 1_000, 0, 10_000_000),
            &row(1, 1_200, 100, 10_909_091),
        )
        .unwrap();
        assert!(
            (reading - 0.099_999_990_833_333_4).abs() < 1e-15,
            "{reading}"
        );
    }

    /// The ledger's rows read as returns that match the price per unit's own: 10% on the second session, and 10% on
    /// the third under a $121 deposit that bought one unit at $121.
    #[test]
    fn test_the_ledgers_returns_are_its_price_per_unit_changes() {
        let rows = [
            row(3, 1_000, 0, 10_000_000),
            row(4, 1_100, 0, 10_000_000),
            row(5, 1_331, 121, 11_000_000),
        ];
        let read = returns(&rows).unwrap();
        let sessions: Vec<SessionDate> = read.readings().keys().copied().collect();
        assert_eq!(sessions, [day(4), day(5)]);
        for (pair, reading) in rows.windows(2).zip(read.readings().values()) {
            let moved = pair[1].price_per_unit().unwrap() / pair[0].price_per_unit().unwrap() - 1.0;
            assert!(close(reading.unwrap(), 0.1), "{reading:?}");
            assert!(
                close(reading.unwrap(), moved),
                "{reading:?} against {moved}"
            );
        }
        assert_eq!(returns(&rows[..1]).unwrap(), Series::default());
    }

    #[test]
    fn test_the_live_record_reads_its_known_answers() {
        let record = live_record(
            &series(&[0.10, -0.20, 0.05, 0.25]),
            &series(&[0.0; 4]),
            &series(&[0.0; 4]),
        )
        .unwrap();
        assert_eq!((record.sessions(), record.undefined()), (4, 0));
        assert!(close(record.mean_return(), 0.05));
        assert!(close(record.losing_share(), 0.25));
        assert_eq!(record.worst().session(), day(1));
        assert!(close(record.worst().reading(), -0.20));
        match record.drawdown() {
            Drawdown::From {
                trough,
                depth,
                recovery,
            } => {
                assert_eq!((trough, recovery), (day(1), Recovery::Recovered(day(3))));
                assert!(close(depth, -0.2), "{depth}");
            }
            Drawdown::Never => panic!("the series fell"),
        }
        assert_eq!(
            record.index(),
            IndexReading::Refused {
                cause: BesideIndexRefusal::Result(SharpeRefusal::TooFewSessions {
                    count: 4,
                    minimum: 60
                })
            }
        );
    }

    /// A first loss from the starting capital, then a deeper fall from a later peak, still open; a session that went
    /// unmeasured is left out of every reading.
    #[test]
    fn test_the_deepest_of_two_drawdowns_is_read_and_left_open() {
        let mut readings: Vec<(SessionDate, Option<f64>)> = [-0.1, 0.2, -0.3, 0.0]
            .iter()
            .enumerate()
            .map(|(index, reading)| (day(index as u64), Some(*reading)))
            .collect();
        readings.push((day(4), None));
        let record = live_record(
            &Series::new(readings).unwrap(),
            &series(&[0.0; 5]),
            &series(&[0.0; 5]),
        )
        .unwrap();
        assert_eq!((record.sessions(), record.undefined()), (4, 1));
        assert!(close(record.losing_share(), 0.5));
        match record.drawdown() {
            Drawdown::From {
                trough,
                depth,
                recovery,
            } => {
                assert_eq!((trough, recovery), (day(2), Recovery::Open));
                assert!(close(depth, -0.3), "{depth}");
            }
            Drawdown::Never => panic!("the series fell"),
        }
        let rising = live_record(
            &series(&[0.01, 0.0, 0.02]),
            &series(&[0.0; 3]),
            &series(&[0.0; 3]),
        );
        assert_eq!(rising.map(LiveRecord::drawdown), Ok(Drawdown::Never));
        assert_eq!(
            live_record(
                &Series::new([(day(0), None)]).unwrap(),
                &series(&[0.0]),
                &series(&[0.0])
            ),
            Err(LiveRecordRefusal::NoSessions { undefined: 1 })
        );
    }

    /// From sixty sessions the Sharpe is read beside the index's over the same sessions.
    #[test]
    fn test_the_sharpe_is_read_beside_the_index_from_sixty_sessions() {
        let alternate = |high: f64, low: f64| -> Vec<f64> {
            (0..60)
                .map(|index| if index % 2 == 0 { high } else { low })
                .collect()
        };
        let record = live_record(
            &series(&alternate(0.002, 0.0)),
            &series(&alternate(0.003, -0.001)),
            &series(&[0.0; 60]),
        )
        .unwrap();
        match record.index() {
            IndexReading::Read(beside) => {
                assert!((beside.result().annualized() - 15.74166446091391).abs() < 1e-9);
                assert_eq!(beside.index().sessions(), 60);
            }
            IndexReading::Refused { cause } => panic!("{cause}"),
        }
    }

    /// Sixty sessions alternating +20bp and 0 beside an index alternating +10bp twice and -10bp twice, at a zero rate:
    /// each session's influence on the margin is 0, -2c, +2c or 0 with c² = 59/60, so the margin's daily error is
    /// √(2/60) and its annualized error √(252 × 2/60) = √8.4, read at t(0.975, 59) = 2.000995.
    fn patterned(sessions: usize) -> LiveRecord {
        let result: Vec<f64> = (0..sessions)
            .map(|index| if index % 2 == 0 { 0.002 } else { 0.0 })
            .collect();
        let index: Vec<f64> = (0..sessions)
            .map(|index| if index % 4 < 2 { 0.001 } else { -0.001 })
            .collect();
        live_record(
            &series(&result),
            &series(&index),
            &series(&vec![0.0; sessions]),
        )
        .unwrap()
    }

    #[test]
    fn test_the_margin_carries_its_block_error_and_interval() {
        let interval = patterned(60).interval().unwrap();
        assert!(
            (interval.margin() - 15.74166446091391).abs() < 1e-9,
            "{interval:?}"
        );
        assert!(
            (interval.standard_error() - 2.898275349237888).abs() < 1e-9,
            "{interval:?}"
        );
        assert!(
            (interval.lower() - (15.74166446091391 - 5.799435578)).abs() < 1e-5,
            "{interval:?}"
        );
        assert!(
            (interval.upper() - (15.74166446091391 + 5.799435578)).abs() < 1e-5,
            "{interval:?}"
        );
        match patterned(60).margin() {
            MarginReading::Read { error, .. } => {
                assert_eq!(
                    (error.blocks(), error.degrees_of_freedom().value()),
                    (60, 59.0)
                );
            }
            MarginReading::Unerrored { cause, .. } => panic!("{cause}"),
            MarginReading::Refused { cause } => panic!("{cause}"),
        }
    }

    /// Doubling the sessions shrinks the error by √2, to √4.2, and the interval with it, at t(0.975, 119) = 1.980100.
    #[test]
    fn test_the_interval_narrows_with_more_sessions() {
        let (short, long) = (
            patterned(60).interval().unwrap(),
            patterned(120).interval().unwrap(),
        );
        assert!((long.margin() - 15.8082257068907).abs() < 1e-9, "{long:?}");
        assert!(
            (long.standard_error() - 2.04939015319192).abs() < 1e-9,
            "{long:?}"
        );
        assert!(
            ((long.upper() - long.lower()) / 2.0 - 4.057997188).abs() < 1e-5,
            "{long:?}"
        );
        assert!(long.upper() - long.lower() < short.upper() - short.lower());
    }

    /// Below sixty sessions no Sharpe is read, so no interval; below the quoted block count the error itself is refused.
    #[test]
    fn test_too_few_sessions_carry_no_interval() {
        let result: Vec<f64> = (0..59)
            .map(|index| if index % 2 == 0 { 0.002 } else { 0.0 })
            .collect();
        let index: Vec<f64> = (0..59)
            .map(|index| if index % 4 < 2 { 0.001 } else { -0.001 })
            .collect();
        let record = live_record(&series(&result), &series(&index), &series(&[0.0; 59])).unwrap();
        assert_eq!(
            record.interval(),
            Err(IntervalUnread::Index(BesideIndexRefusal::Result(
                SharpeRefusal::TooFewSessions {
                    count: 59,
                    minimum: 60
                }
            )))
        );
        assert_eq!(
            margin_error(
                &series(&result[..19]),
                &series(&index[..19]),
                &series(&[0.0; 19])
            ),
            Err(MarginErrorRefusal::TooFewBlocks { most_blocks: 19 })
        );
    }

    /// The record reads the ledger through the index's last session, the one archived before the books were kept.
    #[test]
    fn test_the_record_stops_at_the_index_s_last_session() {
        let rows = [
            row(0, 1_000, 0, 10_000_000),
            row(1, 1_100, 0, 10_000_000),
            row(2, 1_210, 0, 10_000_000),
            row(3, 1_331, 0, 10_000_000),
        ];
        let index = Series::new([(day(1), Some(0.0)), (day(2), Some(0.0))]).unwrap();
        let rates = series(&[0.0; 4]);
        let record = recorded(&rows, &index, &rates).unwrap();
        assert_eq!((record.through(), record.sessions()), (day(2), 2));
        assert!(close(record.mean_return(), 0.1), "{record:?}");
        assert_eq!(
            recorded(&rows, &Series::default(), &rates),
            Err(LiveRecordUnread::NoIndex)
        );
    }

    /// Excess returns 0, 0, 0, 4 have mean 1, deviation 2 and Sharpe 1/2, so standardized at -1/2 and 3/2 their
    /// influences are -1/2 - 1/4 · (1/4 - 1) and 3/2 - 1/4 · (9/4 - 1).
    #[test]
    fn test_an_influence_charges_the_deviation_s_own_error() {
        assert_eq!(
            influences([0.0, 0.0, 0.0, 4.0].into_iter()),
            [-0.3125, -0.3125, -0.3125, 1.1875]
        );
    }
}
