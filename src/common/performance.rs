//! The live record's reading of a series of session returns on capital: the mean, the share of sessions lost, the worst
//! session, the deepest drawdown, and the Sharpe beside the index's over the same sessions. It is descriptive and gates
//! nothing: its Sharpe carries no error, and unlike `risk`, the pre-trade guard, it never blocks a trade.

use serde::{Deserialize, Serialize};

use crate::common::capital::LedgerRow;
use crate::common::laboratory::series::{Series, SeriesRefusal};
use crate::common::laboratory::sharpe::{IndexReading, beside_index};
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
    sessions: usize,
    /// Sessions read but unmeasured, left out of every reading.
    undefined: usize,
    mean_return: f64,
    /// The share of measured sessions with a negative return; a flat session is not a loss.
    losing_share: f64,
    worst: WorstSession,
    drawdown: Drawdown,
    index: IndexReading,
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
    Ok(LiveRecord {
        sessions: measured.len(),
        undefined,
        mean_return: measured.iter().map(|(_, reading)| reading).sum::<f64>() / count,
        losing_share: losing as f64 / count,
        worst,
        drawdown: drawdown(&measured),
        index: IndexReading::from(beside_index(returns, index, risk_free)),
    })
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

    pub fn index(self) -> IndexReading {
        self.index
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
}
