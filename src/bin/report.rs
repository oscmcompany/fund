//! Prints the viability equation with its current values: the newest viability reading and live record the trader
//! shipped, and, when the profile bucket holds the private economics file, the fee stream on the ledger's equity and
//! the break-even assets.

use std::collections::BTreeMap;
use std::process::ExitCode;

use fund::common::book::Cash;
use fund::common::capital::LedgerFolded;
use fund::common::economics::{AnnualRate, Capital, Economics, EconomicsRefusal};
use fund::common::journal::SinceSchema;
use fund::common::journal::{Newest, Observation, ReadLine, Unread, observations};
use fund::common::laboratory::sharpe::{
    DAILY_RETURN_TARGET_BASIS_POINTS, IndexReading, ResidualReading, SHARPE_MARGIN_OVER_INDEX,
};
use fund::common::performance::{
    GeometricMean, LiveRecord, LiveRecordRead, LiveRecordReading, MarginReading,
};
use fund::common::storage::{ConfigurationKey, Host, JournalKey, ObjectKey, SeriesPrefix};
use fund::common::time::SessionDate;
use fund::common::viability::{
    LossAttributed, LossAttribution, LossAttributionKind, ViabilityRead,
};
use fund::records::{SessionJournalRefusal, shipped_journal, shipped_sessions};
use fund::storage::{Bucket, BucketError};

/// How many of the newest shipped sessions are searched for each reading before it is reported absent.
const SEARCHED_SESSIONS: usize = 20;

#[tokio::main]
async fn main() -> ExitCode {
    let profile = match Bucket::profile(&aws_config::load_from_env().await) {
        Ok(profile) => profile,
        Err(refusal) => {
            eprintln!("The profile bucket is not configured: {refusal}");
            return ExitCode::FAILURE;
        }
    };
    let Readings {
        viability,
        loss,
        record,
        ledger,
    } = match newest_readings(&profile).await {
        Ok(readings) => readings,
        Err(cause) => {
            eprintln!("The trader's journals did not read: {cause}");
            return ExitCode::FAILURE;
        }
    };
    println!("Trading half");
    match viability {
        Some((session, reading)) => println!(
            "  viability_read of {session}:\n{}",
            serde_json::to_string_pretty(&reading).expect("a viability reading serializes")
        ),
        None => println!("  no viability_read in the newest {SEARCHED_SESSIONS} shipped sessions"),
    }
    match loss {
        Some(attributed) => println!("{}", attributed_line(&attributed)),
        None => println!("  no loss_attributed in the newest {SEARCHED_SESSIONS} shipped sessions"),
    }
    println!("Live record");
    let record = match record {
        Some(read) => {
            print_record(&read);
            match read.reading() {
                LiveRecordReading::Read(record) => Some(**record),
                LiveRecordReading::Unread { .. }
                | LiveRecordReading::IndexUnread { .. }
                | LiveRecordReading::RiskFreeUnread { .. } => None,
            }
        }
        None => {
            println!("  no live_record_read in the newest {SEARCHED_SESSIONS} shipped sessions");
            None
        }
    };
    match read_economics(&profile).await {
        Ok(Some(economics)) => print_economics(&economics, record, ledger.as_deref()),
        Ok(None) => println!("Economics\n  no economics file, so only the trading half is shown"),
        Err(cause) => {
            eprintln!("The economics file did not read: {cause}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

/// The newest of each reading the report prints, each `None` when no searched session holds one.
#[derive(Default)]
struct Readings {
    viability: Option<(SessionDate, Box<ViabilityRead>)>,
    loss: Option<Box<LossAttributed>>,
    record: Option<Box<LiveRecordRead>>,
    ledger: Option<Box<LedgerFolded>>,
}

/// Why the trader's journals did not read.
#[derive(Debug, thiserror::Error)]
enum JournalsRefusal {
    #[error("the shipped sessions were not listed: {0}")]
    Unlisted(BucketError),
    #[error("the journal of {session} did not read: {cause}")]
    Unread {
        session: SessionDate,
        cause: SessionJournalRefusal,
    },
}

/// Why the economics file did not read.
#[derive(Debug, thiserror::Error)]
enum EconomicsUnread {
    #[error("{0}")]
    Bucket(BucketError),
    #[error("the economics file was listed but is gone")]
    ListedButGone,
    #[error("the economics file is not text: {0}")]
    NotText(std::string::FromUtf8Error),
    #[error("{0}")]
    Refused(EconomicsRefusal),
}

/// The newest viability reading, loss attribution, live record and folded ledger among the newest `SEARCHED_SESSIONS`
/// sessions the trader shipped.
async fn newest_readings(profile: &Bucket) -> Result<Readings, JournalsRefusal> {
    let sessions = shipped_sessions(profile, Host::Trader)
        .await
        .map_err(JournalsRefusal::Unlisted)?;
    let mut readings = Readings::default();
    for session in sessions.iter().rev().take(SEARCHED_SESSIONS) {
        let lines = shipped_journal(profile, JournalKey::new(Host::Trader, *session))
            .await
            .map_err(|cause| JournalsRefusal::Unread {
                session: *session,
                cause,
            })?;
        let (session_readings, unread) = session_readings(*session, &lines);
        if !unread.is_empty() {
            let mut kinds: BTreeMap<&str, usize> = BTreeMap::new();
            for line in &unread {
                *kinds
                    .entry(line.event_type().unwrap_or("unnamed"))
                    .or_default() += 1;
            }
            eprintln!("Lines of {session}'s journal that did not read: {kinds:?}");
        }
        readings.viability = readings.viability.or(session_readings.viability);
        readings.loss = readings.loss.or(session_readings.loss);
        readings.record = readings.record.or(session_readings.record);
        readings.ledger = readings.ledger.or(session_readings.ledger);
        if readings.viability.is_some()
            && readings.loss.is_some()
            && readings.record.is_some()
            && readings.ledger.is_some()
        {
            break;
        }
    }
    Ok(readings)
}

/// The newest of each reading `session`'s `lines` hold by `Line::recency`, as the views order them, so a session two
/// hosts shipped reads its newest whatever order the hosts shipped in, beside the lines that did not read.
fn session_readings(session: SessionDate, lines: &[ReadLine]) -> (Readings, Vec<Unread<'_>>) {
    let mut viability = Newest::default();
    let mut loss = Newest::default();
    let mut record = Newest::default();
    let mut ledger = Newest::default();
    let unread = observations(lines, |line, observation| match found(observation) {
        Some(Found::Viability(reading)) => viability.offer(line, (session, reading)),
        Some(Found::Loss(attributed)) => loss.offer(line, attributed),
        Some(Found::Record(read)) => record.offer(line, read),
        Some(Found::Ledger(folded)) => ledger.offer(line, folded),
        None => {}
    });
    let readings = Readings {
        viability: viability.into_value(),
        loss: loss.into_value(),
        record: record.into_value(),
        ledger: ledger.into_value(),
    };
    (readings, unread)
}

/// A reading the report prints.
enum Found {
    Viability(Box<ViabilityRead>),
    Loss(Box<LossAttributed>),
    Record(Box<LiveRecordRead>),
    Ledger(Box<LedgerFolded>),
}

/// The reading `observation` holds, `None` for every record the report does not print.
fn found(observation: Observation) -> Option<Found> {
    match observation {
        Observation::ViabilityRead(reading) => Some(Found::Viability(reading)),
        Observation::LossAttributed(attributed) => Some(Found::Loss(attributed)),
        Observation::LiveRecordRead(read) => Some(Found::Record(read)),
        Observation::LedgerFolded(folded) => Some(Found::Ledger(folded)),
        Observation::ConfigurationResolved(_)
        | Observation::IndexSharpeRead(_)
        | Observation::CouplingsFitted(_)
        | Observation::TradedSessionsCompared(_)
        | Observation::TradedSessionsUnlisted(_)
        | Observation::PartitionWritten(_)
        | Observation::PartitionFailed(_)
        | Observation::ConditionsWritten(_)
        | Observation::TicksCopied(_)
        | Observation::TicksFound(_)
        | Observation::TicksDeleted(_)
        | Observation::HealFinished(_)
        | Observation::ArchiveSurveyed(_)
        | Observation::ViewsChecked(_)
        | Observation::DatasetRead(_)
        | Observation::ExperimentRan(_)
        | Observation::QuestionDeclared(_)
        | Observation::VerdictReached(_)
        | Observation::OrderSubmitted(_)
        | Observation::OrderAcknowledged(_)
        | Observation::OrderClosed(_)
        | Observation::OrderFilled(_)
        | Observation::FillUncosted(_)
        | Observation::OrderFillsUnmatched(_)
        | Observation::OrderRefused(_)
        | Observation::OrderUnresolved(_)
        | Observation::OrderGuarded(_)
        | Observation::TradabilityRead(_)
        | Observation::TradabilityUnread(_)
        | Observation::BookReconciled(_)
        | Observation::TargetDecided(_)
        | Observation::DecisionSkipped(_)
        | Observation::SessionOpened(_)
        | Observation::NamesWatched(_)
        | Observation::StreamSubscribed(_)
        | Observation::StreamResubscribed(_)
        | Observation::ArrivalBoundsDerived(_)
        | Observation::ArrivalLagRead(_)
        | Observation::BarBuilt(_)
        | Observation::MinuteAbandoned(_)
        | Observation::PlaybookRead(_)
        | Observation::PlaybookUploaded(_)
        | Observation::ModelUploaded(_)
        | Observation::CostModelUploaded(_)
        | Observation::CostModelRefitted(_)
        | Observation::CostModelRefitRefused(_)
        | Observation::CostModelFollowed(_)
        | Observation::SessionHalted(_)
        | Observation::BookFlattened(_)
        | Observation::ReadsTallied(_)
        | Observation::HorizonsHeld(_)
        | Observation::ViabilityTallied(_)
        | Observation::MarkoutRead(_)
        | Observation::DriftRead(_)
        | Observation::DriftFollowed(_)
        | Observation::SessionClosed(_)
        | Observation::EquityObserved(_)
        | Observation::CapitalFlowsRead(_)
        | Observation::LedgerRefused(_) => None,
    }
}

/// The economics file, `None` when the profile bucket holds none; listed before it is read, as the attribution file is.
async fn read_economics(profile: &Bucket) -> Result<Option<Economics>, EconomicsUnread> {
    let key = ConfigurationKey::Economics;
    let listed = profile
        .list(&SeriesPrefix::economics())
        .await
        .map_err(EconomicsUnread::Bucket)?;
    if !listed.contains(&ObjectKey::path(&key)) {
        return Ok(None);
    }
    let bytes = profile
        .get(&key)
        .await
        .map_err(EconomicsUnread::Bucket)?
        .ok_or(EconomicsUnread::ListedButGone)?;
    let text = String::from_utf8(bytes).map_err(EconomicsUnread::NotText)?;
    Economics::parse(&text)
        .map(Some)
        .map_err(EconomicsUnread::Refused)
}

fn print_record(read: &LiveRecordRead) {
    println!("  known at {}", read.known_at());
    // A paper ledger's equity is gross of the fees the strategy would pay, so its margin is never read as net.
    println!(
        "  account {}, fees {}",
        read.account(),
        read.account().fees()
    );
    match read.yields() {
        Some(digest) => println!("  yields response kept as {}", digest.as_str()),
        None => println!("  no yields response kept"),
    }
    let record = match read.reading() {
        LiveRecordReading::Read(record) => record,
        LiveRecordReading::Unread { cause } => return println!("  unread: {cause}"),
        LiveRecordReading::IndexUnread { cause } => return println!("  index unread: {cause}"),
        LiveRecordReading::RiskFreeUnread { cause } => {
            return println!("  risk-free rate unread: {cause}");
        }
    };
    println!(
        "  through {}: {} sessions measured, {} unmeasured",
        record.through(),
        record.sessions(),
        record.undefined()
    );
    println!(
        "  mean {:.2}bp a session against a target of {DAILY_RETURN_TARGET_BASIS_POINTS}bp; {:.1}% of sessions lost",
        record.mean_return() * 10_000.0,
        record.losing_share() * 100.0
    );
    match record.geometric_mean_return() {
        SinceSchema::Recorded(GeometricMean::Read { mean_return }) => {
            println!("{}", compounded(record.mean_return(), mean_return))
        }
        SinceSchema::Recorded(GeometricMean::Ruined { session, reading }) => println!(
            "  no compounded mean: {session} returned {:.2}bp",
            reading * 10_000.0
        ),
        SinceSchema::Predated => println!("  no compounded mean: journaled before it was read"),
    }
    println!(
        "  worst session {} at {:.2}bp; drawdown {:?}",
        record.worst().session(),
        record.worst().reading() * 10_000.0,
        record.drawdown()
    );
    print_margin(record);
}

/// The session's loss attribution and every cause's count, on one line.
fn attributed_line(attributed: &LossAttributed) -> String {
    let counts: Vec<String> = attributed
        .counts()
        .iter()
        .map(|(cause, count)| format!("{cause} {count}"))
        .collect();
    let attribution = attributed.attribution();
    let kind = LossAttributionKind::from(&attribution);
    let attribution = match attribution {
        LossAttribution::Won | LossAttribution::Unvalued | LossAttribution::Nominal => {
            kind.to_string()
        }
        LossAttribution::Unread { lines } => {
            format!("{kind}: no cause counted, {lines} journal lines unread")
        }
        LossAttribution::Lost { causes } => format!(
            "{kind} with {}",
            causes
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ),
    };
    format!(
        "  loss_attributed of {}: {attribution}; {}",
        attributed.session(),
        counts.join(", ")
    )
}

/// The compounded mean and its drag below the arithmetic mean, derived here and never stored; the line above already
/// prints the arithmetic mean against the target.
fn compounded(arithmetic: f64, geometric: f64) -> String {
    format!(
        "  compounded mean {:.2}bp a session, {:.2}bp of drag below the mean",
        geometric * 10_000.0,
        (arithmetic - geometric) * 10_000.0,
    )
}

fn print_margin(record: &LiveRecord) {
    match record.index() {
        IndexReading::Read(beside) => {
            println!(
                "  Sharpe {:.2} beside the index's {:.2}, a raw margin of {:.2}; the passive bar {:.2}",
                beside.result().annualized(),
                beside.index().annualized(),
                beside.raw_margin(),
                beside.passive()
            );
            match beside.residual() {
                SinceSchema::Recorded(ResidualReading::Read(residual)) => println!(
                    "  beta {:.2} to the index; residual Sharpe {:.2}",
                    residual.beta(),
                    residual.sharpe().annualized()
                ),
                SinceSchema::Recorded(ResidualReading::Refused { cause }) => {
                    println!("  no residual: {cause}")
                }
                SinceSchema::Predated => println!("  no residual: journaled before it was read"),
            }
        }
        IndexReading::Refused { cause } => println!("  no Sharpe beside the index: {cause}"),
    }
    match record.margin() {
        MarginReading::Read {
            beta: SinceSchema::Recorded(error),
            ..
        } => println!("  beta's standard error {:.2}", error.standard_error()),
        MarginReading::Read {
            beta: SinceSchema::Predated,
            ..
        }
        | MarginReading::Unerrored { .. }
        | MarginReading::Unfit { .. }
        | MarginReading::Refused { .. } => {}
    }
    match record.interval() {
        Ok(interval) => println!(
            "  residual margin {:.2} over the index or cash, interval {:.2} to {:.2} (standard error {:.2}), against a target \
             of {SHARPE_MARGIN_OVER_INDEX}",
            interval.margin(),
            interval.lower(),
            interval.upper(),
            interval.standard_error()
        ),
        Err(cause) => println!("  no interval on the margin: {cause}"),
    }
}

/// The fee stream on the ledger's equity at the live record's return when both were read, and the assets the fees
/// break even at.
fn print_economics(
    economics: &Economics,
    record: Option<LiveRecord>,
    ledger: Option<&LedgerFolded>,
) {
    println!("Economics");
    for (name, cost) in economics.costs() {
        println!("  cost {name}: {} a year", presented(*cost));
    }
    let annual = record.map(|record| AnnualRate::annualized(record.mean_return()));
    let rate = match annual {
        Some(Ok(rate)) => rate,
        Some(Err(refusal)) => return println!("  the record's return is not a rate: {refusal}"),
        None => return println!("  no live record, so no fee stream is read"),
    };
    let Some(ledger) = ledger else {
        return println!("  no ledger_folded, so no capital to read a fee stream on");
    };
    let capital = match Capital::new(ledger.row().equity()) {
        Ok(capital) => capital,
        Err(refusal) => return println!("  the ledger's equity is not a capital: {refusal}"),
    };
    println!(
        "  capital {}, the ledger's equity on {}",
        presented(capital.cash()),
        ledger.row().session()
    );
    let stream = economics.fee_stream(capital, rate);
    println!(
        "  at {:.2}% a year: management fee {}, performance fee {}, costs {}, net {}",
        rate.hundredths_of_basis_points() as f64 / 10_000.0,
        presented(stream.management()),
        presented(stream.performance()),
        presented(stream.costs()),
        presented(stream.net())
    );
    match economics.break_even(rate) {
        Ok(assets) => println!("  break-even assets {}", presented(assets)),
        Err(cause) => println!("  no break-even assets: {cause}"),
    }
}

fn presented(cash: Cash) -> String {
    format!("${:.2}", cash.dollars())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A lost session's line names its causes and every count, read back from the record as journaled.
    #[test]
    fn test_a_loss_attribution_prints_its_causes_and_every_count() {
        let attributed: LossAttributed = serde_json::from_str(
            r#"{"session":"2026-12-22","net":"-5","counts":{"couplings_fallback":2,"relaxation_capped":0,"fill_uncosted":1,"refused_inside_floor":0},"unread":0}"#,
        )
        .unwrap();
        assert_eq!(
            attributed_line(&attributed),
            "  loss_attributed of 2026-12-22: lost with couplings_fallback, fill_uncosted; couplings_fallback 2, \
             relaxation_capped 0, fill_uncosted 1, refused_inside_floor 0"
        );
    }

    /// Of two loss records in one session, the newer by timestamp is read though an older run shipped it second.
    #[test]
    fn test_a_session_reads_its_newest_loss_whatever_order_it_shipped_in() {
        let loss = |run: u128, sequence: u64, time: &str, net: &str| {
            format!(
                r#"{{"schema_version":1,"run_id":"{}","sequence":{sequence},"timestamp":"2026-12-22T{time}Z","event_type":"loss_attributed","payload":{{"session":"2026-12-22","net":"{net}","counts":{{"couplings_fallback":0,"relaxation_capped":0,"fill_uncosted":0,"refused_inside_floor":0}},"unread":0}}}}"#,
                uuid::Uuid::from_u128(run)
            )
        };
        let session =
            SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 12, 22).unwrap());
        let lines = fund::common::journal::read(
            &[loss(2, 1, "21:05:00", "-5"), loss(1, 7, "21:00:00", "3")].join("\n"),
        );
        let (readings, unread) = session_readings(session, &lines);
        assert!(unread.is_empty());
        assert_eq!(
            readings.loss.map(|attributed| attributed.net()),
            Some(Some(Cash::from_units(-5)))
        );
    }

    #[test]
    fn test_the_compounded_mean_prints_its_drag_below_the_arithmetic_mean() {
        assert_eq!(
            compounded(0.0008, 0.0007875),
            "  compounded mean 7.88bp a session, 0.13bp of drag below the mean"
        );
    }
}
