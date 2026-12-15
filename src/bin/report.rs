//! Prints the viability equation with its current values: the newest viability reading and live record the trader
//! shipped, and, when the profile bucket holds the private economics file, the fee stream and break-even assets.

use std::collections::BTreeMap;
use std::process::ExitCode;

use fund::common::book::Cash;
use fund::common::economics::{AnnualRate, Economics};
use fund::common::journal::{Observation, observations};
use fund::common::laboratory::sharpe::{
    DAILY_RETURN_TARGET_BASIS_POINTS, IndexReading, SHARPE_MARGIN_OVER_INDEX,
};
use fund::common::performance::{LiveRecord, LiveRecordRead, LiveRecordReading};
use fund::common::storage::{ConfigurationKey, Host, JournalKey, ObjectKey, SeriesPrefix};
use fund::common::time::SessionDate;
use fund::common::viability::ViabilityRead;
use fund::records::{shipped_journal, shipped_sessions};
use fund::storage::Bucket;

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
    let (viability, record) = match newest_readings(&profile).await {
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
        Ok(Some(economics)) => print_economics(&economics, record),
        Ok(None) => println!("Economics\n  no economics file, so only the trading half is shown"),
        Err(cause) => {
            eprintln!("The economics file did not read: {cause}");
            return ExitCode::FAILURE;
        }
    }
    ExitCode::SUCCESS
}

/// The newest viability reading and live record among the newest `SEARCHED_SESSIONS` sessions the trader shipped.
async fn newest_readings(
    profile: &Bucket,
) -> Result<
    (
        Option<(SessionDate, Box<ViabilityRead>)>,
        Option<Box<LiveRecordRead>>,
    ),
    String,
> {
    let sessions = shipped_sessions(profile, Host::Trader)
        .await
        .map_err(|error| error.to_string())?;
    let (mut viability, mut record) = (None, None);
    for session in sessions.iter().rev().take(SEARCHED_SESSIONS) {
        let lines = shipped_journal(profile, JournalKey::new(Host::Trader, *session))
            .await
            .map_err(|error| error.to_string())?;
        // Lines run oldest first, so within a session the last one found is its newest.
        let (mut session_viability, mut session_record) = (None, None);
        let unread = observations(&lines, |_, observation| match found(observation) {
            Some(Found::Viability(reading)) => session_viability = Some(reading),
            Some(Found::Record(read)) => session_record = Some(read),
            None => {}
        });
        if !unread.is_empty() {
            let mut kinds: BTreeMap<&str, usize> = BTreeMap::new();
            for line in &unread {
                *kinds
                    .entry(line.event_type().unwrap_or("unnamed"))
                    .or_default() += 1;
            }
            eprintln!("Lines of {session}'s journal that did not read: {kinds:?}");
        }
        viability = viability.or(session_viability.map(|reading| (*session, reading)));
        record = record.or(session_record);
        if viability.is_some() && record.is_some() {
            break;
        }
    }
    Ok((viability, record))
}

/// A reading the report prints.
enum Found {
    Viability(Box<ViabilityRead>),
    Record(Box<LiveRecordRead>),
}

/// The reading `observation` holds, `None` for every record the report does not print.
fn found(observation: Observation) -> Option<Found> {
    match observation {
        Observation::ViabilityRead(reading) => Some(Found::Viability(reading)),
        Observation::LiveRecordRead(read) => Some(Found::Record(read)),
        Observation::ConfigurationResolved(_)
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
        | Observation::SessionClosed(_)
        | Observation::EquityObserved(_)
        | Observation::CapitalFlowsRead(_)
        | Observation::LedgerFolded(_)
        | Observation::LedgerRefused(_) => None,
    }
}

/// The economics file, `None` when the profile bucket holds none; listed before it is read, as the attribution file is.
async fn read_economics(profile: &Bucket) -> Result<Option<Economics>, String> {
    let key = ConfigurationKey::Economics;
    let listed = profile
        .list(&SeriesPrefix::economics())
        .await
        .map_err(|error| error.to_string())?;
    if !listed.contains(&ObjectKey::path(&key)) {
        return Ok(None);
    }
    let bytes = profile
        .get(&key)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "the economics file was listed but is gone".to_string())?;
    let text = String::from_utf8(bytes).map_err(|error| error.to_string())?;
    Economics::parse(&text)
        .map(Some)
        .map_err(|refusal| refusal.to_string())
}

fn print_record(read: &LiveRecordRead) {
    println!("  known at {}", read.known_at());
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
    println!(
        "  worst session {} at {:.2}bp; drawdown {:?}",
        record.worst().session(),
        record.worst().reading() * 10_000.0,
        record.drawdown()
    );
    print_margin(record);
}

fn print_margin(record: &LiveRecord) {
    match record.index() {
        IndexReading::Read(beside) => println!(
            "  Sharpe {:.2} beside the index's {:.2}",
            beside.result().annualized(),
            beside.index().annualized()
        ),
        IndexReading::Refused { cause } => println!("  no Sharpe beside the index: {cause}"),
    }
    match record.interval() {
        Ok(interval) => println!(
            "  margin {:.2} over the index, interval {:.2} to {:.2} (standard error {:.2}), against a target of \
             {SHARPE_MARGIN_OVER_INDEX}",
            interval.margin(),
            interval.lower(),
            interval.upper(),
            interval.standard_error()
        ),
        Err(cause) => println!("  no interval on the margin: {cause}"),
    }
}

/// The fee stream at the live record's return when one was read, and the assets the fees break even at.
fn print_economics(economics: &Economics, record: Option<LiveRecord>) {
    println!("Economics");
    println!("  capital {}", presented(economics.capital()));
    for (name, cost) in economics.costs() {
        println!("  cost {name}: {} a year", presented(*cost));
    }
    let annual = record.map(|record| AnnualRate::annualized(record.mean_return()));
    let rate = match annual {
        Some(Ok(rate)) => rate,
        Some(Err(refusal)) => return println!("  the record's return is not a rate: {refusal}"),
        None => return println!("  no live record, so no fee stream is read"),
    };
    let stream = economics.fee_stream(rate);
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
