//! Trades one session on the Alpaca account its parameters state: streams the SIP into a fold opened on the archive's
//! bars and decides on its reads and each built decision bar until the close. Exits 0 at the close or with no session,
//! every record shipped; 1 when it halted, stopped or did not ship; 2 unstarted.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::num::NonZeroU16;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::time::MissedTickBehavior;
use tracing::Instrument;

use fund::broker::{AlpacaAccount, Broker, BrokerError};
use fund::common::book::{Book, Fill, ValuationRefusal};
use fund::common::capital::{
    Attribution, BooksRefusal, CapitalFlowsRead, EquityObserved, Ledger, LedgerFolded,
    LedgerRefused, fold, observed_equity,
};
use fund::common::cost::lineage::{
    Chain, CostModelFollowed, CostRule, Followed, Journaled, LineageRead, RootRefusal, Step, Walk,
    follow, sessions,
};
use fund::common::cost::model::{CostKey, CostModel, CostOpenRefusal, CostPin};
use fund::common::cost::refit::{
    CostModelRefitRefused, Reach, RefitRefusal, Refitting, next_version, origin,
};
use fund::common::drift::drift;
use fund::common::fold::context::{ContextRefusal, DailyLookback, SessionContext};
use fund::common::fold::halt::halt_window_opens;
use fund::common::fold::market::{MarketSet, MarketSetRefusal};
use fund::common::fold::read::IndexName;
use fund::common::fold::timing::PointInTime;
use fund::common::fold::{EventFold, Members, OpenRefusal};
use fund::common::journal::{NamesWatched, Observation, ReadLine, SessionOpened};
use fund::common::laboratory::universe::{Admission, UniverseRefusal, UniverseSize, universe};
use fund::common::learning::boosting::ensemble::Booster;
use fund::common::learning::registry::{Model, ModelName, ModelRefusal};
use fund::common::learning::ridge::Ridge;
use fund::common::market::quote_conditions::{LettersRefusal, QuoteLetters};
use fund::common::market::record::BarInterval;
use fund::common::market::state::MarketState;
use fund::common::market::ticks::RefusedCasts;
use fund::common::market::trade_bars::TradeBar;
use fund::common::market::{DollarVolume, Price, Symbol};
use fund::common::monoid::{Monoid, Tally};
use fund::common::order::{MarkoutRead, unfollowed};
use fund::common::playbook::{
    OpenedModel, PlayRefusal, Playbook, PlaybookRead, PlaybookRefusal, Played, ScorerKind,
};
use fund::common::standing::{HaltCause, SessionClosed, SessionEnding};
use fund::common::storage::{
    ConfigurationKey, Host, JournalKey, Key, ModelFile, ObjectKey, Provider, ReferenceKey,
    ReferenceTable, SeriesPrefix, Service, TradesKey,
};
use fund::common::strategy::Decide;
use fund::common::time::calendar::TradingCalendar;
use fund::common::time::{SessionDate, SessionRange};
use fund::common::viability::{CoverageRead, CoverageSource};
use fund::execution::CachedTradability;
use fund::ingest::alpaca::Alpaca;
use fund::ingest::{FetchError, VariableRefusal};
use fund::journal::Journal;
use fund::records::{RefusedToStart, resolved, ship_logged, start};
use fund::storage::reference::{
    ReferenceRefusal, SnapshotError, decode_details_snapshot, latest_conditions,
    latest_quote_conditions, latest_snapshot,
};
use fund::storage::{Bucket, BucketError, parquet, trade_bars};
use fund::trader::live::{
    Decoder, GapFilled, LiveFold, Streamed, StreamedTape, Undecoded, crosses_warning, mounting,
    send_events,
};
use fund::trader::parameters::{FoldSettings, Parameters};
use fund::trader::{
    DecisionInterval, Session, SessionError, Standing, coverage, coverage_from_fills, last_closes,
    resumed, warm,
};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

const SERVICE: &str = "trader";
/// Calendar days read back for the daily lookback's sessions and the previous session, past holidays and weekends.
const CALENDAR_DAYS_BACK: i64 = 120;
/// How long the streamed trades are kept for the minute bars, past the latest minute's recheck.
const TRADES_KEPT: TimeDelta = TimeDelta::minutes(15);
/// How long past the close a run waits for the last minutes to be built before it reads the book regardless.
const CLOSE_GRACE: TimeDelta = TimeDelta::minutes(5);
const TICK: Duration = Duration::from_secs(1);
/// How long after the quote stream stops or refuses it is opened again.
const RECONNECT_WAIT: Duration = Duration::from_secs(5);

#[tokio::main]
async fn main() -> ExitCode {
    let today = SessionDate::at(Utc::now());
    let service = Service::new(SERVICE).expect("the service name is one path segment");
    let parameters = Parameters::from_environment();
    let started = start(service.clone(), today);
    let span = started.span();
    async move {
        let (parameters, configuration) = match resolved(parameters) {
            Ok(resolved) => resolved,
            Err(refused) => return refused.into(),
        };
        // Held until the process exits, so two traders never send orders against one account.
        let (mut journal, _lock) = match started.open(parameters.journal_directory(), configuration)
        {
            Ok(opened) => opened,
            Err(refused) => return refused.into(),
        };
        // From here every exit runs through the closing step below, so the journal always holds the session's end.
        let sdk_configuration = aws_config::load_from_env().await;
        let profile = Bucket::profile(&sdk_configuration);
        let archive = Bucket::archive(&sdk_configuration);
        let mut refit_refused = None;
        let mut books_refused = None;
        let traded = match (&profile, &archive) {
            (Ok(profile), Ok(archive)) => {
                trade(
                    &parameters,
                    profile,
                    archive,
                    &mut journal,
                    today,
                    &mut refit_refused,
                    &mut books_refused,
                )
                .await
            }
            (Err(refusal), _) | (_, Err(refusal)) => Err(Stopped::BeforeTheOpen(
                StartRefusal::Bucket(refusal.clone()),
            )),
        };
        let closed = SessionClosed::new(today, ending(&traded));
        let journaled = journal.append(Utc::now(), Observation::SessionClosed(closed));
        let outcome = match traded {
            Ok(Ran::NoSession) => {
                tracing::info!(%today, "No session today");
                ExitCode::SUCCESS
            }
            Ok(Ran::ToTheClose) => {
                tracing::info!("Session ran to the close");
                ExitCode::SUCCESS
            }
            Ok(Ran::Halted(cause)) => {
                tracing::error!(?cause, "Session halted");
                ExitCode::FAILURE
            }
            Ok(Ran::HeldAtTheClose { positions }) => {
                tracing::error!(positions, "Positions held at the close");
                ExitCode::FAILURE
            }
            Err(Stopped::BeforeTheOpen(refusal)) => {
                tracing::error!(%refusal, "Session did not start");
                RefusedToStart.into()
            }
            Err(Stopped::Trading(refusal)) => {
                tracing::error!(%refusal, "Session stopped");
                ExitCode::FAILURE
            }
        };
        // A refused refit or unkept books were journaled and logged when they happened, and fail a run that otherwise
        // succeeded, which raises the host's alarm.
        let refused = refit_refused.is_some() || books_refused.is_some();
        let outcome = match (refused, outcome == ExitCode::SUCCESS) {
            (true, true) => ExitCode::FAILURE,
            (true, false) | (false, true | false) => outcome,
        };
        let outcome = match journaled {
            Ok(()) => outcome,
            Err(error) => {
                tracing::error!(%error, "Session close was not journaled");
                if outcome == ExitCode::SUCCESS {
                    ExitCode::FAILURE
                } else {
                    outcome
                }
            }
        };
        let profile = match profile {
            Ok(profile) => profile,
            // The refusal was logged as the reason the session did not start.
            Err(_) => return outcome,
        };
        let all_shipped = ship_logged(
            &profile,
            Host::Trader,
            &service,
            parameters.journal_directory(),
            parameters.log_directory(),
        )
        .await;
        match (outcome == ExitCode::SUCCESS, all_shipped) {
            (true, false) => ExitCode::FAILURE,
            (true, true) | (false, true | false) => outcome,
        }
    }
    .instrument(span)
    .await
}

/// How a session ended without error.
enum Ran {
    NoSession,
    /// Ran to the close and the account held nothing there.
    ToTheClose,
    Halted(HaltCause),
    /// Ran to the close but the account still held positions, as when unread minutes kept the session from going flat.
    HeldAtTheClose {
        positions: usize,
    },
}

/// Why a session stopped, before any order could be sent or after.
enum Stopped {
    BeforeTheOpen(StartRefusal),
    Trading(TradingStop),
}

/// Why a session did not start, kept as the refused step's own cause.
#[derive(Debug, thiserror::Error)]
enum StartRefusal {
    #[error("the archive client refused: {0}")]
    Bucket(VariableRefusal),
    #[error("the Alpaca client refused: {0}")]
    Alpaca(VariableRefusal),
    #[error("the playbook was not read: {0}")]
    PlaybookUnread(BucketError),
    #[error("no playbook is uploaded at {}", .key.path())]
    PlaybookAbsent { key: ConfigurationKey },
    #[error("the playbook is not UTF-8 text: {0}")]
    PlaybookNotText(std::string::FromUtf8Error),
    #[error("the playbook was refused: {0}")]
    Playbook(PlaybookRefusal),
    #[error("the model {} was not read: {error}", .key.path())]
    ModelUnread {
        key: ConfigurationKey,
        error: BucketError,
    },
    #[error("no model is uploaded at {}", .key.path())]
    ModelAbsent { key: ConfigurationKey },
    #[error("the model was refused: {0}")]
    Model(ModelRefusal),
    #[error("the playbook could not be played: {0}")]
    Play(PlayRefusal),
    #[error("the cost model was not read: {0}")]
    CostUnread(BucketError),
    #[error("no cost model is uploaded at {}", .key.path())]
    CostAbsent { key: ConfigurationKey },
    #[error("the cost model was refused: {0}")]
    Cost(CostOpenRefusal),
    #[error("the cost model's versions were not read: {0}")]
    CostVersionsUnread(RefitRefusal),
    #[error("the cost lineage's root was refused: {0}")]
    CostRoot(RootRefusal),
    #[error("the calendar was not read: {0}")]
    Calendar(FetchError),
    #[error("the session closed at {close}")]
    AfterClose { close: DateTime<Utc> },
    #[error("the conditions were not read: {0}")]
    Conditions(SnapshotError),
    #[error("the quote conditions were not read: {0}")]
    QuoteConditions(SnapshotError),
    #[error("the quote conditions do not place every letter: {0}")]
    QuoteLetters(LettersRefusal),
    #[error("{0}")]
    Daily(DailyRefusal),
    #[error("the fold was not opened: {0}")]
    Fold(OpenRefusal),
    #[error("the book was not read: {0}")]
    Book(BrokerError),
    #[error("the session's fills were not read: {0}")]
    Fills(BrokerError),
    #[error("the session's fills moved from {before} to {after} while the book was read")]
    FillsMoved { before: usize, after: usize },
    #[error("{0}")]
    PreviousSession(PreviousRefusal),
    #[error("the opening was not valued: {0}")]
    Opening(ValuationRefusal),
    #[error("the journal refused a write: {0}")]
    Journal(io::Error),
}

/// Why the previous session's bars did not warm the state.
#[derive(Debug, thiserror::Error)]
enum PreviousRefusal {
    #[error("no trading day in the {CALENDAR_DAYS_BACK} days before {today}")]
    NoTradingDay { today: SessionDate },
    #[error("the previous session was not read: {0}")]
    Bucket(BucketError),
    #[error("{} is not archived", Key::from(*.key).path())]
    NotArchived { key: TradesKey },
    #[error("{} not decoded: {refusal}", Key::from(*.key).path())]
    Decode {
        key: TradesKey,
        refusal: parquet::DecodeRefusal,
    },
}

/// Why the archive's daily bars did not open the session's fold.
#[derive(Debug, thiserror::Error)]
enum DailyRefusal {
    #[error("a daily file was not read: {0}")]
    Bucket(BucketError),
    #[error("{} not decoded: {refusal}", Key::from(*.key).path())]
    Decode {
        key: TradesKey,
        refusal: parquet::DecodeRefusal,
    },
    #[error("no security details snapshot before {today}")]
    NoDetails { today: SessionDate },
    #[error("{} vanished", Key::from(*.key).path())]
    DetailsVanished { key: ReferenceKey },
    #[error("the security details did not read: {0:?}")]
    Details(ReferenceRefusal),
    #[error("the universe was refused: {0}")]
    Universe(UniverseRefusal),
    #[error("the market set was refused: {0}")]
    MarketSet(MarketSetRefusal),
    #[error("a context was refused: {0}")]
    Context(ContextRefusal),
}

/// Why a session that had opened stopped trading.
#[derive(Debug, thiserror::Error)]
enum TradingStop {
    #[error("{0}")]
    Session(SessionError),
    #[error("the book was not read at the close: {0}")]
    Book(BrokerError),
    #[error("the host sent the run its terminate signal")]
    Terminated,
}

/// How a session ended, as journaled; a halt's cause is journaled when it happens, and a stop's reason is logged.
fn ending(traded: &Result<Ran, Stopped>) -> SessionEnding {
    match traded {
        Ok(Ran::NoSession) => SessionEnding::NoSession,
        Ok(Ran::ToTheClose) => SessionEnding::ToTheClose,
        Ok(Ran::Halted(_)) => SessionEnding::Halted,
        Ok(Ran::HeldAtTheClose { positions }) => SessionEnding::HeldAtTheClose {
            positions: *positions,
        },
        Err(Stopped::BeforeTheOpen(_)) => SessionEnding::StoppedBeforeTheOpen,
        Err(Stopped::Trading(_)) => SessionEnding::StoppedTrading,
    }
}

/// The cost model version a run prices with, as its playbook's rule reached it, which the run's refit folds into.
enum CostChosen {
    Pinned { pin: CostPin, model: CostModel },
    Lineage(Box<Followed>),
}

impl CostChosen {
    /// The model every decision of the run is priced with.
    fn model(&self) -> &CostModel {
        match self {
            Self::Pinned { model, .. } => model,
            Self::Lineage(followed) => followed.model(),
        }
    }

    /// The record journaled at the run's start, naming the version chosen.
    fn record(&self) -> CostModelFollowed {
        match self {
            Self::Pinned { pin, .. } => CostModelFollowed::pinned(pin),
            Self::Lineage(followed) => followed.record().clone(),
        }
    }

    /// The name the run's refit writes under, which a refused refit's record names.
    fn name(&self) -> &ModelName {
        match self {
            Self::Pinned { pin, .. } => pin.key().name(),
            Self::Lineage(followed) => followed.record().chosen().key().name(),
        }
    }
}

/// Reads the profile's uploaded playbook and the cost model its rule chooses, and journals both, so the session's
/// records name the playbook it traded under and a replay opens the same cost model version.
async fn read_playbook(
    profile: &Bucket,
    journal: &mut Journal,
) -> Result<(Playbook, CostChosen), StartRefusal> {
    let key = ConfigurationKey::Playbook;
    let bytes = match profile.get(&key).await {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return Err(StartRefusal::PlaybookAbsent { key }),
        Err(error) => return Err(StartRefusal::PlaybookUnread(error)),
    };
    let contents = String::from_utf8(bytes).map_err(StartRefusal::PlaybookNotText)?;
    let playbook = Playbook::parse(&contents).map_err(StartRefusal::Playbook)?;
    let chosen = match playbook.cost() {
        CostRule::Pinned(pin) => {
            let key = ConfigurationKey::CostModel(pin.key().clone());
            let bytes = match profile.get(&key).await {
                Ok(Some(bytes)) => bytes,
                Ok(None) => return Err(StartRefusal::CostAbsent { key }),
                Err(error) => return Err(StartRefusal::CostUnread(error)),
            };
            let model = CostModel::open(pin, &bytes).map_err(StartRefusal::Cost)?;
            CostChosen::Pinned {
                pin: pin.clone(),
                model,
            }
        }
        CostRule::Lineage { root } => {
            CostChosen::Lineage(Box::new(follow_lineage(profile, journal, root).await?))
        }
    };
    let followed = chosen.record();
    let version = followed.chosen().key().version().get();
    let length = followed.length().get();
    match followed.chain() {
        Chain::Pinned => tracing::info!(version, length, "Cost model pinned"),
        Chain::Lineage {
            refusals,
            unreached,
        } => match refusals.as_slice() {
            [] => tracing::info!(version, length, unreached, "Cost model followed"),
            [..] => tracing::warn!(
                version,
                length,
                ?refusals,
                unreached,
                "Cost model followed past refused versions"
            ),
        },
    }
    journal
        .append(
            Utc::now(),
            Observation::PlaybookRead(PlaybookRead::new(contents)),
        )
        .map_err(StartRefusal::Journal)?;
    journal
        .append(
            Utc::now(),
            Observation::CostModelFollowed(Box::new(followed)),
        )
        .map_err(StartRefusal::Journal)?;
    Ok((playbook, chosen))
}

/// The newest version a verified chain reaches from `root`, read newest first through the root and the versions below it
/// written in its session, each refit's runs and journaled bytes checked against the journals of the sessions the
/// versions name.
async fn follow_lineage(
    profile: &Bucket,
    journal: &Journal,
    root: &CostPin,
) -> Result<Followed, StartRefusal> {
    let mut read = LineageRead::new(root);
    let versions = stored_costs(profile, root.key().name(), |key, bytes| {
        Ok(read.step(key, bytes))
    })
    .await
    .map_err(StartRefusal::CostVersionsUnread)?;
    let shipped = shipped_sessions(profile).await;
    let journaled = boot_journaled(
        sessions(root, &versions),
        shipped,
        async |shipped, session| session_journal(profile, journal, shipped, session).await,
    )
    .await;
    follow(root, &versions, &journaled).map_err(StartRefusal::CostRoot)
}

/// What the journals of `sessions` hold for following a lineage at boot, each read by `read` beside the sessions
/// `shipped` lists. A failed listing leaves this host's own journals, and a journal that does not read holds nothing,
/// each logged: a link it vouched for is then refused at its own version and the run follows the version below, where
/// refusing the run would repeat on every boot until an operator re-rooted.
async fn boot_journaled(
    sessions: BTreeSet<SessionDate>,
    shipped: Result<BTreeSet<SessionDate>, BucketError>,
    read: impl AsyncFn(&BTreeSet<SessionDate>, SessionDate) -> Result<SessionLines, String>,
) -> Journaled {
    let shipped = shipped.unwrap_or_else(|error| {
        tracing::error!(%error, "Cost lineage reads this host's journals alone: the shipped ones were not listed");
        BTreeSet::new()
    });
    let mut journaled = Journaled::default();
    for session in sessions {
        let lines = match read(&shipped, session).await {
            Ok(lines) => lines.lines(),
            Err(cause) => {
                tracing::error!(%cause, %session, "Cost lineage reads a journal as holding nothing: it did not read");
                Vec::new()
            }
        };
        journaled = journaled.combine(Journaled::of(session, &lines));
    }
    journaled
}

/// The sessions whose journal this host shipped to the profile bucket, listed rather than probed, since a read of a
/// session never shipped is refused under the trader's grant rather than answered absent.
async fn shipped_sessions(profile: &Bucket) -> Result<BTreeSet<SessionDate>, BucketError> {
    let listed = profile.list(&SeriesPrefix::journals(Host::Trader)).await?;
    Ok(listed_sessions(&listed))
}

/// The session of each journal key among `paths`, every other path left out.
fn listed_sessions(paths: &[String]) -> BTreeSet<SessionDate> {
    paths
        .iter()
        .filter_map(|path| match path.parse::<Key>() {
            Ok(Key::Journal(key)) => Some(key.session()),
            Ok(
                Key::Quotes(_)
                | Key::Trades(_)
                | Key::Reference(_)
                | Key::RawQuotes { .. }
                | Key::RawTrades { .. }
                | Key::RawReference(_)
                | Key::Ticks(_)
                | Key::Logs(_),
            )
            | Err(_) => None,
        })
        .collect()
}

/// `session`'s journal as this host's own file and the shipped copy together hold it, the shipped copy read only when
/// `shipped` lists it.
async fn session_journal(
    profile: &Bucket,
    journal: &Journal,
    shipped: &BTreeSet<SessionDate>,
    session: SessionDate,
) -> Result<SessionLines, String> {
    let local = journal
        .session_lines(session)
        .map_err(|error| error.to_string())?;
    let fetch = async |session| {
        let key = JournalKey::new(Host::Trader, session);
        match profile.get(&Key::from(key)).await {
            Ok(Some(bytes)) => fund::storage::journal::decode(&key, bytes)
                .map_err(|refusal| format!("{refusal:?}")),
            Ok(None) => Err(format!("the journal of {session} was listed but is gone")),
            Err(error) => Err(error.to_string()),
        }
    };
    session_lines(local, shipped, session, fetch).await
}

/// `session`'s lines from `local`, this host's own, merged with the shipped copy `fetch` reads, which is asked for only
/// when `shipped` lists the session, so a host replacing another within a session still reads the records the earlier
/// one shipped; a failed read of a listed session is an error, never absence.
async fn session_lines(
    local: Vec<ReadLine>,
    shipped: &BTreeSet<SessionDate>,
    session: SessionDate,
    fetch: impl AsyncFnOnce(SessionDate) -> Result<Vec<ReadLine>, String>,
) -> Result<SessionLines, String> {
    let shipped = match shipped.contains(&session) {
        true => Some(fetch(session).await?),
        false => None,
    };
    Ok(SessionLines::of(local, shipped))
}

/// A session's journal lines, or that neither this host nor the shipped copies hold any.
#[derive(Debug, PartialEq)]
enum SessionLines {
    Found(Vec<ReadLine>),
    Absent,
}

impl SessionLines {
    /// The shipped copy's lines with each of `local`'s it lacks after them, a record known by its run and sequence;
    /// absent when neither holds a line.
    fn of(local: Vec<ReadLine>, shipped: Option<Vec<ReadLine>>) -> Self {
        match (local.is_empty(), shipped) {
            (true, None) => Self::Absent,
            (false, None) => Self::Found(local),
            (true | false, Some(shipped)) => {
                Self::Found(fund::common::journal::merge(shipped, local))
            }
        }
    }

    /// The lines found, none when absent.
    fn lines(self) -> Vec<ReadLine> {
        match self {
            Self::Found(lines) => lines,
            Self::Absent => Vec::new(),
        }
    }
}

/// The lines a refit folds from `found`, each by its session, and the trading days of `calendar` found in neither
/// place, which held no runs to fold and are skipped; an absent day the calendar does not trade is not named.
fn fold_sessions(
    found: Vec<(SessionDate, SessionLines)>,
    calendar: &TradingCalendar,
) -> (Vec<(SessionDate, Vec<ReadLine>)>, BTreeSet<SessionDate>) {
    let mut journals = Vec::new();
    let mut absent = BTreeSet::new();
    for (session, lines) in found {
        match (lines, calendar.is_trading_day(session)) {
            (SessionLines::Absent, true) => {
                absent.insert(session);
            }
            (SessionLines::Absent, false) => {}
            (SessionLines::Found(lines), true | false) => {
                journals.push((session, lines));
            }
        }
    }
    (journals, absent)
}

/// Reads and opens each model the playbook pins and an entry reads, by the family the entry names.
async fn read_models(
    profile: &Bucket,
    playbook: &Playbook,
) -> Result<BTreeMap<fund::common::learning::registry::ModelName, OpenedModel>, StartRefusal> {
    let scorers = playbook.scorers();
    let mut opened = BTreeMap::new();
    for pin in playbook.models() {
        let Some(scorer) = scorers.get(pin.key().name()) else {
            continue;
        };
        let read = async |file| {
            let key = ConfigurationKey::Model {
                key: pin.key().clone(),
                file,
            };
            match profile.get(&key).await {
                Ok(Some(bytes)) => Ok(bytes),
                Ok(None) => Err(StartRefusal::ModelAbsent { key }),
                Err(error) => Err(StartRefusal::ModelUnread { key, error }),
            }
        };
        let manifest = read(ModelFile::Manifest).await?;
        let weights = read(ModelFile::Weights).await?;
        let model = match scorer {
            ScorerKind::Ridge => {
                Model::<Ridge>::open_as_stored(pin, &manifest, &weights).map(OpenedModel::Ridge)
            }
            ScorerKind::Booster => {
                Model::<Booster>::open_as_stored(pin, &manifest, &weights).map(OpenedModel::Booster)
            }
        }
        .map_err(StartRefusal::Model)?;
        opened.insert(pin.key().name().clone(), model);
    }
    Ok(opened)
}

/// The session's fold at `point_in_time` under `settings`: its traded names those of the `configured` universe the
/// archive's daily bars rank, each with its context, the market set the same ranking selects, and every other name of
/// `symbols` watched for its quote, so a name held or filled outside the universe is priced for its exit, never read.
async fn open_fold(
    archive: &Bucket,
    calendar: &TradingCalendar,
    today: SessionDate,
    configured: &BTreeSet<Symbol>,
    symbols: &BTreeSet<Symbol>,
    point_in_time: PointInTime,
    settings: FoldSettings,
) -> Result<EventFold, StartRefusal> {
    let daily = StartRefusal::Daily;
    let lookback = DailyLookback::before(calendar, today);
    let mut bars: Vec<TradeBar> = Vec::new();
    let mut absent = 0_usize;
    for day in lookback.days() {
        let key = TradesKey::new(Provider::Alpaca, BarInterval::OneDay, *day);
        match archive
            .get(&Key::from(key))
            .await
            .map_err(|error| daily(DailyRefusal::Bucket(error)))?
        {
            Some(bytes) => match trade_bars::decode(&key, bytes) {
                Ok((decoded, _)) => bars.extend(decoded.into_rows()),
                Err(refusal) => return Err(daily(DailyRefusal::Decode { key, refusal })),
            },
            None => absent += 1,
        }
    }
    if absent > 0 {
        tracing::warn!(absent, "Daily bars absent from the lookback");
    }
    let details_key = latest_snapshot(
        archive,
        Provider::Massive,
        ReferenceTable::SecurityDetails,
        Some(today),
    )
    .await
    .map_err(|error| daily(DailyRefusal::Bucket(error)))?
    .ok_or(daily(DailyRefusal::NoDetails { today }))?;
    let details_bytes = archive
        .get(&Key::from(details_key))
        .await
        .map_err(|error| daily(DailyRefusal::Bucket(error)))?
        .ok_or(daily(DailyRefusal::DetailsVanished { key: details_key }))?;
    let (details, _) = decode_details_snapshot(&details_key, details_bytes)
        .map_err(|refusal| daily(DailyRefusal::Details(refusal)))?;
    // Ranked as the laboratory ranks a session's names, so market flow sums the same set live as in a study.
    let ranked = universe(
        today,
        bars.iter(),
        &details,
        |_, _| true,
        UniverseSize::new(NonZeroU16::MAX),
        Admission::CommonStocks,
    )
    .map_err(|refusal| daily(DailyRefusal::Universe(refusal)))?;
    let market = MarketSet::of(&ranked, settings.market())
        .map_err(|refusal| daily(DailyRefusal::MarketSet(refusal)))?;
    let mut closes: BTreeMap<Symbol, BTreeMap<SessionDate, Price>> = BTreeMap::new();
    for bar in &bars {
        if let Some(open_close) = bar.sums().open_close() {
            closes
                .entry(bar.symbol().clone())
                .or_default()
                .insert(SessionDate::at(bar.timestamp()), open_close.close().price());
        }
    }
    let empty = BTreeMap::new();
    let index = closes.get(&IndexName::Spy.symbol()).unwrap_or(&empty);
    let read = traded(
        configured,
        ranked.members().iter().map(|member| member.symbol()),
    );
    let contexts = ranked
        .members()
        .iter()
        .filter(|member| read.contains(member.symbol()))
        .map(|member| {
            SessionContext::new(
                &lookback,
                member.symbol(),
                member.rank(),
                member.industry(),
                closes.get(member.symbol()).unwrap_or(&empty),
                index,
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|refusal| daily(DailyRefusal::Context(refusal)))?;
    let watched = unranked(
        symbols,
        contexts.iter().map(SessionContext::symbol).collect(),
    );
    if !watched.is_empty() {
        tracing::warn!(
            ?watched,
            "Names unranked, watched for quotes and never read"
        );
    }
    let session = calendar
        .session(today)
        .expect("the fold opens only on a published session");
    let members = Members::new(contexts, market).watching(watched);
    EventFold::open(session, point_in_time, members, settings.halts()).map_err(StartRefusal::Fold)
}

/// Those of the `universe` among the `ranked` names, the only names the fold reads; a name held or filled outside the
/// universe is ranked too, but only watched.
fn traded<'a>(
    universe: &BTreeSet<Symbol>,
    ranked: impl IntoIterator<Item = &'a Symbol>,
) -> BTreeSet<&'a Symbol> {
    ranked
        .into_iter()
        .filter(|symbol| universe.contains(*symbol))
        .collect()
}

/// Those of `symbols` the ranking gave no context, which the fold watches for their quotes alone.
fn unranked(symbols: &BTreeSet<Symbol>, traded: BTreeSet<&Symbol>) -> BTreeSet<Symbol> {
    symbols
        .iter()
        .filter(|symbol| !traded.contains(symbol))
        .cloned()
        .collect()
}

async fn trade(
    parameters: &Parameters,
    profile: &Bucket,
    archive: &Bucket,
    journal: &mut Journal,
    today: SessionDate,
    refit_refused: &mut Option<RefitRefusal>,
    books_refused: &mut Option<BooksRefusal>,
) -> Result<Ran, Stopped> {
    let refused = Stopped::BeforeTheOpen;
    let (playbook, chosen) = read_playbook(profile, journal).await.map_err(refused)?;
    let http_client = reqwest::Client::new();
    // The stated account alone picks the trading API, so `ALPACA_IS_PAPER` is never read on this path.
    let stated = parameters.account();
    let (rest, account, streaming) = match (
        Alpaca::for_account(http_client.clone(), stated),
        Alpaca::for_account(http_client.clone(), stated),
        Alpaca::for_account(http_client, stated),
    ) {
        (Ok(rest), Ok(account), Ok(streaming)) => (rest, account, streaming),
        (Err(refusal), _, _) | (_, Err(refusal), _) | (_, _, Err(refusal)) => {
            return Err(refused(StartRefusal::Alpaca(refusal)));
        }
    };
    let broker = AlpacaAccount::new(account);
    let opened = read_models(profile, &playbook).await.map_err(refused)?;
    let strategy: Played = playbook
        .play(parameters.universe().symbols(), &opened, broker.paper())
        .map_err(|refusal| refused(StartRefusal::Play(refusal)))?;
    let calendar = rest
        .calendar(
            SessionRange::single(today)
                .reaching_back_to(today.plus_calendar_days(-CALENDAR_DAYS_BACK)),
        )
        .await
        .map_err(|error| refused(StartRefusal::Calendar(error)))?;
    let Some((open, close)) = calendar.session(today).map(|session| session.hours()) else {
        return Ok(Ran::NoSession);
    };
    if Utc::now() >= close {
        return Err(refused(StartRefusal::AfterClose { close }));
    }
    let (_, conditions) = latest_conditions(archive)
        .await
        .map_err(|error| refused(StartRefusal::Conditions(error)))?;
    let (_, quote_conditions) = latest_quote_conditions(archive)
        .await
        .map_err(|error| refused(StartRefusal::QuoteConditions(error)))?;
    let letters = QuoteLetters::of(&quote_conditions)
        .map_err(|refusal| refused(StartRefusal::QuoteLetters(refusal)))?;
    // A run restarted within the session unwinds the fills an earlier run made, so its losses run from the open; read
    // on both sides of the book, so an order left open that fills between them refuses the start.
    let read_fills = || async {
        broker
            .fills(today.midnight())
            .await
            .map_err(|error| refused(StartRefusal::Fills(error)))
    };
    let fills = read_fills().await?;
    let book = broker
        .book()
        .await
        .map_err(|error| refused(StartRefusal::Book(error)))?;
    let after = read_fills().await?;
    if after != fills {
        return Err(refused(StartRefusal::FillsMoved {
            before: fills.len(),
            after: after.len(),
        }));
    }
    // Names held outside the universe, or traded earlier in the session, are watched too, since the book cannot be
    // valued without their prices.
    let symbols: BTreeSet<Symbol> = parameters
        .universe()
        .symbols()
        .iter()
        .chain(book.positions().keys())
        .chain(fills.iter().map(Fill::symbol))
        .cloned()
        .collect();
    let decision = parameters.settings().decision();
    let (previous, closes) = previous_bars(archive, &calendar, today, &symbols, decision)
        .await
        .map_err(|refusal| refused(StartRefusal::PreviousSession(refusal)))?;
    let (opened, opening, losses) = resumed(&book, &fills, |symbol| closes.get(symbol).copied())
        .map_err(|refusal| refused(StartRefusal::Opening(refusal)))?;
    let fold = open_fold(
        archive,
        &calendar,
        today,
        parameters.universe().symbols(),
        &symbols,
        parameters.point_in_time(playbook.forecast_timing()),
        parameters.fold(),
    )
    .await
    .map_err(refused)?;
    let decoder = Decoder::new(
        fold.names().cloned().collect(),
        symbols.clone(),
        letters,
        conditions.clone(),
        open,
    );
    let started = Utc::now();
    journal
        .append(
            started,
            Observation::SessionOpened(SessionOpened::new(today, &opened, opening)),
        )
        .map_err(|error| refused(StartRefusal::Journal(error)))?;
    let watched = fold.members().watched().clone();
    journal
        .append(
            started,
            Observation::NamesWatched(NamesWatched::new(watched)),
        )
        .map_err(|error| refused(StartRefusal::Journal(error)))?;
    tracing::info!(
        %open,
        %close,
        cash = book.cash().dollars(),
        positions = book.positions().len(),
        fills = fills.len(),
        opening = opening.dollars(),
        "Session opened"
    );
    // A run after another run's opening or decision resumes the session, so its tally misses what that run
    // admitted; the start is the session-opened record's instant, and an unread journal falls back to the fills.
    let coverage = match journal.session_lines(today) {
        Ok(lines) => CoverageRead::new(
            coverage(&lines, journal.run_id(), started),
            CoverageSource::Journal,
        ),
        Err(error) => {
            tracing::warn!(%error, "Journal unread, coverage read from the fills");
            CoverageRead::new(
                coverage_from_fills(&fills, started),
                CoverageSource::Fills {
                    journal_unread: error.to_string(),
                },
            )
        }
    };
    // The stream opens before the open so a pause a name carries into the session reaches the fold, and from the open
    // the tape counts it down until it first subscribes, so a run started late reads back what it missed.
    let tape = Arc::new(StreamedTape::new(TRADES_KEPT, open));
    let (sender, mut receiver) = unbounded_channel();
    let streaming = tokio::spawn(stream_ticks(streaming, decoder, Arc::clone(&tape), sender));
    sleep_until(open).await;
    let broker = CachedTradability::new(broker);
    // Each traded name's tradability and borrow are read once, before the first decision needs them.
    let traded: Vec<Symbol> = parameters.universe().symbols().iter().cloned().collect();
    if let Err(error) = fund::broker::Broker::tradability(&broker, &traded).await {
        tracing::warn!(%error, "Tradability not read ahead, read at the first decision");
    }
    let forecasts = playbook.forecasts();
    let mut session = Session::new(
        strategy,
        chosen.model().clone(),
        parameters.settings(),
        calendar.clone(),
        today,
        conditions,
        symbols.into_iter().collect(),
        previous,
        LiveFold::new(fold),
        book,
        opening,
        losses,
        open,
    );
    let minutes = GapFilled::new(tape.as_ref(), &rest);
    let mut ticks = tokio::time::interval(TICK);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
    // The stream is stopped on every way out of the session, so it never outlives the trading it feeds, a stop by the
    // host's terminate signal included.
    let trading = async {
        let mut streaming_ended = false;
        loop {
            let wake = session.next_wake();
            let reads = tokio::select! {
                biased;
                _ = ticks.tick() => {
                    let now = Utc::now();
                    let remaining = grace_remaining(now, close);
                    // What the stream queued while minutes were built is taken before the bar's decision reads quotes.
                    let intake = || queued(&mut receiver);
                    // Nothing is decided once the clock is past the close, so bounding a later advance cuts off only
                    // its reads.
                    let advanced = match (remaining, now >= close) {
                        (None, _) => None,
                        (Some(_), false) => Some(
                            session
                                .advance(&Utc::now, &minutes, &broker, journal, intake)
                                .await,
                        ),
                        (Some(remaining), true) => tokio::time::timeout(
                            remaining,
                            session.advance(&Utc::now, &minutes, &broker, journal, intake),
                        )
                        .await
                        .ok(),
                    };
                    let Some(advanced) = advanced else {
                        tracing::warn!(%close, "Last minutes not built by the close grace");
                        break;
                    };
                    let reads = match advanced {
                        Ok(reads) => reads,
                        Err(error) => return Err(Stopped::Trading(TradingStop::Session(error))),
                    };
                    match session.standing() {
                        Standing::Trading => {}
                        Standing::Halted(cause) => {
                            let cause = cause.clone();
                            let trade_size = playbook.trade_size();
                            journal_viability(
                                &mut session, &broker, &opened, today, trade_size, coverage, journal,
                            )
                            .await;
                            return Ok(Ran::Halted(cause));
                        }
                    }
                    if session.built_through_close() {
                        break;
                    }
                    reads
                }
                () = sleep_until_wake(wake) => session.receive(Utc::now(), queued(&mut receiver)),
                received = receiver.recv(), if !streaming_ended => match received {
                    Some(streamed) => session.receive(
                        Utc::now(),
                        std::iter::once(streamed).chain(queued(&mut receiver)),
                    ),
                    None => {
                        tracing::error!("Stream task ended");
                        streaming_ended = true;
                        Vec::new()
                    }
                },
            };
            // Only a forecast reads the fold's reads; a bar strategy decides at its bars alone.
            if forecasts {
                for read in reads {
                    if let Err(error) = session.on_read(&Utc::now, &read, &broker, journal).await {
                        return Err(Stopped::Trading(TradingStop::Session(error)));
                    }
                }
            }
            journal_markouts(session.markouts(), journal);
        }
        journal_viability(
            &mut session,
            &broker,
            &opened,
            today,
            playbook.trade_size(),
            coverage,
            journal,
        )
        .await;
        match broker.book().await {
            Ok(held) if held.positions().is_empty() => Ok(Ran::ToTheClose),
            Ok(held) => Ok(Ran::HeldAtTheClose {
                positions: held.positions().len(),
            }),
            Err(error) => Err(Stopped::Trading(TradingStop::Book(error))),
        }
    };
    let ran = until_terminated(trading, terminated()).await;
    // Every way out of a session that opened, an error's and a terminate signal's included, ends its markouts and
    // refits, so no stop leaves a fill of this run out of the loop; a refit refused here is the next run's to fold.
    journal_markouts(session.end_markouts(Utc::now(), ending(&ran)), journal);
    journal_drift(today, journal);
    *refit_refused = refit_cost(&broker, profile, &chosen, &calendar, today, journal)
        .await
        .err();
    *books_refused = keep_books(broker.inner(), profile, &rest, today, ending(&ran), journal)
        .await
        .err();
    tracing::info!(
        late = ?session.live().late(),
        unmatched = ?tape.unmatched(),
        refused = tape.refused(),
        "Stream folded"
    );
    streaming.abort();
    ran
}

/// `trading`'s ending, or a stop when `terminated` resolves first, so a run the host stops still runs its tail.
async fn until_terminated(
    trading: impl Future<Output = Result<Ran, Stopped>>,
    terminated: impl Future<Output = ()>,
) -> Result<Ran, Stopped> {
    tokio::select! {
        ran = trading => ran,
        () = terminated => Err(Stopped::Trading(TradingStop::Terminated)),
    }
}

/// Resolves when the process is sent SIGTERM, as the host's stop sends it; never, when the signal cannot be caught.
async fn terminated() {
    match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(mut signal) => {
            signal.recv().await;
            tracing::warn!("Terminate signal received, ending the session");
        }
        Err(error) => {
            tracing::error!(%error, "Terminate signal not caught");
            std::future::pending::<()>().await;
        }
    }
}

/// How long `now` leaves of the `CLOSE_GRACE` after `close`, and none once it has run out.
fn grace_remaining(now: DateTime<Utc>, close: DateTime<Utc>) -> Option<Duration> {
    (close + CLOSE_GRACE - now)
        .to_std()
        .ok()
        .filter(|remaining| !remaining.is_zero())
}

/// Journals the session's tallied reads and its viability reading from the `opened` book and every fill since the open,
/// at a halt or the close; a failed read or a refused write is logged, which the alarms read, and the run's ending stands.
async fn journal_viability<D: Decide>(
    session: &mut Session<D>,
    broker: &CachedTradability<AlpacaAccount>,
    opened: &Book,
    today: SessionDate,
    trade_size: Option<DollarVolume>,
    coverage: CoverageRead,
    journal: &mut Journal,
) {
    if let Err(error) = session.journal_reads_tallied(Utc::now(), journal) {
        tracing::error!(%error, "Tallied reads were not journaled");
    }
    let fills = match broker.inner().fills(today.midnight()).await {
        Ok(fills) => fills,
        Err(error) => {
            tracing::warn!(%error, "Viability not read");
            return;
        }
    };
    match session.viability(Utc::now(), trade_size, opened, &fills, coverage) {
        Ok(reading) => {
            if let Err(error) =
                journal.append(Utc::now(), Observation::ViabilityRead(Box::new(reading)))
            {
                tracing::error!(%error, "Viability reading was not journaled");
            }
        }
        Err(cause) => tracing::warn!(%cause, "Viability not read"),
    }
}

/// Journals each fill the account reports from `since` through `today` that no run journaled, as `unfollowed` sorts it
/// against every session's lines in that span, so the refit costs a late fill of an acknowledged order, one a run that
/// died before its tail left included, and counts any other, the backstop's close among them; a failed read or refused
/// write is logged, and the next run's end reads those fills again.
async fn journal_unfollowed(
    broker: &impl Broker,
    since: SessionDate,
    today: SessionDate,
    journal: &mut Journal,
) {
    let fills = match broker.fills_after(since.midnight()).await {
        Ok(fills) => fills,
        Err(error) => {
            tracing::error!(%error, "Unfollowed fills not read");
            return;
        }
    };
    let mut lines = Vec::new();
    let mut session = since;
    while session <= today {
        match journal.session_lines(session) {
            Ok(read) => lines.extend(read),
            Err(error) => {
                tracing::error!(%error, %session, "Unfollowed fills not read: the journal did not read");
                return;
            }
        }
        session = session.plus_calendar_days(1);
    }
    for observation in unfollowed(&lines, &fills) {
        if let Err(error) = journal.append(Utc::now(), observation) {
            tracing::error!(%error, "Unfollowed fill was not journaled");
        }
    }
}

/// Journals the session's drift read from its journal once every markout is in; an unread journal or a refused write
/// is logged, and the next run's end reads the session again.
fn journal_drift(today: SessionDate, journal: &mut Journal) {
    let lines = match journal.session_lines(today) {
        Ok(lines) => lines,
        Err(error) => {
            tracing::error!(%error, "Drift not read: the journal did not read");
            return;
        }
    };
    let read = drift(today, &lines);
    if let Err(error) = journal.append(Utc::now(), Observation::DriftRead(read)) {
        tracing::error!(%error, "Drift read was not journaled");
    }
}

/// Journals each fill's markout; a refused write is logged, which the alarms read, and the session goes on.
fn journal_markouts(markouts: Vec<MarkoutRead>, journal: &mut Journal) {
    for markout in markouts {
        if let Err(error) = journal.append(Utc::now(), Observation::MarkoutRead(markout)) {
            tracing::error!(%error, "Markout was not journaled");
        }
    }
}

/// Refits the cost model from the fills of every run no stored version names, in every session from the last an
/// earlier session's refit ran in through `today`, this run included: under the exact pin into the newest stored
/// version, and under the lineage into the version the run chose, never one above a refused link, each time into the
/// version after the newest. The record is journaled before the version is written once, so every stored refit has the
/// record that vouches for its bytes; a refusal is journaled and logged and fails the run, and the runs it left are
/// folded by the next refit.
async fn refit_cost(
    broker: &impl Broker,
    profile: &Bucket,
    chosen: &CostChosen,
    calendar: &TradingCalendar,
    today: SessionDate,
    journal: &mut Journal,
) -> Result<(), RefitRefusal> {
    let refused = match refit_and_write(broker, profile, chosen, calendar, today, journal).await {
        Ok(()) => return Ok(()),
        Err(refusal) => refusal,
    };
    tracing::error!(%refused, "Cost model not refit");
    let record = CostModelRefitRefused::new(chosen.name().clone(), refused.clone());
    if let Err(error) = journal.append(Utc::now(), Observation::CostModelRefitRefused(record)) {
        tracing::error!(%error, "Cost model refit refusal was not journaled");
    }
    Err(refused)
}

/// Keeps the session's books once its run ends: journals the account's equity, as `ending` left the run, and every flow
/// it reports, matches the flows to the founders' attribution file and, from the inception it records, folds the unit
/// ledger through `today` and journals the session's row. A refusal is journaled and logged and fails the run; an absent
/// attribution file only lists the flows, so an account no founder attributes needs none.
async fn keep_books(
    broker: &AlpacaAccount,
    profile: &Bucket,
    rest: &Alpaca,
    today: SessionDate,
    ending: SessionEnding,
    journal: &mut Journal,
) -> Result<(), BooksRefusal> {
    let refused = match fold_books(broker, profile, rest, today, ending, journal).await {
        Ok(()) => return Ok(()),
        Err(refusal) => refusal,
    };
    tracing::error!(%refused, "Books not kept");
    let record = LedgerRefused::new(today, refused.clone());
    if let Err(error) = journal.append(Utc::now(), Observation::LedgerRefused(record)) {
        tracing::error!(%error, "Unkept books were not journaled");
    }
    Err(refused)
}

/// The books `keep_books` keeps, or why they were not kept.
async fn fold_books(
    broker: &AlpacaAccount,
    profile: &Bucket,
    rest: &Alpaca,
    today: SessionDate,
    ending: SessionEnding,
    journal: &mut Journal,
) -> Result<(), BooksRefusal> {
    let equity = broker
        .equity()
        .await
        .map_err(|error| BooksRefusal::EquityUnread {
            cause: error.to_string(),
        })?;
    let observed = EquityObserved::new(today, equity, Utc::now(), ending);
    append_books(journal, Observation::EquityObserved(observed))?;
    let (flows, unmodelled) = broker
        .capital_activities()
        .await
        .map_err(|error| BooksRefusal::FlowsUnread {
            cause: error.to_string(),
        })?
        .into_parts();
    append_books(
        journal,
        Observation::CapitalFlowsRead(CapitalFlowsRead::new(flows.clone())),
    )?;
    if !unmodelled.is_empty() {
        return Err(BooksRefusal::CapitalUnmodelled { unmodelled });
    }
    let Some(attribution) = read_attribution(profile).await? else {
        tracing::warn!(
            flows = flows.len(),
            "No attribution file, so the flows are only listed"
        );
        return Ok(());
    };
    let attributed = attribution
        .attribute(&flows)
        .map_err(BooksRefusal::Unmatched)?;
    let inception = attribution.inception();
    tracing::info!(
        flows = attributed.len(),
        ?inception,
        "Capital flows attributed"
    );
    let Some(range) = inception.range_through(today) else {
        return Ok(());
    };
    let reader: &Journal = journal;
    let observed = observed_through(
        range,
        shipped_sessions(profile).await,
        async |shipped, session| session_journal(profile, reader, shipped, session).await,
    )
    .await?;
    let calendar = rest
        .calendar(range)
        .await
        .map_err(|error| BooksRefusal::CalendarUnread {
            cause: error.to_string(),
        })?;
    match fold(&attributed, inception, &observed, &calendar, today).map_err(BooksRefusal::Ledger)? {
        Ledger::Folded(folded) => {
            if !folded.priced_before_close().is_empty() {
                tracing::warn!(
                    sessions = ?folded.priced_before_close(),
                    "Flows priced against equity observed before the close"
                );
            }
            append_books(
                journal,
                Observation::LedgerFolded(Box::new(LedgerFolded::of(&folded))),
            )?;
        }
        Ledger::Listed { .. } => {}
    }
    Ok(())
}

/// The founders' attribution file, `None` when the profile bucket holds none; listed before it is read, since the
/// trader's grant answers a read of a missing key refused rather than absent.
async fn read_attribution(profile: &Bucket) -> Result<Option<Attribution>, BooksRefusal> {
    let unread = |cause: String| BooksRefusal::AttributionUnread { cause };
    let key = ConfigurationKey::CapitalFlows;
    let listed = profile
        .list(&SeriesPrefix::capital_flows())
        .await
        .map_err(|error| unread(error.to_string()))?;
    if !listed.contains(&ObjectKey::path(&key)) {
        return Ok(None);
    }
    let bytes = profile
        .get(&key)
        .await
        .map_err(|error| unread(error.to_string()))?
        .ok_or_else(|| unread("the attribution file was listed but is gone".to_string()))?;
    let text = String::from_utf8(bytes).map_err(|error| unread(error.to_string()))?;
    Attribution::parse(&text)
        .map(Some)
        .map_err(BooksRefusal::Attribution)
}

/// The last equity each day of `range` observed, its journal read by `read` beside the sessions `shipped` lists, so a
/// replaced host or a missed boot still finds what another run journaled. A failed listing refuses the books, since
/// this host's journals alone could hold an earlier run's observation and fold it silently.
async fn observed_through(
    range: SessionRange,
    shipped: Result<BTreeSet<SessionDate>, BucketError>,
    read: impl AsyncFn(&BTreeSet<SessionDate>, SessionDate) -> Result<SessionLines, String>,
) -> Result<BTreeMap<SessionDate, EquityObserved>, BooksRefusal> {
    let shipped = shipped.map_err(|error| BooksRefusal::JournalsUnlisted {
        cause: error.to_string(),
    })?;
    let mut observed = BTreeMap::new();
    let mut session = range.first();
    while session <= range.last() {
        let lines = read(&shipped, session)
            .await
            .map_err(|cause| BooksRefusal::JournalUnread { session, cause })?;
        if let Some(equity) = observed_equity(&lines.lines()) {
            observed.insert(session, equity);
        }
        session = session.plus_calendar_days(1);
    }
    Ok(observed)
}

/// Journals one of the books' records, refused as `JournalUnwritten` so a lost record fails the run like any refusal.
fn append_books(journal: &mut Journal, observation: Observation) -> Result<(), BooksRefusal> {
    let event_type = observation.event_type();
    journal
        .append(Utc::now(), observation)
        .map_err(|error| BooksRefusal::JournalUnwritten {
            event_type: event_type.to_string(),
            cause: error.to_string(),
        })
}

/// The refit `refit_cost` journals, or why it wrote no version, after journaling every unfollowed fill of the sessions
/// it reads, or of `today` alone when the stored versions do not read.
async fn refit_and_write(
    broker: &impl Broker,
    profile: &Bucket,
    chosen: &CostChosen,
    calendar: &TradingCalendar,
    today: SessionDate,
    journal: &mut Journal,
) -> Result<(), RefitRefusal> {
    let refitting = match chosen {
        CostChosen::Pinned { pin, .. } => {
            let mut walk = Walk::new(today);
            let stored = match stored_costs(profile, pin.key().name(), |key, bytes| {
                Ok(walk.step(&CostPin::of(key.clone(), bytes), &origin(key, bytes)?))
            })
            .await
            {
                Ok(versions) => reach(&walk, journal, today).map(|reach| (versions, reach)),
                Err(refusal) => Err(refusal),
            };
            let since = stored.as_ref().map_or(today, |(_, reach)| reach.since());
            journal_unfollowed(broker, since, today, journal).await;
            let (versions, reach) = stored?;
            let (journals, absent) =
                session_journals(profile, journal, calendar, reach.since(), today).await?;
            next_version(pin, &versions, reach, absent, &journals, today, Utc::now())?
        }
        CostChosen::Lineage(followed) => {
            let reach = reach(&followed.walk(today), journal, today);
            let since = reach.as_ref().map_or(today, |reach| reach.since());
            journal_unfollowed(broker, since, today, journal).await;
            let reach = reach?;
            let (journals, absent) =
                session_journals(profile, journal, calendar, reach.since(), today).await?;
            let newest = newest_cost(profile, followed.record().chosen().key()).await?;
            followed.next_version(&newest, reach, absent, &journals, today, Utc::now())?
        }
    };
    let next = match refitting {
        Refitting::Next(next) => next,
        Refitting::NothingCosted { uncosted } => {
            tracing::info!(?uncosted, "Cost model not refit: no fill was costed");
            return Ok(());
        }
    };
    let version = next.key.version();
    let reach = next.refitted.reach().cloned();
    // Journaled at the instant whose session the version names, so the record is filed in a journal the lineage reads.
    journal
        .append(
            next.at,
            Observation::CostModelRefitted(Box::new(next.refitted)),
        )
        .map_err(|error| RefitRefusal::NotJournaled {
            version,
            cause: error.to_string(),
        })?;
    profile
        .create(&ConfigurationKey::CostModel(next.key), next.bytes)
        .await
        .map_err(|error| RefitRefusal::NotWritten {
            version,
            cause: error.to_string(),
        })?;
    tracing::info!(version = version.get(), ?reach, "Cost model refit");
    Ok(())
}

/// Where `walk`'s refit begins reading, from every journal this host holds before `today` when the walk searches them.
fn reach(walk: &Walk, journal: &Journal, today: SessionDate) -> Result<Reach, RefitRefusal> {
    let mut journals = Vec::new();
    if walk.searches() {
        let held = journal
            .sessions()
            .map_err(|error| RefitRefusal::JournalUnread {
                session: today,
                cause: error.to_string(),
            })?;
        for session in held.into_iter().filter(|session| *session < today) {
            let lines =
                journal
                    .session_lines(session)
                    .map_err(|error| RefitRefusal::JournalUnread {
                        session,
                        cause: error.to_string(),
                    })?;
            journals.push((session, lines));
        }
    }
    let reach = walk.reach(&journals);
    match &reach {
        Reach::Refitted { .. } | Reach::Followed { .. } => {}
        Reach::Unfollowed { session } => {
            tracing::warn!(%session, "Cost model refit reads only its own session: no journal names the upload")
        }
    }
    Ok(reach)
}

/// The lines of each session's journal from `since` through `today`, read as `session_journal` reads them, and the
/// trading days of `calendar` found in neither place, as `fold_sessions` divides them.
async fn session_journals(
    profile: &Bucket,
    journal: &Journal,
    calendar: &TradingCalendar,
    since: SessionDate,
    today: SessionDate,
) -> Result<(Vec<(SessionDate, Vec<ReadLine>)>, BTreeSet<SessionDate>), RefitRefusal> {
    let shipped =
        shipped_sessions(profile)
            .await
            .map_err(|error| RefitRefusal::JournalsUnlisted {
                cause: error.to_string(),
            })?;
    let mut found = Vec::new();
    let mut session = since;
    while session <= today {
        let lines = session_journal(profile, journal, &shipped, session)
            .await
            .map_err(|cause| RefitRefusal::JournalUnread { session, cause })?;
        found.push((session, lines));
        session = session.plus_calendar_days(1);
    }
    let (journals, absent) = fold_sessions(found, calendar);
    if !absent.is_empty() {
        tracing::warn!(
            ?absent,
            "Cost model refit skips trading days with no journal"
        );
    }
    Ok((journals, absent))
}

/// The newest version stored under `chosen`'s name, `chosen` itself when none newer is listed, listed when the refit
/// runs so a version another host stored since the run followed its lineage is written after rather than onto.
async fn newest_cost(profile: &Bucket, chosen: &CostKey) -> Result<CostKey, RefitRefusal> {
    let listed = profile
        .list(&SeriesPrefix::cost_versions(chosen.name()))
        .await
        .map_err(|error| RefitRefusal::VersionsUnlisted {
            cause: error.to_string(),
        })?;
    Ok(listed
        .iter()
        .filter_map(|path| ConfigurationKey::cost_model(path))
        .fold(chosen.clone(), |newest, key| {
            match key.version() > newest.version() {
                true => key,
                false => newest,
            }
        }))
}

/// The stored versions under `name` with their bytes, newest first, read down to the first at which `walk` ends, so the
/// reads grow with the versions the caller needs rather than with every version stored.
async fn stored_costs(
    profile: &Bucket,
    name: &ModelName,
    mut walk: impl FnMut(&CostKey, &[u8]) -> Result<Step, RefitRefusal>,
) -> Result<Vec<(CostKey, Vec<u8>)>, RefitRefusal> {
    let listed = profile
        .list(&SeriesPrefix::cost_versions(name))
        .await
        .map_err(|error| RefitRefusal::VersionsUnlisted {
            cause: error.to_string(),
        })?;
    let mut keys: Vec<CostKey> = listed
        .iter()
        .filter_map(|path| ConfigurationKey::cost_model(path))
        .collect();
    keys.sort_by_key(|key| std::cmp::Reverse(key.version()));
    let mut versions = Vec::new();
    for key in keys {
        let version = key.version();
        let bytes = profile
            .get(&ConfigurationKey::CostModel(key.clone()))
            .await
            .map_err(|error| RefitRefusal::VersionUnread {
                version,
                cause: error.to_string(),
            })?
            .ok_or(RefitRefusal::VersionAbsent { version })?;
        let step = walk(&key, &bytes)?;
        versions.push((key, bytes));
        match step {
            Step::Continue => {}
            Step::End => break,
        }
    }
    Ok(versions)
}

/// The previous session's one-minute trade bars of `symbols` as the archive derived them, folded into a state beside
/// their `decision` bars, with each symbol's last close among them.
async fn previous_bars(
    archive: &Bucket,
    calendar: &TradingCalendar,
    today: SessionDate,
    symbols: &BTreeSet<Symbol>,
    decision: DecisionInterval,
) -> Result<(MarketState, BTreeMap<Symbol, Price>), PreviousRefusal> {
    let previous = calendar
        .previous_trading_day(today)
        .ok_or(PreviousRefusal::NoTradingDay { today })?;
    let key = TradesKey::new(Provider::Alpaca, BarInterval::OneMinute, previous);
    let bytes = match archive
        .get(&Key::from(key))
        .await
        .map_err(PreviousRefusal::Bucket)?
    {
        Some(bytes) => bytes,
        None => return Err(PreviousRefusal::NotArchived { key }),
    };
    let (bars, _) = match trade_bars::decode(&key, bytes) {
        Ok(decoded) => decoded,
        Err(refusal) => return Err(PreviousRefusal::Decode { key, refusal }),
    };
    let bars: Vec<_> = bars
        .into_rows()
        .into_iter()
        .filter(|bar| symbols.contains(bar.symbol()))
        .collect();
    let closes = last_closes(&bars);
    Ok((warm(bars, symbols, decision), closes))
}

/// Streams the quotes and trades of the decoder's names, sending each frame's events to the session and keeping its
/// trades in `tape`, connecting again `RECONNECT_WAIT` after the stream stops or refuses, for as long as the run lasts.
/// A stop sends the stream's loss, stamped with the latest event sent so far, or the host's clock before any, and opens
/// the tape's down span, which the next subscription closes. Undecoded messages are warned of as they mount.
async fn stream_ticks(
    alpaca: Alpaca,
    decoder: Decoder,
    tape: Arc<StreamedTape>,
    sender: UnboundedSender<Streamed>,
) {
    let symbols = decoder.subscribed();
    let window_opens = halt_window_opens(decoder.open());
    let mut latest: Option<DateTime<Utc>> = None;
    let mut undecoded: Tally<Undecoded> = Tally::default();
    let mut casts = RefusedCasts::default();
    let mut first = true;
    loop {
        match alpaca.stream(&symbols, &symbols).await {
            Ok(mut stream) => {
                let subscribed = Utc::now();
                tape.subscribed(subscribed);
                tracing::info!(symbols = symbols.len(), "Stream subscribed");
                // Replay reads every pause from the window's start, so a later first subscription may open a name
                // in a halt state replay would not.
                if std::mem::take(&mut first) && subscribed > window_opens {
                    tracing::warn!(%subscribed, %window_opens, "Stream subscribed after the halt window opened");
                }
                loop {
                    match stream.next().await {
                        Ok(messages) => {
                            let before = mounting(&undecoded);
                            let uncast = casts.is_empty();
                            let events = decoder.frame(messages, &tape, &mut undecoded, &mut casts);
                            if crosses_warning(before, mounting(&undecoded)) {
                                tracing::warn!(?undecoded, "Undecoded messages mounting");
                            }
                            if uncast && !casts.is_empty() {
                                tracing::warn!(?casts, "Streamed value did not cast");
                            }
                            latest = latest.max(events.iter().map(|keyed| keyed.known_at()).max());
                            if send_events(&sender, events).is_err() {
                                return;
                            }
                        }
                        Err(error) => {
                            tracing::warn!(%error, ?undecoded, ?casts, "Stream stopped");
                            tape.lost(Utc::now());
                            let at = latest.unwrap_or_else(Utc::now);
                            if sender.send(Streamed::Lost { at }).is_err() {
                                return;
                            }
                            break;
                        }
                    }
                }
            }
            Err(error) => tracing::warn!(%error, "Stream not opened"),
        }
        tokio::time::sleep(RECONNECT_WAIT).await;
    }
}

/// Everything the stream has sent and the session not yet taken, so a backlog behind a long decision folds as one.
fn queued(receiver: &mut UnboundedReceiver<Streamed>) -> Vec<Streamed> {
    std::iter::from_fn(|| receiver.try_recv().ok()).collect()
}

/// Waits for `wake`, at once when it has passed, and forever when there is none.
async fn sleep_until_wake(wake: Option<DateTime<Utc>>) {
    match wake {
        Some(wake) => sleep_until(wake).await,
        None => std::future::pending().await,
    }
}

/// Waits for `instant`, returning at once when it has passed.
async fn sleep_until(instant: DateTime<Utc>) {
    if let Ok(wait) = (instant - Utc::now()).to_std() {
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use fund::common::book::Cash;
    use fund::execution::{JournalFailure, ReconcileFailure};

    /// A broker error for tests that need one, whose display reads `timed out`.
    fn unanswered() -> BrokerError {
        BrokerError::Unanswered {
            cause: "timed out".to_string(),
        }
    }

    fn disk_full() -> io::Error {
        io::Error::other("disk full")
    }

    fn previous_key() -> TradesKey {
        TradesKey::new(
            Provider::Alpaca,
            BarInterval::OneMinute,
            SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 7).unwrap()),
        )
    }

    const PREVIOUS_PATH: &str = "data/equity/stage=parsed/trades/provider=alpaca/interval=one_minute/year=2026/month=10/day=07/data.parquet";

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// Only the universe's ranked names are read: a name held or filled outside it is ranked but watched, and a
    /// universe name the ranking missed is watched too.
    #[test]
    fn test_only_the_universes_ranked_names_are_read() {
        let universe = BTreeSet::from([symbol("AAPL"), symbol("MSFT")]);
        let symbols = BTreeSet::from([
            symbol("AAPL"),
            symbol("MSFT"),
            symbol("SPY"),
            symbol("TSLA"),
        ]);
        let ranked = [symbol("AAPL"), symbol("SPY"), symbol("TSLA")];
        let read = traded(&universe, &ranked);
        assert_eq!(read, BTreeSet::from([&symbol("AAPL")]));
        assert_eq!(
            unranked(&symbols, read),
            BTreeSet::from([symbol("MSFT"), symbol("SPY"), symbol("TSLA")])
        );
    }

    #[test]
    fn test_unranked_names_are_those_without_a_context() {
        let symbols = BTreeSet::from([symbol("AAPL"), symbol("MSFT"), symbol("SPY")]);
        let aapl = symbol("AAPL");
        let spy = symbol("SPY");
        assert_eq!(
            unranked(&symbols, BTreeSet::from([&aapl, &spy])),
            BTreeSet::from([symbol("MSFT")])
        );
    }

    #[test]
    fn test_the_grace_runs_five_minutes_past_the_close() {
        let close: DateTime<Utc> = "2026-10-08T20:00:00Z".parse().unwrap();
        let remaining = ["19:59:00", "20:00:00", "20:04:59", "20:05:00", "20:06:00"]
            .map(|time| grace_remaining(format!("2026-10-08T{time}Z").parse().unwrap(), close));
        assert_eq!(
            remaining,
            [
                Some(Duration::from_secs(360)),
                Some(Duration::from_secs(300)),
                Some(Duration::from_secs(1)),
                None,
                None,
            ]
        );
    }

    #[test]
    fn test_queued_takes_everything_sent_in_order() {
        let (sender, mut receiver) = unbounded_channel();
        let first: DateTime<Utc> = "2026-10-08T14:00:00Z".parse().unwrap();
        let second: DateTime<Utc> = "2026-10-08T14:00:01Z".parse().unwrap();
        sender.send(Streamed::Lost { at: first }).unwrap();
        sender.send(Streamed::Lost { at: second }).unwrap();
        assert_eq!(
            queued(&mut receiver),
            vec![Streamed::Lost { at: first }, Streamed::Lost { at: second }]
        );
        assert_eq!(queued(&mut receiver), Vec::new());
    }

    #[tokio::test(start_paused = true)]
    async fn test_no_wake_waits_forever() {
        let waited = tokio::time::timeout(Duration::from_secs(3_600), sleep_until_wake(None)).await;
        assert!(waited.is_err());
    }

    #[test]
    fn test_each_start_refusal_displays_its_cause() {
        let close: DateTime<Utc> = "2026-10-08T20:00:00Z".parse().unwrap();
        let displayed = [
            StartRefusal::Bucket(VariableRefusal::Missing { name: "BUCKET" }),
            StartRefusal::Alpaca(VariableRefusal::Missing { name: "KEY" }),
            StartRefusal::PlaybookUnread(BucketError::Get {
                path: "configuration/playbook.toml".to_string(),
                reason: "throttled".to_string(),
            }),
            StartRefusal::PlaybookAbsent {
                key: ConfigurationKey::Playbook,
            },
            StartRefusal::PlaybookNotText(String::from_utf8(vec![0xff]).unwrap_err()),
            StartRefusal::Playbook(PlaybookRefusal::Empty),
            StartRefusal::Calendar(FetchError::Refused {
                status: 503,
                body: "busy".to_string(),
            }),
            StartRefusal::AfterClose { close },
            StartRefusal::Conditions(SnapshotError::Absent),
            StartRefusal::QuoteConditions(SnapshotError::Absent),
            StartRefusal::Daily(DailyRefusal::NoDetails {
                today: SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 8).unwrap()),
            }),
            StartRefusal::ModelAbsent {
                key: ConfigurationKey::Playbook,
            },
            StartRefusal::Book(unanswered()),
            StartRefusal::Fills(unanswered()),
            StartRefusal::FillsMoved {
                before: 3,
                after: 4,
            },
            StartRefusal::PreviousSession(PreviousRefusal::NotArchived {
                key: previous_key(),
            }),
            StartRefusal::Opening(ValuationRefusal::Unpriced {
                symbol: Symbol::new("AAPL").unwrap(),
            }),
            StartRefusal::Journal(disk_full()),
        ]
        .map(|refusal| refusal.to_string());
        assert_eq!(
            displayed,
            [
                "the archive client refused: BUCKET is not set",
                "the Alpaca client refused: KEY is not set",
                "the playbook was not read: reading configuration/playbook.toml failed: throttled",
                "no playbook is uploaded at configuration/playbook.toml",
                "the playbook is not UTF-8 text: invalid utf-8 sequence of 1 bytes from index 0",
                "the playbook was refused: the playbook has no entries",
                "the calendar was not read: refused with 503: busy",
                "the session closed at 2026-10-08 20:00:00 UTC",
                "the conditions were not read: no conditions table in the archive",
                "the quote conditions were not read: no conditions table in the archive",
                "no security details snapshot before 2026-10-08",
                "no model is uploaded at configuration/playbook.toml",
                "the book was not read: the order submission got no answer: timed out",
                "the session's fills were not read: the order submission got no answer: timed out",
                "the session's fills moved from 3 to 4 while the book was read",
                &format!("{PREVIOUS_PATH} is not archived"),
                "the opening was not valued: the book holds AAPL with no price",
                "the journal refused a write: disk full",
            ]
        );
    }

    #[test]
    fn test_each_previous_refusal_displays_its_cause() {
        let displayed = [
            PreviousRefusal::NoTradingDay {
                today: SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, 8).unwrap()),
            },
            PreviousRefusal::Bucket(BucketError::Get {
                path: "a/b".to_string(),
                reason: "timed out".to_string(),
            }),
            PreviousRefusal::NotArchived {
                key: previous_key(),
            },
            PreviousRefusal::Decode {
                key: previous_key(),
                refusal: parquet::DecodeRefusal::File(parquet::ReadRefusal::Layout {
                    version: "9".to_string(),
                }),
            },
        ]
        .map(|refusal| refusal.to_string());
        assert_eq!(
            displayed,
            [
                "no trading day in the 120 days before 2026-10-08",
                "the previous session was not read: reading a/b failed: timed out",
                &format!("{PREVIOUS_PATH} is not archived"),
                &format!("{PREVIOUS_PATH} not decoded: the file is written under layout 9"),
            ]
        );
    }

    #[test]
    fn test_each_trading_stop_displays_its_cause() {
        let displayed = [
            TradingStop::Session(SessionError::Journal(JournalFailure::before_any_order(
                disk_full(),
            ))),
            TradingStop::Session(SessionError::Reconcile(ReconcileFailure::Journal(
                JournalFailure::before_any_order(disk_full()),
            ))),
            TradingStop::Session(SessionError::Reconcile(ReconcileFailure::Unread(
                unanswered(),
            ))),
            TradingStop::Book(unanswered()),
            TradingStop::Terminated,
        ]
        .map(|stop| stop.to_string());
        assert_eq!(
            displayed,
            [
                "the journal refused a write after 0 orders: disk full",
                "the journal refused a write after 0 orders: disk full",
                "the broker's book was not read to reconcile: the order submission got no answer: timed out",
                "the book was not read at the close: the order submission got no answer: timed out",
                "the host sent the run its terminate signal",
            ]
        );
    }

    /// A terminate signal while trading ends it as a stop, which the tail after it reads as any other, and trading that
    /// ends first is left as it ended.
    #[tokio::test(start_paused = true)]
    async fn test_a_terminate_signal_ends_trading_into_the_tail() {
        let stopped = until_terminated(std::future::pending(), async {}).await;
        assert!(matches!(
            stopped,
            Err(Stopped::Trading(TradingStop::Terminated))
        ));
        assert_eq!(ending(&stopped), SessionEnding::StoppedTrading);
        let ran = until_terminated(async { Ok(Ran::ToTheClose) }, std::future::pending()).await;
        assert_eq!(ending(&ran), SessionEnding::ToTheClose);
    }

    /// A broker that reports `fills` and answers nothing else.
    struct Reporting {
        fills: Vec<fund::common::order::BrokerFill>,
    }

    impl Broker for Reporting {
        async fn submit(
            &self,
            _: &fund::common::order::OrderRequest,
        ) -> Result<fund::broker::BrokerOrder, BrokerError> {
            Err(unanswered())
        }

        async fn order(
            &self,
            _: fund::common::order::ClientOrderId,
        ) -> Result<fund::broker::BrokerOrder, BrokerError> {
            Err(unanswered())
        }

        async fn cancel(&self, _: &fund::broker::BrokerOrderId) -> Result<(), BrokerError> {
            Err(unanswered())
        }

        async fn tradability(
            &self,
            _: &[Symbol],
        ) -> Result<fund::common::guard::TradabilityRead, BrokerError> {
            Err(unanswered())
        }

        async fn book(&self) -> Result<Book, BrokerError> {
            Err(unanswered())
        }

        async fn close_all(&self) -> Result<(), BrokerError> {
            Err(unanswered())
        }

        async fn any_order_open(&self) -> Result<bool, BrokerError> {
            Err(unanswered())
        }

        async fn fills_after(
            &self,
            after: DateTime<Utc>,
        ) -> Result<Vec<fund::common::order::BrokerFill>, BrokerError> {
            Ok(self
                .fills
                .iter()
                .filter(|fill| fill.fill().filled_against() > after)
                .cloned()
                .collect())
        }
    }

    /// A fill of an order an earlier session's run acknowledged and died before journaling is journaled by a later
    /// session's tail, costed under its order, since the tail reads every session the refit does.
    #[tokio::test]
    async fn test_a_fill_an_earlier_session_left_is_journaled_by_a_later_tail() {
        use fund::common::journal::RunId;
        use fund::common::order::{
            Acknowledgement, BrokerFill, ClientOrderId, FillId, OrderAcknowledged,
        };
        let directory =
            std::env::temp_dir().join(format!("fund-unfollowed-{}", uuid::Uuid::new_v4()));
        let run = RunId::new(uuid::Uuid::from_u128(1));
        let mut journal = Journal::open(&directory, run).unwrap();
        let earlier: DateTime<Utc> = "2026-10-06T15:00:00Z".parse().unwrap();
        let id = ClientOrderId::new(run, 0);
        let order = fund::broker::BrokerOrderId::new("broker-1".to_string());
        journal
            .append(
                earlier,
                Observation::OrderAcknowledged(OrderAcknowledged::new(
                    id,
                    order.clone(),
                    earlier,
                    1_000,
                    Acknowledgement::Answered,
                )),
            )
            .unwrap();
        let fill = Fill::new(
            earlier,
            symbol("AAA"),
            fund::common::book::Side::Sell,
            fund::common::market::Shares::whole(1).unwrap(),
            Price::from_ticks(10_000_000).unwrap(),
            DollarVolume::default(),
        )
        .unwrap();
        let broker = Reporting {
            fills: vec![BrokerFill::new(
                FillId::new("late".to_string()),
                order,
                fill,
            )],
        };
        let day = |number: u32| {
            SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, number).unwrap())
        };
        journal_unfollowed(&broker, day(6), day(7), &mut journal).await;
        let journaled: Vec<serde_json::Value> = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "jsonl")
            })
            .flat_map(|path| {
                let contents = std::fs::read_to_string(path).unwrap();
                contents
                    .lines()
                    .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                    .collect::<Vec<_>>()
            })
            .filter(|record| record["event_type"] == "order_filled")
            .collect();
        assert_eq!(journaled.len(), 1);
        assert_eq!(
            (
                journaled[0]["payload"]["client_order_id"].as_str(),
                journaled[0]["payload"]["fill_id"].as_str()
            ),
            (
                Some("fund:00000000-0000-0000-0000-000000000001:0"),
                Some("late")
            )
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 10, day).unwrap())
    }

    /// Monday 2026-10-05 trades; Saturday 2026-10-10 does not.
    fn monday_only() -> TradingCalendar {
        let monday = fund::common::time::calendar::TradingSession::new(
            session(5),
            chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
            chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
        )
        .unwrap();
        TradingCalendar::new(
            vec![monday],
            SessionRange::new(session(5), session(10)).unwrap(),
        )
        .unwrap()
    }

    fn lines(text: &str) -> Vec<ReadLine> {
        fund::common::journal::read(text)
    }

    /// A journal line of run `run` at `sequence`.
    fn record_line(run: u128, sequence: u64) -> ReadLine {
        let pin = CostPin::of(cost_key(1), b"upload");
        let record = fund::common::journal::Record::new(
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(run)),
            std::num::NonZeroU64::new(sequence).unwrap(),
            "2026-10-06T15:00:00Z".parse().unwrap(),
            None,
            Observation::CostModelFollowed(Box::new(CostModelFollowed::pinned(&pin))),
        );
        lines(&record.encode()).remove(0)
    }

    /// At boot a shipped listing that failed leaves this host's journals alone to read, and a journal that did not read
    /// holds nothing, so a link it vouched for is refused at its own version and the run follows the version below
    /// rather than refusing to start on every boot.
    #[tokio::test]
    async fn test_a_journal_unread_at_boot_holds_nothing_rather_than_refusing_the_run() {
        let journaled = boot_journaled(
            BTreeSet::from([session(5), session(6)]),
            Err(BucketError::List {
                series: SeriesPrefix::journals(Host::Trader),
                reason: "listing the journals failed".to_string(),
            }),
            async |shipped: &BTreeSet<SessionDate>, read: SessionDate| match (
                shipped.is_empty(),
                read == session(5),
            ) {
                (true, true) => Err("the journal of 2026-10-05 did not read".to_string()),
                (true, false) => Ok(SessionLines::Found(vec![record_line(1, 1)])),
                (false, true | false) => panic!("no session was listed"),
            },
        )
        .await;
        assert_eq!(journaled, Journaled::of(session(6), &[record_line(1, 1)]));
    }

    /// The equity a run of `day` observed, as its journal line reads back.
    fn equity_line(day: SessionDate, dollars: i128) -> ReadLine {
        let record = fund::common::journal::Record::new(
            fund::common::journal::RunId::new(uuid::Uuid::from_u128(1)),
            std::num::NonZeroU64::new(1).unwrap(),
            day.regular_close(),
            None,
            Observation::EquityObserved(EquityObserved::new(
                day,
                Cash::from_units(dollars * Cash::PER_DOLLAR),
                day.regular_close(),
                SessionEnding::ToTheClose,
            )),
        );
        lines(&record.encode()).remove(0)
    }

    /// A session this host holds no journal of is observed from the copy another host shipped, and a journal that
    /// does not read refuses the books under its session.
    #[tokio::test]
    async fn test_the_books_observe_equity_only_a_shipped_journal_holds() {
        let listed = BTreeSet::from([session(6)]);
        let range = SessionRange::new(session(5), session(7)).unwrap();
        let observed = observed_through(range, Ok(listed), async |listed, day| {
            let local = match day == session(7) {
                true => vec![equity_line(day, 1_200)],
                false => Vec::new(),
            };
            session_lines(local, listed, day, async |day| {
                Ok(vec![equity_line(day, 1_100)])
            })
            .await
        })
        .await
        .unwrap();
        let read: Vec<(SessionDate, i128)> = observed
            .iter()
            .map(|(day, observed)| (*day, observed.equity().units() / Cash::PER_DOLLAR))
            .collect();
        assert_eq!(read, [(session(6), 1_100), (session(7), 1_200)]);
        assert_eq!(
            observed_through(range, Ok(BTreeSet::new()), async |_, day| Err(format!(
                "the journal of {day} did not read"
            )))
            .await,
            Err(BooksRefusal::JournalUnread {
                session: session(5),
                cause: "the journal of 2026-10-05 did not read".to_string()
            })
        );
    }

    /// A shipped listing that failed refuses the books rather than fold this host's journals alone, which could hold
    /// an earlier run's equity in place of the one another host shipped.
    #[tokio::test]
    async fn test_the_books_refuse_when_the_shipped_journals_were_not_listed() {
        let range = SessionRange::new(session(5), session(7)).unwrap();
        let refused = observed_through(
            range,
            Err(BucketError::List {
                series: SeriesPrefix::journals(Host::Trader),
                reason: "listing the journals failed".to_string(),
            }),
            async |_, day| Ok(SessionLines::Found(vec![equity_line(day, 1_000)])),
        )
        .await;
        match refused {
            Err(BooksRefusal::JournalsUnlisted { cause }) => {
                assert!(cause.contains("listing the journals failed"), "{cause}");
            }
            other => panic!("{other:?}"),
        }
    }

    /// A books record the journal refuses refuses the books, so the run fails and the alarm fires.
    #[test]
    fn test_an_unwritten_books_record_refuses_the_books() {
        let directory = std::env::temp_dir().join(format!("fund-books-{}", uuid::Uuid::new_v4()));
        let mut journal = Journal::open(
            &directory,
            fund::common::journal::RunId::new(uuid::Uuid::new_v4()),
        )
        .unwrap();
        std::fs::remove_dir_all(&directory).unwrap();
        let refused = append_books(
            &mut journal,
            Observation::EquityObserved(EquityObserved::new(
                session(5),
                Cash::default(),
                session(5).regular_close(),
                SessionEnding::Halted,
            )),
        );
        match refused {
            Err(BooksRefusal::JournalUnwritten { event_type, .. }) => {
                assert_eq!(event_type, "equity_observed");
            }
            other => panic!("{other:?}"),
        }
    }

    /// A host started within a session another host shipped reads both hosts' records, each once, and its own alone
    /// when nothing was shipped.
    #[tokio::test]
    async fn test_a_sessions_lines_merge_this_hosts_with_the_shipped_copy() {
        let listed = BTreeSet::from([session(6)]);
        let shipped = async |_| Ok(vec![record_line(1, 1), record_line(1, 2)]);
        assert_eq!(
            session_lines(vec![record_line(2, 1)], &listed, session(6), shipped).await,
            Ok(SessionLines::Found(vec![
                record_line(1, 1),
                record_line(1, 2),
                record_line(2, 1)
            ]))
        );
        let local = vec![record_line(1, 1), record_line(1, 2), record_line(1, 3)];
        assert_eq!(
            session_lines(local.clone(), &listed, session(6), shipped).await,
            Ok(SessionLines::Found(local.clone()))
        );
        assert_eq!(
            session_lines(local.clone(), &BTreeSet::new(), session(6), shipped).await,
            Ok(SessionLines::Found(local))
        );
        assert_eq!(
            session_lines(Vec::new(), &BTreeSet::new(), session(6), shipped).await,
            Ok(SessionLines::Absent)
        );
        assert_eq!(SessionLines::Found(lines("found")).lines(), lines("found"));
        assert_eq!(SessionLines::Absent.lines(), Vec::new());
    }

    /// A session the listing does not name is absent without a read, since the trader's grant answers such a read 403;
    /// a listed session is read, and a refused read of it is an error rather than absence.
    #[tokio::test]
    async fn test_only_a_listed_session_is_read_from_the_shipped_copies() {
        let listed = listed_sessions(&[
            Key::from(JournalKey::new(Host::Trader, session(6))).path(),
            "records/journal/producer=trader/year=2026/month=10/day=07/data.parquet.metadata"
                .to_string(),
        ]);
        assert_eq!(listed, BTreeSet::from([session(6)]));
        assert_eq!(
            SeriesPrefix::journals(Host::Trader).as_str(),
            "records/journal/producer=trader/"
        );
        let refused = async |_| Err::<Vec<ReadLine>, _>("refused with 403".to_string());
        assert_eq!(
            session_lines(Vec::new(), &listed, session(10), refused).await,
            Ok(SessionLines::Absent)
        );
        assert_eq!(
            session_lines(Vec::new(), &listed, session(6), refused).await,
            Err("refused with 403".to_string())
        );
        let fetched = async |_| Ok(lines("shipped"));
        assert_eq!(
            session_lines(Vec::new(), &listed, session(6), fetched).await,
            Ok(SessionLines::Found(lines("shipped")))
        );
    }

    fn cost_key(version: u32) -> CostKey {
        CostKey::new(
            ModelName::new("by_name").unwrap(),
            std::num::NonZeroU32::new(version).unwrap(),
        )
    }

    /// A walk past an upload with no refit searches only the journals of sessions before today for the run that
    /// followed it.
    #[test]
    fn test_a_searching_reach_reads_only_the_sessions_before_today() {
        use fund::common::cost::model::Origin;
        let upload = CostPin::of(cost_key(1), b"upload");
        let reached = |followed_on: &[&str]| {
            let directory =
                std::env::temp_dir().join(format!("fund-trader-reach-{}", uuid::Uuid::new_v4()));
            let mut journal = Journal::open(
                &directory,
                fund::common::journal::RunId::new(uuid::Uuid::from_u128(3)),
            )
            .unwrap();
            for day in followed_on {
                journal
                    .append(
                        format!("2026-10-{day}T15:00:00Z").parse().unwrap(),
                        Observation::CostModelFollowed(Box::new(CostModelFollowed::pinned(
                            &upload,
                        ))),
                    )
                    .unwrap();
            }
            let mut walk = Walk::new(session(7));
            assert_eq!(walk.step(&upload, &Origin::Uploaded), Step::Continue);
            let reach = reach(&walk, &journal, session(7)).unwrap();
            std::fs::remove_dir_all(&directory).unwrap();
            reach
        };
        assert_eq!(
            reached(&["06", "07", "08"]),
            Reach::Followed {
                upload: upload.clone(),
                session: session(6)
            }
        );
        assert_eq!(
            reached(&["07", "08"]),
            Reach::Unfollowed {
                session: session(7)
            }
        );
    }

    #[test]
    fn test_a_refit_skips_and_names_a_trading_session_found_in_neither_place() {
        let found = vec![
            (session(5), SessionLines::Absent),
            (session(6), SessionLines::Found(lines("shipped"))),
            (session(7), SessionLines::Found(lines("local"))),
            (session(10), SessionLines::Absent),
        ];
        assert_eq!(
            fold_sessions(found, &monday_only()),
            (
                vec![(session(6), lines("shipped")), (session(7), lines("local"))],
                BTreeSet::from([session(5)])
            )
        );
    }

    #[test]
    fn test_ending_journals_each_way_a_session_ends() {
        let close: DateTime<Utc> = "2026-10-08T20:00:00Z".parse().unwrap();
        let journaled = [
            Ok(Ran::NoSession),
            Ok(Ran::ToTheClose),
            Ok(Ran::Halted(HaltCause::Diverged)),
            Ok(Ran::HeldAtTheClose { positions: 3 }),
            Err(Stopped::BeforeTheOpen(StartRefusal::AfterClose { close })),
            Err(Stopped::Trading(TradingStop::Book(unanswered()))),
        ]
        .map(|traded| serde_json::to_string(&ending(&traded)).unwrap());
        assert_eq!(
            journaled,
            [
                r#""no_session""#,
                r#""to_the_close""#,
                r#""halted""#,
                r#"{"held_at_the_close":{"positions":3}}"#,
                r#""stopped_before_the_open""#,
                r#""stopped_trading""#,
            ]
        );
    }

    /// Every markout handed over is journaled, one record each.
    #[test]
    fn test_each_markout_is_journaled() {
        use fund::common::journal::RunId;
        use fund::common::order::{ClientOrderId, FillId, Marked, MarkoutHorizon, OrderFilled};
        let ended = Marked::Ended {
            ended_at: "2026-10-06T14:05:00Z".parse().unwrap(),
            ending: SessionEnding::StoppedTrading,
        };
        let directory =
            std::env::temp_dir().join(format!("fund-trader-markouts-{}", uuid::Uuid::new_v4()));
        let run = RunId::new(uuid::Uuid::from_u128(2));
        let mut journal = Journal::open(&directory, run).unwrap();
        let filled = |fill: &str| {
            OrderFilled::new(
                ClientOrderId::new(run, 7),
                FillId::new(fill.to_string()),
                "2026-10-06T14:00:01Z".parse().unwrap(),
                fund::common::market::Shares::whole(2).unwrap(),
                Price::from_ticks(10_000_000).unwrap(),
            )
        };
        journal_markouts(
            vec![
                MarkoutRead::new(&filled("fill-1"), MarkoutHorizon::from_seconds(60), ended),
                MarkoutRead::new(&filled("fill-2"), MarkoutHorizon::from_seconds(60), ended),
            ],
            &mut journal,
        );
        let mut journaled = Vec::new();
        for entry in std::fs::read_dir(&directory).unwrap() {
            let contents = std::fs::read_to_string(entry.unwrap().path()).unwrap();
            journaled.extend(
                contents
                    .lines()
                    .filter(|line| line.contains("\"markout_read\""))
                    .map(|line| ["fill-1", "fill-2"].map(|fill| line.contains(fill))),
            );
        }
        std::fs::remove_dir_all(&directory).unwrap();
        assert_eq!(journaled, [[true, false], [false, true]]);
    }
}
