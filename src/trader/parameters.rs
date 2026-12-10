//! The trader's settings, each resolved once at startup. The universe and the limits have no default, so a run trades
//! only what was deliberately configured.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::num::{NonZeroU16, NonZeroU32, ParseIntError};
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use chrono::TimeDelta;

use crate::common::book::Cash;
use crate::common::fold::halt::HaltRule;
use crate::common::fold::timing::{EntryWindow, Horizon, KnownAtSource, PointInTime, ReadDelay};
use crate::common::journal::ConfigurationResolved;
use crate::common::laboratory::universe::UniverseSize;
use crate::common::market::state::{Staleness, StalenessRefusal};
use crate::common::market::{Dollars, Symbol, SymbolRefusal};
use crate::common::parameter::{Parameter, ParameterRefusal, record, record_required};
use crate::common::risk::{Limits, LimitsRefusal};
use crate::execution::{Patience, PatienceRefusal};
use crate::parameter::{Directories, environment_variable};
use crate::trader::{
    DecisionInterval, MinuteWait, MinuteWaitRefusal, OpeningSettle, OpeningSettleRefusal,
    SessionSettings,
};

const DEFAULT_DECISION_INTERVAL: DecisionInterval = DecisionInterval::FiveMinute;
const DEFAULT_STALE_AFTER: StaleAfter = StaleAfter(120);
const DEFAULT_MINUTE_WAIT: MinuteWaitSeconds = MinuteWaitSeconds(10);
const DEFAULT_ORDER_POLL: OrderPoll = OrderPoll(NonZeroU16::new(500).expect("500 is not zero"));
const DEFAULT_ORDER_OPEN: OrderOpen = OrderOpen(NonZeroU16::new(30).expect("30 is not zero"));
const DEFAULT_OPENING_SETTLE: OpeningSettleMinutes = OpeningSettleMinutes(10);

/// The symbols a run trades: at least one, written comma-separated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Universe(BTreeSet<Symbol>);

impl Universe {
    pub fn symbols(&self) -> &BTreeSet<Symbol> {
        &self.0
    }
}

/// Why a universe was refused: it names no symbol, or one that is not a ticker.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UniverseRefusal {
    #[error("the universe names no symbol")]
    Empty,
    #[error("{0}")]
    Symbol(SymbolRefusal),
}

impl FromStr for Universe {
    type Err = UniverseRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        if raw.trim().is_empty() {
            return Err(UniverseRefusal::Empty);
        }
        let symbols = raw
            .split(',')
            .map(|symbol| Symbol::new(symbol.trim()).map_err(UniverseRefusal::Symbol))
            .collect::<Result<BTreeSet<_>, _>>()?;
        Ok(Self(symbols))
    }
}

impl Display for Universe {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let symbols: Vec<&str> = self.0.iter().map(Symbol::as_str).collect();
        formatter.write_str(&symbols.join(","))
    }
}

/// Why a bounded count was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum CountRefusal {
    #[error("not a whole count: {0}")]
    NotACount(ParseIntError),
    #[error("zero is not allowed")]
    Zero,
    #[error("past its most of {most}")]
    PastMost { most: u16 },
}

fn count(raw: &str, most: u16) -> Result<u16, CountRefusal> {
    let value: u64 = raw.parse().map_err(CountRefusal::NotACount)?;
    u16::try_from(value)
        .ok()
        .filter(|value| *value <= most)
        .ok_or(CountRefusal::PastMost { most })
}

fn positive_count(raw: &str, most: u16) -> Result<NonZeroU16, CountRefusal> {
    NonZeroU16::new(count(raw, most)?).ok_or(CountRefusal::Zero)
}

/// Minutes before the close from which the trader holds nothing, at most a whole regular session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FlatBeforeClose(u16);

impl FromStr for FlatBeforeClose {
    type Err = CountRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        count(raw, 390).map(Self)
    }
}

impl From<FlatBeforeClose> for TimeDelta {
    fn from(minutes: FlatBeforeClose) -> Self {
        TimeDelta::minutes(i64::from(minutes.0))
    }
}

/// Minutes after the open before the first decision, any whole count, which the session's `OpeningSettle` bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OpeningSettleMinutes(u16);

impl FromStr for OpeningSettleMinutes {
    type Err = CountRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        count(raw, u16::MAX).map(Self)
    }
}

impl From<OpeningSettleMinutes> for TimeDelta {
    fn from(minutes: OpeningSettleMinutes) -> Self {
        TimeDelta::minutes(i64::from(minutes.0))
    }
}

/// Milliseconds after a quote update before its read is taken, at most a minute.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ReadDelayMilliseconds(u16);

impl FromStr for ReadDelayMilliseconds {
    type Err = CountRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        count(raw, 60_000).map(Self)
    }
}

/// The longest a position is held, in whole seconds up to a regular session, or `close`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LongestHorizon(Horizon);

/// The spelling of a horizon held to the session's end.
const CLOSE: &str = "close";

impl FromStr for LongestHorizon {
    type Err = CountRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            CLOSE => Ok(Self(Horizon::Close)),
            _ => positive_count(raw, 23_400)
                .map(|seconds| Self(Horizon::After(NonZeroU32::from(seconds)))),
        }
    }
}

impl Display for LongestHorizon {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Horizon::After(seconds) => write!(formatter, "{seconds}"),
            Horizon::Close => formatter.write_str(CLOSE),
        }
    }
}

/// How many names, by prior-month dollar volume, market flow sums the prints of.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MarketSize(NonZeroU16);

impl FromStr for MarketSize {
    type Err = CountRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        positive_count(raw, u16::MAX).map(Self)
    }
}

/// Seconds a price may age before the trader treats its symbol as unpriced, at most an hour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct StaleAfter(u16);

impl FromStr for StaleAfter {
    type Err = CountRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        count(raw, 3_600).map(Self)
    }
}

impl From<StaleAfter> for TimeDelta {
    fn from(seconds: StaleAfter) -> Self {
        TimeDelta::seconds(i64::from(seconds.0))
    }
}

/// Seconds after a minute ends before its trades are read, any whole count, which the session's `MinuteWait` bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MinuteWaitSeconds(u16);

impl FromStr for MinuteWaitSeconds {
    type Err = CountRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        count(raw, u16::MAX).map(Self)
    }
}

impl From<MinuteWaitSeconds> for TimeDelta {
    fn from(seconds: MinuteWaitSeconds) -> Self {
        TimeDelta::seconds(i64::from(seconds.0))
    }
}

/// Milliseconds between reads of an open order, positive and at most a minute.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OrderPoll(NonZeroU16);

impl FromStr for OrderPoll {
    type Err = CountRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        positive_count(raw, 60_000).map(Self)
    }
}

impl From<OrderPoll> for Duration {
    fn from(milliseconds: OrderPoll) -> Self {
        Duration::from_millis(u64::from(milliseconds.0.get()))
    }
}

/// Seconds an order may stay open before it is canceled, positive and at most an hour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OrderOpen(NonZeroU16);

impl FromStr for OrderOpen {
    type Err = CountRefusal;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        positive_count(raw, 3_600).map(Self)
    }
}

impl From<OrderOpen> for Duration {
    fn from(seconds: OrderOpen) -> Self {
        Duration::from_secs(u64::from(seconds.0.get()))
    }
}

macro_rules! display_count {
    ($($type:ty),*) => {$(
        impl Display for $type {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(formatter, "{}", self.0)
            }
        }
    )*};
}

display_count!(
    ReadDelayMilliseconds,
    MarketSize,
    FlatBeforeClose,
    OpeningSettleMinutes,
    StaleAfter,
    MinuteWaitSeconds,
    OrderPoll,
    OrderOpen
);

/// Why the trader's settings were refused: one parameter, or settings that do not hold together.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParametersRefusal {
    #[error("{0}")]
    Parameter(ParameterRefusal),
    #[error("the limits are refused: {0}")]
    Limits(LimitsRefusal),
    #[error("the patience is refused: {0}")]
    Patience(PatienceRefusal),
    #[error("the staleness is refused: {0}")]
    Staleness(StalenessRefusal),
    #[error("the minute wait is refused: {0}")]
    MinuteWait(MinuteWaitRefusal),
    #[error("the opening settle is refused: {0}")]
    OpeningSettle(OpeningSettleRefusal),
}

impl From<ParameterRefusal> for ParametersRefusal {
    fn from(refusal: ParameterRefusal) -> Self {
        Self::Parameter(refusal)
    }
}

/// What the live fold is declared under: the instants a decision reads, the halt rule, and the market set's size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FoldSettings {
    point_in_time: PointInTime,
    halts: HaltRule,
    market: UniverseSize,
}

impl FoldSettings {
    pub fn point_in_time(&self) -> PointInTime {
        self.point_in_time
    }

    pub fn halts(&self) -> HaltRule {
        self.halts
    }

    pub fn market(&self) -> UniverseSize {
        self.market
    }
}

/// The trader's settings.
#[derive(Debug, Clone)]
pub struct Parameters {
    universe: Universe,
    settings: SessionSettings,
    fold: FoldSettings,
    directories: Directories,
}

impl Parameters {
    /// Reads each parameter's variable, returning the configuration the journal records for them.
    pub fn from_environment() -> Result<(Self, ConfigurationResolved), ParametersRefusal> {
        Self::resolved(&environment_variable)
    }

    fn resolved(
        supplied: &impl Fn(Parameter) -> Result<Option<String>, ParameterRefusal>,
    ) -> Result<(Self, ConfigurationResolved), ParametersRefusal> {
        let mut resolved = BTreeMap::new();
        let read = |parameter| Ok::<_, ParameterRefusal>((parameter, supplied(parameter)?));
        let universe: Universe = record_required(read(Parameter::Universe)?, &mut resolved)?;
        let mut limit =
            |parameter| record_required::<Dollars>(read(parameter)?, &mut resolved).map(Cash::from);
        let (gross, per_name, daily_loss, per_name_loss) = (
            limit(Parameter::GrossLimit)?,
            limit(Parameter::PerNameLimit)?,
            limit(Parameter::DailyLossLimit)?,
            limit(Parameter::PerNameLossLimit)?,
        );
        let flat_before_close: FlatBeforeClose =
            record_required(read(Parameter::FlatBeforeCloseMinutes)?, &mut resolved)?;
        let limits = Limits::new(
            gross,
            per_name,
            daily_loss,
            per_name_loss,
            flat_before_close.into(),
        )
        .map_err(ParametersRefusal::Limits)?;
        let decision = record(
            read(Parameter::DecisionInterval)?,
            DEFAULT_DECISION_INTERVAL,
            &mut resolved,
        )?;
        let stale_after = record(
            read(Parameter::StaleAfterSeconds)?,
            DEFAULT_STALE_AFTER,
            &mut resolved,
        )?;
        let minute_wait = record(
            read(Parameter::MinuteWaitSeconds)?,
            DEFAULT_MINUTE_WAIT,
            &mut resolved,
        )?;
        let poll = record(
            read(Parameter::OrderPollMilliseconds)?,
            DEFAULT_ORDER_POLL,
            &mut resolved,
        )?;
        let open_for = record(
            read(Parameter::OrderOpenSeconds)?,
            DEFAULT_ORDER_OPEN,
            &mut resolved,
        )?;
        let opening_settle: OpeningSettleMinutes = record(
            read(Parameter::OpeningSettleMinutes)?,
            DEFAULT_OPENING_SETTLE,
            &mut resolved,
        )?;
        // The read delay, the longest horizon, the halt rule and the market set are what a model is read under, so a
        // trader states each deliberately.
        let read_delay: ReadDelayMilliseconds =
            record_required(read(Parameter::ReadDelayMilliseconds)?, &mut resolved)?;
        let longest: LongestHorizon =
            record_required(read(Parameter::LongestHorizonSeconds)?, &mut resolved)?;
        let halts: HaltRule = record_required(read(Parameter::HaltRule)?, &mut resolved)?;
        let market: MarketSize =
            record_required(read(Parameter::MarketUniverseSize)?, &mut resolved)?;
        let fold = FoldSettings {
            point_in_time: PointInTime::new(
                ReadDelay::from_milliseconds(u32::from(read_delay.0)),
                EntryWindow::new(opening_settle.0, flat_before_close.0),
                longest.0,
                KnownAtSource::SipStamp,
            ),
            halts,
            market: UniverseSize::new(market.0),
        };
        let patience =
            Patience::new(poll.into(), open_for.into()).map_err(ParametersRefusal::Patience)?;
        let stale_after =
            Staleness::new(stale_after.into()).map_err(ParametersRefusal::Staleness)?;
        let minute_wait =
            MinuteWait::new(minute_wait.into()).map_err(ParametersRefusal::MinuteWait)?;
        let opening_settle =
            OpeningSettle::new(opening_settle.into()).map_err(ParametersRefusal::OpeningSettle)?;
        let settings = SessionSettings::new(
            decision,
            limits,
            patience,
            stale_after,
            minute_wait,
            opening_settle,
        );
        let parameters = Self {
            universe,
            settings,
            fold,
            directories: Directories::resolved(supplied, &mut resolved)?,
        };
        Ok((parameters, ConfigurationResolved::new(resolved)))
    }

    pub fn universe(&self) -> &Universe {
        &self.universe
    }

    pub fn settings(&self) -> SessionSettings {
        self.settings
    }

    pub fn fold(&self) -> FoldSettings {
        self.fold
    }

    pub fn journal_directory(&self) -> &Path {
        self.directories.journal()
    }

    pub fn log_directory(&self) -> &Path {
        self.directories.log()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::common::journal::ParameterSource;

    const REQUIRED: [(Parameter, &str); 10] = [
        (Parameter::Universe, "SPY, QQQ"),
        (Parameter::GrossLimit, "1000"),
        (Parameter::PerNameLimit, "500.5"),
        (Parameter::DailyLossLimit, "50"),
        (Parameter::PerNameLossLimit, "20"),
        (Parameter::FlatBeforeCloseMinutes, "15"),
        (Parameter::ReadDelayMilliseconds, "1000"),
        (Parameter::LongestHorizonSeconds, "120"),
        (
            Parameter::HaltRule,
            "conditions_and_quote_gap_milliseconds=30000",
        ),
        (Parameter::MarketUniverseSize, "1000"),
    ];

    /// The required values with `parameter`'s replaced by `value`.
    fn replaced(parameter: Parameter, value: &'static str) -> Vec<(Parameter, &'static str)> {
        REQUIRED
            .iter()
            .map(|&(each, held)| (each, if each == parameter { value } else { held }))
            .collect()
    }

    fn supplied(
        values: &[(Parameter, &str)],
    ) -> impl Fn(Parameter) -> Result<Option<String>, ParameterRefusal> {
        let values: BTreeMap<Parameter, String> = values
            .iter()
            .map(|(parameter, raw)| (*parameter, (*raw).to_string()))
            .collect();
        move |parameter| Ok(values.get(&parameter).cloned())
    }

    #[test]
    fn test_the_required_parameters_resolve_and_the_rest_default() {
        let (parameters, configuration) = Parameters::resolved(&supplied(&REQUIRED)).unwrap();
        assert_eq!(parameters.universe().to_string(), "QQQ,SPY");
        let journaled: Vec<(&str, &str, ParameterSource)> = configuration
            .parameters()
            .iter()
            .map(|(parameter, resolved)| (parameter.into(), resolved.value(), resolved.source()))
            .collect();
        assert_eq!(
            journaled,
            [
                (
                    "journal_directory",
                    "/var/journal/fund",
                    ParameterSource::Default
                ),
                ("log_directory", "/var/log/fund", ParameterSource::Default),
                ("universe", "QQQ,SPY", ParameterSource::Environment),
                ("decision_interval", "five_minute", ParameterSource::Default),
                ("gross_limit", "1000.00", ParameterSource::Environment),
                ("per_name_limit", "500.50", ParameterSource::Environment),
                ("daily_loss_limit", "50.00", ParameterSource::Environment),
                ("per_name_loss_limit", "20.00", ParameterSource::Environment),
                (
                    "flat_before_close_minutes",
                    "15",
                    ParameterSource::Environment
                ),
                ("stale_after_seconds", "120", ParameterSource::Default),
                ("minute_wait_seconds", "10", ParameterSource::Default),
                ("order_poll_milliseconds", "500", ParameterSource::Default),
                ("order_open_seconds", "30", ParameterSource::Default),
                ("opening_settle_minutes", "10", ParameterSource::Default),
                ("market_universe_size", "1000", ParameterSource::Environment),
                (
                    "read_delay_milliseconds",
                    "1000",
                    ParameterSource::Environment
                ),
                (
                    "longest_horizon_seconds",
                    "120",
                    ParameterSource::Environment
                ),
                (
                    "halt_rule",
                    "conditions_and_quote_gap_milliseconds=30000",
                    ParameterSource::Environment
                ),
            ]
        );
        let fold = parameters.fold();
        assert_eq!(
            fold.point_in_time(),
            PointInTime::new(
                ReadDelay::from_milliseconds(1_000),
                EntryWindow::new(10, 15),
                Horizon::After(NonZeroU32::new(120).unwrap()),
                KnownAtSource::SipStamp,
            )
        );
        assert_eq!(
            fold.market(),
            UniverseSize::new(NonZeroU16::new(1_000).unwrap())
        );
        assert_eq!(
            fold.halts().to_string(),
            "conditions_and_quote_gap_milliseconds=30000"
        );
    }

    /// The longest horizon reads whole seconds or `close` and writes them back as read.
    #[test]
    fn test_the_longest_horizon_reads_seconds_or_the_close() {
        assert_eq!(
            "close".parse::<LongestHorizon>(),
            Ok(LongestHorizon(Horizon::Close))
        );
        assert_eq!("90".parse::<LongestHorizon>().unwrap().to_string(), "90");
        assert_eq!("0".parse::<LongestHorizon>(), Err(CountRefusal::Zero));
        assert_eq!(
            "23401".parse::<LongestHorizon>(),
            Err(CountRefusal::PastMost { most: 23_400 })
        );
    }

    #[test]
    fn test_each_directory_is_read_from_its_own_variable() {
        let directories = [
            ("FUND_JOURNAL_DIRECTORY", "/tmp/journal"),
            ("FUND_LOG_DIRECTORY", "/tmp/logs"),
        ];
        let supplied = |parameter: Parameter| {
            let directory = directories
                .iter()
                .find(|(variable, _)| *variable == parameter.variable())
                .map(|(_, raw)| *raw);
            let required = REQUIRED
                .iter()
                .find(|(required, _)| *required == parameter)
                .map(|(_, raw)| *raw);
            Ok::<_, ParameterRefusal>(directory.or(required).map(str::to_string))
        };
        let (parameters, _) = Parameters::resolved(&supplied).unwrap();
        assert_eq!(parameters.journal_directory(), Path::new("/tmp/journal"));
        assert_eq!(parameters.log_directory(), Path::new("/tmp/logs"));
    }

    #[test]
    fn test_each_required_parameter_is_refused_when_absent() {
        for (index, (missing, _)) in REQUIRED.iter().enumerate() {
            let mut values = REQUIRED.to_vec();
            values.remove(index);
            assert_eq!(
                Parameters::resolved(&supplied(&values)).map(|_| ()),
                Err(ParametersRefusal::Parameter(ParameterRefusal::Missing {
                    parameter: *missing
                })),
                "{missing}"
            );
        }
    }

    #[test]
    fn test_an_empty_or_invalid_universe_is_refused_with_its_cause() {
        let refused = |raw: &str| Universe::from_str(raw).unwrap_err();
        assert_eq!(refused(""), UniverseRefusal::Empty);
        assert_eq!(refused(" "), UniverseRefusal::Empty);
        assert_eq!(
            refused("SPY,"),
            UniverseRefusal::Symbol(SymbolRefusal::Malformed { raw: String::new() })
        );
        assert_eq!(
            refused("SPY,not a symbol").to_string(),
            "`not a symbol` is not a ticker"
        );
        let mut values = REQUIRED.to_vec();
        values[0] = (Parameter::Universe, "");
        assert_eq!(
            Parameters::resolved(&supplied(&values)).map(|_| ()),
            Err(ParametersRefusal::Parameter(ParameterRefusal::Unparsable {
                parameter: Parameter::Universe,
                raw: String::new(),
                reason: "the universe names no symbol".to_string(),
            }))
        );
    }

    proptest! {
        /// The text the journal records for a universe reads back as the same universe.
        #[test]
        fn property_a_universe_round_trips_through_its_text(
            symbols in prop::collection::btree_set("[A-Z]{1,5}(\\.[A-Z]{1,3})?", 1..6),
        ) {
            let universe: Universe = symbols.iter().cloned().collect::<Vec<_>>().join(",").parse().unwrap();
            prop_assert_eq!(universe.symbols().len(), symbols.len());
            prop_assert_eq!(universe.to_string().parse::<Universe>(), Ok(universe));
        }
    }

    /// A count read from its text writes that text back, and the text it writes reads back as the same count.
    fn round_trips<Count>(raw: u16) -> Result<(), TestCaseError>
    where
        Count: FromStr<Err = CountRefusal> + Display + PartialEq + std::fmt::Debug,
    {
        let text = raw.to_string();
        let read: Count = text.parse().unwrap();
        prop_assert_eq!(read.to_string(), text);
        prop_assert_eq!(read.to_string().parse::<Count>(), Ok(read));
        Ok(())
    }

    proptest! {
        /// Every count in its valid range round trips through the text the journal records for it.
        #[test]
        fn property_each_count_round_trips_through_its_text(
            flat in 0..=390u16,
            stale in 0..=3_600u16,
            wait in any::<u16>(),
            poll in 1..=60_000u16,
            open in 1..=3_600u16,
            settle in any::<u16>(),
        ) {
            round_trips::<FlatBeforeClose>(flat)?;
            round_trips::<StaleAfter>(stale)?;
            round_trips::<MinuteWaitSeconds>(wait)?;
            round_trips::<OrderPoll>(poll)?;
            round_trips::<OrderOpen>(open)?;
            round_trips::<OpeningSettleMinutes>(settle)?;
        }
    }

    #[test]
    fn test_a_count_is_refused_past_its_most_at_zero_or_unread() {
        assert_eq!(
            FlatBeforeClose::from_str("390").map(TimeDelta::from),
            Ok(TimeDelta::minutes(390))
        );
        assert_eq!(
            FlatBeforeClose::from_str("391"),
            Err(CountRefusal::PastMost { most: 390 })
        );
        assert_eq!(
            StaleAfter::from_str("3600").map(TimeDelta::from),
            Ok(TimeDelta::hours(1))
        );
        assert_eq!(
            StaleAfter::from_str("65536"),
            Err(CountRefusal::PastMost { most: 3_600 })
        );
        assert_eq!(
            OrderPoll::from_str("60000").map(Duration::from),
            Ok(Duration::from_secs(60))
        );
        assert_eq!(
            OrderPoll::from_str("60001"),
            Err(CountRefusal::PastMost { most: 60_000 })
        );
        assert_eq!(
            OrderOpen::from_str("3600").map(Duration::from),
            Ok(Duration::from_secs(3_600))
        );
        assert_eq!(OrderOpen::from_str("0"), Err(CountRefusal::Zero));
        assert_eq!(
            OpeningSettleMinutes::from_str("0").map(TimeDelta::from),
            Ok(TimeDelta::zero())
        );
        assert_eq!(
            OpeningSettleMinutes::from_str("390").map(TimeDelta::from),
            Ok(TimeDelta::minutes(390))
        );
        assert_eq!(
            OpeningSettleMinutes::from_str("391").map(TimeDelta::from),
            Ok(TimeDelta::minutes(391))
        );
        assert!(matches!(
            StaleAfter::from_str("-1"),
            Err(CountRefusal::NotACount(_))
        ));
    }

    #[test]
    fn test_a_poll_longer_than_the_open_window_is_refused_by_the_patience() {
        let mut values = REQUIRED.to_vec();
        values.push((Parameter::OrderPollMilliseconds, "2000"));
        values.push((Parameter::OrderOpenSeconds, "1"));
        assert_eq!(
            Parameters::resolved(&supplied(&values)).map(|_| ()),
            Err(ParametersRefusal::Patience(PatienceRefusal::PollPastOpen {
                poll: Duration::from_secs(2),
                open_for: Duration::from_secs(1),
            }))
        );
    }

    #[test]
    fn test_a_zero_limit_is_refused_by_the_limits() {
        let values = replaced(Parameter::DailyLossLimit, "0");
        assert!(matches!(
            Parameters::resolved(&supplied(&values)),
            Err(ParametersRefusal::Limits(LimitsRefusal::NotPositive { .. }))
        ));
    }

    #[test]
    fn test_a_flat_window_past_a_session_is_refused() {
        let values = replaced(Parameter::FlatBeforeCloseMinutes, "391");
        assert_eq!(
            Parameters::resolved(&supplied(&values)).map(|_| ()),
            Err(ParametersRefusal::Parameter(ParameterRefusal::Unparsable {
                parameter: Parameter::FlatBeforeCloseMinutes,
                raw: "391".to_string(),
                reason: "past its most of 390".to_string(),
            }))
        );
    }

    #[test]
    fn test_a_staleness_under_a_minute_is_refused() {
        let mut values = REQUIRED.to_vec();
        values.push((Parameter::StaleAfterSeconds, "59"));
        assert_eq!(
            Parameters::resolved(&supplied(&values)).map(|_| ()),
            Err(ParametersRefusal::Staleness(
                StalenessRefusal::UnderAMinute {
                    stale_after: TimeDelta::seconds(59)
                }
            ))
        );
    }

    /// A settle of zero to 390 whole minutes is the session's; 391 is refused by the session's type.
    #[test]
    fn test_an_opening_settle_resolves_into_the_session_settings() {
        let settle = |raw: Option<&'static str>| {
            let mut values = REQUIRED.to_vec();
            if let Some(raw) = raw {
                values.push((Parameter::OpeningSettleMinutes, raw));
            }
            Parameters::resolved(&supplied(&values))
                .map(|(parameters, _)| parameters.settings().opening_settle.get())
        };
        assert_eq!(settle(None), Ok(TimeDelta::minutes(10)));
        assert_eq!(settle(Some("0")), Ok(TimeDelta::zero()));
        assert_eq!(settle(Some("25")), Ok(TimeDelta::minutes(25)));
        assert_eq!(settle(Some("390")), Ok(TimeDelta::minutes(390)));
        assert_eq!(
            settle(Some("391")),
            Err(ParametersRefusal::OpeningSettle(
                OpeningSettleRefusal::OutOfRange {
                    settle: TimeDelta::minutes(391)
                }
            ))
        );
    }

    /// A wait of one to sixty whole seconds is the session's; zero and sixty-one are refused by the session's type.
    #[test]
    fn test_a_minute_wait_resolves_within_a_minute_and_is_refused_past_it() {
        let wait = |raw: &'static str| {
            let mut values = REQUIRED.to_vec();
            values.push((Parameter::MinuteWaitSeconds, raw));
            Parameters::resolved(&supplied(&values)).map(|(parameters, configuration)| {
                (
                    parameters.settings().minute_wait.get(),
                    configuration.parameters()[&Parameter::MinuteWaitSeconds]
                        .value()
                        .to_string(),
                )
            })
        };
        assert_eq!(wait("1"), Ok((TimeDelta::seconds(1), "1".to_string())));
        assert_eq!(wait("60"), Ok((TimeDelta::seconds(60), "60".to_string())));
        for (raw, seconds) in [("0", 0), ("61", 61)] {
            assert_eq!(
                wait(raw),
                Err(ParametersRefusal::MinuteWait(
                    MinuteWaitRefusal::OutOfRange {
                        wait: TimeDelta::seconds(seconds)
                    }
                )),
                "{raw}"
            );
        }
        assert_eq!(
            MinuteWait::new(TimeDelta::milliseconds(1_500)),
            Err(MinuteWaitRefusal::Fractional {
                wait: TimeDelta::milliseconds(1_500)
            })
        );
    }
}
