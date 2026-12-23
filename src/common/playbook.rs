//! The playbook: which strategy trades each stretch of the Eastern regular session, read from a private TOML file, and
//! the strategy that plays it, rolling from one stretch's target into the next over a declared window.

use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU16, NonZeroU32, NonZeroU64};

use chrono::{NaiveTime, TimeDelta};
use serde::{Deserialize, Serialize};

use crate::common::cost::lineage::CostRule;
use crate::common::cost::model::CostModel;
use crate::common::couplings::CouplingsRule;
use crate::common::decision::{
    CalibrationSlope, DepthCap, ForecastModel, InvalidSlope, ModelRefusal, Sizing,
};
use crate::common::fold::halt::{FoldHalts, HaltRule, HaltRuleRefusal};
use crate::common::fold::market::MarketUniverseSize;
use crate::common::fold::timing::{ForecastTiming, Horizon, ReadDelay};
use crate::common::journal::RunId;
use crate::common::learning::boosting::ensemble::Booster;
use crate::common::learning::registry::{
    Digest, Manifest, Model, ModelKey, ModelName, ModelPin, TrainedUnder, TrainingRefusal,
};
use crate::common::learning::ridge::Ridge;
use crate::common::market::state::MarketState;
use crate::common::market::{DollarVolume, PRICE_SCALE, Shares, Symbol};
use crate::common::storage::EntityTag;
use crate::common::strategy::forecasting::Forecasting;
use crate::common::strategy::noise::Noise;
use crate::common::strategy::{
    Decide, Decided, Decision, Exercised, Paper, Progress, roll_decided,
};
use crate::common::time::{REGULAR_CLOSE, REGULAR_OPEN, eastern_time};

/// The strategy an entry names, with the settings it is built from; the universe comes from the trader.
#[derive(Debug, Clone, PartialEq)]
pub enum Choice {
    Flat,
    /// Holds `shares` of each symbol its seeded coin draws, on the paper account only.
    Noise {
        shares: Shares,
        seed: u64,
    },
    Forecast(ForecastChoice),
}

/// Which fitted model family a pinned model's weights hold.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum ScorerKind {
    Ridge,
    Booster,
}

/// A forecast entry's settings, all from the private playbook since each carries edge.
#[derive(Debug, Clone, PartialEq)]
pub struct ForecastChoice {
    model: ModelName,
    scorer: ScorerKind,
    calibration_slope: CalibrationSlope,
    horizon_seconds: NonZeroU32,
    read_delay: ReadDelay,
    halt_rule: HaltRule,
    market_universe_size: MarketUniverseSize,
    sizing: Sizing,
}

/// What every forecast entry was trained under, or `Unforecast` when no entry forecasts, so timing, halt rule and
/// market set cannot disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForecastFold {
    Under {
        timing: ForecastTiming,
        halts: HaltRule,
        market: MarketUniverseSize,
    },
    Unforecast,
}

impl ForecastFold {
    pub fn timing(self) -> ForecastTiming {
        match self {
            Self::Under { timing, .. } => timing,
            Self::Unforecast => ForecastTiming::Unforecast,
        }
    }

    pub fn halts(self) -> FoldHalts {
        match self {
            Self::Under { halts, .. } => FoldHalts::Declared(halts),
            Self::Unforecast => FoldHalts::Unforecast,
        }
    }

    pub fn market(self) -> Option<MarketUniverseSize> {
        match self {
            Self::Under { market, .. } => Some(market),
            Self::Unforecast => None,
        }
    }
}

/// The longest read delay a forecast entry may declare, a minute.
const MOST_READ_DELAY_MILLISECONDS: u32 = 60_000;

/// A `Choice` as written, before its shares are proven to fit a `Shares`.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ChoiceFields {
    Flat,
    Noise {
        shares: NonZeroU64,
        seed: u64,
    },
    Forecast {
        model: ModelName,
        scorer: ScorerKind,
        calibration_slope: f64,
        horizon_seconds: NonZeroU32,
        read_delay_milliseconds: u32,
        halt_rule: String,
        market_universe_size: NonZeroU16,
        notional_dollars: NonZeroU64,
        depth_cap: DepthCap,
    },
}

/// One stretch of the session, from `from` until `until` Eastern, and the strategy that trades it.
#[derive(Debug, Clone, PartialEq)]
pub struct Entry {
    from: NaiveTime,
    until: NaiveTime,
    choice: Choice,
    note: String,
    runs: Vec<RunId>,
}

/// Entries covering the regular session from the open to the 16:00 close exactly once, in order, how long a switch
/// between two of them takes, at most one pinned version of each model they read, and the one cost model every
/// decision is priced under.
#[derive(Debug, Clone, PartialEq)]
pub struct Playbook {
    roll_off: TimeDelta,
    entries: Vec<Entry>,
    models: Vec<ModelPin>,
    cost: CostRule,
    couplings: CouplingsRule,
}

/// Why a playbook was refused, with the times or values that refused it.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum PlaybookRefusal {
    /// The text is not TOML of the playbook's shape.
    #[error("the playbook is unreadable: {cause}")]
    Unreadable { cause: String },
    /// A time is not written `HH:MM`.
    #[error("{raw:?} is not a time written HH:MM")]
    Time { raw: String },
    #[error("the playbook has no entries")]
    Empty,
    /// An entry ends at or before it starts.
    #[error("an entry from {from} ends at {until}")]
    Backward { from: NaiveTime, until: NaiveTime },
    /// No entry trades from `from` until `until`.
    #[error("no entry trades from {from} until {until}")]
    Uncovered { from: NaiveTime, until: NaiveTime },
    /// Two entries both trade at `at`.
    #[error("two entries trade at {at}")]
    Overlapping { at: NaiveTime },
    /// An entry reaches outside the regular session, at `at`.
    #[error("an entry reaches outside the session at {at}")]
    OutsideTheSession { at: NaiveTime },
    #[error("the entry from {from} has no note")]
    BlankNote { from: NaiveTime },
    /// More whole shares than a `Shares` holds.
    #[error("the entry from {from} holds {shares} shares, more than a position can")]
    TooManyShares { from: NaiveTime, shares: NonZeroU64 },
    /// An entry rolled into ends before its roll-off does, so the next switch would jump from a half-rolled target.
    #[error("the entry from {from} until {until} ends before its {} minute roll-off", .roll_off.num_minutes())]
    ShorterThanTheRollOff {
        from: NaiveTime,
        until: NaiveTime,
        roll_off: TimeDelta,
    },
    #[error("the model {name} is pinned twice")]
    RepeatedModel { name: ModelName },
    /// A forecast entry names a model no pin opens.
    #[error("the entry from {from} reads the model {name}, which is not pinned")]
    UnpinnedModel { from: NaiveTime, name: ModelName },
    /// Two entries read one model as different families.
    #[error("the model {name} is read as both {first} and {second}")]
    ConflictingScorer {
        name: ModelName,
        first: ScorerKind,
        second: ScorerKind,
    },
    /// A forecast entry read at no delay, which would leave the live fold no window and every read stale on arrival.
    #[error("the entry from {from} reads at no delay after an event")]
    ZeroReadDelay { from: NaiveTime },
    /// A forecast entry read more than a minute after an event, past any delay a model is read under.
    #[error("the entry from {from} reads {milliseconds} ms after an event, more than a minute")]
    ReadDelayOverAMinute { from: NaiveTime, milliseconds: u32 },
    /// Two forecast entries read at different delays, which the one fold the trader runs cannot both honor.
    #[error(
        "the entry from {from} reads {} ms after an event, another {} ms",
        .second.milliseconds(),
        .first.milliseconds()
    )]
    ConflictingReadDelay {
        from: NaiveTime,
        first: ReadDelay,
        second: ReadDelay,
    },
    /// A forecast entry spells a halt rule that cannot be parsed.
    #[error("the entry from {from} has an invalid halt rule: {refusal}")]
    InvalidHaltRule {
        from: NaiveTime,
        refusal: HaltRuleRefusal,
    },
    /// Two forecast entries declare different halt rules, which the one fold the trader runs cannot both honor.
    #[error("the entry from {from} reads halts under {second}, another under {first}")]
    ConflictingHaltRule {
        from: NaiveTime,
        first: HaltRule,
        second: HaltRule,
    },
    /// Two forecast entries declare different market sets, which the one fold the trader runs cannot both honor.
    #[error(
        "the entry from {from} reads market flow over {} names, another over {}",
        .second.names(),
        .first.names()
    )]
    ConflictingMarketUniverseSize {
        from: NaiveTime,
        first: MarketUniverseSize,
        second: MarketUniverseSize,
    },
    #[error("the entry from {from} was refused: {refusal}")]
    InvalidSlope {
        from: NaiveTime,
        refusal: InvalidSlope,
    },
    /// No cost model is pinned, so nothing the playbook decides could be priced.
    #[error("the playbook pins no cost model")]
    MissingCost,
}

/// Why a playbook could not be played, with the entry or model that refused it.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum PlayRefusal {
    /// Noise holds names no cost priced, which only the paper account may do.
    #[error("the entry from {from} exercises noise, which only the paper account may trade")]
    ExerciseOffPaper { from: NaiveTime },
    #[error("the model {name} was not opened")]
    Unopened { name: ModelName },
    /// An opened model of another family than its entry names.
    #[error("the model {name} was opened as {opened} and is read as {read}")]
    OtherScorer {
        name: ModelName,
        opened: ScorerKind,
        read: ScorerKind,
    },
    #[error("the model {name} could not be read: {refusal}")]
    Model {
        name: ModelName,
        refusal: ModelRefusal,
    },
    /// The entry reads a model under other conditions than its manifest records it was trained under.
    #[error("the entry from {from} cannot read the model {name}: {refusal}")]
    Untrained {
        from: NaiveTime,
        name: ModelName,
        refusal: TrainingRefusal,
    },
}

/// A pinned model opened from its bytes, by family.
#[derive(Debug, Clone, PartialEq)]
pub enum OpenedModel {
    Ridge(Model<Ridge>),
    Booster(Model<Booster>),
}

impl OpenedModel {
    fn kind(&self) -> ScorerKind {
        match self {
            Self::Ridge(_) => ScorerKind::Ridge,
            Self::Booster(_) => ScorerKind::Booster,
        }
    }

    fn manifest(&self) -> &Manifest {
        match self {
            Self::Ridge(model) => model.manifest(),
            Self::Booster(model) => model.manifest(),
        }
    }

    fn forecast(&self, calibration_slope: CalibrationSlope) -> Result<ForecastModel, ModelRefusal> {
        match self {
            Self::Ridge(model) => ForecastModel::opened(model, calibration_slope),
            Self::Booster(model) => ForecastModel::opened(model, calibration_slope),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlaybookFields {
    roll_off_minutes: u32,
    entries: Vec<EntryFields>,
    #[serde(default)]
    models: Vec<ModelPin>,
    cost: Option<CostRule>,
    #[serde(default)]
    couplings: CouplingsRule,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EntryFields {
    from: String,
    until: String,
    strategy: ChoiceFields,
    note: String,
    #[serde(default)]
    runs: Vec<RunId>,
}

impl Playbook {
    /// Reads a playbook from its TOML text, refused unless its entries cover the regular session exactly once.
    pub fn parse(text: &str) -> Result<Self, PlaybookRefusal> {
        let fields: PlaybookFields =
            toml::from_str(text).map_err(|error| PlaybookRefusal::Unreadable {
                cause: error.to_string(),
            })?;
        let mut entries = fields
            .entries
            .into_iter()
            .map(Entry::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        entries.sort_by_key(|entry| entry.from);
        let roll_off = TimeDelta::minutes(i64::from(fields.roll_off_minutes));
        for (index, pin) in fields.models.iter().enumerate() {
            let name = pin.key().name();
            if fields.models[..index]
                .iter()
                .any(|earlier| earlier.key().name() == name)
            {
                return Err(PlaybookRefusal::RepeatedModel { name: name.clone() });
            }
        }
        let mut scorers: BTreeMap<&ModelName, ScorerKind> = BTreeMap::new();
        let mut read_delay: Option<ReadDelay> = None;
        let mut halt_rule: Option<HaltRule> = None;
        let mut market_universe_size: Option<MarketUniverseSize> = None;
        for entry in &entries {
            let Choice::Forecast(forecast) = &entry.choice else {
                continue;
            };
            match read_delay.replace(forecast.read_delay) {
                Some(first) if first != forecast.read_delay => {
                    return Err(PlaybookRefusal::ConflictingReadDelay {
                        from: entry.from,
                        first,
                        second: forecast.read_delay,
                    });
                }
                Some(_) | None => {}
            }
            match halt_rule.replace(forecast.halt_rule) {
                Some(first) if first != forecast.halt_rule => {
                    return Err(PlaybookRefusal::ConflictingHaltRule {
                        from: entry.from,
                        first,
                        second: forecast.halt_rule,
                    });
                }
                Some(_) | None => {}
            }
            match market_universe_size.replace(forecast.market_universe_size) {
                Some(first) if first != forecast.market_universe_size => {
                    return Err(PlaybookRefusal::ConflictingMarketUniverseSize {
                        from: entry.from,
                        first,
                        second: forecast.market_universe_size,
                    });
                }
                Some(_) | None => {}
            }
            if !fields
                .models
                .iter()
                .any(|pin| pin.key().name() == &forecast.model)
            {
                return Err(PlaybookRefusal::UnpinnedModel {
                    from: entry.from,
                    name: forecast.model.clone(),
                });
            }
            match scorers.insert(&forecast.model, forecast.scorer) {
                Some(first) if first != forecast.scorer => {
                    return Err(PlaybookRefusal::ConflictingScorer {
                        name: forecast.model.clone(),
                        first,
                        second: forecast.scorer,
                    });
                }
                Some(_) | None => {}
            }
        }
        if let Some(short) = entries
            .iter()
            .skip(1)
            .find(|entry| entry.until - entry.from < roll_off)
        {
            return Err(PlaybookRefusal::ShorterThanTheRollOff {
                from: short.from,
                until: short.until,
                roll_off,
            });
        }
        let mut covered = REGULAR_OPEN;
        for entry in &entries {
            if entry.from < REGULAR_OPEN {
                return Err(PlaybookRefusal::OutsideTheSession { at: entry.from });
            }
            if entry.from > covered {
                return Err(PlaybookRefusal::Uncovered {
                    from: covered,
                    until: entry.from,
                });
            }
            if entry.from < covered {
                return Err(PlaybookRefusal::Overlapping { at: entry.from });
            }
            covered = entry.until;
        }
        match (entries.is_empty(), covered.cmp(&REGULAR_CLOSE)) {
            (true, _) => Err(PlaybookRefusal::Empty),
            (false, std::cmp::Ordering::Less) => Err(PlaybookRefusal::Uncovered {
                from: covered,
                until: REGULAR_CLOSE,
            }),
            (false, std::cmp::Ordering::Greater) => {
                Err(PlaybookRefusal::OutsideTheSession { at: covered })
            }
            (false, std::cmp::Ordering::Equal) => Ok(Self {
                roll_off,
                entries,
                models: fields.models,
                cost: fields.cost.ok_or(PlaybookRefusal::MissingCost)?,
                couplings: fields.couplings,
            }),
        }
    }

    /// The model versions the playbook pins, each opened only from the bytes its pin names.
    pub fn models(&self) -> &[ModelPin] {
        &self.models
    }

    /// The family each pinned model an entry reads is opened as.
    pub fn scorers(&self) -> BTreeMap<ModelName, ScorerKind> {
        self.entries
            .iter()
            .filter_map(|entry| match &entry.choice {
                Choice::Forecast(forecast) => Some((forecast.model.clone(), forecast.scorer)),
                Choice::Flat | Choice::Noise { .. } => None,
            })
            .collect()
    }

    /// The distinct pinned model, horizon, and calibration slope tuples read by forecast entries, ignoring unused pins.
    pub fn forecast_specifications(&self) -> BTreeSet<(ModelKey, NonZeroU32, CalibrationSlope)> {
        self.entries
            .iter()
            .filter_map(|entry| match &entry.choice {
                Choice::Forecast(forecast) => self
                    .models
                    .iter()
                    .find(|pin| pin.key().name() == &forecast.model)
                    .map(|pin| {
                        (
                            pin.key().clone(),
                            forecast.horizon_seconds,
                            forecast.calibration_slope,
                        )
                    }),
                Choice::Flat | Choice::Noise { .. } => None,
            })
            .collect()
    }

    /// How the playbook names the cost model every decision under it is priced with.
    pub fn cost(&self) -> &CostRule {
        &self.cost
    }

    /// How the playbook couples the names a decision holds: declared, or priced by a covariance fitted at boot.
    pub fn couplings(&self) -> CouplingsRule {
        self.couplings
    }

    /// The notional the first forecast entry sizes a trade at, `None` when no entry sizes one.
    pub fn trade_size(&self) -> Option<DollarVolume> {
        self.entries.iter().find_map(|entry| match &entry.choice {
            Choice::Forecast(forecast) => Some(forecast.sizing.notional()),
            Choice::Flat | Choice::Noise { .. } => None,
        })
    }

    /// What every forecast entry was trained under: the one read delay, halt rule and market set parsing holds them
    /// to, and the longest horizon any forecasts over; `Unforecast` when none forecasts.
    pub fn forecast_fold(&self) -> ForecastFold {
        self.entries
            .iter()
            .filter_map(|entry| match &entry.choice {
                Choice::Forecast(forecast) => Some((
                    forecast.read_delay,
                    Horizon::After(forecast.horizon_seconds),
                    forecast.halt_rule,
                    forecast.market_universe_size,
                )),
                Choice::Flat | Choice::Noise { .. } => None,
            })
            .reduce(|(read_delay, longest, halts, market), (_, horizon, _, _)| {
                (read_delay, longest.max(horizon), halts, market)
            })
            .map_or(
                ForecastFold::Unforecast,
                |(read_delay, longest_horizon, halts, market)| ForecastFold::Under {
                    timing: ForecastTiming::Under {
                        read_delay,
                        longest_horizon,
                    },
                    halts,
                    market,
                },
            )
    }

    /// What every forecast entry was read and forecast under: the one read delay parsing holds them to and the longest
    /// horizon any forecasts over, from which the entry window's end is derived; `Unforecast` when none forecasts.
    pub fn forecast_timing(&self) -> ForecastTiming {
        self.forecast_fold().timing()
    }

    /// Whether an entry trades a forecast, which reads the live fold.
    pub fn forecasts(&self) -> bool {
        self.entries
            .iter()
            .any(|entry| matches!(entry.choice, Choice::Forecast(_)))
    }

    /// The strategy that trades this playbook over `universe`, its forecasts read from `opened`; noise is refused
    /// unless `paper` attests the paper account.
    pub fn play(
        &self,
        universe: &BTreeSet<Symbol>,
        opened: &BTreeMap<ModelName, OpenedModel>,
        paper: Option<Paper>,
    ) -> Result<Played<Chosen>, PlayRefusal> {
        let stretches =
            self.entries
                .iter()
                .map(|entry| {
                    let strategy = match &entry.choice {
                        Choice::Flat => Chosen::Flat,
                        Choice::Noise { shares, seed } => match paper {
                            Some(paper) => Chosen::Exercise(Exercised::new(
                                Noise::new(universe.clone(), *shares, *seed),
                                paper,
                            )),
                            None => {
                                return Err(PlayRefusal::ExerciseOffPaper { from: entry.from });
                            }
                        },
                        Choice::Forecast(forecast) => {
                            let model = opened.get(&forecast.model).ok_or_else(|| {
                                PlayRefusal::Unopened {
                                    name: forecast.model.clone(),
                                }
                            })?;
                            if model.kind() != forecast.scorer {
                                return Err(PlayRefusal::OtherScorer {
                                    name: forecast.model.clone(),
                                    opened: model.kind(),
                                    read: forecast.scorer,
                                });
                            }
                            model
                                .manifest()
                                .read_under(TrainedUnder::new(
                                    forecast.read_delay,
                                    forecast.halt_rule,
                                    forecast.market_universe_size,
                                ))
                                .map_err(|refusal| PlayRefusal::Untrained {
                                    from: entry.from,
                                    name: forecast.model.clone(),
                                    refusal,
                                })?;
                            let model =
                                model
                                    .forecast(forecast.calibration_slope)
                                    .map_err(|refusal| PlayRefusal::Model {
                                        name: forecast.model.clone(),
                                        refusal,
                                    })?;
                            Chosen::Forecast(Box::new(Forecasting::new(
                                model,
                                Horizon::After(forecast.horizon_seconds),
                                forecast.sizing,
                            )))
                        }
                    };
                    Ok((entry.from, strategy))
                })
                .collect::<Result<_, _>>()?;
        Ok(Played {
            roll_off: self.roll_off,
            stretches,
        })
    }
}

impl TryFrom<EntryFields> for Entry {
    type Error = PlaybookRefusal;

    fn try_from(fields: EntryFields) -> Result<Self, Self::Error> {
        let (from, until) = (time(&fields.from)?, time(&fields.until)?);
        if until <= from {
            return Err(PlaybookRefusal::Backward { from, until });
        }
        if fields.note.trim().is_empty() {
            return Err(PlaybookRefusal::BlankNote { from });
        }
        let choice = match fields.strategy {
            ChoiceFields::Flat => Choice::Flat,
            ChoiceFields::Noise { shares, seed } => Choice::Noise {
                shares: Shares::whole(shares.get())
                    .map_err(|_| PlaybookRefusal::TooManyShares { from, shares })?,
                seed,
            },
            ChoiceFields::Forecast {
                model,
                scorer,
                calibration_slope,
                horizon_seconds,
                read_delay_milliseconds,
                halt_rule,
                market_universe_size,
                notional_dollars,
                depth_cap,
            } => {
                if read_delay_milliseconds == 0 {
                    return Err(PlaybookRefusal::ZeroReadDelay { from });
                }
                if read_delay_milliseconds > MOST_READ_DELAY_MILLISECONDS {
                    return Err(PlaybookRefusal::ReadDelayOverAMinute {
                        from,
                        milliseconds: read_delay_milliseconds,
                    });
                }
                let halt_rule: HaltRule = halt_rule
                    .parse()
                    .map_err(|refusal| PlaybookRefusal::InvalidHaltRule { from, refusal })?;
                // A dollar is `PRICE_SCALE` ticks over `SHARE_SCALE` share units.
                let units = u128::from(notional_dollars.get())
                    * u128::from(PRICE_SCALE.unsigned_abs())
                    * u128::from(crate::common::market::SHARE_SCALE);
                let sizing = Sizing::new(DollarVolume::from_units(units), depth_cap)
                    .expect("a nonzero count of dollars is a positive notional");
                Choice::Forecast(ForecastChoice {
                    model,
                    scorer,
                    calibration_slope: CalibrationSlope::new(calibration_slope)
                        .map_err(|refusal| PlaybookRefusal::InvalidSlope { from, refusal })?,
                    horizon_seconds,
                    read_delay: ReadDelay::from_milliseconds(read_delay_milliseconds),
                    halt_rule,
                    market_universe_size: MarketUniverseSize::new(market_universe_size),
                    sizing,
                })
            }
        };
        Ok(Self {
            from,
            until,
            choice,
            note: fields.note,
            runs: fields.runs,
        })
    }
}

fn time(raw: &str) -> Result<NaiveTime, PlaybookRefusal> {
    NaiveTime::parse_from_str(raw, "%H:%M").map_err(|_| PlaybookRefusal::Time {
        raw: raw.to_string(),
    })
}

/// An entry's strategy, built over the trader's universe; every variant but the paper exerciser prices what it adds.
#[derive(Debug, Clone, PartialEq)]
pub enum Chosen {
    Flat,
    Exercise(Exercised<Noise>),
    Forecast(Box<Forecasting>),
}

impl Decide for Chosen {
    fn decide(&mut self, decision: Decision<'_>, cost: &CostModel) -> Decided {
        match self {
            Self::Flat => Decided::flat(),
            Self::Exercise(exercised) => exercised.decide(decision, cost),
            Self::Forecast(forecasting) => forecasting.decide(decision, cost),
        }
    }

    fn horizon(&self, state: &MarketState) -> Option<Horizon> {
        match self {
            Self::Flat => None,
            Self::Exercise(exercised) => exercised.horizon(state),
            Self::Forecast(forecasting) => forecasting.horizon(state),
        }
    }
}

/// A playbook's strategies by the Eastern time each starts trading.
#[derive(Debug, Clone, PartialEq)]
pub struct Played<S = Chosen> {
    roll_off: TimeDelta,
    stretches: Vec<(NaiveTime, S)>,
}

/// The stretch deciding at a clock: the Eastern time it starts trading, and how far its roll-off has gone, whole for the
/// first stretch, which has nothing to roll from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Stretch {
    from: NaiveTime,
    progress: Progress,
}

impl<S> Played<S> {
    /// One strategy trading the whole session, for a test that needs a played playbook of its own strategy.
    #[cfg(test)]
    pub fn throughout(strategy: S) -> Self {
        Self {
            roll_off: TimeDelta::zero(),
            stretches: vec![(REGULAR_OPEN, strategy)],
        }
    }

    /// The stretch deciding at the state's clock; before the open the first decides, after the close
    /// the last, and before any clock none does.
    pub fn stretch_at(&self, state: &MarketState) -> Option<Stretch> {
        self.indexed_stretch_at(state).map(|(_, stretch)| stretch)
    }

    fn indexed_stretch_at(&self, state: &MarketState) -> Option<(usize, Stretch)> {
        let at = eastern_time(state.clock()?);
        let index = self
            .stretches
            .iter()
            .rposition(|(from, _)| *from <= at)
            .unwrap_or(0);
        let from = self.stretches[index].0;
        let progress = match index {
            0 => Progress::WHOLE,
            1.. => Progress::of(at - from, self.roll_off),
        };
        Some((index, Stretch { from, progress }))
    }
}

impl<D: Decide> Decide for Played<D> {
    /// Decides with the stretch at the state's clock, rolled from the stretch before it by the stretch's progress, and
    /// wants every name flat before any clock; a stretch rolled whole no longer asks the one before it. A roll offers
    /// its entries jointly only when the decision's couplings price every name either stretch wants or the book holds.
    fn decide(&mut self, decision: Decision<'_>, cost: &CostModel) -> Decided {
        let Some((index, stretch)) = self.indexed_stretch_at(decision.state) else {
            return Decided::flat();
        };
        let decided = self.stretches[index].1.decide(decision, cost);
        let rolling = match stretch.progress == Progress::WHOLE {
            true => None,
            false => index.checked_sub(1),
        };
        match rolling {
            None => decided,
            Some(previous) => {
                let outgoing = self.stretches[previous].1.decide(decision, cost);
                let names: BTreeSet<Symbol> = outgoing
                    .wants()
                    .keys()
                    .chain(decided.wants().keys())
                    .chain(decision.book.positions().keys())
                    .cloned()
                    .collect();
                roll_decided(
                    &outgoing,
                    &decided,
                    decision.book,
                    stretch.progress,
                    decision.couplings.clearing_for(&names),
                )
            }
        }
    }

    /// The horizon of the stretch at the state's clock, or while it rolls in, of the stretch before it when it
    /// forecasts none, since that stretch's admissions license the roll's entries; none before any clock.
    fn horizon(&self, state: &MarketState) -> Option<Horizon> {
        let (index, stretch) = self.indexed_stretch_at(state)?;
        let rolling = match stretch.progress == Progress::WHOLE {
            true => None,
            false => index.checked_sub(1),
        };
        self.stretches[index]
            .1
            .horizon(state)
            .or_else(|| self.stretches[rolling?].1.horizon(state))
    }
}

/// The playbook a trading session read at its start, journaled whole so the session can be replayed under it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaybookRead {
    contents: String,
}

impl PlaybookRead {
    pub fn new(contents: String) -> Self {
        Self { contents }
    }

    pub fn contents(&self) -> &str {
        &self.contents
    }
}

/// A pinned version an operator uploaded for the playbook to pin: where it was written and the digest the pin names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionUploaded {
    path: String,
    sha256: Digest,
}

impl VersionUploaded {
    pub fn new(path: String, sha256: Digest) -> Self {
        Self { path, sha256 }
    }
}

/// A playbook an operator uploaded, journaled whole beside the version it replaced, `None` when none was held.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaybookUploaded {
    contents: String,
    replaced: Option<EntityTag>,
}

impl PlaybookUploaded {
    pub fn new(contents: String, replaced: Option<EntityTag>) -> Self {
        Self { contents, replaced }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{NaiveDate, TimeZone, Utc};
    use chrono_tz::America::New_York;
    use proptest::prelude::*;

    use super::*;
    use crate::common::book::Book;
    use crate::common::cost::model::CostPin;
    use crate::common::couplings::{CouplingsSource, LookbackSessions, UniverseSize};
    use crate::common::decision::fixtures::cost;
    use crate::common::fold::timing::{LongestHorizon, ModelReadDelay};
    use crate::common::market::state::MarketEvent;
    use crate::common::strategy::{HeldReads, Strategy, Target, Trigger};

    /// A cost pin every test playbook carries, since a playbook without one is refused.
    const COST: &str = "\n[cost]\nname = \"spread_deciles\"\nversion = 1\nsha256 = \"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"\n";

    fn cost_pin() -> CostPin {
        #[derive(Deserialize)]
        struct Table {
            cost: CostPin,
        }
        toml::from_str::<Table>(COST).unwrap().cost
    }

    /// The playbook `text` with the test cost pin.
    fn priced(text: &str) -> String {
        format!("{text}{COST}")
    }

    /// `played`'s target on the bar ending at the state's clock.
    fn decided(played: &mut Played, state: &MarketState, book: &Book) -> Target {
        let end = state.clock().unwrap_or(chrono::DateTime::UNIX_EPOCH);
        played
            .decide(
                Decision {
                    state,
                    book,
                    trigger: Trigger::Bar { end },
                    couplings: &CouplingsSource::declared(),
                    held: &HeldReads::default(),
                },
                &cost(),
            )
            .target(book)
    }

    /// `playbook` played on paper with no models opened.
    fn on_paper(playbook: &Playbook) -> Played {
        playbook
            .play(&universe(), &BTreeMap::new(), Some(Paper::attested()))
            .unwrap()
    }

    const TWO_ENTRIES: &str = r#"
roll_off_minutes = 10

[[entries]]
from = "09:30"
until = "12:00"
strategy = { kind = "noise", shares = 2, seed = 7 }
note = "Exercise the session on paper"
runs = ["00000000-0000-0000-0000-000000000001"]

[[entries]]
from = "12:00"
until = "16:00"
strategy = { kind = "flat" }
note = "Hold nothing in the afternoon"

[cost]
name = "spread_deciles"
version = 1
sha256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
"#;

    fn time(hour: u32, minute: u32) -> NaiveTime {
        NaiveTime::from_hms_opt(hour, minute, 0).unwrap()
    }

    fn universe() -> BTreeSet<Symbol> {
        ["QQQ", "SPY", "IWM", "DIA"]
            .into_iter()
            .map(|raw| Symbol::new(raw).unwrap())
            .collect()
    }

    /// A state whose clock reads `eastern` on `date`.
    fn on(date: NaiveDate, eastern: NaiveTime) -> MarketState {
        let instant = New_York
            .from_local_datetime(&date.and_time(eastern))
            .single()
            .unwrap()
            .with_timezone(&Utc);
        MarketState::of(MarketEvent::Clock(instant))
    }

    /// A state whose clock reads `eastern` on 2026-10-08, under daylight saving time.
    fn at(eastern: NaiveTime) -> MarketState {
        on(NaiveDate::from_ymd_opt(2026, 10, 8).unwrap(), eastern)
    }

    /// Entries written as `(from, until, strategy)` with a note each, under a five-minute roll-off.
    fn written(entries: &[(&str, &str, &str)]) -> String {
        let entries: String = entries
            .iter()
            .map(|(from, until, strategy)| {
                format!("[[entries]]\nfrom = \"{from}\"\nuntil = \"{until}\"\nstrategy = {strategy}\nnote = \"n\"\n\n")
            })
            .collect();
        format!("roll_off_minutes = 5\n\n{entries}{COST}")
    }

    #[test]
    fn test_a_playbook_reads_its_entries_in_session_order() {
        assert_eq!(
            Playbook::parse(TWO_ENTRIES).unwrap(),
            Playbook {
                roll_off: TimeDelta::minutes(10),
                entries: vec![
                    Entry {
                        from: time(9, 30),
                        until: time(12, 0),
                        choice: Choice::Noise {
                            shares: Shares::whole(2).unwrap(),
                            seed: 7
                        },
                        note: "Exercise the session on paper".to_string(),
                        runs: vec![RunId::new(uuid::Uuid::from_u128(1))],
                    },
                    Entry {
                        from: time(12, 0),
                        until: time(16, 0),
                        choice: Choice::Flat,
                        note: "Hold nothing in the afternoon".to_string(),
                        runs: vec![],
                    },
                ],
                models: vec![],
                cost: CostRule::Pinned(cost_pin()),
                couplings: CouplingsRule::Declared,
            }
        );
        let reversed = written(&[
            ("12:00", "16:00", r#"{ kind = "flat" }"#),
            ("09:30", "12:00", r#"{ kind = "flat" }"#),
        ]);
        let froms: Vec<_> = Playbook::parse(&reversed)
            .unwrap()
            .entries
            .iter()
            .map(|entry| entry.from)
            .collect();
        assert_eq!(froms, [time(9, 30), time(12, 0)]);
    }

    #[test]
    fn test_a_playbook_pins_each_model_at_most_once() {
        let digest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let pins = |versions: &[u32]| {
            versions
                .iter()
                .map(|version| {
                    format!(
                        "\n[[models]]\nname = \"tick_fill\"\nversion = {version}\nmanifest_sha256 = \"{digest}\"\n"
                    )
                })
                .collect::<String>()
        };
        let pinned = Playbook::parse(&format!("{TWO_ENTRIES}{}", pins(&[3]))).unwrap();
        let directories: Vec<String> = pinned
            .models()
            .iter()
            .map(|pin| pin.key().directory())
            .collect();
        assert_eq!(directories, ["models/tick_fill/3"]);
        assert_eq!(
            Playbook::parse(&format!("{TWO_ENTRIES}{}", pins(&[3, 4]))),
            Err(PlaybookRefusal::RepeatedModel {
                name: ModelName::new("tick_fill").unwrap()
            })
        );
    }

    #[test]
    fn test_a_playbook_that_does_not_cover_the_session_once_is_refused() {
        let flat = r#"{ kind = "flat" }"#;
        let cases = [
            (
                "roll_off_minutes = 5\nentries = []\n".to_string(),
                PlaybookRefusal::Empty,
            ),
            (
                written(&[("09:30", "12:00", flat), ("12:05", "16:00", flat)]),
                PlaybookRefusal::Uncovered {
                    from: time(12, 0),
                    until: time(12, 5),
                },
            ),
            (
                written(&[("09:45", "16:00", flat)]),
                PlaybookRefusal::Uncovered {
                    from: time(9, 30),
                    until: time(9, 45),
                },
            ),
            (
                written(&[("09:30", "15:00", flat)]),
                PlaybookRefusal::Uncovered {
                    from: time(15, 0),
                    until: time(16, 0),
                },
            ),
            (
                written(&[("09:30", "12:00", flat), ("11:00", "16:00", flat)]),
                PlaybookRefusal::Overlapping { at: time(11, 0) },
            ),
            (
                written(&[("09:00", "16:00", flat)]),
                PlaybookRefusal::OutsideTheSession { at: time(9, 0) },
            ),
            (
                written(&[("09:30", "16:30", flat)]),
                PlaybookRefusal::OutsideTheSession { at: time(16, 30) },
            ),
            (
                written(&[("09:30", "09:30", flat)]),
                PlaybookRefusal::Backward {
                    from: time(9, 30),
                    until: time(9, 30),
                },
            ),
            (
                written(&[("9:30am", "16:00", flat)]),
                PlaybookRefusal::Time {
                    raw: "9:30am".to_string(),
                },
            ),
            (
                written(&[(
                    "09:30",
                    "16:00",
                    r#"{ kind = "noise", shares = 18446744073710, seed = 1 }"#,
                )]),
                PlaybookRefusal::TooManyShares {
                    from: time(9, 30),
                    shares: NonZeroU64::new(18_446_744_073_710).unwrap(),
                },
            ),
            (
                written(&[
                    ("09:30", "09:32", flat),
                    ("09:32", "09:36", flat),
                    ("09:36", "16:00", flat),
                ]),
                PlaybookRefusal::ShorterThanTheRollOff {
                    from: time(9, 32),
                    until: time(9, 36),
                    roll_off: TimeDelta::minutes(5),
                },
            ),
            (
                TWO_ENTRIES.replace("Hold nothing in the afternoon", " "),
                PlaybookRefusal::BlankNote { from: time(12, 0) },
            ),
        ];
        for (text, refusal) in cases {
            assert_eq!(Playbook::parse(&text), Err(refusal), "{text}");
        }
        for unreadable in [
            TWO_ENTRIES.replace("kind = \"flat\"", "kind = \"momentum\""),
            TWO_ENTRIES.replace("shares = 2", "shares = 0"),
            TWO_ENTRIES.replace("roll_off_minutes", "rolloff_minutes"),
            TWO_ENTRIES.replace("seed = 7", "seed = 7, symbols = 3"),
            TWO_ENTRIES.replace(
                "runs = [\"00000000-0000-0000-0000-000000000001\"]",
                "runs = [\"run one\"]",
            ),
        ] {
            assert!(
                matches!(
                    Playbook::parse(&unreadable),
                    Err(PlaybookRefusal::Unreadable { .. })
                ),
                "{unreadable}"
            );
        }
        let Err(PlaybookRefusal::Unreadable { cause }) =
            Playbook::parse(&TWO_ENTRIES.replace("kind = \"flat\"", "kind = \"momentum\""))
        else {
            panic!("an unknown strategy kind parsed");
        };
        assert!(cause.contains("line 14, column 21"), "{cause}");
    }

    /// The morning's noise decides alone, then rolls into the afternoon's flat target over ten minutes, keeping a tenth
    /// less of each holding a minute, and none from ten minutes on.
    #[test]
    fn test_the_played_playbook_decides_with_the_entry_at_its_clock_and_rolls_between() {
        let mut played = on_paper(&Playbook::parse(TWO_ENTRIES).unwrap());
        let noise = Noise::new(universe(), Shares::whole(2).unwrap(), 7);
        let book = Book::default();
        for morning in [time(9, 30), time(11, 59), time(8, 0)] {
            let state = at(morning);
            let target = decided(&mut played, &state, &book);
            assert_eq!(target, noise.decide(&state, &book), "{morning}");
            assert!(
                !target.holdings().is_empty(),
                "{morning} draws nothing, so this case proves nothing"
            );
        }
        let mut drew = 0;
        for (minute, units) in [
            (1, 1_800_000),
            (2, 1_600_000),
            (3, 1_400_000),
            (4, 1_200_000),
            (5, 1_000_000),
            (6, 800_000),
            (7, 600_000),
            (8, 400_000),
            (9, 200_000),
        ] {
            let state = at(time(12, minute));
            let rolled: Vec<_> = decided(&mut played, &state, &book)
                .holdings()
                .iter()
                .map(|(symbol, holding)| (symbol.clone(), holding.shares().units()))
                .collect();
            let expected: Vec<_> = noise
                .decide(&state, &book)
                .holdings()
                .keys()
                .map(|symbol| (symbol.clone(), units))
                .collect();
            drew += expected.len();
            assert_eq!(rolled, expected, "12:0{minute}");
        }
        assert!(drew > 0, "the roll-off drew nothing, so it proves nothing");
        let winter = on(NaiveDate::from_ymd_opt(2026, 1, 15).unwrap(), time(11, 30));
        assert_eq!(
            decided(&mut played, &winter, &book),
            noise.decide(&winter, &book),
            "11:30 Eastern in January is still the morning"
        );
        assert!(!decided(&mut played, &winter, &book).holdings().is_empty());
        for afternoon in [time(12, 10), time(15, 59), time(17, 0)] {
            assert_eq!(
                decided(&mut played, &at(afternoon), &book),
                Target::default(),
                "{afternoon}"
            );
        }
    }

    /// The stretch at a clock is the entry trading then and its share of the roll-off: whole in the first entry and
    /// from ten minutes on, and none before any clock.
    #[test]
    fn test_the_stretch_at_a_clock_names_its_start_and_its_roll() {
        let played = on_paper(&Playbook::parse(TWO_ENTRIES).unwrap());
        let stretches: Vec<Stretch> = [
            time(8, 0),
            time(11, 59),
            time(12, 0),
            time(12, 5),
            time(12, 10),
            time(17, 0),
        ]
        .into_iter()
        .map(|eastern| played.stretch_at(&at(eastern)).unwrap())
        .collect();
        let stretch = |from, parts: u32| Stretch {
            from,
            progress: Progress::new(parts).unwrap(),
        };
        assert_eq!(
            stretches,
            [
                stretch(time(9, 30), 1_000_000),
                stretch(time(9, 30), 1_000_000),
                stretch(time(12, 0), 0),
                stretch(time(12, 0), 500_000),
                stretch(time(12, 0), 1_000_000),
                stretch(time(12, 0), 1_000_000),
            ]
        );
        assert_eq!(played.stretch_at(&MarketState::default()), None);
    }

    /// The reverse switch, flat into noise, rolls up into the noise's holdings: none at 12:00, a tenth more a minute,
    /// and the whole from ten minutes on.
    #[test]
    fn test_a_switch_into_a_strategy_that_holds_rolls_up_to_it() {
        let reversed = r#"
roll_off_minutes = 10

[[entries]]
from = "09:30"
until = "12:00"
strategy = { kind = "flat" }
note = "Hold nothing in the morning"

[[entries]]
from = "12:00"
until = "16:00"
strategy = { kind = "noise", shares = 2, seed = 7 }
note = "Exercise the afternoon on paper"
"#;
        let mut played = on_paper(&Playbook::parse(&priced(reversed)).unwrap());
        let noise = Noise::new(universe(), Shares::whole(2).unwrap(), 7);
        let book = Book::default();
        assert_eq!(
            decided(&mut played, &at(time(11, 0)), &book),
            Target::default()
        );
        let mut drew = 0;
        for (minute, units) in [
            (0, 0),
            (1, 200_000),
            (4, 800_000),
            (9, 1_800_000),
            (10, 2_000_000),
            (30, 2_000_000),
        ] {
            let state = at(time(12, 0) + TimeDelta::minutes(minute));
            let rolled: Vec<_> = decided(&mut played, &state, &book)
                .holdings()
                .iter()
                .map(|(symbol, holding)| (symbol.clone(), holding.shares().units()))
                .collect();
            let expected: Vec<_> = noise
                .decide(&state, &book)
                .holdings()
                .keys()
                .filter(|_| units > 0)
                .map(|symbol| (symbol.clone(), units))
                .collect();
            drew += expected.len();
            assert_eq!(rolled, expected, "{minute} minutes in");
        }
        assert!(drew > 0, "the roll-up drew nothing, so it proves nothing");
    }

    /// A strategy that counts the decisions it was asked for and wants every name flat.
    #[derive(Debug, Default)]
    struct Counted(u32);

    impl Decide for Counted {
        fn decide(&mut self, _: Decision<'_>, _: &CostModel) -> Decided {
            self.0 += 1;
            Decided::flat()
        }

        fn horizon(&self, _: &MarketState) -> Option<Horizon> {
            None
        }
    }

    /// The outgoing stretch decides while its roll-off runs and not once it has rolled whole, so a stateful strategy
    /// past its stretch neither trades nor counts an admission.
    #[test]
    fn test_the_outgoing_stretch_stops_deciding_once_rolled_whole() {
        let mut played = Played {
            roll_off: TimeDelta::minutes(10),
            stretches: vec![
                (time(9, 30), Counted::default()),
                (time(12, 0), Counted::default()),
            ],
        };
        let book = Book::default();
        for minute in [5, 10, 30] {
            let state = at(time(12, minute));
            let end = state.clock().unwrap();
            played.decide(
                Decision {
                    state: &state,
                    book: &book,
                    trigger: Trigger::Bar { end },
                    couplings: &CouplingsSource::declared(),
                    held: &HeldReads::default(),
                },
                &cost(),
            );
        }
        assert_eq!((played.stretches[0].1.0, played.stretches[1].1.0), (1, 3));
    }

    /// Wants what it was built with, whatever it is asked.
    #[derive(Debug)]
    struct Fixed(Decided);

    impl Decide for Fixed {
        fn decide(&mut self, _: Decision<'_>, _: &CostModel) -> Decided {
            self.0.clone()
        }

        fn horizon(&self, _: &MarketState) -> Option<Horizon> {
            None
        }
    }

    /// Halfway through a roll from an admitted entry in AAA into a candidate inside its floor, a run whose fit prices
    /// AAA offers both whole and holds the 99.900099 shares both wanted, while one whose fit never saw AAA offers only
    /// the admitted entry and blends it toward flat, 49.950050 shares.
    #[test]
    fn test_a_played_roll_offers_jointly_only_what_the_fit_prices() {
        use crate::common::couplings::fixtures::priced_source;
        use crate::common::decision::assessed;
        use crate::common::decision::fixtures::{model, read};
        use crate::common::strategy::Want;
        let aaa = Symbol::new("AAA").unwrap();
        let entered = |imbalance: f64| {
            let expected = assessed(
                &model(),
                &cost(),
                &read("AAA", 1, imbalance),
                &mut Vec::new(),
            )
            .priced
            .unwrap();
            Decided::flat()
                .enter(
                    &Book::default(),
                    aaa.clone(),
                    Shares::from_units(99_900_099),
                    expected,
                )
                .unwrap()
        };
        let state = at(time(12, 5));
        let end = state.clock().unwrap();
        let book = Book::default();
        let rolled = |couplings: &CouplingsSource| {
            let mut played = Played {
                roll_off: TimeDelta::minutes(10),
                stretches: vec![
                    (time(9, 30), Fixed(entered(1.0))),
                    (time(12, 0), Fixed(entered(0.1))),
                ],
            };
            let decided = played.decide(
                Decision {
                    state: &state,
                    book: &book,
                    trigger: Trigger::Bar { end },
                    couplings,
                    held: &HeldReads::default(),
                },
                &cost(),
            );
            match decided.wants()[&aaa] {
                Want::Enter { holding, .. } => holding.position().units(),
                Want::Hold { .. } | Want::Keep(_) | Want::Exercise { .. } => panic!("{decided:?}"),
            }
        };
        let measured = priced_source(&["AAA", "NB", "NC", "ND", "NE", "NF", "NG", "NH"], 150);
        let unseen = priced_source(&["NA", "NB", "NC", "ND", "NE", "NF", "NG", "NH"], 150);
        assert_eq!(
            (
                rolled(&measured),
                rolled(&unseen),
                rolled(&CouplingsSource::declared())
            ),
            (99_900_099, 49_950_050, 49_950_050)
        );
    }

    /// Wants nothing and forecasts over its horizon, if any.
    #[derive(Debug)]
    struct Over(Option<Horizon>);

    impl Decide for Over {
        fn decide(&mut self, _: Decision<'_>, _: &CostModel) -> Decided {
            Decided::flat()
        }

        fn horizon(&self, _: &MarketState) -> Option<Horizon> {
            self.0
        }
    }

    /// A roll into a stretch that forecasts nothing keeps the outgoing stretch's horizon, since its admissions license
    /// the roll's entries, and drops it once rolled whole.
    #[test]
    fn test_a_roll_into_flat_keeps_the_outgoing_horizon() {
        let two_minutes = Horizon::After(std::num::NonZeroU32::new(120).unwrap());
        let played = Played {
            roll_off: TimeDelta::minutes(10),
            stretches: vec![
                (time(9, 30), Over(Some(two_minutes))),
                (time(12, 0), Over(None)),
            ],
        };
        let horizons =
            [time(11, 0), time(12, 5), time(12, 10)].map(|eastern| played.horizon(&at(eastern)));
        assert_eq!(horizons, [Some(two_minutes), Some(two_minutes), None]);
    }

    const FORECAST: &str = r#"{ kind = "forecast", model = "short_ridge", scorer = "ridge", calibration_slope = 0.5, horizon_seconds = 120, read_delay_milliseconds = 1000, halt_rule = "conditions_unresumed_pause_milliseconds=60000", market_universe_size = 500, notional_dollars = 500, depth_cap = "displayed" }"#;

    fn pin(name: &str) -> String {
        format!(
            "\n[[models]]\nname = \"{name}\"\nversion = 1\nmanifest_sha256 = \"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855\"\n"
        )
    }

    /// A forecast entry reads its pinned model as written, sizes $500 a trade, and plays only once that model opens.
    #[test]
    fn test_a_forecast_entry_reads_its_settings_and_needs_its_model_opened() {
        let text = format!(
            "{}{}",
            written(&[("09:30", "16:00", FORECAST)]),
            pin("short_ridge")
        );
        let playbook = Playbook::parse(&text).unwrap();
        let name = ModelName::new("short_ridge").unwrap();
        assert!(playbook.forecasts());
        assert_eq!(
            playbook.scorers(),
            BTreeMap::from([(name.clone(), ScorerKind::Ridge)])
        );
        assert_eq!(
            playbook.trade_size(),
            Some(DollarVolume::from_units(500_000_000_000_000))
        );
        assert_eq!(
            playbook.play(&universe(), &BTreeMap::new(), Some(Paper::attested())),
            Err(PlayRefusal::Unopened { name })
        );
    }

    /// A forecast entry plays its model only when the model's manifest records it was trained under the entry's read
    /// delay, halt rule and market set; one trained reading 250ms after an event, pausing 30s, or over 400 names is
    /// refused under an entry reading at 1000ms, pausing 60s, over 500.
    #[test]
    fn test_a_forecast_entry_refuses_a_model_trained_under_other_conditions() {
        use std::num::NonZeroU16;

        use crate::common::fold::market::MarketUniverseSize;
        use crate::common::journal::Commit;
        use crate::common::learning::registry::{FittedTo, Inputs, ModelKey, Weights};
        use crate::common::time::{SessionDate, SessionRange};

        let text = format!(
            "{}{}",
            written(&[("09:30", "16:00", FORECAST)]),
            pin("short_ridge")
        );
        let playbook = Playbook::parse(&text).unwrap();
        let name = ModelName::new("short_ridge").unwrap();
        let opened = |read_delay_milliseconds, halt_rule: &str, names| {
            let inputs = Inputs::new(&["quote_imbalance"]).unwrap();
            let weights = Weights::<Ridge>::decode(
                br#"{"inputs":["quote_imbalance"],"fitted":{"intercept":0.0,"coefficients":[1.0]}}"#,
                &inputs,
            )
            .unwrap();
            let session = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 6).unwrap());
            let manifest = Manifest::new(
                ModelKey::new(name.clone(), NonZeroU32::MIN),
                Commit::new("0123456789abcdef0123456789abcdef01234567").unwrap(),
                RunId::new(uuid::Uuid::nil()),
                SessionRange::single(session),
                Utc.with_ymd_and_hms(2026, 3, 7, 1, 0, 0).unwrap(),
                TrainedUnder::new(
                    ReadDelay::from_milliseconds(read_delay_milliseconds),
                    halt_rule.parse().unwrap(),
                    MarketUniverseSize::new(NonZeroU16::new(names).unwrap()),
                ),
                FittedTo::ReturnError,
                &weights,
            )
            .unwrap();
            let model = Model::<Ridge>::open(
                &manifest.pin(),
                &inputs,
                &manifest.encode(),
                &weights.encode(),
            )
            .unwrap();
            BTreeMap::from([(name.clone(), OpenedModel::Ridge(model))])
        };
        let entry_rule = "conditions_unresumed_pause_milliseconds=60000";
        let refused = |read_delay_milliseconds, halt_rule, names| {
            playbook
                .play(
                    &universe(),
                    &opened(read_delay_milliseconds, halt_rule, names),
                    Some(Paper::attested()),
                )
                .err()
        };
        let untrained = |refusal| {
            Some(PlayRefusal::Untrained {
                from: time(9, 30),
                name: name.clone(),
                refusal,
            })
        };
        assert_eq!(
            refused(250, entry_rule, 500),
            untrained(TrainingRefusal::ReadDelay {
                trained: ReadDelay::from_milliseconds(250),
                entry: ReadDelay::from_milliseconds(1_000),
            })
        );
        assert_eq!(
            refused(1_000, "conditions_unresumed_pause_milliseconds=30000", 500),
            untrained(TrainingRefusal::HaltRule {
                trained: "conditions_unresumed_pause_milliseconds=30000"
                    .parse()
                    .unwrap(),
                entry: "conditions_unresumed_pause_milliseconds=60000"
                    .parse()
                    .unwrap(),
            })
        );
        assert_eq!(
            refused(1_000, entry_rule, 400),
            untrained(TrainingRefusal::MarketUniverseSize {
                trained: MarketUniverseSize::new(NonZeroU16::new(400).unwrap()),
                entry: MarketUniverseSize::new(NonZeroU16::new(500).unwrap()),
            })
        );
        assert_eq!(refused(1_000, entry_rule, 500), None);
    }

    /// Models read at two horizons hold for the longer, in whichever stretch it falls; a playbook with no forecast
    /// holds for none.
    #[test]
    fn test_the_longest_horizon_is_the_longest_any_forecast_holds_for() {
        let short = r#"{ kind = "forecast", model = "short_ridge", scorer = "ridge", calibration_slope = 0.5, horizon_seconds = 120, read_delay_milliseconds = 1000, halt_rule = "conditions_unresumed_pause_milliseconds=60000", market_universe_size = 500, notional_dollars = 500, depth_cap = "displayed" }"#;
        let long = r#"{ kind = "forecast", model = "long_ridge", scorer = "ridge", calibration_slope = 0.5, horizon_seconds = 900, read_delay_milliseconds = 1000, halt_rule = "conditions_unresumed_pause_milliseconds=60000", market_universe_size = 500, notional_dollars = 500, depth_cap = "displayed" }"#;
        let text = format!(
            "{}{}{}",
            written(&[
                ("09:30", "11:00", short),
                ("11:00", "14:00", long),
                ("14:00", "16:00", short),
            ]),
            pin("short_ridge"),
            pin("long_ridge"),
        );
        assert_eq!(
            Playbook::parse(&text)
                .unwrap()
                .forecast_timing()
                .longest_horizon(),
            LongestHorizon::Within(Horizon::After(NonZeroU32::new(900).unwrap()))
        );
        assert_eq!(
            Playbook::parse(TWO_ENTRIES).unwrap().forecast_timing(),
            ForecastTiming::Unforecast
        );
    }

    /// Forecast entries reading at one delay yield it, entries reading at two are refused naming both, and a playbook
    /// with no forecast reads at none.
    #[test]
    fn test_the_read_delay_is_the_one_every_forecast_was_read_under() {
        let long = r#"{ kind = "forecast", model = "long_ridge", scorer = "ridge", calibration_slope = 0.5, horizon_seconds = 900, read_delay_milliseconds = 1000, halt_rule = "conditions_unresumed_pause_milliseconds=60000", market_universe_size = 500, notional_dollars = 500, depth_cap = "displayed" }"#;
        let agreeing = format!(
            "{}{}{}",
            written(&[("09:30", "12:00", FORECAST), ("12:00", "16:00", long)]),
            pin("short_ridge"),
            pin("long_ridge"),
        );
        let parsed = Playbook::parse(&agreeing).unwrap();
        assert_eq!(
            parsed.forecast_fold(),
            ForecastFold::Under {
                timing: ForecastTiming::Under {
                    read_delay: ReadDelay::from_milliseconds(1_000),
                    longest_horizon: Horizon::After(NonZeroU32::new(900).unwrap()),
                },
                halts: "conditions_unresumed_pause_milliseconds=60000"
                    .parse()
                    .unwrap(),
                market: MarketUniverseSize::new(NonZeroU16::new(500).unwrap()),
            }
        );
        let slower = long.replace(
            "read_delay_milliseconds = 1000",
            "read_delay_milliseconds = 2500",
        );
        let disagreeing = format!(
            "{}{}{}",
            written(&[("09:30", "12:00", FORECAST), ("12:00", "16:00", &slower)]),
            pin("short_ridge"),
            pin("long_ridge"),
        );
        let refusal = Playbook::parse(&disagreeing).unwrap_err();
        assert_eq!(
            refusal,
            PlaybookRefusal::ConflictingReadDelay {
                from: time(12, 0),
                first: ReadDelay::from_milliseconds(1_000),
                second: ReadDelay::from_milliseconds(2_500),
            }
        );
        assert_eq!(
            refusal.to_string(),
            "the entry from 12:00:00 reads 2500 ms after an event, another 1000 ms"
        );
        let other_halt = long.replace(
            "conditions_unresumed_pause_milliseconds=60000",
            "conditions_and_quote_gap_milliseconds=30000",
        );
        let conflicting_halt = format!(
            "{}{}{}",
            written(&[
                ("09:30", "12:00", FORECAST),
                ("12:00", "16:00", &other_halt)
            ]),
            pin("short_ridge"),
            pin("long_ridge"),
        );
        assert_eq!(
            Playbook::parse(&conflicting_halt).unwrap_err(),
            PlaybookRefusal::ConflictingHaltRule {
                from: time(12, 0),
                first: "conditions_unresumed_pause_milliseconds=60000"
                    .parse()
                    .unwrap(),
                second: "conditions_and_quote_gap_milliseconds=30000"
                    .parse()
                    .unwrap(),
            }
        );
        let other_market =
            long.replace("market_universe_size = 500", "market_universe_size = 1000");
        let conflicting_market = format!(
            "{}{}{}",
            written(&[
                ("09:30", "12:00", FORECAST),
                ("12:00", "16:00", &other_market)
            ]),
            pin("short_ridge"),
            pin("long_ridge"),
        );
        assert_eq!(
            Playbook::parse(&conflicting_market).unwrap_err(),
            PlaybookRefusal::ConflictingMarketUniverseSize {
                from: time(12, 0),
                first: MarketUniverseSize::new(NonZeroU16::new(500).unwrap()),
                second: MarketUniverseSize::new(NonZeroU16::new(1_000).unwrap()),
            }
        );
        let bad_halt = FORECAST.replace("conditions_unresumed_pause_milliseconds=60000", "bogus=1");
        assert!(matches!(
            Playbook::parse(&format!(
                "{}{}",
                written(&[("09:30", "16:00", &bad_halt)]),
                pin("short_ridge")
            )),
            Err(PlaybookRefusal::InvalidHaltRule { from, .. }) if from == time(9, 30)
        ));
        assert_eq!(
            Playbook::parse(TWO_ENTRIES).unwrap().forecast_fold(),
            ForecastFold::Unforecast
        );
    }

    /// A forecast entry may be read a minute after an event and not a millisecond later.
    #[test]
    fn test_a_read_delay_over_a_minute_is_refused() {
        let read_after = |milliseconds: &str| {
            Playbook::parse(&format!(
                "{}{}",
                written(&[(
                    "09:30",
                    "16:00",
                    &FORECAST.replace("= 1000", &format!("= {milliseconds}"))
                )]),
                pin("short_ridge"),
            ))
            .map(|playbook| playbook.forecast_timing().read_delay())
        };
        assert_eq!(
            read_after("60000"),
            Ok(ModelReadDelay::Under(ReadDelay::from_milliseconds(60_000)))
        );
        let refusal = read_after("60001").unwrap_err();
        assert_eq!(
            refusal,
            PlaybookRefusal::ReadDelayOverAMinute {
                from: time(9, 30),
                milliseconds: 60_001,
            }
        );
        assert_eq!(
            refusal.to_string(),
            "the entry from 09:30:00 reads 60001 ms after an event, more than a minute"
        );
    }

    /// A forecast entry read at no delay is refused naming the entry, and one read a millisecond after an event is not.
    #[test]
    fn test_a_zero_read_delay_is_refused() {
        let read_after = |milliseconds: &str| {
            Playbook::parse(&format!(
                "{}{}",
                written(&[
                    ("09:30", "12:00", r#"{ kind = "flat" }"#),
                    (
                        "12:00",
                        "16:00",
                        &FORECAST.replace("= 1000", &format!("= {milliseconds}"))
                    )
                ]),
                pin("short_ridge"),
            ))
            .map(|playbook| playbook.forecast_timing().read_delay())
        };
        assert_eq!(
            read_after("1"),
            Ok(ModelReadDelay::Under(ReadDelay::from_milliseconds(1)))
        );
        let refusal = read_after("0").unwrap_err();
        assert_eq!(
            refusal,
            PlaybookRefusal::ZeroReadDelay { from: time(12, 0) }
        );
        assert_eq!(
            refusal.to_string(),
            "the entry from 12:00:00 reads at no delay after an event"
        );
    }

    /// A cost table that follows the lineage names its pin as the root, and a playbook pinning exactly reads as before.
    #[test]
    fn test_a_playbook_follows_a_cost_lineage_from_its_root() {
        let lineage = TWO_ENTRIES.replace("[cost]\n", "[cost]\nfollow = \"lineage\"\n");
        assert_ne!(lineage, TWO_ENTRIES);
        assert_eq!(
            Playbook::parse(&lineage).unwrap().cost(),
            &CostRule::Lineage { root: cost_pin() }
        );
        assert_eq!(
            Playbook::parse(TWO_ENTRIES).unwrap().cost(),
            &CostRule::Pinned(cost_pin())
        );
    }

    /// A playbook without a `[couplings]` table declares its couplings, one with both counts prices them, and a table
    /// missing a count, naming another, or below a count's least is refused.
    #[test]
    fn test_a_playbook_declares_or_prices_its_couplings() {
        assert_eq!(
            Playbook::parse(TWO_ENTRIES).unwrap().couplings(),
            CouplingsRule::Declared
        );
        let shortest = format!("{TWO_ENTRIES}\n[couplings]\nsize = 200\nlookback = 60\n");
        assert_eq!(
            Playbook::parse(&shortest).unwrap().couplings(),
            CouplingsRule::Priced {
                size: UniverseSize::try_from(200).unwrap(),
                lookback: LookbackSessions::try_from(60).unwrap(),
            }
        );
        let priced = format!("{TWO_ENTRIES}\n[couplings]\nsize = 200\nlookback = 120\n");
        assert_eq!(
            Playbook::parse(&priced).unwrap().couplings(),
            CouplingsRule::Priced {
                size: UniverseSize::try_from(200).unwrap(),
                lookback: LookbackSessions::try_from(120).unwrap(),
            }
        );
        for (table, cause) in [
            ("size = 200", "missing field `lookback`"),
            (
                "size = 200\nlookback = 120\nseed = 7",
                "unknown field `seed`",
            ),
            (
                "size = 1\nlookback = 120",
                "`size = 1` couples fewer than two names",
            ),
            (
                "size = 200\nlookback = 2",
                "`lookback = 2` reads fewer than 3 periods",
            ),
            (
                "size = 200\nlookback = 59",
                "`lookback = 59` reads fewer than the 60 sessions the index's Sharpe needs",
            ),
        ] {
            let refused = Playbook::parse(&format!("{TWO_ENTRIES}\n[couplings]\n{table}\n"));
            assert!(
                matches!(&refused, Err(PlaybookRefusal::Unreadable { cause: read }) if read.contains(cause)),
                "{table}: {refused:?}"
            );
        }
    }

    /// A forecast reading an unpinned model, two entries reading one model as different families, and a playbook with
    /// no cost model are each refused by name.
    #[test]
    fn test_a_playbook_refuses_an_unpinned_model_a_conflict_and_no_cost() {
        let unpinned = written(&[("09:30", "16:00", FORECAST)]);
        assert_eq!(
            Playbook::parse(&unpinned),
            Err(PlaybookRefusal::UnpinnedModel {
                from: time(9, 30),
                name: ModelName::new("short_ridge").unwrap()
            })
        );
        let booster = FORECAST.replace("\"ridge\"", "\"booster\"");
        let conflicting = format!(
            "{}{}",
            written(&[("09:30", "12:00", FORECAST), ("12:00", "16:00", &booster)]),
            pin("short_ridge")
        );
        assert_eq!(
            Playbook::parse(&conflicting),
            Err(PlaybookRefusal::ConflictingScorer {
                name: ModelName::new("short_ridge").unwrap(),
                first: ScorerKind::Ridge,
                second: ScorerKind::Booster,
            })
        );
        let negative = format!(
            "{}{}",
            written(&[("09:30", "16:00", &FORECAST.replace("= 0.5", "= -0.5"))]),
            pin("short_ridge")
        );
        assert_eq!(
            Playbook::parse(&negative),
            Err(PlaybookRefusal::InvalidSlope {
                from: time(9, 30),
                refusal: InvalidSlope { slope: -0.5 },
            })
        );
        let costless = TWO_ENTRIES.split("[cost]").next().unwrap();
        assert_eq!(Playbook::parse(costless), Err(PlaybookRefusal::MissingCost));
    }

    /// Noise holds names no cost priced, so it plays only with the paper account's attestation.
    #[test]
    fn test_noise_plays_only_on_paper() {
        let playbook = Playbook::parse(TWO_ENTRIES).unwrap();
        assert_eq!(
            playbook.play(&universe(), &BTreeMap::new(), None),
            Err(PlayRefusal::ExerciseOffPaper { from: time(9, 30) })
        );
        assert!(
            playbook
                .play(&universe(), &BTreeMap::new(), Some(Paper::attested()))
                .is_ok()
        );
    }

    /// Forecast specifications return the distinct `(model, horizon_seconds, calibration_slope)` tuples read by
    /// forecast entries, preserving version numbers != 1, omitting unused pins on flat/noise/mixed playbooks, and
    /// separating entries that differ in model, horizon, or calibration slope.
    #[test]
    fn test_forecast_specifications_lists_only_pinned_specs_read_by_forecast_entries() {
        assert!(
            Playbook::parse(TWO_ENTRIES)
                .unwrap()
                .forecast_specifications()
                .is_empty()
        );
        // Unused pins on flat or noise playbooks are ignored.
        let noise_with_unused_pin = format!("{TWO_ENTRIES}{}", pin("unused_model"));
        assert!(
            Playbook::parse(&noise_with_unused_pin)
                .unwrap()
                .forecast_specifications()
                .is_empty()
        );
        // Mixed flat + forecast playbook with pinned version != 1 and an unused pin.
        let version_three_pin = pin("short_ridge").replace("version = 1", "version = 3");
        let mixed = format!(
            "{}{}{}",
            written(&[
                ("09:30", "12:00", r#"{ kind = "flat" }"#),
                ("12:00", "16:00", FORECAST),
            ]),
            version_three_pin,
            pin("unused_model"),
        );
        let short_v3 = ModelKey::new(
            ModelName::new("short_ridge").unwrap(),
            NonZeroU32::new(3).unwrap(),
        );
        let slope_half = CalibrationSlope::new(0.5).unwrap();
        let horizon_120 = NonZeroU32::new(120).unwrap();
        assert_eq!(
            Playbook::parse(&mixed).unwrap().forecast_specifications(),
            BTreeSet::from([(short_v3, horizon_120, slope_half)])
        );
        // Same model with a different calibration slope or horizon yields distinct specifications.
        let recalibrated = FORECAST.replace("calibration_slope = 0.5", "calibration_slope = 0.75");
        let two_slopes = format!(
            "{}{}",
            written(&[
                ("09:30", "12:00", FORECAST),
                ("12:00", "16:00", &recalibrated)
            ]),
            pin("short_ridge"),
        );
        let short_v1 = ModelKey::new(ModelName::new("short_ridge").unwrap(), NonZeroU32::MIN);
        assert_eq!(
            Playbook::parse(&two_slopes)
                .unwrap()
                .forecast_specifications(),
            BTreeSet::from([
                (short_v1.clone(), horizon_120, slope_half),
                (
                    short_v1.clone(),
                    horizon_120,
                    CalibrationSlope::new(0.75).unwrap(),
                ),
            ])
        );
        let different_horizon = FORECAST.replace("horizon_seconds = 120", "horizon_seconds = 300");
        let two_horizons = format!(
            "{}{}",
            written(&[
                ("09:30", "12:00", FORECAST),
                ("12:00", "16:00", &different_horizon),
            ]),
            pin("short_ridge"),
        );
        assert_eq!(
            Playbook::parse(&two_horizons)
                .unwrap()
                .forecast_specifications(),
            BTreeSet::from([
                (short_v1.clone(), horizon_120, slope_half),
                (short_v1.clone(), NonZeroU32::new(300).unwrap(), slope_half),
            ])
        );
        // Two distinct models.
        let long = r#"{ kind = "forecast", model = "long_ridge", scorer = "ridge", calibration_slope = 0.5, horizon_seconds = 900, read_delay_milliseconds = 1000, halt_rule = "conditions_unresumed_pause_milliseconds=60000", market_universe_size = 500, notional_dollars = 500, depth_cap = "displayed" }"#;
        let both = format!(
            "{}{}{}",
            written(&[("09:30", "12:00", FORECAST), ("12:00", "16:00", long)]),
            pin("short_ridge"),
            pin("long_ridge"),
        );
        let long_v1 = ModelKey::new(ModelName::new("long_ridge").unwrap(), NonZeroU32::MIN);
        assert_eq!(
            Playbook::parse(&both).unwrap().forecast_specifications(),
            BTreeSet::from([
                (long_v1, NonZeroU32::new(900).unwrap(), slope_half),
                (short_v1, horizon_120, slope_half),
            ])
        );
    }

    #[test]
    fn test_a_scorer_kind_reads_back_under_both_namings() {
        use strum::IntoEnumIterator;
        for kind in ScorerKind::iter() {
            let named: &str = kind.into();
            assert_eq!(named.parse::<ScorerKind>().unwrap(), kind);
            #[derive(Deserialize)]
            struct Wrapped {
                scorer: ScorerKind,
            }
            let read: Wrapped = toml::from_str(&format!("scorer = \"{named}\"")).unwrap();
            assert_eq!(read.scorer, kind);
        }
        assert_eq!(
            ScorerKind::iter().map(<&str>::from).collect::<Vec<_>>(),
            ["ridge", "booster"]
        );
    }

    proptest! {
        /// Any cut of the session into stretches no shorter than the roll-off reads back as those stretches, in order.
        #[test]
        fn property_any_cut_of_the_session_reads_back(
            cuts in prop::collection::btree_set(1..78u32, 0..6),
        ) {
            let bounds: Vec<NaiveTime> = std::iter::once(0)
                .chain(cuts)
                .chain(std::iter::once(78))
                .map(|fives| REGULAR_OPEN + TimeDelta::minutes(5 * i64::from(fives)))
                .collect();
            let formatted: Vec<String> = bounds.iter().map(|time| time.format("%H:%M").to_string()).collect();
            let entries: Vec<(&str, &str, &str)> = formatted
                .windows(2)
                .map(|pair| (pair[0].as_str(), pair[1].as_str(), r#"{ kind = "flat" }"#))
                .collect();
            let playbook = Playbook::parse(&written(&entries)).unwrap();
            let read: Vec<(NaiveTime, NaiveTime)> =
                playbook.entries.iter().map(|entry| (entry.from, entry.until)).collect();
            let expected: Vec<(NaiveTime, NaiveTime)> = bounds.windows(2).map(|pair| (pair[0], pair[1])).collect();
            prop_assert_eq!(read, expected);
        }
    }
}
