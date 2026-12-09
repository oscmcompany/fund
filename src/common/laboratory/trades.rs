//! An arm as a list of intraday trades booked through the capital `Ledger`, so overlapping trades net in one book,
//! every entry is sized and refused as the account would, and each session reads as a return on capital.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, Utc};

use crate::common::book::{Cash, Fill, FillRefusal, Position, Side, ValuationRefusal};
use crate::common::cost::PerShare;
use crate::common::cost::fees::{ChargeRefusal, FeeRegime, Liquidity};
use crate::common::laboratory::entry::{Entered, How};
use crate::common::laboratory::forward::ExitCause;
use crate::common::laboratory::ledger::{
    Binding, Bound, Ledger, LedgerRefusal, Leverage, TradeRefusal,
};
use crate::common::laboratory::series::{Series, SeriesRefusal};
use crate::common::market::borrow::Borrow;
use crate::common::market::{
    DollarVolume, MAXIMUM_PRICE_TICKS, Price, SHARE_SCALE, Shares, Symbol,
};
use crate::common::risk::{Flat, Limit, Limits};
use crate::common::time::SessionDate;
use crate::common::time::calendar::{SessionPhase, TradingCalendar};

/// What a short entry reads of a name's borrow on its session: a snapshot dated before the session, or nothing,
/// since a snapshot fetched later says nothing of what could be borrowed then.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShortBorrow {
    Read(Borrow),
    /// No snapshot predates the session; `snapshot_date` is the earliest one held, dated on or after it.
    Unknown {
        snapshot_date: SessionDate,
    },
}

/// Which side of a reading's bracket a booking takes, the worse or the better for the arm: the conservative bound
/// books each name-session of unknown borrow in whichever state, borrowable or not, nets less, and a position a halt
/// held through the close at its worst firm quote; the optimistic one takes the state that nets more and books the
/// position at the last firm quote before its halt.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    strum::Display,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum BracketBound {
    Conservative,
    Optimistic,
}

/// Why a borrow table was not built.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a borrow table needs at least one snapshot")]
pub struct NoSnapshot;

/// When a borrow snapshot could first be read: the instant its fetch finished, or unstamped where the row carries
/// none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stamp {
    Known(DateTime<Utc>),
    Unstamped,
}

/// One snapshot's flags with the instant they could first be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    stamp: Stamp,
    names: BTreeMap<Symbol, Borrow>,
}

impl Snapshot {
    pub fn new(stamp: Stamp, names: BTreeMap<Symbol, Borrow>) -> Self {
        Self { stamp, names }
    }

    /// Whether a decision at `at` may read this snapshot dated `as_of`: once its `known_at` has passed, or, for an
    /// unstamped row, from the session after its date, since a snapshot is fetched after its session's close.
    fn readable(&self, as_of: SessionDate, at: DateTime<Utc>) -> bool {
        match self.stamp {
            Stamp::Known(known_at) => known_at <= at,
            Stamp::Unstamped => as_of < SessionDate::at(at),
        }
    }
}

/// Which names could be borrowed to sell short, as dated snapshots each read once it was known, and the bound a
/// booking takes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Borrows {
    snapshots: BTreeMap<SessionDate, Snapshot>,
    bound: BracketBound,
}

impl Borrows {
    pub fn new(
        snapshots: BTreeMap<SessionDate, Snapshot>,
        bound: BracketBound,
    ) -> Result<Self, NoSnapshot> {
        match snapshots.is_empty() {
            true => Err(NoSnapshot),
            false => Ok(Self { snapshots, bound }),
        }
    }

    /// These snapshots booked at `bound` instead.
    pub fn bounded(self, bound: BracketBound) -> Self {
        Self { bound, ..self }
    }

    pub fn bound(&self) -> BracketBound {
        self.bound
    }

    fn first(&self) -> SessionDate {
        *self
            .snapshots
            .keys()
            .next()
            .expect("a borrow table holds a snapshot")
    }

    /// A name's borrow for a decision at `at` from the latest snapshot whose `known_at` is at or before it, or, for a
    /// row with no `known_at`, the latest dated before the decision's session; a name that snapshot does not list was
    /// not listed borrowable, which is a reading, not an absence.
    pub fn availability(&self, symbol: &Symbol, at: DateTime<Utc>) -> ShortBorrow {
        match self
            .snapshots
            .iter()
            .rev()
            .find(|(as_of, snapshot)| snapshot.readable(**as_of, at))
        {
            Some((_, snapshot)) => ShortBorrow::Read(
                snapshot
                    .names
                    .get(symbol)
                    .copied()
                    .unwrap_or(Borrow::Unavailable),
            ),
            None => ShortBorrow::Unknown {
                snapshot_date: self.first(),
            },
        }
    }

    /// The flag every reading is journaled under: the snapshots' dates, and that a decision before the first is known
    /// reads its borrow as unknown, booked at the bound.
    pub fn flag(&self) -> String {
        let last = self
            .snapshots
            .keys()
            .next_back()
            .expect("a borrow table holds a snapshot");
        format!(
            "snapshots(first={}, last={last}, count={}; unknown before the first is known, booked {})",
            self.first(),
            self.snapshots.len(),
            self.bound
        )
    }
}

/// The borrow state a trade was booked under: read from a snapshot, assumed for a name-session no snapshot covered
/// (the state the bound chose), or left unknown where no short on it needed one.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    strum::Display,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum BorrowState {
    Read,
    AssumedAvailable,
    AssumedUnavailable,
    /// No snapshot covered the name-session and no short on it asked for a state, so nothing was assumed.
    Unknown,
}

/// A name on a session, the unit an unknown borrow is one fact over: every short on the name that day whose borrow is
/// unknown shares one assumed state; a snapshot known mid-session gives the shorts after it a read.
type NameSession = (Symbol, SessionDate);

/// What a leg's borrow reads as once an unknown name-session takes its assumed state.
fn resolved(read: ShortBorrow, assumed: Option<bool>) -> (ShortBorrow, BorrowState) {
    match (read, assumed) {
        (ShortBorrow::Unknown { .. }, Some(true)) => (
            ShortBorrow::Read(Borrow::Available),
            BorrowState::AssumedAvailable,
        ),
        (ShortBorrow::Unknown { snapshot_date }, Some(false)) => (
            ShortBorrow::Unknown { snapshot_date },
            BorrowState::AssumedUnavailable,
        ),
        (ShortBorrow::Read(borrow), _) => (ShortBorrow::Read(borrow), BorrowState::Read),
        (ShortBorrow::Unknown { snapshot_date }, None) => {
            (ShortBorrow::Unknown { snapshot_date }, BorrowState::Unknown)
        }
    }
}

/// The borrow a leg is booked with; an unknown left here is refused for a short before the ledger is asked, so for a
/// purchase it reads as available.
fn booked_borrow(borrow: ShortBorrow) -> Borrow {
    match borrow {
        ShortBorrow::Read(borrow) => borrow,
        ShortBorrow::Unknown { .. } => Borrow::Available,
    }
}

/// The booking rule: an entry against the name's net holding is refused rather than allowed to reduce other trades'
/// exposure, so every exit only reduces.
pub fn opposes_holding(held: Position, side: Side) -> bool {
    let direction = match side {
        Side::Buy => 1,
        Side::Sell => -1,
    };
    held.units() != 0 && held.units().signum() != direction
}

/// One intraday round trip an arm asks for: an entry already read off an event row and the exit that closes it,
/// both inside one session.
#[derive(Debug, Clone, PartialEq)]
pub struct Trade {
    symbol: Symbol,
    side: Side,
    shares: Shares,
    entered_at: DateTime<Utc>,
    entered: Entered,
    exited_at: DateTime<Utc>,
    exit: Price,
    exit_cause: ExitCause,
    exit_size: ExitSize,
    /// The read the entry was decided at, from which its borrow is read; a resting entry fills later.
    decided_at: DateTime<Utc>,
}

/// What the exit quote displayed against a trade's walked size on the exit's side: enough for the whole, or fewer
/// shares, the round trip still booked at its walked size with a pro rata net at the exitable shares read beside it as
/// a scenario, not a bound, since the unexited shares' value is not measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExitSize {
    Whole,
    Capped { exitable: Shares },
}

/// Why a trade is not a round trip, with the instants or shares at fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TradeShape {
    #[error("a trade of no shares trades nothing")]
    NothingTraded,
    #[error("the exit at {exited_at} is not after the entry at {entered_at}")]
    ExitNotAfterEntry {
        entered_at: DateTime<Utc>,
        exited_at: DateTime<Utc>,
    },
    #[error("the entry on {entered} and the exit on {exited} cross a session boundary")]
    AcrossSessions {
        entered: SessionDate,
        exited: SessionDate,
    },
    #[error("the decision at {decided_at} falls after the entry at {entered_at}")]
    DecidedAfterEntry {
        decided_at: DateTime<Utc>,
        entered_at: DateTime<Utc>,
    },
}

impl Trade {
    #[expect(
        clippy::too_many_arguments,
        reason = "each is one fact of the round trip, validated together"
    )]
    pub fn new(
        symbol: Symbol,
        side: Side,
        shares: Shares,
        entered_at: DateTime<Utc>,
        entered: Entered,
        exited_at: DateTime<Utc>,
        exit: Price,
        exit_cause: ExitCause,
    ) -> Result<Self, TradeShape> {
        if shares.is_zero() {
            return Err(TradeShape::NothingTraded);
        }
        if exited_at <= entered_at {
            return Err(TradeShape::ExitNotAfterEntry {
                entered_at,
                exited_at,
            });
        }
        let (entered_on, exited_on) = (SessionDate::at(entered_at), SessionDate::at(exited_at));
        if entered_on != exited_on {
            return Err(TradeShape::AcrossSessions {
                entered: entered_on,
                exited: exited_on,
            });
        }
        Ok(Self {
            symbol,
            side,
            shares,
            entered_at,
            entered,
            exited_at,
            exit,
            exit_cause,
            exit_size: ExitSize::Whole,
            decided_at: entered_at,
        })
    }

    /// This trade with its exit quote displaying `displayed` shares on the exit's side, capped where that is fewer
    /// than its walked shares.
    pub fn capped(self, displayed: Shares) -> Self {
        let exit_size = match displayed.units() < self.shares.units() {
            true => ExitSize::Capped {
                exitable: displayed,
            },
            false => ExitSize::Whole,
        };
        Self { exit_size, ..self }
    }

    pub fn exit_size(&self) -> ExitSize {
        self.exit_size
    }

    /// This trade decided at the read at `decided_at`, which a resting entry fills after; a trade not given one was
    /// decided as it entered. Refused when the decision follows the entry.
    pub fn decided(self, decided_at: DateTime<Utc>) -> Result<Self, TradeShape> {
        match decided_at <= self.entered_at {
            true => Ok(Self { decided_at, ..self }),
            false => Err(TradeShape::DecidedAfterEntry {
                decided_at,
                entered_at: self.entered_at,
            }),
        }
    }

    pub fn decided_at(&self) -> DateTime<Utc> {
        self.decided_at
    }

    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn side(&self) -> Side {
        self.side
    }

    pub fn shares(&self) -> Shares {
        self.shares
    }

    pub fn entered_at(&self) -> DateTime<Utc> {
        self.entered_at
    }

    pub fn entered(&self) -> Entered {
        self.entered
    }

    pub fn exited_at(&self) -> DateTime<Utc> {
        self.exited_at
    }

    pub fn exit(&self) -> Price {
        self.exit
    }

    pub fn exit_cause(&self) -> ExitCause {
        self.exit_cause
    }

    /// The price the round trip is booked out at under `bound`: the walked exit, or, for a position a halt held
    /// through the close, the last firm quote before the halt at the optimistic bound and at the conservative one the
    /// worse of that and the worst firm quote on the exit's side since the read, the entry price where none was seen,
    /// so the conservative bound never books better than the optimistic one.
    pub fn exit_price(&self, bound: BracketBound) -> Price {
        match (self.exit_cause, bound) {
            (ExitCause::HaltedThroughClose { adverse, .. }, BracketBound::Conservative) => {
                let worst = adverse
                    .worst(exit_side(self.side))
                    .unwrap_or(self.entered.price());
                match self.side {
                    Side::Buy => worst.min(self.exit),
                    Side::Sell => worst.max(self.exit),
                }
            }
            (ExitCause::HaltedThroughClose { .. }, BracketBound::Optimistic)
            | (ExitCause::Horizon | ExitCause::AfterHalt { .. }, _) => self.exit,
        }
    }

    pub fn session(&self) -> SessionDate {
        SessionDate::at(self.entered_at)
    }
}

/// The account both arms of a comparison share, so they differ only in their trades.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Terms {
    opening: Cash,
    limits: Limits,
    leverage: Leverage,
    fees: FeeRegime,
}

impl Terms {
    pub fn new(opening: Cash, limits: Limits, leverage: Leverage, fees: FeeRegime) -> Self {
        Self {
            opening,
            limits,
            leverage,
            fees,
        }
    }

    pub fn opening(&self) -> Cash {
        self.opening
    }

    /// The settings a comparison journals, so two readings under different terms are told apart.
    pub fn settings(&self) -> Vec<(&'static str, String)> {
        let limit = |limit: Limit| self.limits.dollars(limit).units().to_string();
        vec![
            ("opening_cash_units", self.opening.units().to_string()),
            ("leverage", self.leverage.multiple().to_string()),
            ("fees", format!("{:?}", self.fees)),
            ("gross_limit_units", limit(Limit::Gross)),
            ("per_name_limit_units", limit(Limit::PerName)),
            ("daily_loss_limit_units", limit(Limit::DailyLoss)),
            ("per_name_loss_limit_units", limit(Limit::PerNameLoss)),
            // Debug spells the seconds and nanoseconds, so two windows differing below a second are told apart.
            (
                "flat_before_close",
                format!("{:?}", self.limits.flat_before_close()),
            ),
        ]
    }
}

/// What kept a taken entry below the shares it asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trimmed {
    /// The ledger's room, with what bound it.
    Room(Binding),
    /// A short opens only whole shares, so a fractional ask is floored.
    WholeShare,
}

/// Why a trade was not taken at all.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum RefusalCause {
    /// The name's net holding sits on the other side, and reducing it would break the trades that opened it.
    #[error("the book holds {} units of the name on the other side", .held.units())]
    OpposesHolding { held: Position },
    #[error("the ledger has no room: {binding:?}")]
    NoRoom { binding: Binding },
    /// A short on a name-session no borrow snapshot covers, refused where the bound assumed the name unborrowable.
    #[error("no borrow snapshot predates the session; the earliest is dated {snapshot_date}")]
    BorrowUnknown { snapshot_date: SessionDate },
    #[error("a short sized to {} millionths of a share is under one whole share and opens nothing", .sized.units())]
    ShortBelowOneShare { sized: Shares },
    #[error("the entry's fee could not be charged: {0}")]
    Uncharged(#[from] ChargeRefusal),
    /// The fee exceeds the entry's notional, which no fill can carry.
    #[error("the fee of {} units exceeds the notional of {} units", .fee.units(), .notional.units())]
    FeeBeyondNotional {
        fee: DollarVolume,
        notional: DollarVolume,
    },
    #[error("the ledger refused the entry: {0}")]
    Trade(#[from] TradeRefusal),
}

/// What booking did with one trade.
#[derive(Debug, Clone, PartialEq)]
pub enum Outcome {
    Taken {
        shares: Shares,
        trimmed: Option<Trimmed>,
        /// The round trip's realized gain in cash units, fees taken out, exact by construction.
        net: Cash,
    },
    Refused {
        cause: RefusalCause,
    },
}

/// One trade, what became of it, and the borrow state it was booked under, in the order the arm asked.
#[derive(Debug, Clone, PartialEq)]
pub struct Booking {
    trade: Trade,
    outcome: Outcome,
    borrow: BorrowState,
}

impl Booking {
    pub fn borrow(&self) -> BorrowState {
        self.borrow
    }

    pub fn trade(&self) -> &Trade {
        &self.trade
    }

    pub fn outcome(&self) -> &Outcome {
        &self.outcome
    }
}

/// Why an arm could not be booked at all; a single trade the account cannot take is a refusal inside `Booked`,
/// never this.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum BookingError {
    #[error("a booking needs at least one session to close")]
    NoSessions,
    #[error("a trade on {session} falls outside the sessions the booking closes")]
    OutsideSessions { session: SessionDate },
    #[error("{session} is not a trading day on the calendar")]
    NotTradingDay { session: SessionDate },
    /// A holding past the close booked as a flat session would be fiction, so the trade list is refused whole.
    #[error("the exit of {symbol} at {exited_at} falls after the session's close at {close}")]
    ExitPastClose {
        symbol: Symbol,
        exited_at: DateTime<Utc>,
        close: DateTime<Utc>,
    },
    #[error("the ledger was refused: {0}")]
    Ledger(#[from] LedgerRefusal),
    #[error("a holding could not be marked: {0}")]
    Unpriced(ValuationRefusal),
    /// An exit only reduces its own entry, so a refusal here is a defect, not a reading.
    #[error("the exit of {symbol} was refused: {cause}")]
    ExitRefused { symbol: Symbol, cause: TradeRefusal },
    #[error("the exit of {symbol} could not be charged its fee: {cause}")]
    ExitUncharged {
        symbol: Symbol,
        cause: ChargeRefusal,
    },
    #[error("the exit of {symbol} carries a fee of {} units beyond its notional of {} units", .fee.units(), .notional.units())]
    ExitFeeBeyondNotional {
        symbol: Symbol,
        fee: DollarVolume,
        notional: DollarVolume,
    },
}

/// An arm booked: its final ledger, what became of each trade, and the borrow bound it was booked at.
#[derive(Debug, Clone, PartialEq)]
pub struct Booked {
    ledger: Ledger,
    bookings: Vec<Booking>,
    bound: BracketBound,
    opening: Cash,
}

impl Booked {
    pub fn ledger(&self) -> &Ledger {
        &self.ledger
    }

    pub fn bookings(&self) -> &[Booking] {
        &self.bookings
    }

    pub fn bound(&self) -> BracketBound {
        self.bound
    }

    /// Each closed session's return on the equity it opened with.
    pub fn returns(&self) -> Result<Series, SeriesRefusal> {
        self.ledger.returns()
    }

    /// Each taken trade's net gain over the opening equity, at its entry instant, for the block errors.
    pub fn gains(&self) -> Vec<(DateTime<Utc>, Symbol, Option<f64>)> {
        self.bookings
            .iter()
            .filter_map(|booking| match &booking.outcome {
                Outcome::Taken { net, .. } => Some((
                    booking.trade.entered_at,
                    booking.trade.symbol.clone(),
                    Some(net.units() as f64 / self.opening.units() as f64),
                )),
                Outcome::Refused { .. } => None,
            })
            .collect()
    }

    /// How many trades were taken, how many of those below their ask, and how many refused.
    pub fn counts(&self) -> (u64, u64, u64) {
        let mut counts = (0, 0, 0);
        for booking in &self.bookings {
            match &booking.outcome {
                Outcome::Taken { trimmed, .. } => {
                    counts.0 += 1;
                    counts.1 += u64::from(trimmed.is_some());
                }
                Outcome::Refused { .. } => counts.2 += 1,
            }
        }
        counts
    }

    /// The booked arm's whole-period return on its opening equity.
    pub fn net_return(&self) -> f64 {
        (self.ledger.session_opening().units() - self.opening.units()) as f64
            / self.opening.units() as f64
    }

    /// Whether the ledger's room bound any trade through the trades booked before it: one trimmed or refused by a
    /// cap, a loss bar or the daily loss limit. Where none did, each name-session nets as it would alone, so the
    /// bracket's per-name-session choice bounds the arm exactly.
    pub fn room_bound(&self) -> bool {
        self.bookings.iter().any(|booking| match &booking.outcome {
            Outcome::Taken { trimmed, .. } => match trimmed {
                Some(Trimmed::Room(binding)) => binds(*binding),
                Some(Trimmed::WholeShare) | None => false,
            },
            Outcome::Refused { cause } => match cause {
                RefusalCause::NoRoom { binding } => binds(*binding),
                RefusalCause::Trade(refusal) => match refusal {
                    TradeRefusal::Flat(flat) => binds(Binding::Flat(*flat)),
                    TradeRefusal::Barred { .. }
                    | TradeRefusal::Exceeds { .. }
                    | TradeRefusal::Unpriced(_) => true,
                    TradeRefusal::Unborrowable { .. } | TradeRefusal::FractionalShort { .. } => {
                        false
                    }
                },
                RefusalCause::OpposesHolding { .. }
                | RefusalCause::BorrowUnknown { .. }
                | RefusalCause::ShortBelowOneShare { .. }
                | RefusalCause::Uncharged(_)
                | RefusalCause::FeeBeyondNotional { .. } => false,
            },
        })
    }

    /// The taken trades a halt held through the close, and the entry notional of those no firm quote on their exit
    /// side followed since the read.
    pub fn unexited(&self) -> Unexited {
        self.bookings
            .iter()
            .filter_map(
                |booking| match (&booking.outcome, booking.trade.exit_cause) {
                    (
                        Outcome::Taken { shares, .. },
                        ExitCause::HaltedThroughClose { adverse, .. },
                    ) => Some((
                        booking.trade.side,
                        booking.trade.entered.price(),
                        *shares,
                        adverse,
                    )),
                    (Outcome::Taken { .. }, ExitCause::Horizon | ExitCause::AfterHalt { .. })
                    | (Outcome::Refused { .. }, _) => None,
                },
            )
            .fold(
                Unexited::default(),
                |total, (side, entry, shares, adverse)| {
                    let unquoted = match adverse.worst(exit_side(side)) {
                        Some(_) => 0,
                        None => DollarVolume::of(entry, shares).units(),
                    };
                    Unexited {
                        trades: total.trades + 1,
                        unquoted_notional: DollarVolume::from_units(
                            total.unquoted_notional.units() + unquoted,
                        ),
                    }
                },
            )
    }

    /// The whole-period return on the opening equity with each capped trade's net taken pro rata at its exitable
    /// shares: a scenario beside `net_return`, which books every trade at its walked size, and neither a bound nor a
    /// reading any gate uses, since scaling a signed net drops the unexited shares' exposure.
    pub fn exit_capped_net_return(&self) -> f64 {
        let capped: i128 = self
            .bookings
            .iter()
            .filter_map(|booking| match &booking.outcome {
                Outcome::Taken { shares, net, .. } => {
                    Some(exitable_net(booking.trade.exit_size, *shares, *net).units())
                }
                Outcome::Refused { .. } => None,
            })
            .sum();
        capped as f64 / self.opening.units() as f64
    }

    /// Every proposal and what the ledger did with it, one tab-separated line each under `LEDGER_COLUMNS` in the
    /// order the arm asked, so an audit reads the ledger rather than the proposals.
    pub fn ledger_rows(&self) -> Vec<String> {
        self.bookings
            .iter()
            .map(|booking| {
                let trade = &booking.trade;
                let (outcome, taken, trimmed, net, capped, refusal, detail) = match &booking.outcome
                {
                    Outcome::Taken {
                        shares,
                        trimmed,
                        net,
                    } => (
                        "taken",
                        shares.units().to_string(),
                        trimmed.map_or_else(String::new, |trimmed| format!("{trimmed:?}")),
                        net.units().to_string(),
                        exitable_net(trade.exit_size, *shares, *net)
                            .units()
                            .to_string(),
                        "",
                        String::new(),
                    ),
                    Outcome::Refused { cause } => (
                        "refused",
                        String::new(),
                        String::new(),
                        String::new(),
                        String::new(),
                        cause.into(),
                        cause.to_string(),
                    ),
                };
                let exitable = match trade.exit_size {
                    ExitSize::Whole => trade.shares,
                    ExitSize::Capped { exitable } => exitable,
                };
                [
                    trade.symbol.as_str().to_string(),
                    trade.side.to_string(),
                    trade.entered_at.to_rfc3339(),
                    trade.entered.price().ticks().to_string(),
                    format!("{:?}", trade.entered.how()),
                    trade.exited_at.to_rfc3339(),
                    trade.exit_price(self.bound).ticks().to_string(),
                    trade.exit_cause.to_string(),
                    trade.shares.units().to_string(),
                    exitable.units().to_string(),
                    outcome.to_string(),
                    taken,
                    trimmed,
                    net,
                    capped,
                    refusal.to_string(),
                    detail,
                    self.bound.to_string(),
                    booking.borrow.to_string(),
                ]
                .join("\t")
            })
            .collect()
    }
}

/// The header of `Booked::ledger_rows`: prices in ticks, shares in millionths and the net in cash units.
pub const LEDGER_COLUMNS: &str = "symbol\tside\tentered_at\tentry_ticks\tentry_how\texited_at\texit_ticks\texit_cause\tasked_units\texitable_units\toutcome\ttaken_units\ttrimmed\tnet_units\texit_capped_net_units\trefusal\trefusal_detail\tborrow_bound\tborrow_state";

/// A taken trade's net pro rata at the shares its exit quote displayed, rounded toward zero; the whole net where the
/// exit could take every share taken.
fn exitable_net(size: ExitSize, taken: Shares, net: Cash) -> Cash {
    match size {
        ExitSize::Whole => net,
        ExitSize::Capped { exitable } => {
            let exitable = exitable.units().min(taken.units());
            Cash::from_units(net.units() * i128::from(exitable) / i128::from(taken.units().max(1)))
        }
    }
}

/// Whether a room's binding depends on the trades booked before it (a cap, a name's loss bar or the daily loss
/// limit) rather than the flat window or an unborrowable name, which do not.
fn binds(binding: Binding) -> bool {
    match binding {
        Binding::Bound(_) | Binding::Barred { .. } | Binding::Flat(Flat::LossLimit { .. }) => true,
        Binding::Flat(Flat::OutsideTradingWindow { .. }) | Binding::Unborrowable => false,
    }
}

/// The side that closes a position opened on `side`.
fn exit_side(side: Side) -> Side {
    match side {
        Side::Buy => Side::Sell,
        Side::Sell => Side::Buy,
    }
}

/// The trades a halt held through the close, and the entry notional of those whose exit side showed no firm quote
/// since the read, which is wholly at risk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Unexited {
    pub trades: u64,
    pub unquoted_notional: DollarVolume,
}

/// The liquidity an entry's fee is charged at: a fill that rested added liquidity, and one that crossed, at entry
/// or at the window's end, removed it.
fn liquidity(how: How) -> Liquidity {
    match how {
        How::RestFilled => Liquidity::Adding,
        How::Crossed | How::RestThenCrossed => Liquidity::Removing,
    }
}

/// A fill's fee in dollar-volume units; a rebate past the fee is not credited, so a resting fill never books
/// better than free.
fn fee_units(fee: PerShare, shares: Shares) -> DollarVolume {
    let millionths = u128::try_from(fee.millionths().max(0)).expect("a nonnegative fee");
    DollarVolume::from_units(millionths * u128::from(shares.units()))
}

/// The widest notional: the highest price on every share unit a `u64` can count.
const MAXIMUM_NOTIONAL_UNITS: u128 = MAXIMUM_PRICE_TICKS as u128 * u64::MAX as u128;
/// `fee_units` multiplies a nonnegative `i64` of millionths by a `u64` of share units inside a `u128`.
const _: () = assert!(i64::MAX as u128 <= u128::MAX / u64::MAX as u128);
/// `net_units` stays inside an `i128`: a swing is at most one notional in magnitude, the fees at most two, so the
/// net lies in `[-3, +1]` notionals; raising `MAXIMUM_PRICE_TICKS` past this bound fails the build here.
const _: () = assert!(3 * MAXIMUM_NOTIONAL_UNITS <= i128::MAX as u128);

/// The realized net of one round trip in cash units: the sale's notional less the purchase's, less both fees;
/// exact, inside an `i128` by the bounds asserted above when each leg's fee is at most its notional, which
/// `Fill::new` refuses otherwise.
fn net_units(side: Side, shares: Shares, entry: Price, exit: Price, fees: u128) -> i128 {
    let notional = |price: Price| {
        i128::try_from(DollarVolume::of(price, shares).units()).expect("a notional fits an i128")
    };
    let swing = match side {
        Side::Buy => notional(exit) - notional(entry),
        Side::Sell => notional(entry) - notional(exit),
    };
    swing - i128::try_from(fees).expect("two fees at most their notionals fit an i128")
}

/// The largest entry that fits buying power net of its own fee, rebuilt from the refusal's numbers: the gross
/// beside this entry stays fixed while equity loses the fee, so the units solve
/// `ticks x units + others <= leverage x (equity - fee x units)` exactly; `None` when nothing fits.
fn resized(
    trade: &Trade,
    fill: &Fill,
    terms: &Terms,
    exposure: Cash,
    allowed: Cash,
) -> Option<Fill> {
    let ticks = i128::from(trade.entered.price().ticks());
    let units = i128::from(fill.shares().units());
    let leverage = i128::from(terms.leverage.multiple().get());
    let fee = terms
        .fees
        .per_share(
            liquidity(trade.entered.how()),
            trade.side,
            trade.entered.price(),
        )
        .ok()?;
    let fee = i128::from(fee.millionths().max(0));
    let others = exposure.units() - ticks * units;
    let numerator = allowed.units() + leverage * fee * units - others;
    let fitting = numerator.div_euclid(ticks + leverage * fee);
    let fitting = match trade.side {
        Side::Buy => fitting,
        Side::Sell => fitting - fitting.rem_euclid(i128::from(SHARE_SCALE)),
    };
    // A resize only shrinks; anything else says the refusal was not the fee's doing.
    if fitting <= 0 || fitting >= units {
        return None;
    }
    let shares = Shares::from_units(u64::try_from(fitting).ok()?);
    Fill::new(
        fill.filled_against(),
        trade.symbol.clone(),
        trade.side,
        shares,
        trade.entered.price(),
        fee_units(
            PerShare::from_millionths(i64::try_from(fee).ok()?).ok()?,
            shares,
        ),
    )
    .ok()
}

/// One leg of a trade in the event order; exits sort before entries at one instant, so a closed trade frees its
/// room for an entry arriving as it ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Leg {
    Exit,
    Entry,
}

/// A taken entry waiting for its exit.
struct OpenEntry {
    shares: Shares,
    trimmed: Option<Trimmed>,
    fee: DollarVolume,
}

/// Books `trades` through one ledger under `terms`, closing every session of `sessions` in order, eventless ones
/// included, so two arms booked over the same sessions read on the same series, with legs at one instant booked
/// exits first and then entries by name, so the order the trades were collected in decides only between two
/// entries of one name. An entry against the name's net holding is refused rather than allowed to reduce other
/// trades' exposure, so every exit only reduces and the book is flat at each close. A trade on a day the calendar
/// does not trade, or exiting after its session's close, refuses the whole booking before anything is booked.
///
/// A name on a session whose borrow no snapshot covers is borrowable or not for every short on it that day, so its
/// trades are first booked alone under an unbound account in each state, and the bound takes the state whose net is
/// lower (conservative) or higher (optimistic); the arm is then booked once with those states. Where the real
/// ledger's room binds nowhere, every assignment of states nets inside the two bounds.
pub fn book(
    terms: &Terms,
    calendar: &TradingCalendar,
    borrows: &Borrows,
    sessions: &BTreeSet<SessionDate>,
    trades: Vec<Trade>,
) -> Result<Booked, BookingError> {
    let assumed = assume(terms, calendar, borrows, &trades)?;
    book_assumed(terms, calendar, borrows, sessions, trades, &assumed)
}

/// The state the bound takes for each name-session of unknown borrow with a short on it: the trades of that name on
/// that session booked alone, fees included, under the terms' fees and flat window with no cap that could bind, once
/// borrowable and once not, the lower net taken at the conservative bound and the higher at the optimistic.
fn assume(
    terms: &Terms,
    calendar: &TradingCalendar,
    borrows: &Borrows,
    trades: &[Trade],
) -> Result<BTreeMap<NameSession, bool>, BookingError> {
    let mut pairs: BTreeMap<NameSession, Vec<&Trade>> = BTreeMap::new();
    for trade in trades {
        pairs
            .entry((trade.symbol.clone(), trade.session()))
            .or_default()
            .push(trade);
    }
    // A quintillion dollars: under the largest dollar limit, and past any trade a study's ledger could book.
    let unbounded = Cash::from_units(10_i128.pow(30));
    let unbound = Terms::new(
        unbounded,
        Limits::new(
            unbounded,
            unbounded,
            unbounded,
            unbounded,
            terms.limits.flat_before_close(),
        )
        .expect("an unbounded cap is a positive one"),
        Leverage::new(std::num::NonZeroU8::MAX),
        terms.fees,
    );
    let mut assumed = BTreeMap::new();
    for ((symbol, session), alone) in pairs {
        let unknown = alone.iter().any(|trade| {
            trade.side == Side::Sell
                && matches!(
                    borrows.availability(&trade.symbol, trade.decided_at),
                    ShortBorrow::Unknown { .. }
                )
        });
        if !unknown {
            continue;
        }
        let net = |available: bool| -> Result<i128, BookingError> {
            let key = (symbol.clone(), session);
            let booked = book_assumed(
                &unbound,
                calendar,
                borrows,
                &BTreeSet::from([session]),
                alone.iter().copied().cloned().collect(),
                &BTreeMap::from([(key, available)]),
            )?;
            Ok(booked.ledger.session_opening().units() - unbound.opening.units())
        };
        let (borrowable, not) = (net(true)?, net(false)?);
        let available = match borrows.bound() {
            BracketBound::Conservative => borrowable <= not,
            BracketBound::Optimistic => borrowable >= not,
        };
        assumed.insert((symbol, session), available);
    }
    Ok(assumed)
}

/// `book` with each name-session of `assumed` booked in its assumed state.
fn book_assumed(
    terms: &Terms,
    calendar: &TradingCalendar,
    borrows: &Borrows,
    sessions: &BTreeSet<SessionDate>,
    trades: Vec<Trade>,
    assumed: &BTreeMap<NameSession, bool>,
) -> Result<Booked, BookingError> {
    if sessions.is_empty() {
        return Err(BookingError::NoSessions);
    }
    if let Some(outside) = trades
        .iter()
        .map(Trade::session)
        .find(|session| !sessions.contains(session))
    {
        return Err(BookingError::OutsideSessions { session: outside });
    }
    for trade in &trades {
        let Some(hours) = calendar.session(trade.session()) else {
            return Err(BookingError::NotTradingDay {
                session: trade.session(),
            });
        };
        let (_, close) = hours.hours();
        if trade.exited_at > close {
            return Err(BookingError::ExitPastClose {
                symbol: trade.symbol.clone(),
                exited_at: trade.exited_at,
                close,
            });
        }
    }
    let mut ledger = Ledger::open(terms.opening, terms.limits, terms.leverage)?;
    let mut events: Vec<(DateTime<Utc>, Leg, Symbol, usize)> = (0..trades.len())
        .flat_map(|index| {
            let symbol = &trades[index].symbol;
            [
                (trades[index].entered_at, Leg::Entry, symbol.clone(), index),
                (trades[index].exited_at, Leg::Exit, symbol.clone(), index),
            ]
        })
        .collect();
    events.sort();
    let mut events = events.into_iter().peekable();
    let mut marks: BTreeMap<Symbol, Price> = BTreeMap::new();
    let mut open: BTreeMap<usize, OpenEntry> = BTreeMap::new();
    let mut outcomes: BTreeMap<usize, Outcome> = BTreeMap::new();
    let mut states: BTreeMap<usize, BorrowState> = BTreeMap::new();
    for session in sessions {
        while let Some((at, leg, _, index)) =
            events.next_if(|(at, ..)| SessionDate::at(*at) <= *session)
        {
            let trade = &trades[index];
            let phase = calendar.phase_at(at);
            let (read, state) = resolved(
                borrows.availability(&trade.symbol, trade.decided_at),
                assumed
                    .get(&(trade.symbol.clone(), trade.session()))
                    .copied(),
            );
            states.insert(index, state);
            let exit_price = trade.exit_price(borrows.bound());
            let borrow = booked_borrow(read);
            // Either leg's price is an observation of the tape whichever way the booking goes, so it marks the
            // name for later risk checks, a refused entry's and a skipped exit's included.
            marks.insert(
                trade.symbol.clone(),
                match leg {
                    Leg::Entry => trade.entered.price(),
                    Leg::Exit => exit_price,
                },
            );
            match leg {
                Leg::Entry => match take(&ledger, trade, phase, read, terms.fees, &marks)? {
                    Entry::Filled { fill, trimmed } => {
                        let mut accept = |fill: &Fill, trimmed| {
                            open.insert(
                                index,
                                OpenEntry {
                                    shares: fill.shares(),
                                    trimmed,
                                    fee: fill.cost(),
                                },
                            );
                        };
                        let mut refuse = |cause| {
                            outcomes.insert(
                                index,
                                Outcome::Refused {
                                    cause: RefusalCause::Trade(cause),
                                },
                            );
                        };
                        match ledger.trade(&fill, phase, borrow, |held| marks.get(held).copied()) {
                            Ok(next) => {
                                ledger = next;
                                accept(&fill, trimmed);
                            }
                            // The room was read before the fee, which only buying power feels through equity, so
                            // the entry is resized once to fit net of its own fee and tried again.
                            Err(TradeRefusal::Exceeds {
                                bound: Bound::BuyingPower,
                                exposure,
                                allowed,
                            }) => match resized(trade, &fill, terms, exposure, allowed) {
                                Some(smaller) => {
                                    match ledger.trade(&smaller, phase, borrow, |held| {
                                        marks.get(held).copied()
                                    }) {
                                        Ok(next) => {
                                            ledger = next;
                                            accept(
                                                &smaller,
                                                Some(Trimmed::Room(Binding::Bound(
                                                    Bound::BuyingPower,
                                                ))),
                                            );
                                        }
                                        Err(cause) => refuse(cause),
                                    }
                                }
                                None => refuse(TradeRefusal::Exceeds {
                                    bound: Bound::BuyingPower,
                                    exposure,
                                    allowed,
                                }),
                            },
                            Err(cause) => refuse(cause),
                        }
                    }
                    Entry::Refused { cause } => {
                        outcomes.insert(index, Outcome::Refused { cause });
                    }
                },
                Leg::Exit => {
                    let Some(entry) = open.remove(&index) else {
                        continue;
                    };
                    let exit_side = exit_side(trade.side);
                    let fee = terms
                        .fees
                        .per_share(Liquidity::Removing, exit_side, exit_price)
                        .map_err(|cause| BookingError::ExitUncharged {
                            symbol: trade.symbol.clone(),
                            cause,
                        })?;
                    let cost = fee_units(fee, entry.shares);
                    let fill = Fill::new(
                        at,
                        trade.symbol.clone(),
                        exit_side,
                        entry.shares,
                        exit_price,
                        cost,
                    )
                    .map_err(
                        |FillRefusal::CostBeyondNotional { cost, notional }| {
                            BookingError::ExitFeeBeyondNotional {
                                symbol: trade.symbol.clone(),
                                fee: cost,
                                notional,
                            }
                        },
                    )?;
                    ledger = ledger
                        .trade(&fill, phase, borrow, |held| marks.get(held).copied())
                        .map_err(|cause| BookingError::ExitRefused {
                            symbol: trade.symbol.clone(),
                            cause,
                        })?;
                    let fees = entry.fee.units() + cost.units();
                    let net = net_units(
                        trade.side,
                        entry.shares,
                        trade.entered.price(),
                        exit_price,
                        fees,
                    );
                    outcomes.insert(
                        index,
                        Outcome::Taken {
                            shares: entry.shares,
                            trimmed: entry.trimmed,
                            net: Cash::from_units(net),
                        },
                    );
                }
            }
        }
        ledger = ledger.close(*session)?;
    }
    let bookings = trades
        .into_iter()
        .enumerate()
        .map(|(index, trade)| Booking {
            trade,
            outcome: outcomes
                .remove(&index)
                .expect("every trade's entry recorded an outcome or its exit did"),
            borrow: states
                .remove(&index)
                .expect("every trade's entry read its borrow"),
        })
        .collect();
    Ok(Booked {
        ledger,
        bookings,
        bound: borrows.bound(),
        opening: terms.opening,
    })
}

/// What `take` decided for one entry before the ledger applies it.
enum Entry {
    Filled {
        fill: Fill,
        trimmed: Option<Trimmed>,
    },
    Refused {
        cause: RefusalCause,
    },
}

/// Sizes one entry: refused against an opposing holding or as a short on a borrow still unknown (one assumed
/// unborrowable), trimmed to the ledger's room, a short floored to whole shares, and charged its fee at the liquidity
/// its entry path took.
fn take(
    ledger: &Ledger,
    trade: &Trade,
    phase: SessionPhase,
    read: ShortBorrow,
    fees: FeeRegime,
    marks: &BTreeMap<Symbol, Price>,
) -> Result<Entry, BookingError> {
    let held = ledger.book().position(&trade.symbol);
    if opposes_holding(held, trade.side) {
        return Ok(Entry::Refused {
            cause: RefusalCause::OpposesHolding { held },
        });
    }
    if let (Side::Sell, ShortBorrow::Unknown { snapshot_date }) = (trade.side, read) {
        return Ok(Entry::Refused {
            cause: RefusalCause::BorrowUnknown { snapshot_date },
        });
    }
    let borrow = booked_borrow(read);
    let room = ledger
        .room(
            &trade.symbol,
            trade.side,
            trade.entered.price(),
            phase,
            borrow,
            |held| marks.get(held).copied(),
        )
        .map_err(BookingError::Unpriced)?;
    if room.shares().is_zero() {
        return Ok(Entry::Refused {
            cause: RefusalCause::NoRoom {
                binding: room.binding(),
            },
        });
    }
    let asked = trade.shares.units();
    let roomed = asked.min(room.shares().units());
    let units = match trade.side {
        Side::Buy => roomed,
        // A short opens only whole shares; with no opposing holding, the whole entry opens.
        Side::Sell => roomed - roomed % SHARE_SCALE,
    };
    if units == 0 {
        return Ok(Entry::Refused {
            cause: RefusalCause::ShortBelowOneShare {
                sized: Shares::from_units(roomed),
            },
        });
    }
    let trimmed = match (units < asked, roomed < asked) {
        (false, _) => None,
        (true, true) => Some(Trimmed::Room(room.binding())),
        (true, false) => Some(Trimmed::WholeShare),
    };
    let taken = Shares::from_units(units);
    let fee = match fees.per_share(
        liquidity(trade.entered.how()),
        trade.side,
        trade.entered.price(),
    ) {
        Ok(fee) => fee,
        Err(cause) => {
            return Ok(Entry::Refused {
                cause: RefusalCause::Uncharged(cause),
            });
        }
    };
    let cost = fee_units(fee, taken);
    match Fill::new(
        trade.entered_at,
        trade.symbol.clone(),
        trade.side,
        taken,
        trade.entered.price(),
        cost,
    ) {
        Ok(fill) => Ok(Entry::Filled { fill, trimmed }),
        Err(FillRefusal::CostBeyondNotional { cost, notional }) => Ok(Entry::Refused {
            cause: RefusalCause::FeeBeyondNotional {
                fee: cost,
                notional,
            },
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU8;

    use chrono::TimeDelta;
    use proptest::prelude::*;
    use strum::IntoEnumIterator;

    use super::*;
    use crate::common::cost::fees::{PassThroughSchedule, RegulatoryFees};
    use crate::common::laboratory::entry::{EventRow, ExitUnread, enter};
    use crate::common::market::Dollars;
    use crate::common::market::quote_bars::{Spread, StandingQuote};
    use crate::common::time::calendar::TradingSession;

    /// Cash units in a dollar: price ticks times share millionths.
    const DOLLAR: i128 = 1_000_000_000_000;

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn price(dollars: f64) -> Price {
        Price::from_ticks((dollars * 1e6).round() as i64).unwrap()
    }

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 3, day).unwrap())
    }

    /// An instant `minutes` past 10:00 Eastern (15:00 UTC, the winter open phase) on `day`.
    fn at(day: u32, minutes: i64) -> DateTime<Utc> {
        format!("2026-03-{day:02}T15:00:00Z")
            .parse::<DateTime<Utc>>()
            .unwrap()
            + TimeDelta::minutes(minutes)
    }

    fn calendar() -> TradingCalendar {
        let sessions = (2..=6)
            .map(|day| {
                TradingSession::new(
                    session(day),
                    chrono::NaiveTime::from_hms_opt(9, 30, 0).unwrap(),
                    chrono::NaiveTime::from_hms_opt(16, 0, 0).unwrap(),
                )
                .unwrap()
            })
            .collect();
        TradingCalendar::new(
            sessions,
            crate::common::time::SessionRange::new(session(2), session(6)).unwrap(),
        )
        .unwrap()
    }

    fn free() -> FeeRegime {
        FeeRegime::CommissionFree {
            regulatory: RegulatoryFees::new(Dollars::from_millionths(0), PerShare::ZERO).unwrap(),
        }
    }

    fn terms(fees: FeeRegime) -> Terms {
        let limits = Limits::new(
            Cash::from_units(40_000 * DOLLAR),
            Cash::from_units(5_000 * DOLLAR),
            Cash::from_units(100_000 * DOLLAR),
            Cash::from_units(100_000 * DOLLAR),
            TimeDelta::minutes(10),
        )
        .unwrap();
        Terms::new(
            Cash::from_units(20_000 * DOLLAR),
            limits,
            Leverage::new(NonZeroU8::new(2).unwrap()),
            fees,
        )
    }

    /// An unstamped snapshot dated the day before the calendar's first session, so every session reads it.
    fn borrows(available: &[&str]) -> Borrows {
        Borrows::new(
            BTreeMap::from([(
                session(1),
                Snapshot::new(
                    Stamp::Unstamped,
                    available
                        .iter()
                        .map(|name| (symbol(name), Borrow::Available))
                        .collect(),
                ),
            )]),
            BracketBound::Conservative,
        )
        .unwrap()
    }

    /// A crossed entry of `whole` shares at a one-cent touch around `entry` dollars, exiting at `exit` dollars
    /// `minutes + 5` in.
    fn trade(
        name: &str,
        side: Side,
        whole: f64,
        entry: f64,
        exit: f64,
        day: u32,
        minutes: i64,
    ) -> Trade {
        let (bid, ask) = (entry - 0.01, entry + 0.01);
        let size = Shares::whole(1_000).unwrap();
        let touch = StandingQuote::new(
            at(day, minutes) - TimeDelta::seconds(1),
            price(bid),
            price(ask),
            size,
            size,
        )
        .unwrap();
        let row = EventRow::new(
            symbol(name),
            at(day, minutes),
            touch,
            Spread::from_ticks(10_000),
            Err(ExitUnread::PastLastRead),
            Err(crate::common::laboratory::entry::UnknownCause::WindowPastLastRead),
        )
        .unwrap();
        let entered = enter(&row, side, crate::common::laboratory::entry::Entry::Cross).unwrap();
        Trade::new(
            symbol(name),
            side,
            Shares::from_units((whole * SHARE_SCALE as f64).round() as u64),
            at(day, minutes),
            entered,
            at(day, minutes + 5),
            price(exit),
            ExitCause::Horizon,
        )
        .unwrap()
    }

    fn sessions(days: &[u32]) -> BTreeSet<SessionDate> {
        days.iter().map(|day| session(*day)).collect()
    }

    #[test]
    fn test_a_round_trip_books_both_fills_and_nets_exactly() {
        // Buy 90 at the $50.01 ask, sell at $50.51: 90 x $0.50 = $45, free of fees.
        let booked = book(
            &terms(free()),
            &calendar(),
            &borrows(&[]),
            &sessions(&[2]),
            vec![trade("AAA", Side::Buy, 90.0, 50.0, 50.51, 2, 0)],
        )
        .unwrap();
        let (taken, trimmed, refused) = booked.counts();
        assert_eq!((taken, trimmed, refused), (1, 0, 0));
        match booked.bookings()[0].outcome() {
            Outcome::Taken {
                shares,
                trimmed,
                net,
            } => {
                assert_eq!(shares.units(), 90 * SHARE_SCALE);
                assert_eq!(*trimmed, None);
                assert_eq!(net.units(), 45 * DOLLAR);
            }
            Outcome::Refused { cause } => panic!("{cause}"),
        }
        assert_eq!(booked.ledger().session_opening().units(), 20_045 * DOLLAR);
        assert!((booked.net_return() - 45.0 / 20_000.0).abs() < 1e-15);
        let readings: Vec<_> = booked
            .returns()
            .unwrap()
            .readings()
            .iter()
            .map(|(session, reading)| (*session, *reading))
            .collect();
        assert_eq!(readings, [(session(2), Some(45.0 / 20_000.0))]);
    }

    #[test]
    fn test_overlapping_same_side_trades_net_and_the_second_is_trimmed_by_the_cap() {
        // Two buys of 60 at $50.01 overlap: $5,000 per name holds the second to 39 shares and change.
        let booked = book(
            &terms(free()),
            &calendar(),
            &borrows(&[]),
            &sessions(&[2]),
            vec![
                trade("AAA", Side::Buy, 60.0, 50.0, 50.01, 2, 0),
                trade("AAA", Side::Buy, 60.0, 50.0, 50.01, 2, 1),
            ],
        )
        .unwrap();
        let (taken, trimmed, refused) = booked.counts();
        assert_eq!((taken, trimmed, refused), (2, 1, 0));
        match booked.bookings()[1].outcome() {
            Outcome::Taken {
                shares, trimmed, ..
            } => {
                // $5,000 at $50.01 is 99.98 shares; 60 are held, leaving 39.98.
                assert_eq!(shares.units(), 39_980_003);
                assert_eq!(
                    *trimmed,
                    Some(Trimmed::Room(Binding::Bound(Bound::PerName)))
                );
            }
            Outcome::Refused { cause } => panic!("{cause}"),
        }
    }

    #[test]
    fn test_an_entry_against_the_nets_side_is_refused_and_its_exit_skipped() {
        let booked = book(
            &terms(free()),
            &calendar(),
            &borrows(&["AAA"]),
            &sessions(&[2]),
            vec![
                trade("AAA", Side::Sell, 10.0, 50.0, 49.99, 2, 0),
                trade("AAA", Side::Buy, 5.0, 50.0, 50.01, 2, 1),
            ],
        )
        .unwrap();
        let (taken, _, refused) = booked.counts();
        assert_eq!((taken, refused), (1, 1));
        assert_eq!(
            booked.bookings()[1].outcome(),
            &Outcome::Refused {
                cause: RefusalCause::OpposesHolding {
                    held: Position::from_units(-10 * i128::from(SHARE_SCALE)),
                },
            }
        );
        // The refused trade never exits, and the session still closes flat.
        assert!(booked.ledger().book().positions().is_empty());
    }

    #[test]
    fn test_a_short_floors_to_whole_shares_and_below_one_is_refused() {
        let booked = book(
            &terms(free()),
            &calendar(),
            &borrows(&["AAA", "BBB"]),
            &sessions(&[2]),
            vec![
                trade("AAA", Side::Sell, 10.5, 50.0, 49.99, 2, 0),
                trade("BBB", Side::Sell, 0.5, 50.0, 49.99, 2, 1),
            ],
        )
        .unwrap();
        match booked.bookings()[0].outcome() {
            Outcome::Taken {
                shares, trimmed, ..
            } => {
                assert_eq!(shares.units(), 10 * SHARE_SCALE);
                assert_eq!(*trimmed, Some(Trimmed::WholeShare));
            }
            Outcome::Refused { cause } => panic!("{cause}"),
        }
        assert_eq!(
            booked.bookings()[1].outcome(),
            &Outcome::Refused {
                cause: RefusalCause::ShortBelowOneShare {
                    sized: Shares::from_units(500_000),
                },
            }
        );
    }

    #[test]
    fn test_a_short_without_borrow_is_refused_and_an_unlisted_name_reads_unavailable() {
        let listed = borrows(&["AAA"]);
        assert_eq!(
            listed.availability(&symbol("AAA"), at(2, 0)),
            ShortBorrow::Read(Borrow::Available)
        );
        assert_eq!(
            listed.availability(&symbol("ZZZ"), at(2, 0)),
            ShortBorrow::Read(Borrow::Unavailable)
        );
        let booked = book(
            &terms(free()),
            &calendar(),
            &listed,
            &sessions(&[2]),
            vec![trade("ZZZ", Side::Sell, 10.0, 50.0, 49.99, 2, 0)],
        )
        .unwrap();
        assert_eq!(
            booked.bookings()[0].outcome(),
            &Outcome::Refused {
                cause: RefusalCause::NoRoom {
                    binding: Binding::Unborrowable,
                },
            }
        );
    }

    #[test]
    fn test_fees_are_charged_at_the_entrys_own_liquidity() {
        // A commission of 1 cent a share, an access fee of 0.3 and a rebate of 0.2, and a $10-per-million sale levy.
        let schedule = PassThroughSchedule::new(
            PerShare::from_millionths(10_000).unwrap(),
            PerShare::from_millionths(3_000).unwrap(),
            PerShare::from_millionths(2_000).unwrap(),
        )
        .unwrap();
        let regulatory =
            RegulatoryFees::new(Dollars::from_millionths(10_000_000), PerShare::ZERO).unwrap();
        let fees = FeeRegime::PassThrough {
            regulatory,
            schedule,
        };
        // Buy 90 at $50.01 crossing (13,000 per share), sell at $50.51 crossing (13,000 plus the 506 levy).
        let booked = book(
            &terms(fees),
            &calendar(),
            &borrows(&[]),
            &sessions(&[2]),
            vec![trade("AAA", Side::Buy, 90.0, 50.0, 50.51, 2, 0)],
        )
        .unwrap();
        match booked.bookings()[0].outcome() {
            Outcome::Taken { net, .. } => {
                // $45 of swing less 90 shares at 13,000 in and 13,506 out.
                assert_eq!(net.units(), 45 * DOLLAR - 2_385_540_000_000);
            }
            Outcome::Refused { cause } => panic!("{cause}"),
        }
    }

    #[test]
    fn test_an_eventless_session_closes_with_a_zero_return() {
        let booked = book(
            &terms(free()),
            &calendar(),
            &borrows(&[]),
            &sessions(&[2, 3, 4]),
            vec![trade("AAA", Side::Buy, 90.0, 50.0, 50.51, 3, 0)],
        )
        .unwrap();
        let readings: Vec<_> = booked
            .returns()
            .unwrap()
            .readings()
            .iter()
            .map(|(session, reading)| (*session, *reading))
            .collect();
        assert_eq!(
            readings,
            [
                (session(2), Some(0.0)),
                (session(3), Some(45.0 / 20_000.0)),
                (session(4), Some(0.0)),
            ]
        );
    }

    #[test]
    fn test_a_trade_outside_the_sessions_refuses_the_booking() {
        assert_eq!(
            book(
                &terms(free()),
                &calendar(),
                &borrows(&[]),
                &sessions(&[2]),
                vec![trade("AAA", Side::Buy, 1.0, 50.0, 50.01, 3, 0)],
            ),
            Err(BookingError::OutsideSessions {
                session: session(3)
            })
        );
        assert_eq!(
            book(
                &terms(free()),
                &calendar(),
                &borrows(&[]),
                &BTreeSet::new(),
                vec![],
            ),
            Err(BookingError::NoSessions)
        );
    }

    #[test]
    fn test_a_trades_shape_is_validated_at_construction() {
        let built = trade("AAA", Side::Buy, 1.0, 50.0, 50.01, 2, 0);
        assert_eq!(
            Trade::new(
                symbol("AAA"),
                Side::Buy,
                Shares::from_units(0),
                built.entered_at(),
                built.entered(),
                built.exited_at(),
                built.exit(),
                ExitCause::Horizon,
            ),
            Err(TradeShape::NothingTraded)
        );
        assert_eq!(
            Trade::new(
                symbol("AAA"),
                Side::Buy,
                built.shares(),
                built.entered_at(),
                built.entered(),
                built.entered_at(),
                built.exit(),
                ExitCause::Horizon,
            ),
            Err(TradeShape::ExitNotAfterEntry {
                entered_at: built.entered_at(),
                exited_at: built.entered_at(),
            })
        );
        assert_eq!(
            Trade::new(
                symbol("AAA"),
                Side::Buy,
                built.shares(),
                built.entered_at(),
                built.entered(),
                at(3, 0),
                built.exit(),
                ExitCause::Horizon,
            ),
            Err(TradeShape::AcrossSessions {
                entered: session(2),
                exited: session(3),
            })
        );
    }

    /// A losing short alone on its name-session of unknown borrow is taken at the conservative bound and refused at
    /// the optimistic one, so the conservative booking never reads better than the optimistic.
    #[test]
    fn test_a_losing_short_on_an_unknown_borrow_is_taken_only_at_the_conservative_bound() {
        let later = Borrows::new(
            BTreeMap::from([(
                session(3),
                Snapshot::new(
                    Stamp::Unstamped,
                    BTreeMap::from([(symbol("AAA"), Borrow::Available)]),
                ),
            )]),
            BracketBound::Conservative,
        )
        .unwrap();
        // Short 10 at the $49.99 bid, covered at $50.51: a $5.20 loss.
        let losing = || vec![trade("AAA", Side::Sell, 10.0, 50.0, 50.51, 2, 0)];
        let conservative = book(
            &terms(free()),
            &calendar(),
            &later,
            &sessions(&[2]),
            losing(),
        )
        .unwrap();
        let optimistic = book(
            &terms(free()),
            &calendar(),
            &later.bounded(BracketBound::Optimistic),
            &sessions(&[2]),
            losing(),
        )
        .unwrap();
        assert!(
            (conservative.net_return() + 5.2 / 20_000.0).abs() < 1e-15,
            "{}",
            conservative.net_return()
        );
        assert_eq!(optimistic.net_return(), 0.0);
        assert_eq!(
            optimistic.bookings()[0].outcome(),
            &Outcome::Refused {
                cause: RefusalCause::BorrowUnknown {
                    snapshot_date: session(3)
                }
            }
        );
    }

    /// Fees decide whether a short on an unknown borrow loses: one that gains a cent a share before fees loses after
    /// them, so the conservative bound takes it at its exact net and the optimistic one refuses it.
    #[test]
    fn test_fees_turn_a_gaining_unknown_borrow_short_into_a_conservative_take() {
        let later = Borrows::new(
            BTreeMap::from([(
                session(3),
                Snapshot::new(
                    Stamp::Unstamped,
                    BTreeMap::from([(symbol("AAA"), Borrow::Available)]),
                ),
            )]),
            BracketBound::Conservative,
        )
        .unwrap();
        let schedule = PassThroughSchedule::new(
            PerShare::from_millionths(10_000).unwrap(),
            PerShare::from_millionths(3_000).unwrap(),
            PerShare::from_millionths(2_000).unwrap(),
        )
        .unwrap();
        let regulatory =
            RegulatoryFees::new(Dollars::from_millionths(10_000_000), PerShare::ZERO).unwrap();
        let fees = FeeRegime::PassThrough {
            regulatory,
            schedule,
        };
        // Short 10 at the $49.99 bid (13,000 plus the 500 levy a share), covered at $49.98 (13,000 a share).
        let short = || vec![trade("AAA", Side::Sell, 10.0, 50.0, 49.98, 2, 0)];
        let booked = |fees, bound| {
            book(
                &terms(fees),
                &calendar(),
                &later.clone().bounded(bound),
                &sessions(&[2]),
                short(),
            )
            .unwrap()
        };
        let refused = Outcome::Refused {
            cause: RefusalCause::BorrowUnknown {
                snapshot_date: session(3),
            },
        };
        match booked(fees, BracketBound::Conservative).bookings()[0].outcome() {
            // $0.10 of swing less 10 shares at 13,500 in and 13,000 out.
            Outcome::Taken { net, .. } => assert_eq!(net.units(), -165_000_000_000),
            Outcome::Refused { cause } => panic!("{cause}"),
        }
        assert_eq!(
            booked(fees, BracketBound::Optimistic).bookings()[0].outcome(),
            &refused
        );
        assert_eq!(
            booked(free(), BracketBound::Conservative).bookings()[0].outcome(),
            &refused
        );
    }

    /// An unstamped snapshot dated on or after a session says nothing of that session's borrow, so a gaining short
    /// there is refused at the conservative bound with the snapshot's date and taken at the optimistic one; a buy is
    /// taken at either.
    #[test]
    fn test_a_short_on_an_unknown_borrow_is_bracketed_by_the_bound() {
        let later = Borrows::new(
            BTreeMap::from([(
                session(3),
                Snapshot::new(
                    Stamp::Unstamped,
                    BTreeMap::from([(symbol("AAA"), Borrow::Available)]),
                ),
            )]),
            BracketBound::Conservative,
        )
        .unwrap();
        assert_eq!(
            later.availability(&symbol("AAA"), at(3, 0)),
            ShortBorrow::Unknown {
                snapshot_date: session(3)
            }
        );
        assert_eq!(
            later.availability(&symbol("AAA"), at(4, 0)),
            ShortBorrow::Read(Borrow::Available)
        );
        assert_eq!(
            later.flag(),
            "snapshots(first=2026-03-03, last=2026-03-03, count=1; unknown before the first is known, booked conservative)"
        );
        let trades = || {
            vec![
                trade("AAA", Side::Sell, 10.0, 50.0, 49.49, 2, 0),
                trade("BBB", Side::Buy, 10.0, 50.0, 50.01, 2, 1),
            ]
        };
        let conservative = book(
            &terms(free()),
            &calendar(),
            &later,
            &sessions(&[2]),
            trades(),
        )
        .unwrap();
        assert_eq!(conservative.bound(), BracketBound::Conservative);
        assert_eq!(
            conservative.bookings()[0].outcome(),
            &Outcome::Refused {
                cause: RefusalCause::BorrowUnknown {
                    snapshot_date: session(3)
                },
            }
        );
        assert!(matches!(
            conservative.bookings()[1].outcome(),
            Outcome::Taken { .. }
        ));
        let optimistic = book(
            &terms(free()),
            &calendar(),
            &later.bounded(BracketBound::Optimistic),
            &sessions(&[2]),
            trades(),
        )
        .unwrap();
        assert_eq!(optimistic.counts(), (2, 0, 0));
        assert_eq!(
            BracketBound::iter()
                .map(|bound| -> &'static str { bound.into() })
                .collect::<Vec<_>>(),
            ["conservative", "optimistic"]
        );
        assert_eq!(
            Borrows::new(BTreeMap::new(), BracketBound::Optimistic),
            Err(NoSnapshot)
        );
    }

    #[test]
    fn test_an_entry_opposes_a_holding_only_on_its_other_side() {
        let long = Position::from_units(5);
        let short = Position::from_units(-5);
        let flat = Position::from_units(0);
        assert_eq!(
            [
                opposes_holding(long, Side::Buy),
                opposes_holding(long, Side::Sell),
                opposes_holding(short, Side::Buy),
                opposes_holding(short, Side::Sell),
                opposes_holding(flat, Side::Buy),
                opposes_holding(flat, Side::Sell),
            ],
            [false, true, true, false, false, false]
        );
    }

    /// The ledger record names every proposal with what the ledger did, a refusal by its kind and its number.
    #[test]
    fn test_the_ledger_rows_record_each_proposal_and_its_outcome() {
        let booked = book(
            &terms(free()),
            &calendar(),
            &borrows(&["AAA"]),
            &sessions(&[2]),
            vec![
                trade("AAA", Side::Sell, 10.0, 50.0, 49.99, 2, 0),
                trade("AAA", Side::Buy, 5.0, 50.0, 50.01, 2, 1),
            ],
        )
        .unwrap();
        assert_eq!(LEDGER_COLUMNS.split('\t').count(), 19);
        assert_eq!(
            booked.ledger_rows(),
            [
                "AAA\tsell\t2026-03-02T15:00:00+00:00\t49990000\tCrossed\t2026-03-02T15:05:00+00:00\t49990000\thorizon\t10000000\t10000000\ttaken\t10000000\t\t0\t0\t\t\tconservative\tread",
                "AAA\tbuy\t2026-03-02T15:01:00+00:00\t50010000\tCrossed\t2026-03-02T15:06:00+00:00\t50010000\thorizon\t5000000\t5000000\trefused\t\t\t\t\topposes_holding\tthe book holds -10000000 units of the name on the other side\tconservative\tread",
            ]
        );
    }

    /// A trade whose exit quote displayed fewer shares is booked at its walked size, the size the entry chose without
    /// reading the exit, with its net at the exitable shares read beside it pro rata.
    #[test]
    fn test_a_capped_exit_books_the_walked_size_and_reads_the_exitable_net_beside_it() {
        // Buy 90 at the $50.01 ask, sell at $50.51: $45 walked; the exit displayed 30 shares, so $15 exitable.
        let walked = trade("AAA", Side::Buy, 90.0, 50.0, 50.51, 2, 0);
        let capped = walked.clone().capped(Shares::whole(30).unwrap());
        assert_eq!(
            capped.exit_size(),
            ExitSize::Capped {
                exitable: Shares::whole(30).unwrap()
            }
        );
        assert_eq!(
            walked
                .clone()
                .capped(Shares::whole(90).unwrap())
                .exit_size(),
            ExitSize::Whole
        );
        let booked = book(
            &terms(free()),
            &calendar(),
            &borrows(&[]),
            &sessions(&[2]),
            vec![capped],
        )
        .unwrap();
        assert!((booked.net_return() - 45.0 / 20_000.0).abs() < 1e-15);
        assert!((booked.exit_capped_net_return() - 15.0 / 20_000.0).abs() < 1e-15);
        let row = &booked.ledger_rows()[0];
        let fields: Vec<&str> = row.split('\t').collect();
        assert_eq!(
            (fields[8], fields[9], fields[13], fields[14]),
            ("90000000", "30000000", "45000000000000", "15000000000000")
        );
    }

    /// A decision reads the latest snapshot known at or before it: one known a second after the decision is not read,
    /// and the same one known at the decision is; an unstamped row falls back to its date and is never read on it.
    #[test]
    fn test_a_snapshot_is_read_once_known_and_never_before() {
        let decision = at(3, 0);
        let stamped = |known_at: DateTime<Utc>| {
            Borrows::new(
                BTreeMap::from([
                    (
                        session(1),
                        Snapshot::new(
                            Stamp::Unstamped,
                            BTreeMap::from([(symbol("AAA"), Borrow::Available)]),
                        ),
                    ),
                    (
                        session(2),
                        Snapshot::new(
                            Stamp::Known(known_at),
                            BTreeMap::from([(symbol("AAA"), Borrow::Unavailable)]),
                        ),
                    ),
                ]),
                BracketBound::Conservative,
            )
            .unwrap()
        };
        assert_eq!(
            stamped(decision + TimeDelta::seconds(1)).availability(&symbol("AAA"), decision),
            ShortBorrow::Read(Borrow::Available)
        );
        assert_eq!(
            stamped(decision).availability(&symbol("AAA"), decision),
            ShortBorrow::Read(Borrow::Unavailable)
        );
        let unstamped = Borrows::new(
            BTreeMap::from([(
                session(3),
                Snapshot::new(
                    Stamp::Unstamped,
                    BTreeMap::from([(symbol("AAA"), Borrow::Available)]),
                ),
            )]),
            BracketBound::Conservative,
        )
        .unwrap();
        assert_eq!(
            [at(3, 300), at(4, 0)].map(|at| unstamped.availability(&symbol("AAA"), at)),
            [
                ShortBorrow::Unknown {
                    snapshot_date: session(3)
                },
                ShortBorrow::Read(Borrow::Available),
            ]
        );
    }

    /// Borrow is read at the read the entry was decided at, not at a resting entry's later fill: a snapshot known
    /// between the two is not read, and a decision after the entry is refused.
    #[test]
    fn test_borrow_is_read_at_the_decision_not_the_fill() {
        let decision = at(2, 0);
        let borrows = Borrows::new(
            BTreeMap::from([
                (
                    session(1),
                    Snapshot::new(
                        Stamp::Unstamped,
                        BTreeMap::from([(symbol("AAA"), Borrow::Available)]),
                    ),
                ),
                (
                    session(2),
                    Snapshot::new(
                        Stamp::Known(decision + TimeDelta::seconds(30)),
                        BTreeMap::from([(symbol("AAA"), Borrow::Unavailable)]),
                    ),
                ),
            ]),
            BracketBound::Conservative,
        )
        .unwrap();
        // A short decided at 10:00 rests and fills a minute later, after the unavailable snapshot became known.
        let resting = trade("AAA", Side::Sell, 10.0, 50.0, 49.99, 2, 1);
        assert_eq!(resting.decided_at(), at(2, 1));
        let decided = resting.clone().decided(decision).unwrap();
        let booked = book(
            &terms(free()),
            &calendar(),
            &borrows,
            &sessions(&[2]),
            vec![decided],
        )
        .unwrap();
        assert!(
            matches!(booked.bookings()[0].outcome(), Outcome::Taken { .. }),
            "{:?}",
            booked.bookings()[0].outcome()
        );
        assert_eq!(
            resting.clone().decided(at(2, 2)),
            Err(TradeShape::DecidedAfterEntry {
                decided_at: at(2, 2),
                entered_at: at(2, 1),
            })
        );
    }

    /// A position a halt held through the close books at the last firm quote before the halt at the optimistic bound
    /// and at the worst firm bid since the read at the conservative one, or at its entry price with its notional
    /// counted at risk where no bid followed, never above the optimistic exit.
    #[test]
    fn test_a_position_halted_through_the_close_is_booked_at_both_bounds() {
        use crate::common::laboratory::forward::{Adverse, HaltSignal};
        let halted_at = |side: Side, exit: f64, adverse: Adverse| {
            let walked = trade("AAA", side, 90.0, 50.0, exit, 2, 0);
            Trade::new(
                walked.symbol().clone(),
                walked.side(),
                walked.shares(),
                walked.entered_at(),
                walked.entered(),
                walked.exited_at(),
                walked.exit(),
                ExitCause::HaltedThroughClose {
                    probed_at: at(2, 1),
                    signal: HaltSignal::Condition,
                    adverse,
                },
            )
            .unwrap()
        };
        let halted = |adverse: Adverse| halted_at(Side::Buy, 50.51, adverse);
        let quoted = halted(Adverse::new(Some(price(49.01)), Some(price(51.0))));
        assert_eq!(quoted.exit_price(BracketBound::Optimistic), price(50.51));
        assert_eq!(quoted.exit_price(BracketBound::Conservative), price(49.01));
        let book_at = |trade: Trade, bound: BracketBound| {
            book(
                &terms(free()),
                &calendar(),
                &borrows(&[]).bounded(bound),
                &sessions(&[2]),
                vec![trade],
            )
            .unwrap()
        };
        // Bought 90 at $50.01: out at $50.51 is +$45, out at $49.01 is -$90.
        let optimistic = book_at(quoted.clone(), BracketBound::Optimistic);
        let conservative = book_at(quoted, BracketBound::Conservative);
        assert!((optimistic.net_return() - 45.0 / 20_000.0).abs() < 1e-15);
        assert!((conservative.net_return() + 90.0 / 20_000.0).abs() < 1e-15);
        assert_eq!(
            conservative.unexited(),
            Unexited {
                trades: 1,
                unquoted_notional: DollarVolume::from_units(0)
            }
        );
        // No bid followed the entry: the conservative bound books the entry price, the notional wholly at risk.
        let unquoted = halted(Adverse::new(None, Some(price(51.0))));
        assert_eq!(
            unquoted.exit_price(BracketBound::Conservative),
            price(50.01)
        );
        assert_eq!(
            book_at(unquoted, BracketBound::Conservative).unexited(),
            Unexited {
                trades: 1,
                unquoted_notional: DollarVolume::from_units(90 * 50_010_000 * 1_000_000)
            }
        );
        // The conservative bound never books better than the optimistic one: a buy whose last quote before the halt
        // sits below both its entry and every later bid, and a short whose sits above every later ask.
        let below = |adverse: Adverse| {
            halted_at(Side::Buy, 49.5, adverse).exit_price(BracketBound::Conservative)
        };
        assert_eq!(below(Adverse::new(None, None)), price(49.5));
        assert_eq!(below(Adverse::new(Some(price(49.8)), None)), price(49.5));
        let short = halted_at(Side::Sell, 50.7, Adverse::new(None, Some(price(50.3))));
        assert_eq!(short.exit_price(BracketBound::Optimistic), price(50.7));
        assert_eq!(short.exit_price(BracketBound::Conservative), price(50.7));
        let squeezed = halted_at(Side::Sell, 50.7, Adverse::new(None, Some(price(51.2))));
        assert_eq!(squeezed.exit_price(BracketBound::Conservative), price(51.2));
    }

    #[test]
    fn test_gains_are_each_taken_trades_net_over_the_opening() {
        let booked = book(
            &terms(free()),
            &calendar(),
            &borrows(&["AAA"]),
            &sessions(&[2]),
            vec![
                trade("AAA", Side::Sell, 10.0, 50.0, 49.49, 2, 0),
                trade("BBB", Side::Sell, 0.5, 50.0, 49.99, 2, 1),
            ],
        )
        .unwrap();
        // The short sells at $49.99 and covers at $49.49: 10 x $0.50 = $5 on $20,000; the refused half-share
        // short contributes no gain.
        let gains = booked.gains();
        assert_eq!(gains.len(), 1);
        let (gained_at, name, gain) = &gains[0];
        assert_eq!((*gained_at, name.as_str()), (at(2, 0), "AAA"));
        assert!((gain.unwrap() - 5.0 / 20_000.0).abs() < 1e-15);
    }

    /// A purchase on a name-session no snapshot covers, with no short beside it, assumes no borrow state and is
    /// journaled as unknown rather than read; a gaining short beside it puts its name-session, purchase included, in
    /// the unborrowable state at the conservative bound.
    #[test]
    fn test_a_purchase_alone_on_an_unknown_borrow_is_booked_unknown() {
        let unknown = Borrows::new(
            BTreeMap::from([(session(3), Snapshot::new(Stamp::Unstamped, BTreeMap::new()))]),
            BracketBound::Conservative,
        )
        .unwrap();
        let booked = book(
            &terms(free()),
            &calendar(),
            &unknown,
            &sessions(&[2]),
            vec![
                trade("AAA", Side::Buy, 1.0, 50.0, 51.0, 2, 0),
                trade("BBB", Side::Buy, 1.0, 50.0, 51.0, 2, 0),
                trade("BBB", Side::Sell, 1.0, 50.0, 49.0, 2, 10),
            ],
        )
        .unwrap();
        assert_eq!(
            booked
                .bookings()
                .iter()
                .map(Booking::borrow)
                .collect::<Vec<_>>(),
            [
                BorrowState::Unknown,
                BorrowState::AssumedUnavailable,
                BorrowState::AssumedUnavailable
            ]
        );
    }

    /// A refusal for the daily loss limit depends on the trades booked before it, so it binds the room; one in the
    /// flat window does not.
    #[test]
    fn test_the_daily_loss_limit_binds_the_room_and_the_flat_window_does_not() {
        let limits = Limits::new(
            Cash::from_units(40_000 * DOLLAR),
            Cash::from_units(5_000 * DOLLAR),
            Cash::from_units(50 * DOLLAR),
            Cash::from_units(100_000 * DOLLAR),
            TimeDelta::minutes(10),
        )
        .unwrap();
        let tight = Terms::new(
            Cash::from_units(20_000 * DOLLAR),
            limits,
            Leverage::new(NonZeroU8::new(2).unwrap()),
            free(),
        );
        // Buy 10 at the $50.01 ask and sell at $40, a $100.10 loss, past the $50 limit before BBB enters.
        let booked = book(
            &tight,
            &calendar(),
            &borrows(&[]),
            &sessions(&[2]),
            vec![
                trade("AAA", Side::Buy, 10.0, 50.0, 40.0, 2, 0),
                trade("BBB", Side::Buy, 1.0, 50.0, 51.0, 2, 10),
            ],
        )
        .unwrap();
        assert_eq!(
            booked.bookings()[1].outcome(),
            &Outcome::Refused {
                cause: RefusalCause::NoRoom {
                    binding: Binding::Flat(Flat::LossLimit {
                        loss: Cash::from_units(100_100_000_000_000)
                    })
                }
            }
        );
        assert!(booked.room_bound());
        // 15:55 Eastern is inside the ten-minute flat window, which refuses the entry whatever came before it.
        let late = book(
            &terms(free()),
            &calendar(),
            &borrows(&[]),
            &sessions(&[2]),
            vec![trade("AAA", Side::Buy, 1.0, 50.0, 51.0, 2, 355)],
        )
        .unwrap();
        assert!(matches!(
            late.bookings()[0].outcome(),
            Outcome::Refused {
                cause: RefusalCause::NoRoom {
                    binding: Binding::Flat(Flat::OutsideTradingWindow { .. })
                }
            }
        ));
        assert!(!late.room_bound());
    }

    /// Equity after booking `trades` on session 2 at each bound with every borrow unknown, with the borrow state each
    /// bound booked the first trade under, and under AAA read as borrowable and as not.
    fn bracketed(trades: Vec<Trade>) -> ([(i128, BorrowState); 2], [i128; 2]) {
        let equity = |borrows: &Borrows| {
            let booked = book(
                &terms(free()),
                &calendar(),
                borrows,
                &sessions(&[2]),
                trades.clone(),
            )
            .unwrap();
            assert!(!booked.room_bound());
            (
                booked.ledger().session_opening().units(),
                booked.bookings()[0].borrow(),
            )
        };
        let unknown = Borrows::new(
            BTreeMap::from([(session(3), Snapshot::new(Stamp::Unstamped, BTreeMap::new()))]),
            BracketBound::Conservative,
        )
        .unwrap();
        (
            [
                equity(&unknown),
                equity(&unknown.clone().bounded(BracketBound::Optimistic)),
            ],
            [equity(&borrows(&["AAA"])).0, equity(&borrows(&[])).0],
        )
    }

    /// A gaining short on an unknown borrow blocks a buy that gains more: refusing the short alone, trade by trade,
    /// would book the larger gain at the conservative bound, above the arm where the name is borrowable; the
    /// name-session is booked in the state that nets less instead.
    #[test]
    fn test_a_gaining_short_that_blocks_a_larger_gain_is_booked_borrowable_at_the_conservative_bound()
     {
        // Short 1 at the $49.59 bid covering at $10.00, $39.59; buy 3 at the $10.01 ask selling at $92.22, $246.63,
        // refused while the short is held.
        let ([low, high], [borrowable, unborrowable]) = bracketed(vec![
            trade("AAA", Side::Buy, 3.0, 10.0, 92.22, 2, 8),
            trade("AAA", Side::Sell, 1.0, 49.60, 10.0, 2, 4),
        ]);
        assert_eq!(
            (low, high),
            (
                (20_039_590_000_000_000, BorrowState::AssumedAvailable),
                (20_246_630_000_000_000, BorrowState::AssumedUnavailable)
            )
        );
        assert_eq!((borrowable, unborrowable), (low.0, high.0));
    }

    /// The mirror: a losing short blocks a buy that loses more, so refusing the short alone would book the larger
    /// loss at the optimistic bound, below the arm where the name is borrowable.
    #[test]
    fn test_a_losing_short_that_blocks_a_larger_loss_is_booked_borrowable_at_the_optimistic_bound()
    {
        // Short 1 at the $50.00 bid covering at $60.00, -$10; buy 3 at the $92.22 ask selling at $10.00, -$246.66.
        let ([low, high], [borrowable, unborrowable]) = bracketed(vec![
            trade("AAA", Side::Buy, 3.0, 92.21, 10.0, 2, 8),
            trade("AAA", Side::Sell, 1.0, 50.01, 60.0, 2, 4),
        ]);
        assert_eq!(
            (low, high),
            (
                (19_753_340_000_000_000, BorrowState::AssumedUnavailable),
                (19_990_000_000_000_000, BorrowState::AssumedAvailable)
            )
        );
        assert_eq!((unborrowable, borrowable), (low.0, high.0));
    }

    /// One drivable trade: a name, a side, whole shares, entry and exit dollars and a minute offset.
    fn any_trade() -> impl Strategy<Value = (usize, bool, u64, f64, f64, i64)> {
        (
            0_usize..3,
            any::<bool>(),
            1_u64..80,
            10.0_f64..100.0,
            10.0_f64..100.0,
            0_i64..60,
        )
    }

    proptest! {
        /// The bracket's claim: with a ledger whose room never binds, the session net of every assignment of the
        /// unknown borrows, each name-session borrowable or not, is at least the conservative booking of the same
        /// trades with every borrow unknown and at most the optimistic one.
        #[test]
        fn test_every_borrow_assignment_lies_inside_the_bracket(
            trades in prop::collection::vec(any_trade(), 0..25),
            borrowable in prop::collection::vec(any::<bool>(), 3),
        ) {
            let built: Vec<Trade> = trades
                .into_iter()
                .map(|(index, buying, whole, entry, exit, minutes)| {
                    let side = match buying {
                        true => Side::Buy,
                        false => Side::Sell,
                    };
                    let (entry, exit) = ((entry * 100.0).round() / 100.0, (exit * 100.0).round() / 100.0);
                    trade(["AAA", "BBB", "CCC"][index], side, whole as f64, entry, exit, 2, minutes)
                })
                .collect();
            let terms = wide_terms(4, free());
            let booked = |borrows: &Borrows| {
                book(&terms, &calendar(), borrows, &sessions(&[2]), built.clone()).unwrap()
            };
            // No snapshot predates the session, so every short's borrow is unknown.
            let unknown = Borrows::new(
                BTreeMap::from([(session(3), Snapshot::new(Stamp::Unstamped, BTreeMap::new()))]),
                BracketBound::Conservative,
            )
            .unwrap();
            let low = booked(&unknown);
            let high = booked(&unknown.clone().bounded(BracketBound::Optimistic));
            let assigned = Borrows::new(
                BTreeMap::from([(
                    session(1),
                    Snapshot::new(
                        Stamp::Unstamped,
                        ["AAA", "BBB", "CCC"]
                            .into_iter()
                            .zip(&borrowable)
                            .map(|(name, borrowable)| {
                                let borrow = match borrowable {
                                    true => Borrow::Available,
                                    false => Borrow::Unavailable,
                                };
                                (symbol(name), borrow)
                            })
                            .collect(),
                    ),
                )]),
                BracketBound::Conservative,
            )
            .unwrap();
            let actual = booked(&assigned);
            prop_assume!(!low.room_bound() && !high.room_bound() && !actual.room_bound());
            let equity = |booked: &Booked| booked.ledger().session_opening().units();
            prop_assert!(equity(&low) <= equity(&actual), "{} > {}", equity(&low), equity(&actual));
            prop_assert!(equity(&actual) <= equity(&high), "{} > {}", equity(&actual), equity(&high));
        }

        /// The sum of every taken trade's net is exactly the final equity over the opening, whatever was trimmed
        /// or refused, so a booked arm's reading is its own trades' and nothing else's.
        #[test]
        fn test_taken_nets_sum_to_the_equity_change(
            trades in prop::collection::vec(any_trade(), 0..25),
        ) {
            let built: Vec<Trade> = trades
                .into_iter()
                .map(|(index, buying, whole, entry, exit, minutes)| {
                    let side = match buying {
                        true => Side::Buy,
                        false => Side::Sell,
                    };
                    let (entry, exit) = ((entry * 100.0).round() / 100.0, (exit * 100.0).round() / 100.0);
                    trade(
                        ["AAA", "BBB", "CCC"][index],
                        side,
                        whole as f64,
                        entry,
                        exit,
                        2,
                        minutes,
                    )
                })
                .collect();
            let booked = book(
                &terms(free()),
                &calendar(),
                &borrows(&["AAA", "BBB", "CCC"]),
                &sessions(&[2]),
                built,
            )
            .unwrap();
            let total: i128 = booked
                .bookings()
                .iter()
                .filter_map(|booking| match booking.outcome() {
                    Outcome::Taken { net, .. } => Some(net.units()),
                    Outcome::Refused { .. } => None,
                })
                .sum();
            prop_assert_eq!(
                total,
                booked.ledger().session_opening().units() - 20_000 * DOLLAR
            );
            prop_assert!(booked.ledger().book().positions().is_empty());
        }
    }

    /// Terms with every dollar limit wide, so only `leverage` binds.
    fn wide_terms(leverage: u8, fees: FeeRegime) -> Terms {
        let wide = Cash::from_units(1_000_000 * DOLLAR);
        let limits = Limits::new(wide, wide, wide, wide, TimeDelta::minutes(10)).unwrap();
        Terms::new(
            Cash::from_units(20_000 * DOLLAR),
            limits,
            Leverage::new(NonZeroU8::new(leverage).unwrap()),
            fees,
        )
    }

    /// The room is read before fees, so an entry sized to it can breach buying power by its own fee; the entry is
    /// resized to the largest size whose exposure fits equity net of that fee, exactly.
    #[test]
    fn test_an_entry_at_the_buying_power_edge_is_resized_for_its_fee() {
        // A one-cent commission a share and nothing else.
        let schedule = PassThroughSchedule::new(
            PerShare::from_millionths(10_000).unwrap(),
            PerShare::ZERO,
            PerShare::ZERO,
        )
        .unwrap();
        let fees = FeeRegime::PassThrough {
            regulatory: RegulatoryFees::new(Dollars::from_millionths(0), PerShare::ZERO).unwrap(),
            schedule,
        };
        let booked = book(
            &wide_terms(1, fees),
            &calendar(),
            &borrows(&[]),
            &sessions(&[2]),
            vec![trade("AAA", Side::Buy, 400.0, 50.0, 50.01, 2, 0)],
        )
        .unwrap();
        match booked.bookings()[0].outcome() {
            Outcome::Taken {
                shares, trimmed, ..
            } => {
                // floor(20,000e12 / (50,010,000 ticks + 10,000 fee)) millionths of a share.
                assert_eq!(shares.units(), 399_840_063);
                assert_eq!(
                    *trimmed,
                    Some(Trimmed::Room(Binding::Bound(Bound::BuyingPower)))
                );
            }
            Outcome::Refused { cause } => panic!("{cause}"),
        }
    }

    /// Two entries at one instant are funded by name, not by the order the walk collected them.
    #[test]
    fn test_entries_at_one_instant_are_funded_by_name_whatever_their_order() {
        // $20,000 of buying power against two $15,003 buys: the first funded is whole, the second trimmed to the room.
        let booked = book(
            &wide_terms(1, free()),
            &calendar(),
            &borrows(&[]),
            &sessions(&[2]),
            vec![
                trade("BBB", Side::Buy, 300.0, 50.0, 50.01, 2, 0),
                trade("AAA", Side::Buy, 300.0, 50.0, 50.01, 2, 0),
            ],
        )
        .unwrap();
        let funded: Vec<(&str, u64, Option<Trimmed>)> = booked
            .bookings()
            .iter()
            .map(|booking| match booking.outcome() {
                Outcome::Taken {
                    shares, trimmed, ..
                } => (booking.trade().symbol().as_str(), shares.units(), *trimmed),
                Outcome::Refused { cause } => panic!("{cause}"),
            })
            .collect();
        assert_eq!(
            funded,
            [
                (
                    "BBB",
                    99_920_015,
                    Some(Trimmed::Room(Binding::Bound(Bound::BuyingPower)))
                ),
                ("AAA", 300_000_000, None),
            ]
        );
    }

    /// A refused entry's and a skipped exit's prices are still observations of the tape, so they update the marks
    /// later risk checks value other holdings at.
    #[test]
    fn test_a_refused_trades_prices_still_mark_the_name() {
        // The long holds from minute 0 to minute 50, so both later entries meet it on the book.
        let held = trade("AAA", Side::Buy, 90.0, 50.0, 50.01, 2, 0);
        let held = Trade::new(
            held.symbol().clone(),
            held.side(),
            held.shares(),
            held.entered_at(),
            held.entered(),
            at(2, 50),
            held.exit(),
            ExitCause::Horizon,
        )
        .unwrap();
        let booked = book(
            &wide_terms(2, free()),
            &calendar(),
            &borrows(&["AAA"]),
            &sessions(&[2]),
            vec![
                held,
                // Opposes the long, so it is refused; its $39.99 entry and $39.00 exit still mark AAA.
                trade("AAA", Side::Sell, 10.0, 40.0, 39.0, 2, 2),
                trade("BBB", Side::Buy, 800.0, 50.0, 50.01, 2, 20),
            ],
        )
        .unwrap();
        let (taken, trimmed, refused) = booked.counts();
        assert_eq!((taken, trimmed, refused), (2, 1, 1));
        match booked.bookings()[2].outcome() {
            Outcome::Taken {
                shares, trimmed, ..
            } => {
                // With AAA marked at the observed $39, equity is $19,009.10: twice that less the $3,510 gross
                // leaves $34,508.20 of buying power at the $50.01 ask.
                assert_eq!(shares.units(), 690_025_994);
                assert_eq!(
                    *trimmed,
                    Some(Trimmed::Room(Binding::Bound(Bound::BuyingPower)))
                );
            }
            Outcome::Refused { cause } => panic!("{cause}"),
        }
    }

    /// An exit after the session's close would report a holding past the close as a flat session, so it refuses
    /// the booking; a trade on a day the calendar does not trade is refused the same way.
    #[test]
    fn test_an_exit_past_the_close_refuses_the_booking() {
        let built = trade("AAA", Side::Buy, 1.0, 50.0, 50.01, 2, 0);
        let late = Trade::new(
            built.symbol().clone(),
            built.side(),
            built.shares(),
            built.entered_at(),
            built.entered(),
            // 370 minutes after 10:00 Eastern is 16:10, past the 16:00 close.
            at(2, 370),
            built.exit(),
            ExitCause::Horizon,
        )
        .unwrap();
        assert_eq!(
            book(
                &terms(free()),
                &calendar(),
                &borrows(&[]),
                &sessions(&[2]),
                vec![late],
            ),
            Err(BookingError::ExitPastClose {
                symbol: symbol("AAA"),
                exited_at: at(2, 370),
                close: at(2, 360),
            })
        );
        assert_eq!(
            book(
                &terms(free()),
                &calendar(),
                &borrows(&[]),
                &sessions(&[7]),
                vec![trade("AAA", Side::Buy, 1.0, 50.0, 50.01, 7, 0)],
            ),
            Err(BookingError::NotTradingDay {
                session: session(7)
            })
        );
    }

    /// A rested fill is charged adding liquidity, a crossed one removing, and a rebate past the fee books as free
    /// rather than as a credit.
    #[test]
    fn test_a_rebate_past_the_fee_books_as_free() {
        assert_eq!(liquidity(How::RestFilled), Liquidity::Adding);
        assert_eq!(liquidity(How::Crossed), Liquidity::Removing);
        assert_eq!(liquidity(How::RestThenCrossed), Liquidity::Removing);
        let credit = PerShare::from_millionths(-500).unwrap();
        assert_eq!(
            fee_units(credit, Shares::whole(100).unwrap()),
            DollarVolume::from_units(0)
        );
        let charge = PerShare::from_millionths(500).unwrap();
        assert_eq!(
            fee_units(charge, Shares::whole(100).unwrap()),
            DollarVolume::from_units(500 * 100 * u128::from(SHARE_SCALE))
        );
    }
}
