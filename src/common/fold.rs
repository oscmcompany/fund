//! The event fold: one session's members' quote updates, prints and venue books folded in `known_at` order, emitting
//! each scheduled read with the state as it stood at the read's instant, whichever clocks arrived between the events.

pub mod arrival;
pub mod context;
pub mod decay;
pub mod depth;
pub mod event;
pub mod halt;
pub mod lettered;
pub mod lookback;
pub mod market;
pub mod name;
pub mod order;
pub mod print;
pub mod read;
pub mod timing;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use chrono::{DateTime, Utc};

use self::context::SessionContext;
use self::event::{DepthUpdate, EventNumber, HaltUpdate, PrintUpdate, QuoteUpdate};
use self::halt::{FoldHalts, HaltSignal, HaltState};
use self::market::{MarketFlow, MarketSet};
use self::name::{InvalidQuote, NameState, Surroundings};
use self::read::{IndexName, Read};
use self::timing::{EmptyWindow, PointInTime, last_read};
use crate::common::market::{DollarVolume, Symbol};
use crate::common::order::{DecisionQuote, QuoteAbsence};
use crate::common::time::SessionDate;
use crate::common::time::calendar::TradingSession;

/// One input to the fold; time itself arrives as `Clock`.
#[derive(Debug, Clone, PartialEq)]
pub enum FoldEvent {
    Quote(QuoteUpdate),
    Print(PrintUpdate),
    Depth(DepthUpdate),
    /// A name's trading pausing or resuming; it moves no touch.
    Halt(HaltUpdate),
    Clock(DateTime<Utc>),
}

/// The names a fold accepts: the declared traded names, which alone are read, each with its session's context, the
/// market names whose prints market flow sums, the index names, and names watched only for the quote in force.
#[derive(Debug, Clone, PartialEq)]
pub struct Members {
    traded: BTreeMap<Symbol, SessionContext>,
    market: MarketSet,
    indexes: [Symbol; 2],
    watched: BTreeSet<Symbol>,
}

impl Members {
    /// Each context keyed by the name it was built for, so a context can sit under no other name.
    pub fn new(traded: impl IntoIterator<Item = SessionContext>, market: MarketSet) -> Self {
        Self {
            traded: traded
                .into_iter()
                .map(|context| (context.symbol().clone(), context))
                .collect(),
            market,
            indexes: [IndexName::Spy.symbol(), IndexName::Qqq.symbol()],
            watched: BTreeSet::new(),
        }
    }

    /// These members also folding `watched`'s events for each name's quote in force, never reading them.
    pub fn watching(mut self, watched: BTreeSet<Symbol>) -> Self {
        self.watched = watched;
        self
    }

    /// The declared traded names, the only ones read.
    pub fn traded(&self) -> impl Iterator<Item = &Symbol> {
        self.traded.keys()
    }

    /// The names folded only for their quote in force, never read.
    pub fn watched(&self) -> &BTreeSet<Symbol> {
        &self.watched
    }

    /// Every name the fold accepts: the traded, market, index and watched names, a name in two of them given twice.
    pub fn names(&self) -> impl Iterator<Item = &Symbol> {
        self.traded
            .keys()
            .chain(self.market.iter())
            .chain(&self.indexes)
            .chain(&self.watched)
    }

    fn holds(&self, symbol: &Symbol) -> bool {
        self.traded.contains_key(symbol)
            || self.market.contains(symbol)
            || self.indexes.contains(symbol)
            || self.watched.contains(symbol)
    }
}

/// Whether an event known before the open is folded: a venue's book then is what its flow since the open is read
/// against, and a pause or resumption within the pre-open halt window is the halt state a name opens in, while a quote
/// or print then is outside the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Opening {
    Refused,
    HaltWindow,
    Kept,
}

impl Opening {
    fn of(event: &FoldEvent) -> Self {
        match event {
            FoldEvent::Depth(_) | FoldEvent::Clock(_) => Self::Kept,
            FoldEvent::Halt(_) => Self::HaltWindow,
            FoldEvent::Quote(_) | FoldEvent::Print(_) => Self::Refused,
        }
    }

    /// Why an event of this kind known at `known_at` is refused as before a session opening at `open`, with pre-open
    /// pauses kept from `pause_window_start` onward, if it is.
    fn refuses(
        self,
        known_at: DateTime<Utc>,
        open: DateTime<Utc>,
        pause_window_start: DateTime<Utc>,
    ) -> Option<BeforeOpen> {
        match (self, known_at < open) {
            (Self::Kept | Self::HaltWindow | Self::Refused, false) | (Self::Kept, true) => None,
            (Self::HaltWindow, true) => {
                (known_at < pause_window_start).then_some(BeforeOpen::BeforeHaltWindow)
            }
            (Self::Refused, true) => Some(BeforeOpen::OutsideSession),
        }
    }
}

/// Why an event before the open is refused: a pause or resumption before the pause window, or a quote or print.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BeforeOpen {
    BeforeHaltWindow,
    OutsideSession,
}

/// Whether the fold refuses `event`, known at `known_at`, as before a session opening at `open` whose pre-open pauses
/// start at `pause_window_start`.
pub fn refused_before_open(
    event: &FoldEvent,
    known_at: DateTime<Utc>,
    open: DateTime<Utc>,
    pause_window_start: DateTime<Utc>,
) -> bool {
    Opening::of(event)
        .refuses(known_at, open, pause_window_start)
        .is_some()
}

/// Whether the fold refuses `event`, known at `known_at`, as outside a session opening at `open` whatever its pause
/// window: a quote or print before the open, never a pause or resumption.
pub fn refused_outside_session_before_open(
    event: &FoldEvent,
    known_at: DateTime<Utc>,
    open: DateTime<Utc>,
) -> bool {
    // A window opened at the earliest instant refuses no pause, leaving only the session's own refusal.
    match Opening::of(event).refuses(known_at, open, DateTime::<Utc>::MIN_UTC) {
        Some(BeforeOpen::OutsideSession) => true,
        Some(BeforeOpen::BeforeHaltWindow) | None => false,
    }
}

/// A read waiting for its instant.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DueRead {
    symbol: Symbol,
    quote: EventNumber,
    at: DateTime<Utc>,
}

/// Why a fold was not opened.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OpenRefusal {
    #[error(transparent)]
    EmptyEntryWindow(#[from] EmptyWindow),
    #[error("{symbol}'s context was built for {built_for}, not the session {session}")]
    ContextOfAnotherSession {
        symbol: Symbol,
        built_for: SessionDate,
        session: SessionDate,
    },
    #[error("the market set was selected for {selected_for}, not the session {session}")]
    MarketOfAnotherSession {
        selected_for: SessionDate,
        session: SessionDate,
    },
}

/// Why an event was not folded; a refused event leaves the fold as it was.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FoldRefusal {
    #[error("known at {known_at}, before {folded_through} already folded")]
    OutOfOrder {
        folded_through: DateTime<Utc>,
        known_at: DateTime<Utc>,
    },
    #[error("{symbol} is not a member")]
    NotAMember { symbol: Symbol },
    #[error("known at {known_at}, outside the session from {open} to {close}")]
    OutsideSession {
        known_at: DateTime<Utc>,
        open: DateTime<Utc>,
        close: DateTime<Utc>,
    },
    #[error("a pause or resumption known at {known_at}, before the halt window opening at {opens}")]
    BeforeHaltWindow {
        known_at: DateTime<Utc>,
        opens: DateTime<Utc>,
    },
}

/// What `apply` did with an event it folded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Applied {
    /// A clock, which only releases the reads due at or before it.
    Clock,
    /// A print, folded into its name's state; a print never schedules a read.
    Print,
    /// A traded name's venue book, folded into its name's depth; depth never schedules a read.
    Depth,
    /// A name's halt or resumption, which moves its halt state and schedules no read.
    Halt,
    /// A traded name's valid update whose read falls due at `at`, taking over any read of the name at that instant.
    Scheduled {
        at: DateTime<Utc>,
    },
    Unread(Unread),
}

/// Why a folded update scheduled no read, with the class or instants that decided it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unread {
    /// One-sided or crossed, so no valid quote keys a read.
    InvalidQuote(InvalidQuote),
    /// An index or market name, folded for its state and never read.
    NotTraded,
    /// Known before the entry window's `start`, or read at or after its `end`.
    OutsideEntryWindow {
        known_at: DateTime<Utc>,
        at: DateTime<Utc>,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    },
    /// Its read would fall after the session's last read.
    AfterLastRead {
        at: DateTime<Utc>,
        last_read: DateTime<Utc>,
    },
    /// Its read would fall at or before a read already emitted, as a late event's can live.
    AlreadyReleased {
        at: DateTime<Utc>,
        released_through: DateTime<Utc>,
    },
}

/// Why a read off the schedule was not taken.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ReadRefusal {
    #[error("a read at {at} precedes {folded_through} already folded")]
    BeforeFolded {
        folded_through: DateTime<Utc>,
        at: DateTime<Utc>,
    },
    #[error("{symbol} is not a traded member")]
    NotTraded { symbol: Symbol },
    #[error("{symbol} has held no valid quote")]
    NoQuoteYet { symbol: Symbol },
    /// A scheduled read of the name's latest valid update at the instant would not have been taken.
    #[error("a scheduled read would not be taken: {0:?}")]
    Unscheduled(Unread),
}

/// The whole session's fold: every member's state and the reads not yet due.
#[derive(Debug, Clone, PartialEq)]
pub struct EventFold {
    point_in_time: PointInTime,
    halts: FoldHalts,
    hours: (DateTime<Utc>, DateTime<Utc>),
    /// Pre-open pauses stamped before this instant are refused: the run's first subscription, or session midnight
    /// with no run.
    pause_window_start: DateTime<Utc>,
    entry_window: (DateTime<Utc>, DateTime<Utc>),
    members: Members,
    names: BTreeMap<Symbol, NameState>,
    market: MarketFlow,
    /// In instant order, since every read is its update's instant plus one constant delay.
    due: VecDeque<DueRead>,
    folded_through: Option<DateTime<Utc>>,
    /// The latest instant a read was emitted at, which no read scheduled after may fall at or before.
    released_through: Option<DateTime<Utc>>,
}

impl EventFold {
    /// A fold of `session` reading halts under `halts` with no journaled run, keeping pre-open pauses from
    /// `TradingSession::unjournaled_pause_window_start`, refusing an empty entry window on the session, a context built
    /// for another session, or a market set selected for another session.
    pub fn open(
        session: &TradingSession,
        point_in_time: PointInTime,
        members: Members,
        halts: impl Into<FoldHalts>,
    ) -> Result<Self, OpenRefusal> {
        Self::open_from(
            session,
            point_in_time,
            members,
            halts,
            session.unjournaled_pause_window_start(),
        )
    }

    /// As `open`, keeping pre-open pauses from `pause_window_start` onward (such as a live stream's subscribe instant).
    pub fn open_from(
        session: &TradingSession,
        point_in_time: PointInTime,
        members: Members,
        halts: impl Into<FoldHalts>,
        pause_window_start: DateTime<Utc>,
    ) -> Result<Self, OpenRefusal> {
        let halts = halts.into();
        let (open, close) = session.hours();
        let entry_window = point_in_time.instants(session)?;
        let date = session.date();
        members
            .traded
            .iter()
            .find(|(_, context)| context.session() != date)
            .map(|(symbol, context)| OpenRefusal::ContextOfAnotherSession {
                symbol: symbol.clone(),
                built_for: context.session(),
                session: date,
            })
            .map_or(Ok(()), Err)?;
        let selected_for = members.market.session();
        if selected_for != date {
            return Err(OpenRefusal::MarketOfAnotherSession {
                selected_for,
                session: date,
            });
        }
        Ok(Self {
            point_in_time,
            halts,
            hours: (open, close),
            pause_window_start,
            entry_window,
            members,
            names: BTreeMap::new(),
            market: MarketFlow::default(),
            due: VecDeque::new(),
            folded_through: None,
            released_through: None,
        })
    }

    pub fn pause_window_start(&self) -> DateTime<Utc> {
        self.pause_window_start
    }

    /// Sets the start of the pre-open pause window once a live stream first subscribes, the one place it is held.
    pub fn set_pause_window_start(&mut self, start: DateTime<Utc>) {
        self.pause_window_start = start;
    }

    pub fn point_in_time(&self) -> PointInTime {
        self.point_in_time
    }

    /// The session's open and close, which the fold's reads fall between.
    pub fn hours(&self) -> (DateTime<Utc>, DateTime<Utc>) {
        self.hours
    }

    pub fn halts(&self) -> FoldHalts {
        self.halts
    }

    pub fn members(&self) -> &Members {
        &self.members
    }

    /// Every name the fold accepts, a name in two kinds of member given twice.
    pub fn names(&self) -> impl Iterator<Item = &Symbol> {
        self.members.names()
    }

    /// Emits each read due strictly before the event's `known_at` (or, for a `Clock`, at or before its instant), then
    /// folds the event, returning whether its read was scheduled or the `Unread` cause it was not.
    pub fn apply(
        &mut self,
        event: &FoldEvent,
        mut emit: impl FnMut(Read),
    ) -> Result<Applied, FoldRefusal> {
        match event {
            FoldEvent::Clock(now) => {
                self.release(|due| due <= *now, &mut emit);
                Ok(Applied::Clock)
            }
            FoldEvent::Quote(update) => {
                self.admit(
                    update.known_at(),
                    update.symbol(),
                    Opening::of(event),
                    &mut emit,
                )?;
                Ok(self.fold_quote(update))
            }
            FoldEvent::Halt(update) => {
                self.admit(
                    update.known_at(),
                    update.symbol(),
                    Opening::of(event),
                    &mut emit,
                )?;
                let open = self.hours.0;
                self.names
                    .entry(update.symbol().clone())
                    .or_default()
                    .halt_mut()
                    .halt(update.known_at(), open, update.halt());
                Ok(Applied::Halt)
            }
            FoldEvent::Depth(update) => {
                self.admit(
                    update.known_at(),
                    update.symbol(),
                    Opening::of(event),
                    &mut emit,
                )?;
                if !self.members.traded.contains_key(update.symbol()) {
                    return Ok(Applied::Unread(Unread::NotTraded));
                }
                self.names
                    .entry(update.symbol().clone())
                    .or_default()
                    .apply_depth(update, self.hours.0);
                Ok(Applied::Depth)
            }
            FoldEvent::Print(print) => {
                self.admit(
                    print.known_at(),
                    print.symbol(),
                    Opening::of(event),
                    &mut emit,
                )?;
                let name = self.names.entry(print.symbol().clone()).or_default();
                let side = name.apply_print(print);
                name.halt_mut().printed(print.known_at(), self.halts);
                if self.members.market.contains(print.symbol()) {
                    let dollars = DollarVolume::of(print.price(), print.shares());
                    self.market.add(print.known_at(), side, dollars);
                }
                Ok(Applied::Print)
            }
        }
    }

    /// Refuses an event the fold cannot take, and otherwise releases the reads due before it and marks it folded.
    fn admit(
        &mut self,
        known_at: DateTime<Utc>,
        symbol: &Symbol,
        opening: Opening,
        emit: &mut impl FnMut(Read),
    ) -> Result<(), FoldRefusal> {
        let (open, close) = self.hours;
        if let Some(folded_through) = self.folded_through.filter(|folded| known_at < *folded) {
            return Err(FoldRefusal::OutOfOrder {
                folded_through,
                known_at,
            });
        }
        if !self.members.holds(symbol) {
            return Err(FoldRefusal::NotAMember {
                symbol: symbol.clone(),
            });
        }
        match opening.refuses(known_at, open, self.pause_window_start) {
            Some(BeforeOpen::BeforeHaltWindow) => {
                return Err(FoldRefusal::BeforeHaltWindow {
                    known_at,
                    opens: self.pause_window_start,
                });
            }
            Some(BeforeOpen::OutsideSession) => {
                return Err(FoldRefusal::OutsideSession {
                    known_at,
                    open,
                    close,
                });
            }
            None => {}
        }
        if known_at >= close {
            return Err(FoldRefusal::OutsideSession {
                known_at,
                open,
                close,
            });
        }
        self.release(|due| due < known_at, emit);
        self.folded_through = Some(known_at);
        Ok(())
    }

    fn fold_quote(&mut self, update: &QuoteUpdate) -> Applied {
        let (known_at, symbol) = (update.known_at(), update.symbol());
        let name = self.names.entry(symbol.clone()).or_default();
        let number = name.apply(update);
        // A valid quote is a firm two-sided one, the only kind that ends a halt or a silence.
        if number.is_ok() {
            name.halt_mut().firm_quote(known_at, self.halts);
        }
        let at = known_at + self.point_in_time.read_delay().duration();
        match (number, self.unread(symbol, known_at, at)) {
            (Err(cause), _) => Applied::Unread(Unread::InvalidQuote(cause)),
            (Ok(_), Some(unread)) => Applied::Unread(unread),
            (Ok(number), None) => {
                self.schedule(symbol, number, at);
                Applied::Scheduled { at }
            }
        }
    }

    /// Why a valid update known at `known_at` would not be read at `at`, or `None` where it would.
    fn unread(
        &self,
        symbol: &Symbol,
        known_at: DateTime<Utc>,
        at: DateTime<Utc>,
    ) -> Option<Unread> {
        let (_, close) = self.hours;
        let (start, end) = self.entry_window;
        let last_read = last_read(close);
        if !self.members.traded.contains_key(symbol) {
            return Some(Unread::NotTraded);
        }
        if known_at < start || at >= end {
            return Some(Unread::OutsideEntryWindow {
                known_at,
                at,
                start,
                end,
            });
        }
        if at > last_read {
            return Some(Unread::AfterLastRead { at, last_read });
        }
        self.released_through
            .filter(|released| at <= *released)
            .map(|released_through| Unread::AlreadyReleased {
                at,
                released_through,
            })
    }

    /// One read per name and instant: a later update at the instant takes over the scheduled read.
    fn schedule(&mut self, symbol: &Symbol, quote: EventNumber, at: DateTime<Utc>) {
        let same_instant = self
            .due
            .iter_mut()
            .rev()
            .take_while(|due| due.at == at)
            .find(|due| due.symbol == *symbol);
        match same_instant {
            Some(due) => due.quote = quote,
            None => self.due.push_back(DueRead {
                symbol: symbol.clone(),
                quote,
                at,
            }),
        }
    }

    /// What a read of any name takes from beyond it.
    fn surroundings(&self) -> Surroundings<'_> {
        let [spy, qqq] = &self.members.indexes;
        Surroundings {
            hours: self.hours,
            spy: self.names.get(spy),
            qqq: self.names.get(qqq),
            market: &self.market,
        }
    }

    fn release(&mut self, is_due: impl Fn(DateTime<Utc>) -> bool, emit: &mut impl FnMut(Read)) {
        while let Some(due) = self.due.pop_front_if(|due| is_due(due.at)) {
            self.released_through = Some(due.at);
            let name = &self.names[&due.symbol];
            let features = name
                .features(
                    due.at,
                    &self.members.traded[&due.symbol],
                    &self.surroundings(),
                )
                .expect("a read is scheduled only from a valid quote");
            emit(Read::new(
                due.symbol,
                due.quote,
                due.at,
                name.touch(),
                features,
                name.halt().at(due.at, self.halts),
            ));
        }
    }

    /// The instant the next scheduled read falls due, so the live interpreter knows when to send a `Clock`.
    pub fn next_due(&self) -> Option<DateTime<Utc>> {
        self.due.front().map(|due| due.at)
    }

    /// The latest instant a read was emitted at; an event known at or before it arrived after that read was taken.
    pub fn released_through(&self) -> Option<DateTime<Utc>> {
        self.released_through
    }

    /// The latest instant folded, which an event's `known_at` may not precede.
    pub fn folded_through(&self) -> Option<DateTime<Utc>> {
        self.folded_through
    }

    /// The quote a decision holds for any member at the state folded so far; unquoted before its first quote.
    pub fn touch(&self, symbol: &Symbol) -> DecisionQuote {
        self.names.get(symbol).map_or(
            DecisionQuote::Unquoted {
                cause: QuoteAbsence::NoneFolded,
            },
            NameState::touch,
        )
    }

    /// The session's mean relative spread in basis points of any folded name, traded or only watched, or `None`
    /// before its first valid quote.
    pub fn mean_spread(&self, symbol: &Symbol) -> Option<f64> {
        self.names.get(symbol).and_then(NameState::mean_spread)
    }

    /// Each folded name its conditions or silence hold halted at `at`, with what holds it.
    pub fn halted(&self, at: DateTime<Utc>) -> BTreeMap<Symbol, HaltSignal> {
        self.names
            .iter()
            .filter_map(|(symbol, name)| match name.halt().at(at, self.halts) {
                HaltState::Halted(signal) => Some((symbol.clone(), signal)),
                HaltState::Trading => None,
            })
            .collect()
    }

    /// A traded name's state read at `at`, keyed by its latest valid update, for a read off the schedule.
    pub fn read(&self, symbol: &Symbol, at: DateTime<Utc>) -> Result<Read, ReadRefusal> {
        if let Some(folded_through) = self.folded_through.filter(|folded| at < *folded) {
            return Err(ReadRefusal::BeforeFolded { folded_through, at });
        }
        let Some(context) = self.members.traded.get(symbol) else {
            return Err(ReadRefusal::NotTraded {
                symbol: symbol.clone(),
            });
        };
        let no_quote = || ReadRefusal::NoQuoteYet {
            symbol: symbol.clone(),
        };
        let name = self.names.get(symbol).ok_or_else(no_quote)?;
        let (quote, features) = name
            .latest()
            .zip(name.features(at, context, &self.surroundings()))
            .ok_or_else(no_quote)?;
        Ok(Read::new(
            symbol.clone(),
            quote,
            at,
            name.touch(),
            features,
            name.halt().at(at, self.halts),
        ))
    }

    /// `symbol`'s state read at `at` as `read` takes it, refused where a scheduled read at `at` of the quote setting its
    /// touch would be: outside the entry window or after the session's last read.
    pub fn read_gated(&self, symbol: &Symbol, at: DateTime<Utc>) -> Result<Read, ReadRefusal> {
        let read = self.read(symbol, at)?;
        let known_at = read
            .touch()
            .quoted_at()
            .ok_or_else(|| ReadRefusal::NoQuoteYet {
                symbol: symbol.clone(),
            })?;
        match self.unread(symbol, known_at, at) {
            Some(
                unread @ (Unread::NotTraded
                | Unread::OutsideEntryWindow { .. }
                | Unread::AfterLastRead { .. }
                | Unread::InvalidQuote(_)),
            ) => Err(ReadRefusal::Unscheduled(unread)),
            // A read off the schedule never repeats one released, so only the schedule's own gates refuse it.
            Some(Unread::AlreadyReleased { .. }) | None => Ok(read),
        }
    }

    /// Emits the reads still due and ends the fold.
    pub fn close(mut self, mut emit: impl FnMut(Read)) {
        self.release(|_| true, &mut emit);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::num::NonZeroU16;

    use chrono::{NaiveDate, NaiveTime, TimeDelta, TimeZone};
    use proptest::prelude::*;

    /// Halts read by quote conditions alone, a pause no resumption code closes ending a minute in.
    fn halts() -> HaltRule {
        HaltRule::Conditions {
            unresumed_pause: halt::HaltSpan::new(TimeDelta::seconds(60)).unwrap(),
        }
    }

    use super::context::{SessionContext, weekdays_before};
    use super::decay::HalfLife;
    use super::depth::{DepthFeature, DepthFlow, DepthWindow};
    use super::event::{PrintVenue, QuoteSides};
    use super::halt::{HaltRule, HaltSignal};
    use super::lookback::{PrintWindow, QuoteWindow, SecondsBack, UpdatesBack};
    use super::market::{market_set, market_set_for};
    use super::read::{Feature, FeatureSet, Unmeasured};
    use super::timing::{EntryWindow, Horizon, KnownAtSource, ReadDelay};
    use super::*;
    use crate::common::market::industry::Industry;
    use crate::common::market::order_book::{DepthState, Level, OrderFlow, Sided};
    use crate::common::market::quote_bars::StandingQuote;
    use crate::common::market::state::LastQuote;
    use crate::common::market::trade_bars::{
        ConditionLetter, Eligibility, Tape, Unplaced, UpdateRules,
    };
    use crate::common::market::{Price, Shares};
    use crate::common::order::DecisionQuote;
    use crate::common::storage::Dataset;
    use crate::common::time::SessionDate;

    /// 2026-03-02, 09:30 to 16:00 Eastern, which is 14:30 to 21:00 UTC.
    fn session() -> TradingSession {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let at = |hour| NaiveTime::from_hms_opt(hour, 0, 0).unwrap();
        TradingSession::new(date, at(9) + TimeDelta::minutes(30), at(16)).unwrap()
    }

    fn instant(milliseconds: i64) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::milliseconds(milliseconds)
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// Members trading `traded`, ranked in order and with no daily closes, and summing `market`'s prints.
    fn members(traded: &[&str], market: &[&str]) -> Members {
        let contexts = (1..).zip(traded).map(|(rank, raw)| {
            SessionContext::new(
                &weekdays_before(SessionDate::from_date(
                    NaiveDate::from_ymd_opt(2026, 3, 2).unwrap(),
                )),
                &symbol(raw),
                NonZeroU16::new(rank).unwrap(),
                Industry::Other,
                &BTreeMap::new(),
                &BTreeMap::new(),
            )
            .unwrap()
        });
        Members::new(contexts, market_set(market))
    }

    /// A fold trading AAA and BBB, drawing from the first minute and reading `delay` milliseconds after.
    fn fold(delay: u32) -> EventFold {
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(delay),
            EntryWindow::new(0, 389),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let members = members(&["AAA", "BBB"], &["AAA", "BBB"]);
        EventFold::open(&session(), point_in_time, members, halts()).unwrap()
    }

    /// A fold like `fold` drawing from the first ten minutes, which every generated tape lies inside.
    fn wide_fold(delay: u32) -> EventFold {
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(delay),
            EntryWindow::new(0, 380),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let members = members(&["AAA", "BBB"], &["AAA", "BBB"]);
        EventFold::open(&session(), point_in_time, members, halts()).unwrap()
    }

    fn two_sided(bid_cents: i64, ask_cents: i64, bid_shares: u64, ask_shares: u64) -> QuoteSides {
        QuoteSides::of(
            Some(Price::from_ticks(bid_cents * 10_000).unwrap()),
            Some(Price::from_ticks(ask_cents * 10_000).unwrap()),
            Shares::whole(bid_shares).unwrap(),
            Shares::whole(ask_shares).unwrap(),
        )
    }

    fn crossed(bid_cents: i64, ask_cents: i64) -> QuoteSides {
        two_sided(bid_cents, ask_cents, 1, 1)
    }

    fn quote(raw: &str, milliseconds: i64, sides: QuoteSides) -> FoldEvent {
        let at = instant(milliseconds);
        FoldEvent::Quote(QuoteUpdate::new(symbol(raw), at, at, sides).unwrap())
    }

    /// A print of `raw` at `price_ticks`, eligible to set the session's high and low where `eligible`.
    fn print(
        raw: &str,
        milliseconds: i64,
        price_ticks: i64,
        shares: u64,
        sweep: bool,
        venue: PrintVenue,
        eligible: bool,
    ) -> FoldEvent {
        let rules = UpdateRules {
            volume: true,
            high_low: eligible,
            open_close: true,
        };
        print_of(
            raw,
            milliseconds,
            price_ticks,
            shares,
            sweep,
            venue,
            Eligibility::Resolved(rules),
        )
    }

    fn print_of(
        raw: &str,
        milliseconds: i64,
        price_ticks: i64,
        shares: u64,
        sweep: bool,
        venue: PrintVenue,
        eligibility: Eligibility,
    ) -> FoldEvent {
        let at = instant(milliseconds);
        FoldEvent::Print(
            PrintUpdate::new(
                symbol(raw),
                at,
                at,
                Price::from_ticks(price_ticks).unwrap(),
                Shares::whole(shares).unwrap(),
                sweep,
                venue,
                eligibility,
            )
            .unwrap(),
        )
    }

    fn run(mut fold: EventFold, events: &[FoldEvent]) -> (EventFold, Vec<Read>) {
        let mut reads = Vec::new();
        for event in events {
            fold.apply(event, |read| reads.push(read)).unwrap();
        }
        (fold, reads)
    }

    fn closed(fold: EventFold, events: &[FoldEvent]) -> Vec<Read> {
        let (fold, mut reads) = run(fold, events);
        fold.close(|read| reads.push(read));
        reads
    }

    fn assert_near(read: &Read, feature: Feature, expected: f64) {
        let value = read.features().get(feature).unwrap();
        assert!(
            (value - expected).abs() <= 1e-9 * expected.abs().max(1.0),
            "{feature:?}: {value} against {expected}"
        );
    }

    #[test]
    fn test_a_read_holds_the_quote_features_of_its_instant() {
        let events = [
            quote("AAA", 0, two_sided(1000, 1002, 100, 300)),
            quote("AAA", 10_000, two_sided(1001, 1002, 200, 300)),
            quote("AAA", 10_000, two_sided(1001, 1003, 200, 100)),
            quote("AAA", 20_000, QuoteSides::OneSided),
        ];
        let reads = closed(fold(500), &events);
        // The first update's read and the instant's one read, taken at its last update.
        assert_eq!(reads.len(), 2);
        let read = &reads[1];
        assert_eq!(
            (read.symbol().as_str(), read.quote().get(), read.at()),
            ("AAA", 3, instant(10_500))
        );
        let in_force = StandingQuote::new(
            instant(10_000),
            Price::from_ticks(10_010_000).unwrap(),
            Price::from_ticks(10_030_000).unwrap(),
            Shares::whole(200).unwrap(),
            Shares::whole(100).unwrap(),
        )
        .unwrap();
        assert_eq!(
            read.touch(),
            DecisionQuote::Quoted(LastQuote::of_standing(&in_force))
        );
        for (feature, expected) in [
            (Feature::QuoteImbalance, 1.0 / 3.0),
            (
                Feature::MicropriceOffset,
                10_000.0 * ((10.01 * 100.0 + 10.03 * 200.0) / 300.0 - 10.02) / 10.02,
            ),
            (Feature::SpreadBasisPoints, 19.960_079_840_319_36),
            (
                Feature::SpreadRelative,
                19.960_079_840_319_36 / 16.641_707_428_879_965,
            ),
            (Feature::OneTickSpread, 0.0),
            (Feature::SecondsSinceMidChange, 0.5),
            (Feature::ScreenQuoteAge, 0.5),
            (Feature::ScreenTrailingSpread, 16.641_707_428_879_965),
            (Feature::QuoteRate, 0.1),
            (Feature::QuoteUpdatesAtRead, 2.0),
            (
                Feature::Return(QuoteWindow::Seconds(SecondsBack::Five)),
                9.990_009_990_009_99,
            ),
            (Feature::ReturnSinceOpen, 9.990_009_990_009_99),
            (Feature::LogMid, 2.304_583_095_656_718_6),
            // Flow of 200 then 300 shares, every unit of it buying.
            (
                Feature::OrderFlow(QuoteWindow::Seconds(SecondsBack::Five)),
                1.0,
            ),
            (
                Feature::OrderFlow(QuoteWindow::Seconds(SecondsBack::Thirty)),
                1.0,
            ),
            (
                Feature::Volatility(SecondsBack::Five),
                7.060_477_902_811_601,
            ),
            (Feature::VolatilityPerMinute, 16.877_770_370_027_452),
            (Feature::LargestMidStepSecondsFive, 9.990_009_990_009_99),
            (Feature::MinutesSinceOpen, 0.175),
            (Feature::MinutesToClose, 389.825),
        ] {
            assert_near(read, feature, expected);
        }
        for (feature, cause) in [
            (
                Feature::Return(QuoteWindow::Seconds(SecondsBack::Thirty)),
                Unmeasured::BeforeFirstLookback,
            ),
            (
                Feature::Return(QuoteWindow::Updates(UpdatesBack::Ten)),
                Unmeasured::BeforeFirstLookback,
            ),
            (
                Feature::OrderFlow(QuoteWindow::Updates(UpdatesBack::Ten)),
                Unmeasured::BeforeFirstLookback,
            ),
        ] {
            assert_eq!(read.features().get(feature), Err(cause), "{feature:?}");
        }
        let first = &reads[0];
        assert_eq!(
            first.features().get(Feature::SecondsSinceMidChange),
            Err(Unmeasured::NoMidChangeYet)
        );
        assert_eq!(
            first.features().get(Feature::LargestMidStepSecondsFive),
            Ok(0.0)
        );
        assert_eq!(
            first
                .features()
                .get(Feature::OrderFlow(QuoteWindow::Seconds(SecondsBack::Five))),
            Err(Unmeasured::ZeroDenominator)
        );
    }

    #[test]
    fn test_prints_are_signed_against_the_mid_before_their_instant_and_summed_by_class() {
        use PrintVenue::{Exchange, OffExchange};
        let events = [
            quote("AAA", 0, two_sided(1000, 1002, 100, 300)),
            quote("SPY", 0, two_sided(60000, 60002, 100, 100)),
            // Stamped with the first quote, so no mid stood before it and it is unsigned.
            print("AAA", 0, 10_020_000, 200, true, Exchange, true),
            print("AAA", 1_000, 10_020_000, 300, true, Exchange, true),
            quote("AAA", 2_000, two_sided(1001, 1003, 100, 300)),
            // Above the 10.01 mid before its instant though below the 10.02 one stamped with it: a retail buy.
            print("AAA", 2_000, 10_016_100, 50, false, OffExchange, false),
            print("AAA", 3_000, 10_020_000, 20_000, false, Exchange, true),
            quote("SPY", 4_000, two_sided(60010, 60012, 300, 100)),
            print("AAA", 4_000, 10_013_700, 100, false, OffExchange, true),
            print("BBB", 4_500, 20_000_000, 100, false, Exchange, true),
            quote("AAA", 5_000, two_sided(1000, 1003, 100, 300)),
        ];
        let reads = closed(fold(500), &events);
        assert_eq!(
            reads.iter().map(Read::at).collect::<Vec<_>>(),
            vec![instant(500), instant(2_500), instant(5_500)]
        );
        let five = PrintWindow::Seconds(SecondsBack::Five);
        let first = reads[0].features();
        assert_eq!(first.get(Feature::TradeSign(five)), Ok(0.0));
        for (feature, cause) in [
            (Feature::SecondsSinceSweep, Unmeasured::NoSweepYet),
            (Feature::LastSweepSide, Unmeasured::NoSweepYet),
            (Feature::RangePosition, Unmeasured::ZeroDenominator),
            (
                Feature::MarketTradeSignSecondsThirty,
                Unmeasured::NoPrintYet,
            ),
            (
                Feature::IndexLead {
                    index: IndexName::Spy,
                    back: SecondsBack::Five,
                },
                Unmeasured::BeforeFirstLookback,
            ),
            (
                Feature::IndexLead {
                    index: IndexName::Qqq,
                    back: SecondsBack::Five,
                },
                Unmeasured::NoIndexQuote,
            ),
        ] {
            assert_eq!(first.get(feature), Err(cause), "{feature:?}");
        }
        assert_near(&reads[1], Feature::TradeSign(five), 0.636_363_636_363_636_4);
        let read = &reads[2];
        for (feature, expected) in [
            (Feature::TradeSign(five), 0.012_224_938_875_305_624),
            (
                Feature::TradeSign(PrintWindow::Seconds(SecondsBack::Thirty)),
                0.012_106_537_530_266_344,
            ),
            (Feature::Sweep(five), 1.0),
            (
                Feature::Sweep(PrintWindow::Seconds(SecondsBack::Thirty)),
                0.6,
            ),
            (Feature::SecondsSinceSweep, 4.5),
            (Feature::LastSweepSide, 1.0),
            (Feature::BlockSecondsOneHundredTwenty, 0.0),
            (Feature::TouchDepth, 0.048_426_150_121_065_374),
            (
                Feature::IntensitySeconds(SecondsBack::Thirty),
                0.183_333_333_333_333_32,
            ),
            (Feature::IntensitySeconds(SecondsBack::Five), 0.88),
            (
                Feature::VolumeWeightedAveragePriceDistance,
                -4.950_167_867_114_885,
            ),
            (Feature::RangePosition, 0.206_349_206_349_304_81),
            (
                Feature::MarketTradeSignSecondsThirty,
                0.011_992_766_816_965_072,
            ),
            (
                Feature::IndexLead {
                    index: IndexName::Spy,
                    back: SecondsBack::Five,
                },
                1.749_970_833_819_780_6,
            ),
        ] {
            assert_near(read, feature, expected);
        }
        assert_eq!(
            read.features()
                .get(Feature::TradeSign(PrintWindow::Prints(UpdatesBack::Ten))),
            Err(Unmeasured::BeforeFirstLookback)
        );
    }

    #[test]
    fn test_only_prints_eligible_for_the_high_and_low_set_the_range() {
        use PrintVenue::Exchange;
        let unresolved = |milliseconds, price_ticks| {
            let unplaced = Unplaced::UnknownLetter {
                tape: Tape::ConsolidatedTape,
                letter: ConditionLetter::of('Z'),
            };
            print_of(
                "AAA",
                milliseconds,
                price_ticks,
                100,
                false,
                Exchange,
                Eligibility::Unresolved(unplaced),
            )
        };
        let events = [
            quote("AAA", 0, two_sided(1000, 1002, 100, 100)),
            print("AAA", 0, 11_000_000, 100, false, Exchange, false),
            unresolved(0, 9_000_000),
            print("AAA", 1_000, 10_000_000, 100, false, Exchange, true),
            print("AAA", 1_000, 10_040_000, 100, false, Exchange, true),
            print("AAA", 1_500, 12_000_000, 100, false, Exchange, false),
            unresolved(1_500, 8_000_000),
            quote("AAA", 2_000, two_sided(1001, 1003, 100, 100)),
        ];
        let reads = closed(fold(500), &events);
        assert_eq!(
            reads.iter().map(Read::at).collect::<Vec<_>>(),
            vec![instant(500), instant(2_500)]
        );
        assert_eq!(
            reads[0].features().get(Feature::RangePosition),
            Err(Unmeasured::NoEligiblePrintYet)
        );
        // The 10.02 mid halfway across 10.00 to 10.04, whatever the outliers on either side.
        assert_near(&reads[1], Feature::RangePosition, 0.5);
    }

    #[test]
    fn test_count_windows_read_the_names_last_prints() {
        use PrintVenue::{Exchange, OffExchange};
        let mut events = vec![quote("AAA", 0, two_sided(1000, 1002, 100, 100))];
        for index in 1..=260i64 {
            let at = index * 10;
            events.push(match (index, index % 2) {
                // Every tenth an off-exchange buy at a whole cent, which marks no retail side.
                (1..=210, _) if index % 10 == 0 => {
                    print("AAA", at, 10_020_000, 100, false, OffExchange, true)
                }
                (1..=210, _) => print("AAA", at, 10_020_000, 100, false, Exchange, true),
                (_, 1) => print("AAA", at, 10_016_100, 50, false, OffExchange, true),
                (_, _) => print("AAA", at, 10_010_000, 10, false, Exchange, true),
            });
        }
        events.push(quote("AAA", 3_000, two_sided(1000, 1002, 100, 100)));
        let reads = closed(fold(500), &events);
        let read = reads.last().unwrap();
        assert_eq!(read.at(), instant(3_500));
        for (feature, expected) in [
            (Feature::OddLotPrintsFifty, 0.833_333_333_333_333_4),
            (Feature::RetailPrintsFifty, 1.0),
            (Feature::RetailShare, 0.058_139_534_883_720_93),
            (Feature::OffExchangeShare, 0.151_162_790_697_674_4),
            (Feature::MidpointShare, 0.1),
            (Feature::PrintSizeRelative, 0.346_666_666_666_666_7),
            (
                Feature::TradeSign(PrintWindow::Prints(UpdatesBack::Ten)),
                0.833_333_333_333_333_4,
            ),
        ] {
            assert_near(read, feature, expected);
        }
    }

    #[test]
    fn test_index_features_read_the_index_name_at_and_before_the_read() {
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(0),
            EntryWindow::new(0, 359),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let fold = EventFold::open(
            &session(),
            point_in_time,
            members(&["AAA"], &["AAA"]),
            halts(),
        )
        .unwrap();
        let reads = closed(
            fold,
            &[
                quote("SPY", 0, two_sided(60000, 60002, 100, 100)),
                quote("AAA", 0, two_sided(1000, 1002, 100, 100)),
                quote("SPY", 1_800_000, two_sided(60010, 60012, 300, 100)),
                quote("AAA", 1_800_000, two_sided(1001, 1003, 100, 100)),
            ],
        );
        let read = reads.last().unwrap();
        assert_eq!(read.at(), instant(1_800_000));
        assert_near(
            read,
            Feature::ResidualReturnEighteenHundred,
            8.323_371_100_658_061,
        );
        assert_near(read, Feature::IndexOrderFlowSecondsThirty, 1.0);
        assert_eq!(
            reads[0]
                .features()
                .get(Feature::ResidualReturnEighteenHundred),
            Err(Unmeasured::BeforeFirstLookback)
        );
    }

    #[test]
    fn test_a_read_holds_its_names_session_context() {
        let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        let closes = |closes: &[(u32, i64)]| -> BTreeMap<SessionDate, Price> {
            closes
                .iter()
                .map(|(day, cents)| {
                    let date = NaiveDate::from_ymd_opt(2026, 2, *day).unwrap();
                    (
                        SessionDate::from_date(date),
                        Price::from_ticks(cents * 10_000).unwrap(),
                    )
                })
                .collect()
        };
        let context = SessionContext::new(
            &weekdays_before(date),
            &symbol("AAA"),
            NonZeroU16::new(7).unwrap(),
            Industry::Energy,
            &closes(&[(25, 2_000), (26, 2_040), (27, 2_020)]),
            &closes(&[(25, 50_000), (26, 50_500), (27, 50_000)]),
        )
        .unwrap();
        let members = Members::new([context], market_set(&["ZZZ"]));
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(0),
            EntryWindow::new(0, 389),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let fold = EventFold::open(&session(), point_in_time, members, halts()).unwrap();
        let reads = closed(
            fold,
            &[
                quote("AAA", 0, two_sided(2020, 2022, 100, 100)),
                quote("AAA", 1_000, two_sided(2030, 2032, 100, 100)),
            ],
        );
        let read = &reads[1];
        assert_eq!(read.features().get(Feature::DollarVolumeRank), Ok(7.0));
        assert_eq!(read.features().get(Feature::Industry), Ok(4.0));
        assert_eq!(read.features().get(Feature::BetaDays), Ok(2.0));
        // The session's first mid against the last close, however the mid has moved since.
        assert_near(read, Feature::OvernightGap, 4.950_495_049_504_955);
        assert_near(read, Feature::PreviousReturn, -98.039_215_686_274_16);
        assert_near(read, Feature::Beta, 1.497_609_989_269_337_3);
    }

    #[test]
    fn test_decayed_features_weigh_each_update_by_its_age() {
        let events = [
            quote("AAA", 0, two_sided(1000, 1002, 100, 300)),
            // Flow of +500 then -150 shares, each halving every five seconds after it.
            quote("AAA", 5_000, two_sided(1001, 1003, 200, 100)),
            quote("AAA", 7_500, two_sided(1001, 1003, 50, 100)),
        ];
        let reads = closed(fold(5_000), &events);
        assert_eq!(
            reads.iter().map(Read::at).collect::<Vec<_>>(),
            vec![instant(5_000), instant(10_000), instant(12_500)]
        );
        let read = &reads[1];
        let five = HalfLife(SecondsBack::Five);
        for (feature, expected) in [
            (Feature::DecayedMeanDistance(five), 1.712_597_393_010_995),
            (
                Feature::DecayedMeanDistance(HalfLife(SecondsBack::Thirty)),
                3.014_506_557_699_192_5,
            ),
            (Feature::DecayedOrderFlow(five), 0.404_233_978_751_393_83),
            (Feature::DecayedVolatility(five), 7.060_477_682_833_713),
        ] {
            assert_near(read, feature, expected);
        }
        assert_eq!(
            reads[0].features().get(Feature::DecayedOrderFlow(five)),
            Ok(1.0)
        );
    }

    #[test]
    fn test_a_clock_releases_reads_at_or_before_it_and_no_instant_is_read_twice() {
        let mut fold = fold(0);
        let mut reads = Vec::new();
        let events = [
            quote("AAA", 1_000, two_sided(1000, 1001, 1, 1)),
            FoldEvent::Clock(instant(999)),
            FoldEvent::Clock(instant(1_000)),
            quote("AAA", 1_000, two_sided(1000, 1002, 1, 1)),
            quote("AAA", 2_000, two_sided(1000, 1003, 1, 1)),
        ];
        let mut released = Vec::new();
        for event in &events {
            fold.apply(event, |read| reads.push(read)).unwrap();
            released.push(reads.len());
        }
        fold.close(|read| reads.push(read));
        assert_eq!(released, vec![0, 0, 1, 1, 1]);
        assert_eq!(
            reads
                .iter()
                .map(|read| (read.at(), read.quote().get()))
                .collect::<Vec<_>>(),
            vec![(instant(1_000), 1), (instant(2_000), 3)]
        );
    }

    #[test]
    fn test_a_read_holds_an_update_at_its_own_instant() {
        let reads = closed(
            fold(500),
            &[
                quote("AAA", 0, two_sided(1000, 1002, 1, 1)),
                quote("AAA", 500, two_sided(1000, 1001, 1, 1)),
            ],
        );
        assert_eq!((reads[0].at(), reads[0].quote().get()), (instant(500), 1));
        assert_eq!(reads[0].features().get(Feature::QuoteRate), Ok(2.0 / 30.0));
    }

    #[test]
    fn test_no_read_falls_after_the_last_read() {
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_500),
            EntryWindow::new(389, 0),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let members = members(&["AAA"], &["ZZZ"]);
        let fold = EventFold::open(&session(), point_in_time, members, halts()).unwrap();
        let reads = closed(
            fold,
            &[
                quote("AAA", 23_397_500, two_sided(1000, 1001, 1, 1)),
                quote("AAA", 23_397_501, two_sided(1000, 1002, 1, 1)),
            ],
        );
        assert_eq!(
            reads.iter().map(Read::at).collect::<Vec<_>>(),
            vec![instant(23_399_000)]
        );
    }

    #[test]
    fn test_apply_names_whether_an_update_was_scheduled_and_why_not() {
        let crossed_sides = match crossed(1001, 1000) {
            QuoteSides::Crossed(sides) => sides,
            QuoteSides::TwoSided(_) | QuoteSides::OneSided => {
                panic!("a bid above the ask is crossed")
            }
        };
        let mut fold = fold(500);
        let mut outcomes = Vec::new();
        for event in [
            quote("AAA", 0, two_sided(1000, 1001, 1, 1)),
            quote("AAA", 400, two_sided(1000, 1002, 1, 1)),
            FoldEvent::Clock(instant(900)),
            quote("AAA", 400, two_sided(1000, 1003, 1, 1)),
            quote("SPY", 700, two_sided(60000, 60001, 1, 1)),
            quote("AAA", 800, QuoteSides::OneSided),
            quote("BBB", 59_500, two_sided(1000, 1001, 1, 1)),
            quote("BBB", 59_999, crossed(1001, 1000)),
        ] {
            outcomes.push(fold.apply(&event, |_| {}).unwrap());
        }
        assert_eq!(fold.released_through(), Some(instant(900)));
        assert_eq!(
            outcomes,
            vec![
                Applied::Scheduled { at: instant(500) },
                Applied::Scheduled { at: instant(900) },
                Applied::Clock,
                Applied::Unread(Unread::AlreadyReleased {
                    at: instant(900),
                    released_through: instant(900),
                }),
                Applied::Unread(Unread::NotTraded),
                Applied::Unread(Unread::InvalidQuote(InvalidQuote::OneSided)),
                Applied::Unread(Unread::OutsideEntryWindow {
                    known_at: instant(59_500),
                    at: instant(60_000),
                    start: instant(0),
                    end: instant(60_000),
                }),
                Applied::Unread(Unread::InvalidQuote(InvalidQuote::Crossed(crossed_sides))),
            ]
        );
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(1_500),
            EntryWindow::new(389, 0),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let mut late = EventFold::open(
            &session(),
            point_in_time,
            members(&["AAA"], &["AAA"]),
            halts(),
        )
        .unwrap();
        assert_eq!(
            late.apply(
                &quote("AAA", 23_397_501, two_sided(1000, 1001, 1, 1)),
                |_| {}
            ),
            Ok(Applied::Unread(Unread::AfterLastRead {
                at: instant(23_399_001),
                last_read: instant(23_399_000),
            }))
        );
    }

    /// The spread is rounded to four decimals, half away from zero, before it is compared with a cent.
    #[test]
    fn test_a_spread_one_tick_wide_is_rounded_to_hundredths_of_a_cent_first() {
        let spread = |ticks: i64| {
            QuoteSides::of(
                Some(Price::from_ticks(10_000_000).unwrap()),
                Some(Price::from_ticks(10_000_000 + ticks).unwrap()),
                Shares::whole(1).unwrap(),
                Shares::whole(1).unwrap(),
            )
        };
        let events = [
            quote("AAA", 0, spread(10_000)),
            quote("AAA", 1_000, spread(10_049)),
            quote("AAA", 2_000, spread(10_050)),
            quote("AAA", 3_000, spread(20_000)),
        ];
        let one_tick: Vec<_> = closed(fold(500), &events)
            .iter()
            .map(|read| read.features().get(Feature::OneTickSpread))
            .collect();
        assert_eq!(one_tick, vec![Ok(1.0), Ok(1.0), Ok(0.0), Ok(0.0)]);
    }

    #[test]
    fn test_a_locked_quote_is_in_force_and_an_invalid_one_outdates_it() {
        let events = [
            quote("AAA", 0, two_sided(1000, 1000, 100, 100)),
            quote("AAA", 1_000, two_sided(1000, 1000, 100, 300)),
            quote("AAA", 1_200, crossed(1002, 1001)),
        ];
        let reads = closed(fold(500), &events);
        assert_eq!(reads.len(), 2);
        let locked = &reads[0];
        assert_eq!(locked.features().get(Feature::SpreadBasisPoints), Ok(0.0));
        assert_eq!(locked.features().get(Feature::MicropriceOffset), Ok(0.0));
        assert_eq!(locked.features().get(Feature::OneTickSpread), Ok(1.0));
        assert_eq!(
            locked.features().get(Feature::SpreadRelative),
            Err(Unmeasured::ZeroDenominator)
        );
        assert_eq!(
            reads[1].touch(),
            DecisionQuote::Crossed {
                quoted_at: instant(1_200),
                bid: Price::from_ticks(10_020_000).unwrap(),
                ask: Price::from_ticks(10_010_000).unwrap(),
            }
        );
        assert_eq!(reads[1].features().get(Feature::QuoteImbalance), Ok(-0.5));
    }

    #[test]
    fn test_only_traded_names_inside_the_window_are_read() {
        let events = [
            quote("SPY", 0, two_sided(60000, 60001, 100, 100)),
            quote("BBB", 59_499, two_sided(1000, 1001, 100, 100)),
            quote("BBB", 59_500, two_sided(1000, 1001, 100, 100)),
        ];
        let reads = closed(fold(500), &events);
        assert_eq!(reads.len(), 1);
        assert_eq!(
            (reads[0].symbol().as_str(), reads[0].at()),
            ("BBB", instant(59_999))
        );
    }

    #[test]
    fn test_a_refused_event_leaves_the_fold_as_it_was() {
        let (mut fold, _) = run(
            fold(500),
            &[quote("AAA", 10_000, two_sided(1000, 1001, 1, 1))],
        );
        let before = fold.clone();
        let mut emitted = 0;
        for (event, refusal) in [
            (
                quote("AAA", 9_999, two_sided(1000, 1001, 1, 1)),
                FoldRefusal::OutOfOrder {
                    folded_through: instant(10_000),
                    known_at: instant(9_999),
                },
            ),
            (
                quote("CCC", 20_000, QuoteSides::OneSided),
                FoldRefusal::NotAMember {
                    symbol: symbol("CCC"),
                },
            ),
            (
                quote("AAA", 23_400_000, QuoteSides::OneSided),
                FoldRefusal::OutsideSession {
                    known_at: instant(23_400_000),
                    open: instant(0),
                    close: instant(23_400_000),
                },
            ),
            (
                print(
                    "AAA",
                    9_999,
                    10_000_000,
                    100,
                    false,
                    PrintVenue::Exchange,
                    true,
                ),
                FoldRefusal::OutOfOrder {
                    folded_through: instant(10_000),
                    known_at: instant(9_999),
                },
            ),
            (
                print(
                    "CCC",
                    20_000,
                    10_000_000,
                    100,
                    false,
                    PrintVenue::Exchange,
                    true,
                ),
                FoldRefusal::NotAMember {
                    symbol: symbol("CCC"),
                },
            ),
            (
                print(
                    "AAA",
                    23_400_000,
                    10_000_000,
                    100,
                    false,
                    PrintVenue::Exchange,
                    true,
                ),
                FoldRefusal::OutsideSession {
                    known_at: instant(23_400_000),
                    open: instant(0),
                    close: instant(23_400_000),
                },
            ),
        ] {
            assert_eq!(fold.apply(&event, |_| emitted += 1), Err(refusal));
        }
        assert_eq!((emitted, &fold), (0, &before));
        let mut printed = fold.clone();
        assert_eq!(
            printed.apply(
                &print(
                    "AAA",
                    10_000,
                    10_000_000,
                    100,
                    false,
                    PrintVenue::Exchange,
                    true
                ),
                |_| emitted += 1
            ),
            Ok(Applied::Print)
        );
        assert_ne!(printed, before);
        assert_eq!(
            fold.read(&symbol("AAA"), instant(9_000)),
            Err(ReadRefusal::BeforeFolded {
                folded_through: instant(10_000),
                at: instant(9_000)
            })
        );
        assert_eq!(
            fold.read(&symbol("SPY"), instant(10_000)),
            Err(ReadRefusal::NotTraded {
                symbol: symbol("SPY")
            })
        );
        assert_eq!(
            fold.read(&symbol("BBB"), instant(10_000)),
            Err(ReadRefusal::NoQuoteYet {
                symbol: symbol("BBB")
            })
        );
        assert_eq!(
            fold.read(&symbol("AAA"), instant(12_000)).unwrap().quote(),
            EventNumber::FIRST
        );
        assert_eq!(
            fold.read_gated(&symbol("AAA"), instant(12_000))
                .map(|read| read.quote()),
            Ok(EventNumber::FIRST)
        );
        // The window here runs a minute from the open, so a read at the close is one no schedule would take.
        assert_eq!(
            fold.read_gated(&symbol("AAA"), instant(23_400_000)),
            Err(ReadRefusal::Unscheduled(Unread::OutsideEntryWindow {
                known_at: instant(10_000),
                at: instant(23_400_000),
                start: instant(0),
                end: instant(60_000),
            }))
        );
        assert_eq!(fold.next_due(), Some(instant(10_500)));
        let squeezed = PointInTime::new(
            ReadDelay::from_milliseconds(0),
            EntryWindow::new(389, 1),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        assert_eq!(
            EventFold::open(&session(), squeezed, members(&[], &["ZZZ"]), halts()),
            Err(OpenRefusal::EmptyEntryWindow(EmptyWindow {
                start: instant(23_340_000),
                end: instant(23_340_000),
            }))
        );
        // A context built for the next session or the one before is refused alike.
        let today = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
        for built_for in [today.plus_calendar_days(1), today.plus_calendar_days(-3)] {
            let context = SessionContext::new(
                &weekdays_before(built_for),
                &symbol("AAA"),
                NonZeroU16::MIN,
                Industry::Other,
                &BTreeMap::new(),
                &BTreeMap::new(),
            )
            .unwrap();
            assert_eq!(
                EventFold::open(
                    &session(),
                    PointInTime::new(
                        ReadDelay::from_milliseconds(0),
                        EntryWindow::new(0, 389),
                        Horizon::Close,
                        KnownAtSource::SipStamp,
                    ),
                    Members::new([context], market_set(&["ZZZ"])),
                    halts(),
                ),
                Err(OpenRefusal::ContextOfAnotherSession {
                    symbol: symbol("AAA"),
                    built_for,
                    session: today,
                })
            );
        }
        // A market set ranked for the next session is refused, naming both sessions.
        let tomorrow = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 3).unwrap());
        assert_eq!(
            EventFold::open(
                &session(),
                PointInTime::new(
                    ReadDelay::from_milliseconds(0),
                    EntryWindow::new(0, 389),
                    Horizon::Close,
                    KnownAtSource::SipStamp,
                ),
                Members::new([], market_set_for(tomorrow, &["ZZZ"])),
                halts(),
            ),
            Err(OpenRefusal::MarketOfAnotherSession {
                selected_for: tomorrow,
                session: today,
            })
        );
    }

    /// A tape of quote updates and prints for `names` over the first ninety seconds, near ten dollars.
    fn any_tape_of(names: &'static [&'static str]) -> impl Strategy<Value = Vec<FoldEvent>> {
        let update = (
            0..names.len(),
            0..1_500i64,
            0..10u8,
            990..1010i64,
            0..3i64,
            1..500u64,
            1..500u64,
        );
        let update = (update, 0..12u8);
        prop::collection::vec(update, 1..120).prop_map(|updates| {
            let mut at = 0;
            updates
                .into_iter()
                .map(
                    |((name, gap, kind, bid, spread, bid_shares, ask_shares), book)| {
                        at += gap;
                        // One update in six is a venue's book, keeping the quotes' and prints' own mix as it was.
                        if book >= 10 {
                            let venue = ["XNAS.ITCH", "XBOS.ITCH"][(ask_shares % 2) as usize];
                            let asks: &[(i64, u64)] = match bid_shares % 3 {
                                0 => &[],
                                _ => &[
                                    (bid + spread - 1, ask_shares),
                                    (bid + spread + 2, bid_shares),
                                ],
                            };
                            return depth(
                                names[name],
                                venue,
                                at,
                                &[(bid, bid_shares), (bid - 1, ask_shares)],
                                asks,
                                [bid_shares * 7, ask_shares * 5, bid_shares, ask_shares],
                            );
                        }
                        let sides = match kind {
                            0 => QuoteSides::OneSided,
                            1 => crossed(bid + 1, bid),
                            2..=4 => {
                                // A price at the cent, or ending in a retail sell's or a retail buy's hundredths of a cent.
                                let ticks = (bid + spread) * 10_000
                                    + [0, 3_700, 6_100][(ask_shares % 3) as usize];
                                let venue = match ask_shares % 4 {
                                    0 => PrintVenue::Exchange,
                                    _ => PrintVenue::OffExchange,
                                };
                                return print(
                                    names[name],
                                    at,
                                    ticks,
                                    bid_shares * 50,
                                    ask_shares % 2 == 0,
                                    venue,
                                    ask_shares % 5 > 0,
                                );
                            }
                            _ => two_sided(bid, bid + spread, bid_shares, ask_shares),
                        };
                        quote(names[name], at, sides)
                    },
                )
                .collect()
        })
    }

    /// `raw`'s book at `venue`, levels as (cents, shares) best first, and its flow as added bid and ask then cancelled
    /// bid and ask, in shares.
    fn depth(
        raw: &str,
        venue: &str,
        milliseconds: i64,
        bids: &[(i64, u64)],
        asks: &[(i64, u64)],
        flow: [u64; 4],
    ) -> FoldEvent {
        let at = instant(milliseconds);
        let levels = |levels: &[(i64, u64)]| {
            levels
                .iter()
                .map(|(cents, shares)| {
                    Level::new(
                        Price::from_ticks(cents * 10_000).unwrap(),
                        Shares::whole(*shares).unwrap(),
                    )
                })
                .collect()
        };
        let whole = |shares: u64| Shares::whole(shares).unwrap();
        let flow = OrderFlow::new(
            Sided::new(whole(flow[0]), whole(flow[1])),
            Sided::new(whole(flow[2]), whole(flow[3])),
            Sided::default(),
            Sided::default(),
            Sided::default(),
        );
        let state = DepthState::new(at, at, levels(bids), levels(asks), flow).unwrap();
        FoldEvent::Depth(DepthUpdate::new(
            symbol(raw),
            Dataset::new(venue).unwrap(),
            state,
        ))
    }

    fn shifted_depth(update: &DepthUpdate, shift: TimeDelta) -> DepthUpdate {
        let state = update.state();
        let shifted = DepthState::new(
            state.venue_time() + shift,
            state.known_at() + shift,
            state.bids().to_vec(),
            state.asks().to_vec(),
            state.flow(),
        )
        .unwrap();
        DepthUpdate::new(update.symbol().clone(), update.venue().clone(), shifted)
    }

    fn is_depth(feature: Feature) -> bool {
        match feature {
            Feature::Depth(_) => true,
            Feature::QuoteImbalance
            | Feature::MicropriceOffset
            | Feature::SpreadBasisPoints
            | Feature::SpreadRelative
            | Feature::OneTickSpread
            | Feature::SecondsSinceMidChange
            | Feature::ScreenQuoteAge
            | Feature::ScreenTrailingSpread
            | Feature::QuoteRate
            | Feature::QuoteUpdatesAtRead
            | Feature::Return(_)
            | Feature::ReturnSinceOpen
            | Feature::LogMid
            | Feature::OrderFlow(_)
            | Feature::Volatility(_)
            | Feature::VolatilityPerMinute
            | Feature::LargestMidStepSecondsFive
            | Feature::DecayedMeanDistance(_)
            | Feature::DecayedOrderFlow(_)
            | Feature::DecayedVolatility(_)
            | Feature::MinutesSinceOpen
            | Feature::MinutesToClose
            | Feature::TouchDepth
            | Feature::TradeSign(_)
            | Feature::Sweep(_)
            | Feature::SecondsSinceSweep
            | Feature::LastSweepSide
            | Feature::BlockSecondsOneHundredTwenty
            | Feature::OddLotPrintsFifty
            | Feature::RetailPrintsFifty
            | Feature::RetailShare
            | Feature::OffExchangeShare
            | Feature::MidpointShare
            | Feature::PrintSizeRelative
            | Feature::IntensitySeconds(_)
            | Feature::VolumeWeightedAveragePriceDistance
            | Feature::RangePosition
            | Feature::IndexLead { .. }
            | Feature::IndexOrderFlowSecondsThirty
            | Feature::MarketTradeSignSecondsThirty
            | Feature::ResidualReturnEighteenHundred
            | Feature::DollarVolumeRank
            | Feature::OvernightGap
            | Feature::Beta
            | Feature::DailyVolatilityTwenty
            | Feature::PreviousReturn
            | Feature::BetaDays
            | Feature::Industry => false,
        }
    }

    #[test]
    fn test_a_venues_book_folds_from_before_the_open_and_is_refused_at_the_close() {
        let mut fold = fold(0);
        let (open, close) = session().hours();
        let before_open = -60_000;
        let applied = fold.apply(
            &depth(
                "AAA",
                "XNAS.ITCH",
                before_open,
                &[(1000, 1)],
                &[(1001, 1)],
                [10, 0, 0, 0],
            ),
            |_| {},
        );
        assert_eq!(applied, Ok(Applied::Depth));
        assert_eq!(fold.folded_through(), Some(open - TimeDelta::minutes(1)));
        // A quote before the open is still outside the session.
        assert_eq!(
            fold.apply(
                &quote("AAA", before_open, two_sided(1000, 1001, 1, 1)),
                |_| {}
            ),
            Err(FoldRefusal::OutsideSession {
                known_at: instant(before_open),
                open,
                close
            })
        );
        let at_close = (close - open).num_milliseconds();
        assert_eq!(
            fold.apply(
                &depth("AAA", "XNAS.ITCH", at_close, &[], &[], [0; 4]),
                |_| {}
            ),
            Err(FoldRefusal::OutsideSession {
                known_at: close,
                open,
                close
            })
        );
        assert_eq!(
            fold.apply(&depth("ZZZ", "XNAS.ITCH", 0, &[], &[], [0; 4]), |_| {}),
            Err(FoldRefusal::NotAMember {
                symbol: symbol("ZZZ")
            })
        );
        let reads = closed(
            fold,
            &[
                depth(
                    "AAA",
                    "XNAS.ITCH",
                    10_000,
                    &[(1000, 3)],
                    &[(1001, 1)],
                    [70, 0, 0, 0],
                ),
                quote("AAA", 30_000, two_sided(1000, 1001, 1, 1)),
            ],
        );
        // Sixty bid shares added since the open's ten, over thirty seconds; 120 s back reaches before every book.
        let intensity = Feature::Depth(DepthFeature::Intensity {
            flow: DepthFlow::Added,
            back: DepthWindow::OneHundredTwenty,
        });
        assert_eq!(reads.len(), 1);
        assert_near(&reads[0], intensity, (70.0 / 120.0) / (60.0 / 30.0));
        assert_near(&reads[0], Feature::Depth(DepthFeature::ImbalanceTouch), 0.5);
    }

    /// As an as-of join takes a state known at the arrival, a read takes a book of its own instant
    /// folded after the quote it reads.
    #[test]
    fn test_a_read_takes_a_book_known_at_its_instant() {
        let reads = closed(
            fold(0),
            &[
                quote("AAA", 30_000, two_sided(1000, 1001, 1, 1)),
                depth(
                    "AAA",
                    "XNAS.ITCH",
                    30_000,
                    &[(1000, 1)],
                    &[(1001, 3)],
                    [0; 4],
                ),
                quote("AAA", 30_001, two_sided(1000, 1001, 1, 1)),
            ],
        );
        assert_eq!(reads.len(), 2);
        assert_eq!(reads[0].at(), instant(30_000));
        assert_near(
            &reads[0],
            Feature::Depth(DepthFeature::ImbalanceTouch),
            -0.5,
        );
    }

    #[test]
    fn test_an_index_names_book_is_not_kept() {
        let mut fold = fold(0);
        let index_book = depth("SPY", "XNAS.ITCH", 0, &[(1000, 1)], &[(1001, 1)], [0; 4]);
        assert_eq!(
            fold.apply(&index_book, |_| {}),
            Ok(Applied::Unread(Unread::NotTraded))
        );
        assert_eq!(fold.names.get(&symbol("SPY")), None);
    }

    fn halt(
        raw: &str,
        milliseconds: i64,
        halt: crate::common::market::quote_conditions::Halt,
    ) -> FoldEvent {
        FoldEvent::Halt(event::HaltUpdate::new(
            symbol(raw),
            instant(milliseconds),
            halt,
        ))
    }

    /// A read carries the halt the fold's own events put its name in: paused by a condition until a firm quote after
    /// the resumption, and under a quote gap, silent for the gap since the name's last firm quote or print.
    #[test]
    fn test_a_read_carries_its_names_halt() {
        use crate::common::market::quote_conditions::Halt;
        let fold_under = |halts: HaltRule| {
            let point_in_time = PointInTime::new(
                ReadDelay::from_milliseconds(500),
                EntryWindow::new(0, 389),
                Horizon::Close,
                KnownAtSource::SipStamp,
            );
            EventFold::open(
                &session(),
                point_in_time,
                members(&["AAA"], &["AAA"]),
                halts,
            )
            .unwrap()
        };
        let tape = [
            quote("AAA", 0, two_sided(1000, 1001, 100, 100)),
            halt("AAA", 1_000, Halt::Paused),
            quote("AAA", 2_000, two_sided(1000, 1001, 100, 100)),
            halt("AAA", 3_000, Halt::Resumed),
            quote("AAA", 4_000, two_sided(1000, 1001, 100, 100)),
            quote("AAA", 50_000, two_sided(1000, 1001, 100, 100)),
        ];
        let halted = |reads: Vec<Read>| -> Vec<(i64, halt::HaltState)> {
            reads
                .iter()
                .map(|read| ((read.at() - instant(0)).num_milliseconds(), read.halted()))
                .collect()
        };
        assert_eq!(
            halted(closed(fold_under(halts()), &tape)),
            [
                (500, halt::HaltState::Trading),
                (2_500, halt::HaltState::Halted(HaltSignal::Condition)),
                (4_500, halt::HaltState::Trading),
                (50_500, halt::HaltState::Trading),
            ]
        );
        let gap = HaltRule::QuoteGap(halt::HaltSpan::new(TimeDelta::seconds(30)).unwrap());
        let silent = [
            quote("AAA", 0, two_sided(1000, 1001, 100, 100)),
            quote("AAA", 29_000, two_sided(1000, 1001, 100, 100)),
            quote("AAA", 58_000, two_sided(1000, 1001, 100, 100)),
        ];
        let point_in_time = PointInTime::new(
            ReadDelay::from_milliseconds(500),
            EntryWindow::new(0, 389),
            Horizon::Close,
            KnownAtSource::SipStamp,
        );
        let mut fold =
            EventFold::open(&session(), point_in_time, members(&["AAA"], &["AAA"]), gap).unwrap();
        let mut reads = Vec::new();
        for event in &silent {
            fold.apply(event, |read| reads.push(read)).unwrap();
        }
        // A read taken off the schedule 30 s after the last quote is inside the gap's silence.
        let off = fold.read(&symbol("AAA"), instant(88_000)).unwrap();
        fold.close(|read| reads.push(read));
        assert_eq!(
            halted(reads),
            [
                (500, halt::HaltState::Trading),
                (29_500, halt::HaltState::Trading),
                (58_500, halt::HaltState::Trading)
            ]
        );
        assert_eq!(off.halted(), halt::HaltState::Halted(HaltSignal::QuoteGap));
    }

    /// A pause known before the open with no resumption refuses the name's first read, its unresumed pause counted
    /// from the open; a pause resumed before the open leaves the first read free; a quote before the open is refused.
    #[test]
    fn test_a_pause_before_the_open_carries_into_the_first_read() {
        use crate::common::market::quote_conditions::Halt;
        let fold = || {
            let point_in_time = PointInTime::new(
                ReadDelay::from_milliseconds(500),
                EntryWindow::new(0, 389),
                Horizon::Close,
                KnownAtSource::SipStamp,
            );
            EventFold::open(
                &session(),
                point_in_time,
                members(&["AAA"], &["AAA"]),
                halts(),
            )
            .unwrap()
        };
        let halted = |tape: &[FoldEvent]| -> Vec<(i64, halt::HaltState)> {
            closed(fold(), tape)
                .iter()
                .map(|read| ((read.at() - instant(0)).num_milliseconds(), read.halted()))
                .collect()
        };
        let first_quote = quote("AAA", 1_000, two_sided(1000, 1001, 100, 100));
        assert_eq!(
            halted(&[halt("AAA", -600_000, Halt::Paused), first_quote.clone()]),
            [(1_500, halt::HaltState::Halted(HaltSignal::Condition))]
        );
        assert_eq!(
            halted(&[
                halt("AAA", -600_000, Halt::Paused),
                halt("AAA", -300_000, Halt::Resumed),
                first_quote.clone(),
            ]),
            [(1_500, halt::HaltState::Trading)]
        );
        assert_eq!(
            fold().apply(&quote("AAA", -1, two_sided(1000, 1001, 100, 100)), |_| {}),
            Err(FoldRefusal::OutsideSession {
                known_at: instant(-1),
                open: instant(0),
                close: instant(23_400_000),
            })
        );
    }

    fn any_halts() -> impl Strategy<Value = HaltRule> {
        prop_oneof![
            (1..5_000i64).prop_map(|milliseconds| HaltRule::Conditions {
                unresumed_pause: halt::HaltSpan::new(TimeDelta::milliseconds(milliseconds))
                    .unwrap()
            }),
            (1..5_000i64).prop_map(|milliseconds| HaltRule::QuoteGap(
                halt::HaltSpan::new(TimeDelta::milliseconds(milliseconds)).unwrap()
            )),
        ]
    }

    /// `tape` with a pause or resumption of a name inserted after each chosen position, at that event's instant.
    fn with_halts(tape: Vec<FoldEvent>, halts: Vec<(usize, usize, bool)>) -> Vec<FoldEvent> {
        use crate::common::market::quote_conditions::Halt;
        let names = ["AAA", "BBB", "SPY", "QQQ"];
        let mut tape = tape;
        let mut halts = halts;
        halts.sort_by_key(|halt| std::cmp::Reverse(halt.0));
        for (position, name, paused) in halts {
            let position = position.min(tape.len() - 1);
            let at = known_at(&tape[position]);
            let kind = match paused {
                true => Halt::Paused,
                false => Halt::Resumed,
            };
            tape.insert(
                position + 1,
                FoldEvent::Halt(event::HaltUpdate::new(symbol(names[name]), at, kind)),
            );
        }
        tape
    }

    fn any_tape() -> impl Strategy<Value = Vec<FoldEvent>> {
        any_tape_of(&["AAA", "BBB", "SPY", "QQQ"])
    }

    fn known_at(event: &FoldEvent) -> DateTime<Utc> {
        match event {
            FoldEvent::Quote(update) => update.known_at(),
            FoldEvent::Print(print) => print.known_at(),
            FoldEvent::Depth(update) => update.known_at(),
            FoldEvent::Halt(update) => update.known_at(),
            FoldEvent::Clock(now) => *now,
        }
    }

    proptest! {
        /// Law 1: a fold resumed from a clone emits what one pass does and lands in the same state.
        #[test]
        fn property_a_fold_resumes_from_a_clone(tape in any_tape(), delay in 0..2_000u32, split in 0..120usize) {
            let split = split.min(tape.len());
            let (whole, whole_reads) = run(wide_fold(delay), &tape);
            let (head, mut reads) = run(wide_fold(delay), &tape[..split]);
            let (resumed, tail_reads) = run(head.clone(), &tape[split..]);
            reads.extend(tail_reads);
            prop_assert_eq!(&reads, &whole_reads);
            prop_assert_eq!(resumed, whole);
        }

        /// Reads are emitted once each in instant order, and are exactly the names and instants `apply` reported
        /// scheduled.
        #[test]
        fn property_scheduled_outcomes_are_the_reads(
            tape in any_tape(),
            delay in 0..2_000u32,
            clocks in prop::collection::vec((0..120usize, 0..3_000i64), 0..20),
        ) {
            // Clocks ahead of the next event release reads a later update would otherwise have taken over.
            let mut tape = tape;
            let mut clocks = clocks;
            clocks.sort_by_key(|clock| std::cmp::Reverse(clock.0));
            for (position, ahead) in clocks {
                let position = position.min(tape.len() - 1);
                let now = known_at(&tape[position]) + TimeDelta::milliseconds(ahead);
                tape.insert(position + 1, FoldEvent::Clock(now));
            }
            let mut fold = wide_fold(delay);
            let (mut reads, mut scheduled) = (Vec::new(), BTreeSet::new());
            for event in &tape {
                let applied = fold.apply(event, |read| reads.push(read)).unwrap();
                match (event, applied) {
                    (FoldEvent::Quote(update), Applied::Scheduled { at }) => {
                        scheduled.insert((update.symbol().clone(), at));
                    }
                    (
                        FoldEvent::Quote(_),
                        Applied::Unread(_)
                        | Applied::Clock
                        | Applied::Print
                        | Applied::Depth
                        | Applied::Halt,
                    )
                    | (
                        FoldEvent::Print(_)
                        | FoldEvent::Depth(_)
                        | FoldEvent::Halt(_)
                        | FoldEvent::Clock(_),
                        Applied::Clock
                        | Applied::Print
                        | Applied::Depth
                        | Applied::Halt
                        | Applied::Scheduled { .. }
                        | Applied::Unread(_),
                    ) => {}
                }
            }
            fold.close(|read| reads.push(read));
            let read: BTreeSet<(Symbol, DateTime<Utc>)> =
                reads.iter().map(|read| (read.symbol().clone(), read.at())).collect();
            prop_assert_eq!(read.len(), reads.len());
            prop_assert!(reads.windows(2).all(|pair| pair[0].at() <= pair[1].at()));
            prop_assert_eq!(read, scheduled);
        }

        /// The fold's halt at each read is the labeler's at that read, the labeler advanced over the same events as a
        /// walk advances it, pauses, resumptions and firm quotes before the open among them on both sides of the
        /// pre-open halt window's edge, under either rule, and each member's halt state agrees after every event: one
        /// halt rule, whichever copy reads it, and one window, whichever path ignores what falls before it.
        #[test]
        fn property_the_fold_and_the_labeler_read_one_halt(
            tape in any_tape(),
            halts in prop::collection::vec((0..120usize, 0..4usize, any::<bool>()), 0..12),
            rule in any_halts(),
            delay in 0..2_000u32,
            before_open in prop::collection::vec(
                (prop_oneof![1..7_200_000i64, 3_599_999..3_600_002i64], 0..4usize, 0..3u8),
                0..6,
            ),
        ) {
            use crate::common::laboratory::forward::{ForwardHorizons, Labeler, RestingWindow};
            use crate::common::market::quote_conditions::Halt;
            let names = ["AAA", "BBB", "SPY", "QQQ"];
            let mut before_open = before_open;
            before_open.sort_by_key(|(milliseconds, ..)| std::cmp::Reverse(*milliseconds));
            let tape: Vec<FoldEvent> = before_open
                .into_iter()
                .map(|(milliseconds, name, kind)| match kind {
                    0 => halt(names[name], -milliseconds, Halt::Paused),
                    1 => halt(names[name], -milliseconds, Halt::Resumed),
                    _ => quote(names[name], -milliseconds, two_sided(1_000, 1_001, 1, 1)),
                })
                .chain(with_halts(tape, halts))
                .collect();
            let point_in_time = PointInTime::new(
                ReadDelay::from_milliseconds(delay),
                EntryWindow::new(0, 380),
                Horizon::Close,
                KnownAtSource::SipStamp,
            );
            let opens = session().hours().0 - TimeDelta::minutes(60);
            let mut fold = EventFold::open_from(
                &session(),
                point_in_time,
                members(&["AAA", "BBB"], &["AAA", "BBB"]),
                rule,
                opens,
            )
            .unwrap();
            let mut labeler = Labeler::new(
                &ForwardHorizons::from_seconds(BTreeSet::from([std::num::NonZeroU32::new(30).unwrap()])),
                RestingWindow::from_seconds(std::num::NonZeroU32::new(60).unwrap()),
                &session(),
                rule,
            )
            .with_pause_window(opens);
            for event in &tape {
                let mut emitted = Vec::new();
                match fold.apply(event, |read| emitted.push(read)) {
                    Ok(_) => {}
                    Err(FoldRefusal::BeforeHaltWindow { known_at, .. }) => prop_assert!(known_at < opens),
                    Err(FoldRefusal::OutsideSession { known_at, open, .. }) if matches!(event, FoldEvent::Quote(_)) => {
                        prop_assert!(known_at < open);
                    }
                    Err(refusal) => prop_assert!(false, "refused {refusal}"),
                }
                for read in &emitted {
                    prop_assert_eq!(read.halted(), labeler.halted(read.symbol(), read.at()));
                }
                labeler.observe(event, |_| {});
                for member in [symbol("AAA"), symbol("BBB")] {
                    let folded = fold.names.get(&member).map(NameState::halt).unwrap_or_default();
                    prop_assert_eq!(folded, labeler.halt(&member), "{} after {:?}", member, event);
                }
            }
            let mut emitted = Vec::new();
            fold.close(|read| emitted.push(read));
            for read in &emitted {
                prop_assert_eq!(read.halted(), labeler.halted(read.symbol(), read.at()));
            }
        }

        /// Law 2: events after a read's instant never change it.
        #[test]
        fn property_later_events_leave_earlier_reads_alone(
            tape in any_tape(),
            tail in any_tape(),
            delay in 0..2_000u32,
        ) {
            let last = known_at(tape.last().unwrap());
            let shift = last - instant(0) + TimeDelta::milliseconds(1);
            let tail: Vec<FoldEvent> = tail
                .into_iter()
                .map(|event| match event {
                    FoldEvent::Quote(update) => {
                        let at = update.known_at() + shift;
                        FoldEvent::Quote(QuoteUpdate::new(update.symbol().clone(), at, at, update.sides()).unwrap())
                    }
                    FoldEvent::Print(print) => {
                        let at = print.known_at() + shift;
                        FoldEvent::Print(PrintUpdate::new(
                            print.symbol().clone(), at, at, print.price(), print.shares(), print.sweep(), print.venue(),
                            print.eligibility(),
                        ).unwrap())
                    }
                    FoldEvent::Depth(update) => FoldEvent::Depth(shifted_depth(&update, shift)),
                    FoldEvent::Halt(update) => FoldEvent::Halt(crate::common::fold::event::HaltUpdate::new(
                        update.symbol().clone(), update.known_at() + shift, update.halt(),
                    )),
                    FoldEvent::Clock(now) => FoldEvent::Clock(now + shift),
                })
                .collect();
            let first_later = known_at(&tail[0]);
            let before = |reads: Vec<Read>| -> Vec<Read> {
                reads.into_iter().filter(|read| read.at() < first_later).collect()
            };
            let extended: Vec<FoldEvent> = tape.iter().cloned().chain(tail).collect();
            let alone = before(closed(wide_fold(delay), &tape));
            prop_assert_eq!(alone, before(closed(wide_fold(delay), &extended)));
        }

        /// Law 4: a clock at the instant already folded emits only the reads due at it, and a second one is the identity.
        #[test]
        fn property_a_zero_length_step_is_the_identity(tape in any_tape(), delay in 0..2_000u32, split in 1..120usize) {
            let split = split.min(tape.len());
            let (mut folded, _) = run(wide_fold(delay), &tape[..split]);
            let now = folded.folded_through().unwrap();
            let mut emitted = Vec::new();
            folded.apply(&FoldEvent::Clock(now), |read| emitted.push(read.at())).unwrap();
            prop_assert!(emitted.iter().all(|at| *at == now), "{:?} at {}", emitted, now);
            let before = folded.clone();
            let mut again = 0;
            folded.apply(&FoldEvent::Clock(now), |_| again += 1).unwrap();
            prop_assert_eq!((again, folded), (0, before));
        }

        /// Law 8: a name's reads depend on no other traded name, nor on any name outside the market and index names.
        #[test]
        fn property_a_name_folded_apart_reads_the_same(
            tape in any_tape_of(&["AAA", "BBB", "CCC", "SPY", "QQQ"]),
            delay in 0..2_000u32,
        ) {
            let fold_of = |traded: &[&str]| {
                // Ten minutes covers the whole tape, so every span up to the longest is read.
                let point_in_time = PointInTime::new(
                    ReadDelay::from_milliseconds(delay),
                    EntryWindow::new(0, 380),
                    Horizon::Close,
                    KnownAtSource::SipStamp,
                );
                EventFold::open(&session(), point_in_time, members(traded, &["AAA", "BBB"]), halts()).unwrap()
            };
            let without_ccc: Vec<FoldEvent> = tape
                .iter()
                .filter(|event| match event {
                    FoldEvent::Quote(update) => update.symbol().as_str() != "CCC",
                    FoldEvent::Print(print) => print.symbol().as_str() != "CCC",
                    FoldEvent::Depth(update) => update.symbol().as_str() != "CCC",
                    FoldEvent::Halt(update) => update.symbol().as_str() != "CCC",
                    FoldEvent::Clock(_) => true,
                })
                .cloned()
                .collect();
            let together: Vec<Read> = closed(fold_of(&["AAA", "BBB", "CCC"]), &tape)
                .into_iter()
                .filter(|read| read.symbol().as_str() == "AAA")
                .collect();
            let apart = closed(fold_of(&["AAA"]), &without_ccc);
            prop_assert!(apart.iter().all(|read| read.symbol().as_str() == "AAA"));
            prop_assert_eq!(together, apart);
        }

        /// A walk without depth reads as before: dropping every book, one from before the open among them, leaves each
        /// read's key, touch and every other feature as it was, and reads its depth features as `NoDepthYet`.
        #[test]
        fn property_books_change_no_other_feature(tape in any_tape(), delay in 0..2_000u32) {
            let before_open = depth("AAA", "XNAS.ITCH", -60_000, &[(1000, 5)], &[(1001, 7)], [40, 30, 20, 10]);
            let tape: Vec<FoldEvent> = std::iter::once(before_open).chain(tape).collect();
            let without: Vec<FoldEvent> = tape
                .iter()
                .filter(|event| !matches!(event, FoldEvent::Depth(_)))
                .cloned()
                .collect();
            let with_books = closed(wide_fold(delay), &tape);
            let without_books = closed(wide_fold(delay), &without);
            let key = |read: &Read| (read.symbol().clone(), read.quote(), read.at(), read.touch());
            prop_assert_eq!(
                with_books.iter().map(key).collect::<Vec<_>>(),
                without_books.iter().map(key).collect::<Vec<_>>()
            );
            for (with, without) in with_books.iter().zip(&without_books) {
                for (feature, value) in without.features().iter(FeatureSet::WithDepth) {
                    match is_depth(feature) {
                        true => prop_assert_eq!(value, Err(Unmeasured::NoDepthYet)),
                        false => prop_assert_eq!(with.features().get(feature), value),
                    }
                }
            }
        }

        /// Law 5: clocks strictly before the next event emit the same reads and leave `folded_through` alone.
        #[test]
        fn property_clocks_change_no_read(
            tape in any_tape(),
            delay in 0..2_000u32,
            ticks in prop::collection::vec((0..120usize, 0.0..1.0f64), 0..20),
        ) {
            let mut ticked = tape.clone();
            let mut ticks = ticks;
            ticks.sort_by_key(|tick| std::cmp::Reverse(tick.0));
            for (position, fraction) in ticks {
                let position = position.min(ticked.len() - 1);
                let next = known_at(&ticked[position]);
                let previous = position.checked_sub(1).map_or(instant(-60_000), |index| known_at(&ticked[index]));
                let span = (next - previous).num_nanoseconds().unwrap();
                let at = previous + TimeDelta::nanoseconds((span as f64 * fraction) as i64);
                if at < next {
                    ticked.insert(position, FoldEvent::Clock(at));
                }
            }
            let (plain, mut plain_reads) = run(wide_fold(delay), &tape);
            let (clocked, mut clocked_reads) = run(wide_fold(delay), &ticked);
            prop_assert_eq!(plain.folded_through(), clocked.folded_through());
            plain.close(|read| plain_reads.push(read));
            clocked.close(|read| clocked_reads.push(read));
            prop_assert_eq!(plain_reads, clocked_reads);
        }
    }
}
