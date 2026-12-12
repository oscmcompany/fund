//! The names a session's study covers: the largest admitted names by dollar volume over the calendar month before the
//! session, among those every tick provider holds, as known before the session opened.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU16;

use chrono::{Datelike, Months};
use strum::IntoEnumIterator;

use crate::common::market::industry::Industry;
use crate::common::market::record::BarInterval;
use crate::common::market::security_details::{
    CentralIndexKey, DetailsSnapshot, IndustryCode, SecurityDetails, SecurityType,
};
use crate::common::market::trade_bars::TradeBar;
use crate::common::market::{DollarVolume, IndexName, Symbol};
use crate::common::storage::TickProvider;
use crate::common::time::SessionDate;

/// How many names a universe keeps at most.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UniverseSize(NonZeroU16);

impl UniverseSize {
    pub fn new(names: NonZeroU16) -> Self {
        Self(names)
    }

    pub fn names(self) -> NonZeroU16 {
        self.0
    }
}

/// Which security types a universe ranks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admission {
    CommonStocks,
    /// Common stocks and the exchange-traded funds whose symbol is an `IndexName`.
    CommonStocksAndIndexes,
}

/// One name of a universe, ranked first for the largest prior-month dollar volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Member {
    symbol: Symbol,
    rank: NonZeroU16,
    dollar_volume: DollarVolume,
    industry_code: Option<IndustryCode>,
    central_index_key: Option<CentralIndexKey>,
}

impl Member {
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    pub fn rank(&self) -> NonZeroU16 {
        self.rank
    }

    pub fn dollar_volume(&self) -> DollarVolume {
        self.dollar_volume
    }

    pub fn industry_code(&self) -> Option<IndustryCode> {
        self.industry_code
    }

    pub fn central_index_key(&self) -> Option<CentralIndexKey> {
        self.central_index_key
    }

    /// The name's Fama-French industry, `Other` when its details carry no code.
    pub fn industry(&self) -> Industry {
        self.industry_code.map_or(Industry::Other, Industry::of)
    }
}

/// The names traded over the prior month and why each one left was not ranked; the causes never outnumber the names
/// traded.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Screened {
    traded: u32,
    undescribed: u32,
    not_admitted: u32,
    unheld: u32,
}

/// Counts whose causes outnumber the names traded, which no screen could produce.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{screened_out} names screened out of {traded} traded")]
pub struct ScreenedOutnumbersTraded {
    pub traded: u32,
    pub screened_out: u64,
}

impl Screened {
    pub fn new(
        traded: u32,
        undescribed: u32,
        not_admitted: u32,
        unheld: u32,
    ) -> Result<Self, ScreenedOutnumbersTraded> {
        let screened_out = u64::from(undescribed) + u64::from(not_admitted) + u64::from(unheld);
        match screened_out <= u64::from(traded) {
            true => Ok(Self {
                traded,
                undescribed,
                not_admitted,
                unheld,
            }),
            false => Err(ScreenedOutnumbersTraded {
                traded,
                screened_out,
            }),
        }
    }

    pub fn traded(&self) -> u32 {
        self.traded
    }

    /// Traded, but absent from the details or present without a security type.
    pub fn undescribed(&self) -> u32 {
        self.undescribed
    }

    /// Described, but as a security type the admission does not rank.
    pub fn not_admitted(&self) -> u32 {
        self.not_admitted
    }

    /// An admitted name some tick provider does not hold.
    pub fn unheld(&self) -> u32 {
        self.unheld
    }

    /// Held admitted names, ranked or past the size limit.
    pub fn passed(&self) -> u32 {
        self.traded - self.undescribed - self.not_admitted - self.unheld
    }
}

/// A session's ranked names, of which there is at least one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Universe {
    session: SessionDate,
    members: Vec<Member>,
    screened: Screened,
}

impl Universe {
    pub fn session(&self) -> SessionDate {
        self.session
    }

    /// Ranked first to last.
    pub fn members(&self) -> &[Member] {
        &self.members
    }

    pub fn screened(&self) -> Screened {
        self.screened
    }

    /// Names that passed the screen but ranked below the size limit.
    pub fn beyond_size(&self) -> u32 {
        let members = self
            .members
            .last()
            .map_or(0, |member| u32::from(member.rank().get()));
        self.screened.passed() - members
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UniverseRefusal {
    #[error("{symbol}'s bar is {interval}, not daily")]
    NotDaily {
        symbol: Symbol,
        interval: BarInterval,
    },
    /// A bar of the session itself or later, which the session could not have known.
    #[error("{symbol}'s bar of {bar_session} is not before {session}")]
    Lookahead {
        symbol: Symbol,
        bar_session: SessionDate,
        session: SessionDate,
    },
    /// Details of the session itself or later, fetched no earlier than the session they would describe.
    #[error("details as of {as_of} are not before {session}")]
    DetailsNotBeforeSession {
        as_of: SessionDate,
        session: SessionDate,
    },
    /// A second daily bar for one name and session, which would count its dollar volume twice.
    #[error("{symbol} has two bars of {bar_session}")]
    RepeatedBar {
        symbol: Symbol,
        bar_session: SessionDate,
    },
    #[error("{symbol} is described twice")]
    RepeatedDetails { symbol: Symbol },
    #[error("no name survived the screen: {screened:?}")]
    Empty { screened: Screened },
}

/// The `size` names of `details` that `admission` admits with the most dollar volume in `daily_bars` over the calendar
/// month before `session`, among those `held` says every tick provider holds; ties rank alphabetically.
pub fn universe<'a>(
    session: SessionDate,
    daily_bars: impl IntoIterator<Item = &'a TradeBar>,
    details: &DetailsSnapshot,
    held: impl Fn(TickProvider, &Symbol) -> bool,
    size: UniverseSize,
    admission: Admission,
) -> Result<Universe, UniverseRefusal> {
    if details.as_of() >= session {
        return Err(UniverseRefusal::DetailsNotBeforeSession {
            as_of: details.as_of(),
            session,
        });
    }
    let month = session
        .date()
        .with_day(1)
        .expect("every month has a first day");
    let prior_month = month - Months::new(1);
    let mut volumes: BTreeMap<&Symbol, DollarVolume> = BTreeMap::new();
    let mut seen: BTreeSet<(&Symbol, SessionDate)> = BTreeSet::new();
    for bar in daily_bars {
        if bar.interval() != BarInterval::OneDay {
            return Err(UniverseRefusal::NotDaily {
                symbol: bar.symbol().clone(),
                interval: bar.interval(),
            });
        }
        let bar_session = SessionDate::at(bar.timestamp());
        if bar_session >= session {
            return Err(UniverseRefusal::Lookahead {
                symbol: bar.symbol().clone(),
                bar_session,
                session,
            });
        }
        if !seen.insert((bar.symbol(), bar_session)) {
            return Err(UniverseRefusal::RepeatedBar {
                symbol: bar.symbol().clone(),
                bar_session,
            });
        }
        if (prior_month..month).contains(&bar_session.date()) {
            let volume = volumes.entry(bar.symbol()).or_default();
            *volume = volume.plus(bar.sums().totals().dollar_volume());
        }
    }
    let mut described: BTreeMap<&Symbol, &SecurityDetails> = BTreeMap::new();
    for detail in details.details() {
        if described.insert(detail.symbol(), detail).is_some() {
            return Err(UniverseRefusal::RepeatedDetails {
                symbol: detail.symbol().clone(),
            });
        }
    }
    let mut screened = Screened::default();
    let mut ranked = Vec::new();
    for (symbol, dollar_volume) in volumes {
        screened.traded += 1;
        let Some(detail) = described.get(symbol) else {
            screened.undescribed += 1;
            continue;
        };
        match detail
            .security_type()
            .map(|kind| admits(admission, kind, symbol))
        {
            None => screened.undescribed += 1,
            Some(false) => screened.not_admitted += 1,
            Some(true) => match TickProvider::iter().all(|provider| held(provider, symbol)) {
                true => ranked.push((dollar_volume, *detail)),
                false => screened.unheld += 1,
            },
        }
    }
    ranked.sort_by_key(|(dollar_volume, detail)| (Reverse(*dollar_volume), detail.symbol()));
    let members: Vec<Member> = ranked
        .into_iter()
        .zip((1..=size.0.get()).filter_map(NonZeroU16::new))
        .map(|((dollar_volume, detail), rank)| Member {
            symbol: detail.symbol().clone(),
            rank,
            dollar_volume,
            industry_code: detail.industry_code(),
            central_index_key: detail.central_index_key(),
        })
        .collect();
    match members.is_empty() {
        true => Err(UniverseRefusal::Empty { screened }),
        false => Ok(Universe {
            session,
            members,
            screened,
        }),
    }
}

/// The `size` names of `details` that `admission` admits with the most dollar volume in `daily_bars` over the calendar
/// month before `session`, without screening against per-provider tick holdings; ties rank alphabetically.
pub fn rank_session<'a>(
    session: SessionDate,
    daily_bars: impl IntoIterator<Item = &'a TradeBar>,
    details: &DetailsSnapshot,
    size: UniverseSize,
    admission: Admission,
) -> Result<Universe, UniverseRefusal> {
    universe(session, daily_bars, details, |_, _| true, size, admission)
}

/// Whether `admission` ranks `symbol`, described as `kind`.
fn admits(admission: Admission, kind: SecurityType, symbol: &Symbol) -> bool {
    match (admission, kind) {
        (
            Admission::CommonStocks | Admission::CommonStocksAndIndexes,
            SecurityType::CommonStock,
        ) => true,
        (Admission::CommonStocksAndIndexes, SecurityType::ExchangeTradedFund) => {
            symbol.as_str().parse::<IndexName>().is_ok()
        }
        (Admission::CommonStocks, SecurityType::ExchangeTradedFund)
        | (
            Admission::CommonStocks | Admission::CommonStocksAndIndexes,
            SecurityType::Warrant
            | SecurityType::DepositaryReceipt
            | SecurityType::Fund
            | SecurityType::Unit
            | SecurityType::StructuredProduct
            | SecurityType::PreferredStock
            | SecurityType::ExchangeTradedSecurity
            | SecurityType::ExchangeTradedNote
            | SecurityType::ExchangeTradedVehicle
            | SecurityType::Right
            | SecurityType::Index,
        ) => false,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use chrono::NaiveDate;
    use proptest::prelude::*;

    use super::*;
    use crate::common::market::aggregate::TradeTotals;
    use crate::common::market::trade_bars::TradeSums;
    use crate::common::market::{Price, Shares, TradeCount};

    fn session(month: u32, day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2025, month, day).unwrap())
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    /// `raw`'s daily bar of `day`, trading `shares` at $10.
    fn bar(raw: &str, day: SessionDate, shares: u32) -> TradeBar {
        let shares = Shares::whole(u64::from(shares)).unwrap();
        let dollar_volume = DollarVolume::of(Price::from_dollars(10.0).unwrap(), shares);
        TradeBar::new(
            symbol(raw),
            BarInterval::OneDay,
            day.regular_close(),
            TradeSums::new(
                TradeTotals::new(TradeCount::new(1), shares, dollar_volume),
                None,
                None,
            ),
        )
        .unwrap()
    }

    fn details(raw: &str, kind: Option<SecurityType>) -> SecurityDetails {
        SecurityDetails::new(
            symbol(raw),
            kind,
            Some(IndustryCode::from_code(3571).unwrap()),
            None,
            None,
            None,
            None,
            None,
        )
    }

    fn size(names: u16) -> UniverseSize {
        UniverseSize::new(NonZeroU16::new(names).unwrap())
    }

    fn symbols(universe: &Universe) -> Vec<&str> {
        universe
            .members()
            .iter()
            .map(|member| member.symbol().as_str())
            .collect()
    }

    /// Only May's bars rank a June session, so June's own earlier sessions and April's are ignored; a name some
    /// provider does not hold, a fund and an undescribed name are each counted by cause.
    #[test]
    fn test_a_universe_ranks_the_prior_month_among_held_common_stocks() {
        let bars = [
            bar("AAA", session(5, 1), 100),
            bar("AAA", session(5, 30), 100),
            bar("BBB", session(5, 15), 300),
            bar("CCC", session(4, 30), 10_000),
            bar("CCC", session(6, 2), 10_000),
            bar("CCC", session(5, 2), 50),
            bar("SPY", session(5, 2), 99_000),
            bar("ZZZ", session(5, 2), 99_000),
            bar("UNH", session(5, 2), 99_000),
            bar("NEW", session(5, 2), 99_000),
        ];
        let described = [
            details("AAA", Some(SecurityType::CommonStock)),
            details("BBB", Some(SecurityType::CommonStock)),
            details("CCC", Some(SecurityType::CommonStock)),
            details("SPY", Some(SecurityType::ExchangeTradedFund)),
            details("UNH", Some(SecurityType::CommonStock)),
            details("ZZZ", None),
        ];
        let held = |provider: TickProvider, symbol: &Symbol| match provider {
            TickProvider::Massive => true,
            TickProvider::Alpaca => symbol.as_str() != "UNH",
        };
        let universe = universe(
            session(6, 16),
            &bars,
            &DetailsSnapshot::new(session(6, 13), described.to_vec()),
            held,
            size(2),
            Admission::CommonStocks,
        )
        .unwrap();
        assert_eq!(symbols(&universe), ["BBB", "AAA"]);
        assert_eq!(
            universe
                .members()
                .iter()
                .map(|member| (member.rank().get(), member.dollar_volume().dollars()))
                .collect::<Vec<_>>(),
            [(1, 3000.0), (2, 2000.0)]
        );
        assert_eq!(
            universe.members()[0].industry(),
            Industry::BusinessEquipment
        );
        assert_eq!(universe.screened(), Screened::new(7, 2, 1, 1).unwrap());
        assert_eq!(universe.beyond_size(), 1);
    }

    /// Ranking a session without a tick-holdings predicate produces the same universe as calling `universe` with every
    /// name held.
    #[test]
    fn test_rank_session_agrees_with_unscreened_universe() {
        let bars = [
            bar("AAA", session(5, 1), 150),
            bar("AAA", session(5, 20), 150),
            bar("BBB", session(5, 15), 300),
            bar("CCC", session(5, 10), 100),
            bar("CCC", session(4, 30), 10_000),
            bar("SPY", session(5, 12), 500),
            bar("NEW", session(5, 12), 900),
        ];
        let described = [
            details("AAA", Some(SecurityType::CommonStock)),
            details("BBB", Some(SecurityType::CommonStock)),
            details("CCC", Some(SecurityType::CommonStock)),
            details("SPY", Some(SecurityType::ExchangeTradedFund)),
        ];
        let snapshot = DetailsSnapshot::new(session(6, 13), described.to_vec());

        let ranked = rank_session(
            session(6, 16),
            &bars,
            &snapshot,
            size(2),
            Admission::CommonStocks,
        )
        .unwrap();
        let unscreened = universe(
            session(6, 16),
            &bars,
            &snapshot,
            |_, _| true,
            size(2),
            Admission::CommonStocks,
        )
        .unwrap();
        assert_eq!(ranked, unscreened);
        assert_eq!(symbols(&ranked), ["AAA", "BBB"]);
        assert_eq!(
            ranked
                .members()
                .iter()
                .map(|member| (member.rank().get(), member.dollar_volume().dollars()))
                .collect::<Vec<_>>(),
            [(1, 3000.0), (2, 3000.0)]
        );
        assert_eq!(ranked.screened(), Screened::new(5, 1, 1, 0).unwrap());
        assert_eq!(ranked.beyond_size(), 1);

        let with_indexes = rank_session(
            session(6, 16),
            &bars,
            &snapshot,
            size(2),
            Admission::CommonStocksAndIndexes,
        )
        .unwrap();
        let unscreened_indexes = universe(
            session(6, 16),
            &bars,
            &snapshot,
            |_, _| true,
            size(2),
            Admission::CommonStocksAndIndexes,
        )
        .unwrap();
        assert_eq!(with_indexes, unscreened_indexes);
        assert_eq!(symbols(&with_indexes), ["SPY", "AAA"]);
        assert_eq!(with_indexes.screened(), Screened::new(5, 1, 0, 0).unwrap());
        assert_eq!(with_indexes.beyond_size(), 2);
    }

    /// An index fund ranks by its dollar volume like any common stock only under the opt-in, while a fund whose symbol
    /// names no index and an index-named symbol of another type are never admitted.
    #[test]
    fn test_index_funds_are_admitted_only_when_asked_for() {
        let bars = [
            bar("AAA", session(5, 2), 200),
            bar("SPY", session(5, 2), 900),
            bar("QQQ", session(5, 2), 100),
            bar("IWM", session(5, 2), 800),
            bar("XYZ", session(5, 2), 700),
        ];
        let described = [
            details("AAA", Some(SecurityType::CommonStock)),
            details("SPY", Some(SecurityType::ExchangeTradedFund)),
            details("QQQ", Some(SecurityType::ExchangeTradedFund)),
            details("IWM", Some(SecurityType::ExchangeTradedFund)),
            details("XYZ", Some(SecurityType::Index)),
        ];
        let snapshot = DetailsSnapshot::new(session(6, 13), described.to_vec());
        let build = |admission| {
            universe(
                session(6, 16),
                &bars,
                &snapshot,
                |_, _| true,
                size(5),
                admission,
            )
            .unwrap()
        };
        let indexes = build(Admission::CommonStocksAndIndexes);
        assert_eq!(symbols(&indexes), ["SPY", "AAA", "QQQ"]);
        assert_eq!(indexes.screened(), Screened::new(5, 0, 2, 0).unwrap());
        let common = build(Admission::CommonStocks);
        assert_eq!(symbols(&common), ["AAA"]);
        assert_eq!(common.screened(), Screened::new(5, 0, 4, 0).unwrap());
        let index_typed = universe(
            session(6, 16),
            &bars,
            &DetailsSnapshot::new(
                session(6, 13),
                vec![
                    details("AAA", Some(SecurityType::CommonStock)),
                    details("SPY", Some(SecurityType::Index)),
                ],
            ),
            |_, _| true,
            size(5),
            Admission::CommonStocksAndIndexes,
        )
        .unwrap();
        assert_eq!(symbols(&index_typed), ["AAA"]);
    }

    /// A bar of the session or after it, details postdating it, a bar not daily, a repeated bar or description and a
    /// screen leaving nobody are each refused with what produced the refusal.
    #[test]
    fn test_a_universe_refuses_what_the_session_could_not_know() {
        let common = [details("AAA", Some(SecurityType::CommonStock))];
        let build = |bars: &[TradeBar], as_of: SessionDate| {
            let snapshot = DetailsSnapshot::new(as_of, common.to_vec());
            universe(
                session(6, 16),
                bars,
                &snapshot,
                |_, _| true,
                size(5),
                Admission::CommonStocks,
            )
        };
        assert_eq!(
            build(&[bar("AAA", session(6, 16), 1)], session(6, 13)),
            Err(UniverseRefusal::Lookahead {
                symbol: symbol("AAA"),
                bar_session: session(6, 16),
                session: session(6, 16),
            })
        );
        assert_eq!(
            build(&[], session(6, 16)),
            Err(UniverseRefusal::DetailsNotBeforeSession {
                as_of: session(6, 16),
                session: session(6, 16),
            })
        );
        let minute = TradeBar::new(
            symbol("AAA"),
            BarInterval::OneMinute,
            session(5, 2).regular_close(),
            *bar("AAA", session(5, 2), 1).sums(),
        )
        .unwrap();
        assert_eq!(
            build(&[minute], session(6, 13)),
            Err(UniverseRefusal::NotDaily {
                symbol: symbol("AAA"),
                interval: BarInterval::OneMinute,
            })
        );
        assert_eq!(
            build(
                &[bar("AAA", session(5, 2), 1), bar("AAA", session(5, 2), 2)],
                session(6, 13)
            ),
            Err(UniverseRefusal::RepeatedBar {
                symbol: symbol("AAA"),
                bar_session: session(5, 2),
            })
        );
        let twice = [
            details("AAA", Some(SecurityType::CommonStock)),
            details("AAA", Some(SecurityType::Fund)),
        ];
        assert_eq!(
            universe(
                session(6, 16),
                &[bar("AAA", session(5, 2), 1)],
                &DetailsSnapshot::new(session(6, 13), twice.to_vec()),
                |_, _| true,
                size(5),
                Admission::CommonStocks,
            ),
            Err(UniverseRefusal::RepeatedDetails {
                symbol: symbol("AAA"),
            })
        );
        assert_eq!(
            build(&[bar("BBB", session(5, 2), 1)], session(6, 13)),
            Err(UniverseRefusal::Empty {
                screened: Screened::new(1, 1, 0, 0).unwrap(),
            })
        );
    }

    /// Counts whose causes exceed the names traded are refused with both totals, even past `u32`'s range, and
    /// counts that exactly cover the names traded pass nothing.
    #[test]
    fn test_screened_counts_never_outnumber_the_names_traded() {
        assert_eq!(
            Screened::new(3, 1, 2, 1),
            Err(ScreenedOutnumbersTraded {
                traded: 3,
                screened_out: 4,
            })
        );
        assert_eq!(
            Screened::new(u32::MAX, u32::MAX, u32::MAX, 0),
            Err(ScreenedOutnumbersTraded {
                traded: 4_294_967_295,
                screened_out: 8_589_934_590,
            })
        );
        assert_eq!(Screened::new(4, 1, 2, 1).unwrap().passed(), 0);
        assert_eq!(Screened::new(9, 1, 2, 1).unwrap().passed(), 5);
    }

    const NAMES: [&str; 8] = ["AAA", "BBB", "CCC", "DDD", "EEE", "FFF", "GGG", "HHH"];

    /// Bars for eight names over May, with each name a common stock or not and held or not.
    fn market() -> impl Strategy<Value = (Vec<TradeBar>, Vec<SecurityDetails>, BTreeSet<String>)> {
        (
            prop::collection::vec((0..NAMES.len(), 1..31u32, 1..1000u32), 0..40),
            prop::collection::vec((any::<bool>(), any::<bool>()), NAMES.len()),
        )
            .prop_map(|(trades, kinds)| {
                let bars = trades
                    .into_iter()
                    .map(|(name, day, shares)| ((name, day), shares))
                    .collect::<BTreeMap<_, _>>()
                    .into_iter()
                    .map(|((name, day), shares)| bar(NAMES[name], session(5, day), shares))
                    .collect();
                let described = NAMES
                    .iter()
                    .zip(&kinds)
                    .map(|(name, (common, _))| {
                        let kind = match common {
                            true => SecurityType::CommonStock,
                            false => SecurityType::PreferredStock,
                        };
                        details(name, Some(kind))
                    })
                    .collect();
                let held = NAMES
                    .iter()
                    .zip(&kinds)
                    .filter(|(_, (_, held))| *held)
                    .map(|(name, _)| name.to_string())
                    .collect();
                (bars, described, held)
            })
    }

    proptest! {
        /// The order bars arrive in changes nothing, a smaller universe is the larger one's head, ranks count from one
        /// with dollar volume never rising, every member is a held common stock, and every name traded is ranked or
        /// counted by its cause.
        #[test]
        fn test_a_universe_is_an_ordered_prefix_of_the_held_common_stocks(
            (bars, described, held) in market(),
            names in 1..8u16,
        ) {
            let held_by = |_: TickProvider, symbol: &Symbol| held.contains(symbol.as_str());
            let snapshot = DetailsSnapshot::new(session(6, 1), described);
            let build = |bars: &[TradeBar], names: u16| {
                universe(session(6, 16), bars, &snapshot, held_by, size(names), Admission::CommonStocks)
            };
            let mut reversed = bars.clone();
            reversed.reverse();
            prop_assert_eq!(build(&bars, names), build(&reversed, names));
            let every = match build(&bars, 8) {
                Ok(every) => every,
                Err(UniverseRefusal::Empty { screened }) => {
                    prop_assert_eq!(screened.traded(), screened.not_admitted() + screened.unheld());
                    return Ok(());
                }
                Err(refusal) => return Err(TestCaseError::fail(format!("{refusal}"))),
            };
            let smaller = build(&bars, names).unwrap();
            prop_assert!(every.members().starts_with(smaller.members()));
            prop_assert_eq!(smaller.members().len(), every.members().len().min(usize::from(names)));
            prop_assert_eq!(every.beyond_size(), 0);
            prop_assert_eq!(
                usize::try_from(smaller.beyond_size()).unwrap(),
                every.members().len() - smaller.members().len()
            );
            for (index, member) in every.members().iter().enumerate() {
                prop_assert_eq!(usize::from(member.rank().get()), index + 1);
                prop_assert!(held.contains(member.symbol().as_str()));
                prop_assert!(snapshot.details().iter().any(|detail| detail.symbol() == member.symbol()
                    && detail.security_type() == Some(SecurityType::CommonStock)));
            }
            prop_assert!(every.members().windows(2).all(|pair| pair[0].dollar_volume() >= pair[1].dollar_volume()));
            let screened = every.screened();
            prop_assert_eq!(
                screened.traded(),
                screened.undescribed() + screened.not_admitted() + screened.unheld()
                    + u32::try_from(every.members().len()).unwrap()
            );
            prop_assert_eq!(usize::try_from(screened.passed()).unwrap(), every.members().len());
        }
    }
}
