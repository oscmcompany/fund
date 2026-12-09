//! A quote's conditions as Massive codes them, and which of them make the quote a name's touch: one carrying a firm
//! code and no code that withdraws it, while a trading pause and its resumption carry no touch at all.

use std::collections::BTreeMap;

use crate::common::market::trade_bars::{ConditionLetter, Tape};

/// One of Massive's bbo quote conditions, by its vendor code.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
#[repr(u16)]
pub enum QuoteCondition {
    Regular = 0,
    RegularTwoSidedOpen = 1,
    /// Listed by the vendor under `nbbo` alone, spelled `Y` on the unlisted trading plan's tape.
    RegularOneSidedOpen = 2,
    SlowAsk = 3,
    SlowBid = 4,
    SlowBidAsk = 5,
    SlowDueLrpBid = 6,
    SlowDueLrpAsk = 7,
    SlowDueNyseLrp = 8,
    SlowDueSetSlowListBidAsk = 9,
    ManualAskAutomatedBid = 10,
    ManualBidAutomatedAsk = 11,
    ManualBidAndAsk = 12,
    Opening = 13,
    Closing = 14,
    Closed = 15,
    Resume = 16,
    FastTrading = 17,
    TradingRangeIndication = 18,
    MarketMakerQuotesClosed = 19,
    NonFirm = 20,
    NewsDissemination = 21,
    OrderInflux = 22,
    OrderImbalance = 23,
    DueToRelatedSecurityNewsDissemination = 24,
    DueToRelatedSecurityNewsPending = 25,
    AdditionalInformation = 26,
    NewsPending = 27,
    AdditionalInformationDueToRelatedSecurity = 28,
    DueToRelatedSecurity = 29,
    InViewOfCommon = 30,
    EquipmentChangeover = 31,
    NoOpenNoResume = 32,
    SubPennyTrading = 33,
    AutomatedBidNoOfferNoBid = 34,
    LuldPriceBand = 35,
    MarketWideCircuitBreakerLevel1 = 36,
    MarketWideCircuitBreakerLevel2 = 37,
    MarketWideCircuitBreakerLevel3 = 38,
    RepublishedLuldPriceBand = 39,
    OnDemandAuction = 40,
    CashOnlySettlement = 41,
    NextDaySettlement = 42,
    LuldTradingPause = 43,
    SlowDueLrpBidAsk = 71,
    Cancel = 80,
    CorrectedPriceIndication = 81,
    SipGenerated = 82,
    Unknown = 83,
    CrossedMarket = 84,
    LockedMarket = 85,
    DepthOnOfferSide = 86,
    DepthOnBidSide = 87,
    DepthOnBidAndOffer = 88,
    PreOpeningIndication = 89,
    SyndicateBid = 90,
    PreSyndicateBid = 91,
    PenaltyBid = 92,
    CqsGenerated = 94,
}

/// What one condition says of the quote it rides on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Standing {
    /// The venue stands behind the quote.
    Firm,
    /// Says something beside the quote and neither makes nor withdraws a touch.
    Qualifier,
    /// Withdraws the quote as a touch: an indication, a closed book, or a quote the venue does not stand behind.
    NotFirm,
    Pauses,
    Resumes,
}

/// A name's trading pausing or resuming, as a quote's conditions said.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, strum::Display, strum::IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum Halt {
    Paused,
    Resumed,
}

/// What a quote is, read from all its conditions together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum QuoteClass {
    /// Firm, so it sets the name's touch.
    Touch,
    /// A pause or resumption, which carries no touch; a pause outranks every other code on the quote.
    Halt(Halt),
    /// Withdrawn by the first condition that withdraws it.
    NotFirm(QuoteCondition),
    /// No condition made it firm, as a quote of qualifiers alone.
    Unqualified,
}

impl QuoteCondition {
    pub fn code(self) -> u16 {
        self as u16
    }

    /// The condition Massive codes as `code`, `None` for a code it does not list.
    pub fn from_code(code: u16) -> Option<Self> {
        <Self as strum::IntoEnumIterator>::iter().find(|condition| condition.code() == code)
    }

    pub fn standing(self) -> Standing {
        match self {
            Self::Regular
            | Self::RegularTwoSidedOpen
            | Self::RegularOneSidedOpen
            | Self::SlowAsk
            | Self::SlowBid
            | Self::SlowBidAsk
            | Self::SlowDueLrpBid
            | Self::SlowDueLrpAsk
            | Self::SlowDueNyseLrp
            | Self::SlowDueSetSlowListBidAsk
            | Self::SlowDueLrpBidAsk
            | Self::ManualAskAutomatedBid
            | Self::ManualBidAutomatedAsk
            | Self::ManualBidAndAsk
            | Self::Opening
            | Self::Closing
            | Self::FastTrading => Standing::Firm,
            Self::Closed
            | Self::TradingRangeIndication
            | Self::MarketMakerQuotesClosed
            | Self::NonFirm
            | Self::NoOpenNoResume
            | Self::Cancel
            | Self::Unknown
            | Self::PreOpeningIndication => Standing::NotFirm,
            Self::LuldTradingPause => Standing::Pauses,
            Self::Resume => Standing::Resumes,
            // A corrected price rides on most regular quotes, so on its own it withdraws nothing.
            Self::CorrectedPriceIndication
            | Self::NewsDissemination
            | Self::OrderInflux
            | Self::OrderImbalance
            | Self::DueToRelatedSecurityNewsDissemination
            | Self::DueToRelatedSecurityNewsPending
            | Self::AdditionalInformation
            | Self::NewsPending
            | Self::AdditionalInformationDueToRelatedSecurity
            | Self::DueToRelatedSecurity
            | Self::InViewOfCommon
            | Self::EquipmentChangeover
            | Self::SubPennyTrading
            | Self::AutomatedBidNoOfferNoBid
            | Self::LuldPriceBand
            | Self::MarketWideCircuitBreakerLevel1
            | Self::MarketWideCircuitBreakerLevel2
            | Self::MarketWideCircuitBreakerLevel3
            | Self::RepublishedLuldPriceBand
            | Self::OnDemandAuction
            | Self::CashOnlySettlement
            | Self::NextDaySettlement
            | Self::SipGenerated
            | Self::CrossedMarket
            | Self::LockedMarket
            | Self::DepthOnOfferSide
            | Self::DepthOnBidSide
            | Self::DepthOnBidAndOffer
            | Self::SyndicateBid
            | Self::PreSyndicateBid
            | Self::PenaltyBid
            | Self::CqsGenerated => Standing::Qualifier,
        }
    }
}

/// The class of a quote carrying `conditions`: a pause first, then a resumption, then the first withdrawing code,
/// then a touch where a firm code is present, else unqualified.
pub fn classify(conditions: &[QuoteCondition]) -> QuoteClass {
    let standing = |wanted: Standing| {
        conditions
            .iter()
            .copied()
            .find(|condition| condition.standing() == wanted)
    };
    match (
        standing(Standing::Pauses),
        standing(Standing::Resumes),
        standing(Standing::NotFirm),
        standing(Standing::Firm),
    ) {
        (Some(_), _, _, _) => QuoteClass::Halt(Halt::Paused),
        (None, Some(_), _, _) => QuoteClass::Halt(Halt::Resumed),
        (None, None, Some(withdrawn), _) => QuoteClass::NotFirm(withdrawn),
        (None, None, None, Some(_)) => QuoteClass::Touch,
        (None, None, None, None) => QuoteClass::Unqualified,
    }
}

/// Which family of the vendor's listing a bbo condition belongs to.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[strum(serialize_all = "snake_case")]
pub enum ListedKind {
    QuoteCondition,
    SettlementCondition,
    SipGeneratedFlag,
    MarketCondition,
}

/// The vendor's display name for a listed condition, kept only to read the table by.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ListedName(String);

impl ListedName {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One row of the vendor's bbo condition listing.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ListedQuoteCondition {
    code: u16,
    retired: bool,
    kind: ListedKind,
    name: ListedName,
    consolidated_tape_letter: Option<ConditionLetter>,
    unlisted_trading_letter: Option<ConditionLetter>,
}

impl ListedQuoteCondition {
    pub fn new(
        code: u16,
        retired: bool,
        kind: ListedKind,
        name: ListedName,
        consolidated_tape_letter: Option<ConditionLetter>,
        unlisted_trading_letter: Option<ConditionLetter>,
    ) -> Self {
        Self {
            code,
            retired,
            kind,
            name,
            consolidated_tape_letter,
            unlisted_trading_letter,
        }
    }

    pub fn code(&self) -> u16 {
        self.code
    }

    pub fn retired(&self) -> bool {
        self.retired
    }

    pub fn kind(&self) -> ListedKind {
        self.kind
    }

    pub fn name(&self) -> &ListedName {
        &self.name
    }

    pub fn consolidated_tape_letter(&self) -> Option<ConditionLetter> {
        self.consolidated_tape_letter
    }

    pub fn unlisted_trading_letter(&self) -> Option<ConditionLetter> {
        self.unlisted_trading_letter
    }
}

/// Why a listing is not a table: two current rows share a code, so a quote's code would read two ways.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("quote condition {code} is listed twice as current")]
pub struct DuplicateQuoteCondition {
    pub code: u16,
}

/// The vendor's bbo condition listing, in code order with a retired row after the current one of its code.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteConditionTable(Vec<ListedQuoteCondition>);

impl QuoteConditionTable {
    pub fn new(mut rows: Vec<ListedQuoteCondition>) -> Result<Self, DuplicateQuoteCondition> {
        rows.sort();
        if let Some(pair) = rows
            .windows(2)
            .find(|pair| pair[0].code == pair[1].code && !pair[0].retired && !pair[1].retired)
        {
            return Err(DuplicateQuoteCondition { code: pair[0].code });
        }
        Ok(Self(rows))
    }

    pub fn rows(&self) -> &[ListedQuoteCondition] {
        &self.0
    }
}

/// A code the vendor lists that `QuoteCondition` does not name, so a quote carrying it could not be classified.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the vendor lists bbo condition {code} ({}) which no quote condition names", .name.as_str())]
pub struct UnknownQuoteCondition {
    pub code: u16,
    pub name: ListedName,
}

/// Refuses `table` when a current row lists a code `QuoteCondition` does not name, so a vendor's new code stops the
/// read instead of reading as unqualified; a retired row no quote carries is not checked. `latest_quote_conditions`
/// runs it on every load, which the heal and the study path both take, and `QuoteLetters::of` runs it again.
pub fn check(table: &QuoteConditionTable) -> Result<(), UnknownQuoteCondition> {
    match table
        .rows()
        .iter()
        .find(|row| !row.retired && QuoteCondition::from_code(row.code).is_none())
    {
        Some(row) => Err(UnknownQuoteCondition {
            code: row.code,
            name: row.name.clone(),
        }),
        None => Ok(()),
    }
}

/// Why a listing's letters cannot place a quote's conditions.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LettersRefusal {
    #[error("{0}")]
    Unknown(#[from] UnknownQuoteCondition),
    /// Two current quote conditions spelled with one letter on one tape, so a quote carrying it reads two ways.
    #[error("the letter {} names conditions {first} and {second} on {tape:?}", .letter.get())]
    Ambiguous {
        tape: Tape,
        letter: ConditionLetter,
        first: u16,
        second: u16,
    },
}

/// The quote conditions a tape's letters spell, from the current quote-condition rows of the vendor's listing: tapes
/// A and B under the consolidated tape's letters, tape C under the unlisted trading plan's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuoteLetters(BTreeMap<(Tape, ConditionLetter), QuoteCondition>);

impl QuoteLetters {
    pub fn of(table: &QuoteConditionTable) -> Result<Self, LettersRefusal> {
        check(table)?;
        let mut letters: BTreeMap<(Tape, ConditionLetter), QuoteCondition> = BTreeMap::new();
        for row in table.rows().iter().filter(|row| {
            !row.retired
                && match row.kind {
                    ListedKind::QuoteCondition => true,
                    ListedKind::SettlementCondition
                    | ListedKind::SipGeneratedFlag
                    | ListedKind::MarketCondition => false,
                }
        }) {
            let condition = QuoteCondition::from_code(row.code).expect("checked above");
            for (tape, letter) in [
                (Tape::ConsolidatedTape, row.consolidated_tape_letter),
                (Tape::UnlistedTrading, row.unlisted_trading_letter),
            ] {
                let Some(letter) = letter else { continue };
                if let Some(first) = letters.insert((tape, letter), condition) {
                    return Err(LettersRefusal::Ambiguous {
                        tape,
                        letter,
                        first: first.code(),
                        second: row.code,
                    });
                }
            }
        }
        Ok(Self(letters))
    }

    /// The condition `letter` spells on `tape`, `None` for a letter the listing does not spell there.
    pub fn condition(&self, tape: Tape, letter: ConditionLetter) -> Option<QuoteCondition> {
        self.0.get(&(tape, letter)).copied()
    }
}

#[cfg(test)]
mod tests {
    use strum::IntoEnumIterator;

    use super::*;

    fn listed(code: u16, retired: bool) -> ListedQuoteCondition {
        ListedQuoteCondition::new(
            code,
            retired,
            ListedKind::QuoteCondition,
            ListedName::new(format!("condition {code}")),
            None,
            None,
        )
    }

    #[test]
    fn test_every_condition_round_trips_through_its_code_and_its_name() {
        for condition in QuoteCondition::iter() {
            assert_eq!(QuoteCondition::from_code(condition.code()), Some(condition));
            assert_eq!(condition.to_string().parse(), Ok(condition));
        }
        assert_eq!(QuoteCondition::iter().count(), 59);
        assert_eq!(QuoteCondition::from_code(93), None);
        assert_eq!(QuoteCondition::LuldTradingPause.code(), 43);
        assert_eq!(QuoteCondition::NonFirm.to_string(), "non_firm");
        for kind in ListedKind::iter() {
            assert_eq!(kind.to_string().parse(), Ok(kind));
        }
        assert_eq!(
            ListedKind::SipGeneratedFlag.to_string(),
            "sip_generated_flag"
        );
    }

    #[test]
    fn test_a_quote_is_a_touch_only_with_a_firm_code_and_none_withdrawing_it() {
        let class = |codes: &[u16]| {
            classify(
                &codes
                    .iter()
                    .map(|code| QuoteCondition::from_code(*code).unwrap())
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(class(&[1, 81]), QuoteClass::Touch);
        assert_eq!(class(&[1]), QuoteClass::Touch);
        assert_eq!(class(&[3]), QuoteClass::Touch);
        assert_eq!(class(&[81]), QuoteClass::Unqualified);
        assert_eq!(class(&[]), QuoteClass::Unqualified);
        assert_eq!(class(&[20]), QuoteClass::NotFirm(QuoteCondition::NonFirm));
        assert_eq!(
            class(&[1, 18]),
            QuoteClass::NotFirm(QuoteCondition::TradingRangeIndication)
        );
        for withdrawn in [15, 18, 19, 20, 32] {
            assert!(matches!(class(&[withdrawn]), QuoteClass::NotFirm(_)));
        }
        assert_eq!(class(&[43, 1]), QuoteClass::Halt(Halt::Paused));
        assert_eq!(class(&[16, 20]), QuoteClass::Halt(Halt::Resumed));
    }

    /// Letters place conditions per tape from current quote-condition rows only: tape A and B read the consolidated
    /// letter, tape C the unlisted one, a retired or settlement row spells nothing, and a letter two current rows
    /// share on one tape refuses the listing.
    #[test]
    fn test_letters_place_quote_conditions_by_tape() {
        let row = |code, retired, kind, cta: Option<char>, utp: Option<char>| {
            ListedQuoteCondition::new(
                code,
                retired,
                kind,
                ListedName::new(format!("condition {code}")),
                cta.map(ConditionLetter::of),
                utp.map(ConditionLetter::of),
            )
        };
        let table = QuoteConditionTable::new(vec![
            row(1, false, ListedKind::QuoteCondition, Some('R'), Some('R')),
            row(13, false, ListedKind::QuoteCondition, Some('O'), Some('O')),
            row(26, true, ListedKind::QuoteCondition, Some('M'), Some('M')),
            row(43, false, ListedKind::QuoteCondition, Some('M'), Some('M')),
            row(41, false, ListedKind::SettlementCondition, Some('A'), None),
            row(81, false, ListedKind::QuoteCondition, None, Some('C')),
        ])
        .unwrap();
        let letters = QuoteLetters::of(&table).unwrap();
        let read = |tape, letter| letters.condition(tape, ConditionLetter::of(letter));
        assert_eq!(
            read(Tape::ConsolidatedTape, 'R'),
            Some(QuoteCondition::RegularTwoSidedOpen)
        );
        assert_eq!(
            read(Tape::UnlistedTrading, 'O'),
            Some(QuoteCondition::Opening)
        );
        assert_eq!(
            read(Tape::ConsolidatedTape, 'M'),
            Some(QuoteCondition::LuldTradingPause)
        );
        assert_eq!(
            read(Tape::UnlistedTrading, 'C'),
            Some(QuoteCondition::CorrectedPriceIndication)
        );
        assert_eq!(read(Tape::ConsolidatedTape, 'C'), None);
        assert_eq!(read(Tape::ConsolidatedTape, 'A'), None);
        assert_eq!(read(Tape::UnlistedTrading, 'Y'), None);
        let ambiguous = QuoteConditionTable::new(vec![
            row(1, false, ListedKind::QuoteCondition, Some('R'), None),
            row(13, false, ListedKind::QuoteCondition, Some('R'), None),
        ])
        .unwrap();
        assert_eq!(
            QuoteLetters::of(&ambiguous),
            Err(LettersRefusal::Ambiguous {
                tape: Tape::ConsolidatedTape,
                letter: ConditionLetter::of('R'),
                first: 1,
                second: 13,
            })
        );
    }

    #[test]
    fn test_the_check_refuses_a_listed_code_no_condition_names() {
        let table =
            QuoteConditionTable::new(vec![listed(1, false), listed(30, false), listed(30, true)])
                .unwrap();
        assert_eq!(check(&table), Ok(()));
        // A retired row the enum does not name is history no quote carries, so it passes.
        let table = QuoteConditionTable::new(vec![listed(1, false), listed(93, true)]).unwrap();
        assert_eq!(check(&table), Ok(()));
        let table = QuoteConditionTable::new(vec![listed(1, false), listed(93, false)]).unwrap();
        assert_eq!(
            check(&table),
            Err(UnknownQuoteCondition {
                code: 93,
                name: ListedName::new("condition 93")
            })
        );
        assert_eq!(
            QuoteConditionTable::new(vec![listed(30, false), listed(30, false)]),
            Err(DuplicateQuoteCondition { code: 30 })
        );
    }
}
