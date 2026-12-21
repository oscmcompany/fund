//! Whether a name is halted: its quote conditions pausing it, or under the quote-gap rule a silence with no firm quote
//! or print; one per-name state both the fold and the labeler advance over the same events.

use std::str::FromStr;

use chrono::{DateTime, TimeDelta, Utc};

use crate::common::market::quote_conditions::Halt;

/// What tells a name is halted: its quote conditions alone, or those and a silence of a quote gap, for tapes whose
/// quotes carry no halt codes and pauses a vendor marks only by withdrawing its quotes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub enum HaltRule {
    /// Conditions alone; a pause no resumption code closes ends at the first firm quote after a print of the name or
    /// `unresumed_pause` into it.
    Conditions { unresumed_pause: HaltSpan },
    /// Conditions and a silence of the gap, which also bounds a pause no resumption code closes.
    QuoteGap(HaltSpan),
}

/// A span a halt rule reads by: how long a pause runs unresumed, or a name goes unseen; positive by construction.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct HaltSpan(TimeDelta);

/// Why a halt span was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum HaltSpanRefusal {
    #[error("a halt span must be positive, not {span}")]
    NotPositive { span: TimeDelta },
}

impl HaltSpan {
    pub fn new(span: TimeDelta) -> Result<Self, HaltSpanRefusal> {
        match span > TimeDelta::zero() {
            true => Ok(Self(span)),
            false => Err(HaltSpanRefusal::NotPositive { span }),
        }
    }

    pub fn span(self) -> TimeDelta {
        self.0
    }
}

/// The name a rule is spelled under, its span in milliseconds after the `=`.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
enum HaltRuleName {
    #[strum(serialize = "conditions_unresumed_pause_milliseconds")]
    Conditions,
    #[strum(serialize = "conditions_and_quote_gap_milliseconds")]
    QuoteGap,
}

/// How an event fold reads halts: under a model's declared `HaltRule`, or under quote conditions alone when no
/// forecast entry declares one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldHalts {
    Declared(HaltRule),
    /// A pause no resumption code closes ends at the first firm quote after a print of the name, and at nothing else:
    /// a paused name reopens with a print, firm quotes can stand through the pause before it, and no model's labels
    /// declare a span to hold the fold to.
    Unforecast,
}

impl From<HaltRule> for FoldHalts {
    fn from(rule: HaltRule) -> Self {
        Self::Declared(rule)
    }
}

impl FoldHalts {
    fn unresumed_pause(self) -> Option<TimeDelta> {
        match self {
            Self::Declared(rule) => Some(rule.unresumed_pause()),
            Self::Unforecast => None,
        }
    }

    fn silent(self, last_seen: DateTime<Utc>, until: DateTime<Utc>) -> bool {
        match self {
            Self::Declared(rule) => rule.silent(last_seen, until),
            Self::Unforecast => false,
        }
    }
}

impl HaltRule {
    /// The name the rule is spelled under.
    fn name(self) -> HaltRuleName {
        match self {
            Self::Conditions { .. } => HaltRuleName::Conditions,
            Self::QuoteGap(_) => HaltRuleName::QuoteGap,
        }
    }

    /// How long a pause no resumption code closes lasts before a firm quote alone ends it.
    pub fn unresumed_pause(self) -> TimeDelta {
        match self {
            Self::Conditions { unresumed_pause } => unresumed_pause.span(),
            Self::QuoteGap(gap) => gap.span(),
        }
    }

    /// Whether a silence from `last_seen` to `until` reads as a halt.
    pub fn silent(self, last_seen: DateTime<Utc>, until: DateTime<Utc>) -> bool {
        match self {
            Self::Conditions { .. } => false,
            Self::QuoteGap(gap) => until - last_seen >= gap.span(),
        }
    }
}

impl std::fmt::Display for HaltRule {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "{}={}",
            self.name(),
            self.unresumed_pause().num_milliseconds()
        )
    }
}

/// Why a spelled halt rule was not read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HaltRuleRefusal {
    #[error(
        "`{spelled}` is not `{}=<ms>` or `{}=<ms>`",
        HaltRuleName::Conditions,
        HaltRuleName::QuoteGap
    )]
    Unspelled { spelled: String },
    #[error(transparent)]
    Span(#[from] HaltSpanRefusal),
}

impl FromStr for HaltRule {
    type Err = HaltRuleRefusal;

    fn from_str(spelled: &str) -> Result<Self, Self::Err> {
        let unspelled = || HaltRuleRefusal::Unspelled {
            spelled: spelled.to_string(),
        };
        let (name, milliseconds) = spelled.split_once('=').ok_or_else(unspelled)?;
        let milliseconds: u32 = milliseconds.parse().map_err(|_| unspelled())?;
        let span = HaltSpan::new(TimeDelta::milliseconds(i64::from(milliseconds)))?;
        match name.parse().map_err(|_| unspelled())? {
            HaltRuleName::Conditions => Ok(Self::Conditions {
                unresumed_pause: span,
            }),
            HaltRuleName::QuoteGap => Ok(Self::QuoteGap(span)),
        }
    }
}

/// What marked a name halted.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    strum::Display,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum HaltSignal {
    /// A quote condition paused the name and no firm quote has followed its resumption.
    Condition,
    /// No firm quote or print for at least the rule's gap.
    QuoteGap,
}

/// Whether a name trades at an instant, or what holds it halted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HaltState {
    Trading,
    Halted(HaltSignal),
}

/// A name's halt as its quote conditions said: paused, or resumed and awaiting its first firm quote; a pause with no
/// resumption code ends at the first firm quote after a print of the name or the rule's unresumed pause into it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CodeHalt {
    /// Paused at `since`; `printed` once the name has printed since, which a vendor's missing resumption code leaves
    /// as the sign trading came back.
    Paused {
        since: DateTime<Utc>,
        printed: bool,
    },
    Resumed {
        since: DateTime<Utc>,
    },
}

impl CodeHalt {
    pub fn since(self) -> DateTime<Utc> {
        match self {
            Self::Paused { since, .. } | Self::Resumed { since } => since,
        }
    }

    /// Whether a firm quote at `known_at` ends the halt: after a resumption, or after a print or `unresumed_pause`
    /// into a pause no resumption code closed.
    fn ended_by_firm_quote(
        self,
        known_at: DateTime<Utc>,
        unresumed_pause: Option<TimeDelta>,
    ) -> bool {
        match self {
            Self::Resumed { .. } => true,
            Self::Paused { since, printed } => {
                printed || unresumed_pause.is_some_and(|span| known_at - since >= span)
            }
        }
    }
}

/// A stretch of a name's timeline from `start` to `end`: a halt or silence that has ended, or a label's reach.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

impl Span {
    pub fn new(start: DateTime<Utc>, end: DateTime<Utc>) -> Self {
        Self { start, end }
    }

    pub fn start(self) -> DateTime<Utc> {
        self.start
    }

    pub fn end(self) -> DateTime<Utc> {
        self.end
    }

    /// Whether this span and the open stretch from `from` to `to` share an instant; meeting at an endpoint is not.
    pub fn overlaps(self, from: DateTime<Utc>, to: DateTime<Utc>) -> bool {
        self.start < to && self.end > from
    }
}

/// What a firm quote ended: the code halt it closed and the silence before it, each where there was one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ended {
    pub code: Option<Span>,
    pub silence: Option<Span>,
}

/// One name's halt state: the code halt its conditions hold it in, and its latest firm quote or print, against which
/// a silence is measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct NameHalt {
    code: Option<CodeHalt>,
    last_seen: Option<DateTime<Utc>>,
}

impl NameHalt {
    /// A firm quote at `known_at`: it ends a code halt it closes under `rule` and the silence before it, then is seen.
    pub fn firm_quote(&mut self, known_at: DateTime<Utc>, rule: impl Into<FoldHalts>) -> Ended {
        let rule = rule.into();
        let code = self
            .code
            .filter(|code| code.ended_by_firm_quote(known_at, rule.unresumed_pause()))
            .map(|code| Span::new(code.since(), known_at));
        if code.is_some() {
            self.code = None;
        }
        Ended {
            code,
            silence: self.seen(known_at, rule),
        }
    }

    /// A print at `known_at`, which marks a pause as printed through and ends the silence before it.
    pub fn printed(&mut self, known_at: DateTime<Utc>, rule: impl Into<FoldHalts>) -> Option<Span> {
        match &mut self.code {
            Some(CodeHalt::Paused { printed, .. }) => *printed = true,
            Some(CodeHalt::Resumed { .. }) | None => {}
        }
        self.seen(known_at, rule.into())
    }

    /// A pause or resumption at `known_at`, one before the session's `open` counted from the open, so a pause carried
    /// into the session runs its unresumed pause from there; a halt already open keeps the instant it opened at, except
    /// that a pause after a resumption starts its own. Returns whether it opened one.
    pub fn halt(&mut self, known_at: DateTime<Utc>, open: DateTime<Utc>, halt: Halt) -> bool {
        let since = match (self.code, halt) {
            (None, Halt::Paused | Halt::Resumed)
            | (Some(CodeHalt::Resumed { .. }), Halt::Paused) => known_at.max(open),
            (Some(code @ CodeHalt::Paused { .. }), Halt::Paused | Halt::Resumed)
            | (Some(code @ CodeHalt::Resumed { .. }), Halt::Resumed) => code.since(),
        };
        let opened = self.code.is_none();
        self.code = Some(match halt {
            Halt::Paused => CodeHalt::Paused {
                since,
                printed: false,
            },
            Halt::Resumed => CodeHalt::Resumed { since },
        });
        opened
    }

    /// Whether the name is halted at `at` under `rule`, and what says so: a quote condition holds it, or the rule
    /// reads its silence since its last firm quote or print as one.
    pub fn at(&self, at: DateTime<Utc>, rule: impl Into<FoldHalts>) -> HaltState {
        let rule = rule.into();
        match (self.code, self.last_seen) {
            (Some(_), _) => HaltState::Halted(HaltSignal::Condition),
            (None, Some(last)) if rule.silent(last, at) => HaltState::Halted(HaltSignal::QuoteGap),
            (None, Some(_) | None) => HaltState::Trading,
        }
    }

    pub fn code(&self) -> Option<CodeHalt> {
        self.code
    }

    pub fn last_seen(&self) -> Option<DateTime<Utc>> {
        self.last_seen
    }

    /// Marks the name seen at `known_at`, returning the silence that ends where the rule reads one.
    fn seen(&mut self, known_at: DateTime<Utc>, rule: FoldHalts) -> Option<Span> {
        let silence = self
            .last_seen
            .filter(|last| rule.silent(*last, known_at))
            .map(|last| Span::new(last, known_at));
        self.last_seen = Some(known_at);
        silence
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn instant(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_772_461_800 + seconds, 0).unwrap()
    }

    fn gap(seconds: i64) -> HaltRule {
        HaltRule::QuoteGap(HaltSpan::new(TimeDelta::seconds(seconds)).unwrap())
    }

    fn conditions(seconds: i64) -> HaltRule {
        HaltRule::Conditions {
            unresumed_pause: HaltSpan::new(TimeDelta::seconds(seconds)).unwrap(),
        }
    }

    /// A pause holds the name until a firm quote after its resumption, which ends it as a span from the pause.
    #[test]
    fn test_a_pause_holds_until_a_firm_quote_after_its_resumption() {
        let rule = conditions(60);
        let mut halt = NameHalt::default();
        halt.firm_quote(instant(0), rule);
        assert!(halt.halt(instant(10), instant(0), Halt::Paused));
        assert_eq!(
            halt.at(instant(11), rule),
            HaltState::Halted(HaltSignal::Condition)
        );
        assert!(!halt.halt(instant(20), instant(0), Halt::Resumed));
        assert_eq!(halt.code(), Some(CodeHalt::Resumed { since: instant(10) }));
        assert_eq!(
            halt.at(instant(21), rule),
            HaltState::Halted(HaltSignal::Condition)
        );
        let ended = halt.firm_quote(instant(25), rule);
        assert_eq!(ended.code, Some(Span::new(instant(10), instant(25))));
        assert_eq!(ended.silence, None);
        assert_eq!(halt.at(instant(26), rule), HaltState::Trading);
    }

    /// A pause with no resumption ends at a firm quote once the name printed through it, or once the unresumed pause
    /// has run, and not before.
    #[test]
    fn test_an_unresumed_pause_ends_on_a_print_or_its_span() {
        let rule = conditions(60);
        let mut halt = NameHalt::default();
        halt.halt(instant(0), instant(0), Halt::Paused);
        assert_eq!(halt.firm_quote(instant(59), rule).code, None);
        assert_eq!(
            halt.firm_quote(instant(60), rule).code,
            Some(Span::new(instant(0), instant(60)))
        );
        let mut printed = NameHalt::default();
        printed.halt(instant(0), instant(0), Halt::Paused);
        printed.printed(instant(5), rule);
        assert_eq!(
            printed.firm_quote(instant(6), rule).code,
            Some(Span::new(instant(0), instant(6)))
        );
    }

    /// A pause known before the open counts from the open, so its unresumed pause runs from there, and a resumption
    /// before the open leaves only the first firm quote to end it.
    #[test]
    fn test_a_pause_before_the_open_counts_from_the_open() {
        let rule = conditions(60);
        let mut carried = NameHalt::default();
        assert!(carried.halt(instant(-600), instant(0), Halt::Paused));
        assert_eq!(
            carried.code(),
            Some(CodeHalt::Paused {
                since: instant(0),
                printed: false
            })
        );
        assert_eq!(carried.firm_quote(instant(59), rule).code, None);
        assert_eq!(
            carried.at(instant(59), rule),
            HaltState::Halted(HaltSignal::Condition)
        );
        let mut resumed = NameHalt::default();
        resumed.halt(instant(-600), instant(0), Halt::Paused);
        resumed.halt(instant(-300), instant(0), Halt::Resumed);
        assert_eq!(
            resumed.firm_quote(instant(1), rule).code,
            Some(Span::new(instant(0), instant(1)))
        );
        assert_eq!(resumed.at(instant(2), rule), HaltState::Trading);
    }

    /// A pause after a resumption runs its unresumed pause from itself, not the first pause, so a firm quote a second
    /// into it does not end it; a repeated pause or resumption keeps the instant it carried.
    #[test]
    fn test_a_pause_after_a_resumption_runs_its_own_span() {
        let rule = conditions(60);
        let mut halt = NameHalt::default();
        assert!(halt.halt(instant(0), instant(0), Halt::Paused));
        assert!(!halt.halt(instant(10), instant(0), Halt::Resumed));
        assert!(!halt.halt(instant(15), instant(0), Halt::Resumed));
        assert_eq!(halt.code(), Some(CodeHalt::Resumed { since: instant(0) }));
        assert!(!halt.halt(instant(100), instant(0), Halt::Paused));
        assert!(!halt.halt(instant(120), instant(0), Halt::Paused));
        assert_eq!(
            halt.code(),
            Some(CodeHalt::Paused {
                since: instant(100),
                printed: false
            })
        );
        assert_eq!(halt.firm_quote(instant(101), rule).code, None);
        assert_eq!(
            halt.at(instant(101), rule),
            HaltState::Halted(HaltSignal::Condition)
        );
        assert_eq!(
            halt.firm_quote(instant(160), rule).code,
            Some(Span::new(instant(100), instant(160)))
        );
    }

    /// Under the quote gap a name unseen for the gap reads halted from then, and the event that ends the silence
    /// returns it as a span; conditions alone never read a silence.
    #[test]
    fn test_a_silence_of_the_gap_reads_as_a_halt() {
        let rule = gap(30);
        let mut halt = NameHalt::default();
        assert_eq!(halt.at(instant(1_000), rule), HaltState::Trading);
        halt.printed(instant(0), rule);
        assert_eq!(halt.at(instant(29), rule), HaltState::Trading);
        assert_eq!(
            halt.at(instant(30), rule),
            HaltState::Halted(HaltSignal::QuoteGap)
        );
        assert_eq!(halt.at(instant(30), conditions(30)), HaltState::Trading);
        assert_eq!(
            halt.firm_quote(instant(40), rule).silence,
            Some(Span::new(instant(0), instant(40)))
        );
        assert_eq!(halt.printed(instant(41), rule), None);
    }

    /// With no declared rule a pause no resumption code closes holds through a firm quote ten minutes into it and ends
    /// at the first firm quote after a print, a five-minute silence reads as trading, and a declared rule folds as
    /// itself.
    #[test]
    fn test_an_unforecast_fold_holds_an_unresumed_pause_and_reads_no_silence() {
        let mut paused = NameHalt::default();
        paused.halt(instant(0), instant(0), Halt::Paused);
        assert_eq!(
            paused.firm_quote(instant(600), FoldHalts::Unforecast).code,
            None
        );
        assert_eq!(
            paused.at(instant(600), FoldHalts::Unforecast),
            HaltState::Halted(HaltSignal::Condition)
        );
        assert_eq!(paused.printed(instant(4_000), FoldHalts::Unforecast), None);
        assert_eq!(
            paused.at(instant(4_000), FoldHalts::Unforecast),
            HaltState::Halted(HaltSignal::Condition)
        );
        assert_eq!(
            paused.firm_quote(instant(4_001), FoldHalts::Unforecast),
            Ended {
                code: Some(Span::new(instant(0), instant(4_001))),
                silence: None
            }
        );
        assert_eq!(
            paused.at(instant(4_001), FoldHalts::Unforecast),
            HaltState::Trading
        );
        let mut quiet = NameHalt::default();
        quiet.printed(instant(0), FoldHalts::Unforecast);
        assert_eq!(
            quiet.at(instant(300), FoldHalts::Unforecast),
            HaltState::Trading
        );
        assert_eq!(
            quiet
                .firm_quote(instant(300), FoldHalts::Unforecast)
                .silence,
            None
        );
        assert_eq!(FoldHalts::from(gap(30)), FoldHalts::Declared(gap(30)));
    }

    #[test]
    fn test_each_rule_is_spelled_and_read_back() {
        let spelled = [conditions(60), gap(30)].map(|rule| rule.to_string());
        assert_eq!(
            spelled,
            [
                "conditions_unresumed_pause_milliseconds=60000",
                "conditions_and_quote_gap_milliseconds=30000",
            ]
        );
        for spelled in [
            "conditions_and_quote_gap_milliseconds=0",
            "conditions_unresumed_pause_milliseconds=0",
        ] {
            assert_eq!(
                spelled.parse::<HaltRule>(),
                Err(HaltRuleRefusal::Span(HaltSpanRefusal::NotPositive {
                    span: TimeDelta::zero()
                })),
                "{spelled}"
            );
        }
        assert_eq!(
            HaltSpan::new(TimeDelta::seconds(-1)),
            Err(HaltSpanRefusal::NotPositive {
                span: TimeDelta::seconds(-1)
            })
        );
        assert_eq!(
            "gap=5".parse::<HaltRule>(),
            Err(HaltRuleRefusal::Unspelled {
                spelled: "gap=5".to_string()
            })
        );
    }

    /// Each rule's name reads back from the spelling it is written under, and no other spelling reads as one.
    #[test]
    fn test_each_rule_name_round_trips_through_its_spelling() {
        use strum::IntoEnumIterator;
        let spelled: Vec<&'static str> = HaltRuleName::iter().map(|name| name.into()).collect();
        assert_eq!(
            spelled,
            [
                "conditions_unresumed_pause_milliseconds",
                "conditions_and_quote_gap_milliseconds",
            ]
        );
        for name in HaltRuleName::iter() {
            assert_eq!(name.to_string().parse::<HaltRuleName>(), Ok(name));
        }
        assert!("conditions".parse::<HaltRuleName>().is_err());
    }

    /// Each halt signal's journaled name, pinned, and serde agreeing with strum on it.
    #[test]
    fn test_halt_signal_names_agree_between_strum_and_serde() {
        use strum::IntoEnumIterator;
        let names: Vec<&'static str> = HaltSignal::iter().map(Into::into).collect();
        assert_eq!(names, ["condition", "quote_gap"]);
        for signal in HaltSignal::iter() {
            let journaled = serde_json::to_value(signal).unwrap();
            assert_eq!(journaled, serde_json::json!(signal.to_string()));
            assert_eq!(
                serde_json::from_value::<HaltSignal>(journaled).unwrap(),
                signal
            );
        }
    }

    proptest! {
        /// Every rule reads back as itself from its spelling.
        #[test]
        fn property_a_rule_round_trips_through_its_spelling(milliseconds in 1u32.., quote_gap in any::<bool>()) {
            let span = HaltSpan::new(TimeDelta::milliseconds(i64::from(milliseconds))).unwrap();
            let rule = match quote_gap {
                true => HaltRule::QuoteGap(span),
                false => HaltRule::Conditions { unresumed_pause: span },
            };
            prop_assert_eq!(rule.to_string().parse::<HaltRule>(), Ok(rule));
        }
    }
}
