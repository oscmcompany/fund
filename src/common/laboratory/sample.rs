//! Deterministic stratified sampling of a session's reads: every spike kept at weight one and a hash-selected slice of
//! quiet reads kept at inverse-probability weight, independent of order, sharding and interpreter.

use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};

use crate::common::fold::event::EventNumber;
use crate::common::fold::read::{Feature, Read};
use crate::common::learning::matrix::Weight;
use crate::common::market::Symbol;
use crate::common::time::SessionDate;

/// The denominator of every inclusion rate: one million.
pub const MILLION: u32 = 1_000_000;

/// FNV-1a 32-bit hash over `bytes`.
pub(crate) fn fnv_1a(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5_u32, |hash, byte| {
        (hash ^ u32::from(*byte)).wrapping_mul(0x0100_0193)
    })
}

/// MurmurHash3's 32-bit finalizer.
pub(crate) fn mix(mut hash: u32) -> u32 {
    hash ^= hash >> 16;
    hash = hash.wrapping_mul(0x85eb_ca6b);
    hash ^= hash >> 13;
    hash = hash.wrapping_mul(0xc2b2_ae35);
    hash ^ (hash >> 16)
}

/// The declared seed keying quiet-read selection, so a rerun keeps the same quiet reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
pub struct SampleSeed(u32);

impl SampleSeed {
    pub fn new(seed: u32) -> Self {
        Self(seed)
    }

    pub fn value(self) -> u32 {
        self.0
    }
}

/// Hundredths of the name's trailing spread a single 5 s mid step must reach to be a spike read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
pub struct SpikeFloor(NonZeroU32);

impl SpikeFloor {
    pub fn from_hundredths(hundredths: NonZeroU32) -> Self {
        Self(hundredths)
    }

    pub fn hundredths(self) -> NonZeroU32 {
        self.0
    }

    /// The multiple of the trailing spread a step must reach.
    pub fn multiple(self) -> f64 {
        f64::from(self.0.get()) / 100.0
    }
}

/// Of a million quiet reads, how many are kept; a million keeps every one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize)]
pub struct InclusionRate(NonZeroU32);

/// Why a rate per million was refused, with the value at fault.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("an inclusion rate of {rate} per million exceeds {MILLION}")]
pub struct InclusionRateRefusal {
    pub rate: NonZeroU32,
}

impl InclusionRate {
    /// Keep every read in the stratum, weight one.
    pub const ALL: Self = Self(NonZeroU32::new(MILLION).expect("a million is not zero"));

    pub fn per_million(rate: NonZeroU32) -> Result<Self, InclusionRateRefusal> {
        match rate.get() <= MILLION {
            true => Ok(Self(rate)),
            false => Err(InclusionRateRefusal { rate }),
        }
    }

    pub fn value(self) -> NonZeroU32 {
        self.0
    }

    /// The inverse-probability weight of one kept read in a stratum kept at this rate.
    pub fn weight(self) -> Weight {
        Weight::new(f64::from(MILLION) / f64::from(self.0.get()))
            .expect("a rate of one to a million per million weighs one to a million")
    }
}

/// The declared stratification of a session's reads into the training sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct SampleDesign {
    seed: SampleSeed,
    spike_floor: SpikeFloor,
    quiet_rate: InclusionRate,
}

impl SampleDesign {
    pub fn new(seed: SampleSeed, spike_floor: SpikeFloor, quiet_rate: InclusionRate) -> Self {
        Self {
            seed,
            spike_floor,
            quiet_rate,
        }
    }

    pub fn seed(self) -> SampleSeed {
        self.seed
    }

    pub fn spike_floor(self) -> SpikeFloor {
        self.spike_floor
    }

    pub fn quiet_rate(self) -> InclusionRate {
        self.quiet_rate
    }

    /// The settings a study journals for this design.
    pub fn settings(self) -> [(&'static str, String); 3] {
        [
            ("sample_seed", self.seed.value().to_string()),
            (
                "sample_spike_floor_hundredths",
                self.spike_floor.hundredths().to_string(),
            ),
            (
                "sample_quiet_rate_per_million",
                self.quiet_rate.value().to_string(),
            ),
        ]
    }
}

/// Which stratum a sampled read belongs to.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    strum::Display,
    strum::EnumString,
    strum::IntoStaticStr,
    strum::EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum Stratum {
    Spike,
    Quiet,
}

/// Why a read entered the sample and the rate of its stratum; its weight is derived from the rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Inclusion {
    stratum: Stratum,
    rate: InclusionRate,
}

impl Inclusion {
    pub fn stratum(self) -> Stratum {
        self.stratum
    }

    pub fn rate(self) -> InclusionRate {
        self.rate
    }

    /// The Horvitz-Thompson inverse-probability weight: `1_000_000 / rate`.
    pub fn weight(self) -> Weight {
        self.rate.weight()
    }
}

/// Whether `read`'s 5 s mid step reaches `spike_floor` times its trailing spread; a zero or unmeasured spread, or an
/// unmeasured step, is never a spike.
pub fn is_spike(spike_floor: SpikeFloor, read: &Read) -> bool {
    match (
        read.features().get(Feature::LargestMidStepSecondsFive),
        read.features().get(Feature::ScreenTrailingSpread),
    ) {
        (Ok(step), Ok(spread)) => {
            step.is_finite()
                && spread.is_finite()
                && spread > 0.0
                && step.abs() >= spike_floor.multiple() * spread
        }
        (Err(_), _) | (_, Err(_)) => false,
    }
}

/// A 32-bit uniform hash of the read's key `(seed, symbol, session, quote)`.
fn quiet_hash(seed: SampleSeed, symbol: &Symbol, session: SessionDate, quote: EventNumber) -> u32 {
    let prefix = fnv_1a(format!("{}/{session}/{}", symbol.as_str(), seed.value()).as_bytes());
    let number = quote.get();
    let low = number as u32;
    let high = (number >> 32) as u32;
    mix(prefix.wrapping_add(mix(low)) ^ mix(high))
}

/// Exact modulo-free comparison of a uniform `u32` against `rate / MILLION`.
fn keeps_quiet(hash: u32, rate: InclusionRate) -> bool {
    u64::from(hash) * u64::from(MILLION) < u64::from(rate.value().get()) * (1_u64 << 32)
}

/// Whether `read` enters the sample: every spike at weight one, and a quiet read when a hash of seed, symbol, session
/// and quote number lands under the quiet rate, so the choice ignores order, sharding and interpreter.
pub fn included(design: &SampleDesign, session: SessionDate, read: &Read) -> Option<Inclusion> {
    if is_spike(design.spike_floor, read) {
        return Some(Inclusion {
            stratum: Stratum::Spike,
            rate: InclusionRate::ALL,
        });
    }
    let hash = quiet_hash(design.seed, read.symbol(), session, read.quote());
    match keeps_quiet(hash, design.quiet_rate) {
        true => Some(Inclusion {
            stratum: Stratum::Quiet,
            rate: design.quiet_rate,
        }),
        false => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::num::NonZeroU64;

    use chrono::{NaiveDate, TimeZone, Utc};
    use proptest::prelude::*;
    use strum::IntoEnumIterator;

    use super::*;
    use crate::common::fold::read::{FeatureValue, Features, Unmeasured};
    use crate::common::order::{DecisionQuote, QuoteAbsence};

    fn session(day: u32) -> SessionDate {
        SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, day).unwrap())
    }

    fn symbol(raw: &str) -> Symbol {
        Symbol::new(raw).unwrap()
    }

    fn event_number(number: u64) -> EventNumber {
        EventNumber::new(NonZeroU64::new(number).unwrap())
    }

    fn read_with(raw: &str, quote: u64, step: FeatureValue, spread: FeatureValue) -> Read {
        let at = Utc.with_ymd_and_hms(2026, 3, 2, 15, 0, 0).unwrap();
        let features = Features::measure(|feature| {
            if feature == Feature::LargestMidStepSecondsFive {
                step
            } else if feature == Feature::ScreenTrailingSpread {
                spread
            } else {
                Err(Unmeasured::BeforeFirstLookback)
            }
        });
        Read::new(
            symbol(raw),
            event_number(quote),
            at,
            DecisionQuote::Unquoted {
                cause: QuoteAbsence::NoneFolded,
            },
            features,
            crate::common::fold::halt::HaltState::Trading,
        )
    }

    #[test]
    fn test_inclusion_rate_checks_its_upper_bound_and_derives_weight() {
        let one = NonZeroU32::new(1).unwrap();
        let ten_thousand = NonZeroU32::new(10_000).unwrap();
        let million = NonZeroU32::new(1_000_000).unwrap();
        let past = NonZeroU32::new(1_000_001).unwrap();
        assert_eq!(
            InclusionRate::per_million(one).unwrap().weight().get(),
            1_000_000.0
        );
        assert_eq!(
            InclusionRate::per_million(ten_thousand)
                .unwrap()
                .weight()
                .get(),
            100.0
        );
        assert_eq!(InclusionRate::per_million(million), Ok(InclusionRate::ALL));
        assert_eq!(InclusionRate::ALL.weight().get(), 1.0);
        assert_eq!(
            InclusionRate::per_million(past),
            Err(InclusionRateRefusal { rate: past })
        );
    }

    #[test]
    fn test_stratum_round_trips_through_serde_and_strum() {
        let names: Vec<String> = Stratum::iter().map(|stratum| stratum.to_string()).collect();
        assert_eq!(names, ["spike", "quiet"]);
        for stratum in Stratum::iter() {
            let json = serde_json::to_string(&stratum).unwrap();
            assert_eq!(json, format!("\"{stratum}\""));
            assert_eq!(serde_json::from_str::<Stratum>(&json).unwrap(), stratum);
            assert_eq!(stratum.to_string().parse::<Stratum>(), Ok(stratum));
        }
    }

    #[test]
    fn test_spike_classification_and_settings_cover_the_boundary_and_unmeasured_cases() {
        let design = SampleDesign::new(
            SampleSeed::new(7),
            SpikeFloor::from_hundredths(NonZeroU32::new(250).unwrap()),
            InclusionRate::per_million(NonZeroU32::new(1).unwrap()).unwrap(),
        );
        assert_eq!(
            design.settings(),
            [
                ("sample_seed", "7".to_string()),
                ("sample_spike_floor_hundredths", "250".to_string()),
                ("sample_quiet_rate_per_million", "1".to_string()),
            ]
        );
        // Exact boundary (2.5 * 4.0 = 10.0) in either direction is a spike, kept at weight one.
        for step in [10.0, -10.0, 15.0, -25.0] {
            let read = read_with("AAA", 1, Ok(step), Ok(4.0));
            assert!(is_spike(design.spike_floor(), &read), "step {step}");
            let kept = included(&design, session(2), &read).unwrap();
            assert_eq!(kept.stratum(), Stratum::Spike);
            assert_eq!(kept.rate(), InclusionRate::ALL);
            assert_eq!(kept.weight().get(), 1.0);
        }
        // Below the boundary, zero or negative spread, non-finite values, or unmeasured inputs are never spikes.
        for (step, spread) in [
            (Ok(9.999), Ok(4.0)),
            (Ok(-9.999), Ok(4.0)),
            (Ok(10.0), Ok(0.0)),
            (Ok(10.0), Ok(-4.0)),
            (Ok(f64::NAN), Ok(4.0)),
            (Ok(f64::INFINITY), Ok(4.0)),
            (Ok(10.0), Ok(f64::NAN)),
            (Err(Unmeasured::ZeroDenominator), Ok(4.0)),
            (Ok(10.0), Err(Unmeasured::ZeroDenominator)),
        ] {
            let read = read_with("AAA", 1, step, spread);
            assert!(
                !is_spike(design.spike_floor(), &read),
                "{step:?} {spread:?}"
            );
        }
        // At InclusionRate::ALL every quiet read is kept in the Quiet stratum at weight one.
        let keep_all =
            SampleDesign::new(SampleSeed::new(7), design.spike_floor(), InclusionRate::ALL);
        let quiet = read_with("AAA", 42, Ok(1.0), Ok(4.0));
        let kept = included(&keep_all, session(2), &quiet).unwrap();
        assert_eq!(kept.stratum(), Stratum::Quiet);
        assert_eq!(kept.weight().get(), 1.0);
    }

    #[test]
    fn test_quiet_hash_depends_on_every_part_of_the_key() {
        let base = quiet_hash(
            SampleSeed::new(1),
            &symbol("AAA"),
            session(2),
            event_number(5),
        );
        assert_ne!(
            quiet_hash(
                SampleSeed::new(2),
                &symbol("AAA"),
                session(2),
                event_number(5)
            ),
            base
        );
        assert_ne!(
            quiet_hash(
                SampleSeed::new(1),
                &symbol("BBB"),
                session(2),
                event_number(5)
            ),
            base
        );
        assert_ne!(
            quiet_hash(
                SampleSeed::new(1),
                &symbol("AAA"),
                session(3),
                event_number(5)
            ),
            base
        );
        assert_ne!(
            quiet_hash(
                SampleSeed::new(1),
                &symbol("AAA"),
                session(2),
                event_number(6)
            ),
            base
        );
        assert_ne!(
            quiet_hash(
                SampleSeed::new(1),
                &symbol("AAA"),
                session(2),
                event_number((1_u64 << 32) + 5)
            ),
            base
        );
    }

    /// A quote number past 32 bits hashes to the value an independent FNV-1a and MurmurHash3 computation gives, so
    /// its high word is folded in by exclusive or.
    #[test]
    fn test_quiet_hash_of_a_wide_quote_number_matches_an_independent_computation() {
        assert_eq!(
            quiet_hash(
                SampleSeed::new(1),
                &symbol("AAA"),
                session(2),
                event_number((1_u64 << 32) + 5)
            ),
            1_500_509_925
        );
    }

    /// A hash landing exactly on the rate's share of the range is not kept, since a rate keeps hashes strictly under
    /// it: half a million per million keeps `[0, 2^31)` and one in 64 keeps `[0, 2^26)`.
    #[test]
    fn test_a_hash_exactly_at_the_quiet_rate_is_not_kept() {
        let rate = |per_million| {
            InclusionRate::per_million(NonZeroU32::new(per_million).unwrap()).unwrap()
        };
        for (hash, per_million, kept) in [
            (2_147_483_647, 500_000, true),
            (2_147_483_648, 500_000, false),
            (67_108_863, 15_625, true),
            (67_108_864, 15_625, false),
        ] {
            assert_eq!(keeps_quiet(hash, rate(per_million)), kept, "{hash}");
        }
    }

    #[test]
    fn test_law_9_weights_land_within_four_standard_errors_of_population() {
        // 20,000 quiet keys across 4 names and 2 sessions, fixed seed for determinism.
        let floor = SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap());
        let population = 20_000_usize;
        let names = ["AAA", "BBB", "CCC", "DDD"];
        let sessions = [session(2), session(3)];
        for rate_raw in [10_000_u32, 50_000, 200_000, 500_000] {
            let rate = InclusionRate::per_million(NonZeroU32::new(rate_raw).unwrap()).unwrap();
            let design = SampleDesign::new(SampleSeed::new(42), floor, rate);
            let mut weight_sum = 0.0;
            for index in 0..population {
                let name = names[index % names.len()];
                let day = sessions[(index / names.len()) % sessions.len()];
                let quote = (index / (names.len() * sessions.len()) + 1) as u64;
                let read = read_with(name, quote, Ok(0.5), Ok(4.0));
                if let Some(kept) = included(&design, day, &read) {
                    assert_eq!(kept.stratum(), Stratum::Quiet);
                    weight_sum += kept.weight().get();
                }
            }
            let probability = f64::from(rate_raw) / f64::from(MILLION);
            let standard_error = (population as f64 * (1.0 - probability) / probability).sqrt();
            let difference = (weight_sum - population as f64).abs();
            assert!(
                difference <= 4.0 * standard_error,
                "rate {rate_raw}: weighted sum {weight_sum} differs from {population} by {difference} (> 4 * {standard_error})"
            );
        }
    }

    proptest! {
        /// Law 9: inclusion is order-free (depends only on key and spike) and monotone in quiet rate.
        #[test]
        fn property_inclusion_is_order_free_and_monotone_in_quiet_rate(
            seed in any::<u32>(),
            low_rate in 1..=MILLION,
            high_rate in 1..=MILLION,
            quotes in prop::collection::btree_map((0..4_usize, 1..=10_000_u64), any::<bool>(), 1..80),
        ) {
            let (low, high) = match low_rate <= high_rate {
                true => (low_rate, high_rate),
                false => (high_rate, low_rate),
            };
            let floor = SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap());
            let low_design = SampleDesign::new(
                SampleSeed::new(seed),
                floor,
                InclusionRate::per_million(NonZeroU32::new(low).unwrap()).unwrap(),
            );
            let high_design = SampleDesign::new(
                SampleSeed::new(seed),
                floor,
                InclusionRate::per_million(NonZeroU32::new(high).unwrap()).unwrap(),
            );
            let names = ["AAA", "BBB", "CCC", "DDD"];
            let reads: Vec<Read> = quotes
                .iter()
                .map(|(&(name, quote), &spike)| {
                    let step = match spike {
                        true => Ok(10.0),
                        false => Ok(1.0),
                    };
                    read_with(names[name], quote, step, Ok(4.0))
                })
                .collect();
            let day = session(2);
            let forward: BTreeMap<(String, u64), Option<Inclusion>> = reads
                .iter()
                .map(|read| {
                    (
                        (read.symbol().as_str().to_string(), read.quote().get()),
                        included(&low_design, day, read),
                    )
                })
                .collect();
            let reversed: BTreeMap<(String, u64), Option<Inclusion>> = reads
                .iter()
                .rev()
                .map(|read| {
                    (
                        (read.symbol().as_str().to_string(), read.quote().get()),
                        included(&low_design, day, read),
                    )
                })
                .collect();
            prop_assert_eq!(forward, reversed);
            for read in &reads {
                match (
                    included(&low_design, day, read),
                    included(&high_design, day, read),
                ) {
                    (Some(lower), Some(higher)) => {
                        prop_assert_eq!(lower.stratum(), higher.stratum());
                    }
                    (Some(_), None) => {
                        prop_assert!(false, "kept at rate {low} but dropped at higher rate {high}");
                    }
                    (None, Some(_) | None) => {}
                }
            }
        }
    }
}
