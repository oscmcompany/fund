//! DuckDB reads a written sample's instants back to the nanosecond.

use std::num::{NonZeroU32, NonZeroU64};

use chrono::{DateTime, NaiveDate, TimeDelta, TimeZone, Utc};
use fund::common::fold::event::EventNumber;
use fund::common::fold::halt::HaltState;
use fund::common::fold::read::{Feature, Features, Read, Unmeasured};
use fund::common::laboratory::sample::{
    InclusionRate, SampleDesign, SampleSeed, SpikeFloor, included,
};
use fund::common::market::quote_bars::StandingQuote;
use fund::common::market::state::LastQuote;
use fund::common::market::{Price, Shares, Symbol};
use fund::common::order::DecisionQuote;
use fund::common::time::SessionDate;
use fund::laboratory::walk::write::SampleWriter;

fn instant(seconds: i64) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 2, 14, 30, 0).unwrap() + TimeDelta::seconds(seconds)
}

fn price(cents: i64) -> Price {
    Price::from_ticks(cents * 10_000).unwrap()
}

/// A read of AAA 123 ns past a minute into the session, its 5 s mid step 12 against a trailing spread of 4.
fn read() -> Read {
    let touch = DecisionQuote::Quoted(LastQuote::of_standing(
        &StandingQuote::new(
            instant(59),
            price(1000),
            price(1002),
            Shares::whole(200).unwrap(),
            Shares::whole(300).unwrap(),
        )
        .unwrap(),
    ));
    let features = Features::measure(|feature| {
        if feature == Feature::LargestMidStepSecondsFive {
            Ok(12.0)
        } else if feature == Feature::ScreenTrailingSpread {
            Ok(4.0)
        } else {
            Err(Unmeasured::NoDailyHistory)
        }
    });
    Read::new(
        Symbol::new("AAA").unwrap(),
        EventNumber::new(NonZeroU64::new(7).unwrap()),
        instant(60) + TimeDelta::nanoseconds(123),
        touch,
        features,
        HaltState::Trading,
    )
}

/// DuckDB reads a sample's instants back to the nanosecond: a read 123 ns past a whole second keeps its remainder
/// under `epoch_ns`, as a join against nanosecond keys needs.
#[test]
fn test_duckdb_reads_a_samples_instants_to_the_nanosecond() {
    let date = SessionDate::from_date(NaiveDate::from_ymd_opt(2026, 3, 2).unwrap());
    let design = SampleDesign::new(
        SampleSeed::new(1),
        SpikeFloor::from_hundredths(NonZeroU32::new(200).unwrap()),
        InclusionRate::per_million(NonZeroU32::new(1_000_000).unwrap()).unwrap(),
    );
    let read = read();
    let mut writer = SampleWriter::new(&[Feature::LogMid], Vec::new()).unwrap();
    writer
        .push(date, &read, included(&design, date, &read).unwrap())
        .unwrap();
    let (bytes, _) = writer.finish().unwrap();
    let path =
        std::env::temp_dir().join(format!("sample-nanoseconds-{}.parquet", std::process::id()));
    std::fs::write(&path, bytes).unwrap();
    let output = std::process::Command::new("duckdb")
        .arg("-noheader")
        .arg("-csv")
        .arg("-c")
        .arg(format!(
            "SELECT epoch_ns(\"at\") FROM read_parquet('{}')",
            path.display()
        ))
        .output()
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        "1772461860000000123",
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
