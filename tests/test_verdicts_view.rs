//! The `verdicts`, `experiments` and `families` views of `views.sql` and `check-families` run by a real `duckdb` over a
//! local journal laid out as the profile bucket is, so the joins, groups and globs are read rather than stubbed.

use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::process::Command;

use fund::common::laboratory::deflated::{DeflatedReading, DeflatedRefusal};
use fund::common::laboratory::experiment::{Label, Metric};
use fund::common::laboratory::haircut::Haircut;
use fund::common::laboratory::sharpe::SharpeRefusal;
use fund::common::laboratory::verdict::{Checks, NullReading, Outcome, Question, VerdictReached};

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// The statement opening on `opening`, through its first line ending in `;`, as `check-views` reads a view.
fn statement(views: &str, opening: &str) -> String {
    let start = views
        .find(opening)
        .unwrap_or_else(|| panic!("views.sql holds {opening}"));
    let mut statement = String::new();
    for line in views[start..].lines() {
        statement.push_str(line);
        statement.push('\n');
        if line.trim_end().ends_with(';') {
            return statement;
        }
    }
    panic!("{opening} never ends a line in `;`")
}

/// The macros `verdicts`, `experiments` and `families` call and the view opening on `view`, reading `records` in
/// place of the profile bucket.
fn pointed(records: &Path, view: &str) -> String {
    let views = std::fs::read_to_string(root().join("views.sql")).unwrap();
    let script = format!(
        "SET VARIABLE profile_bucket = '{}';\n{}\n{}\n{}\n",
        records.display(),
        statement(&views, "CREATE OR REPLACE MACRO partitions("),
        statement(&views, "CREATE OR REPLACE MACRO sessions("),
        statement(&views, view),
    )
    .replace("'s3://' || ", "");
    assert!(!script.contains("s3://"), "{script}");
    script
}

/// A researcher journal line at `time` on 2026-11-02 UTC.
fn line(time: &str, event_type: &str, payload: &str) -> String {
    format!(
        "SELECT 'fixture' AS run_id, 1 AS sequence, TIMESTAMPTZ '2026-11-02 {time}+00' AS timestamp, \
         'abc' AS \"commit\", \
         '{event_type}' AS event_type, '{payload}' AS payload"
    )
}

fn declared(time: &str, label: &str, question: &str, bar: &str) -> String {
    line(
        time,
        "question_declared",
        &format!(
            r#"{{"label":"{label}","question":"{question}","baseline":"null_strategy","metric":"net_bp","bar":{{"above":{bar}}},"as_of":"2026-10-30","parameters":{{}}}}"#
        ),
    )
}

fn reached(time: &str, question: &str, outcome: &str) -> String {
    line(
        time,
        "verdict_reached",
        &format!(r#"{{"label":"study","question":"{question}","outcome":{outcome},"runs":[]}}"#),
    )
}

/// Each verdict reads the latest declaration of its question made at or before it, so a re-declaration after a
/// verdict leaves that verdict's bar alone, another study's declaration of the same question is ignored, and a verdict
/// nothing declared keeps its row.
#[test]
fn test_each_verdict_reads_the_declaration_standing_when_it_was_reached() {
    let directory = std::env::temp_dir().join(format!("verdicts-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let journal = records.join("records/journal/producer=researcher/year=2026/month=11/day=02");
    std::fs::create_dir_all(&journal).unwrap();
    let refuted = r#"{"kind":"refuted","scope":"every name","reopen":"a lower cost"}"#;
    let lines = [
        declared("14:00:00", "study", "first", "1.0"),
        reached("14:30:00", "first", refuted),
        declared("15:00:00", "study", "first", "0.1"),
        declared("15:15:00", "other", "first", "9.0"),
        reached("15:30:00", "first", r#"{"kind":"live","reading":0.5}"#),
        reached(
            "16:00:00",
            "undeclared",
            r#"{"kind":"inconclusive","cause":"too few sessions"}"#,
        ),
    ];
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         COPY ({}) TO '{journal}/data.parquet';\n\
         {}\n\
         SELECT strftime(timestamp, '%H:%M'), question, outcome, coalesce(bar ->> '$.above', 'none'), \
         coalesce(strftime(declared_at, '%H:%M'), 'none'), len(runs) FROM verdicts ORDER BY timestamp;\n",
        lines.join(" UNION ALL "),
        pointed(&records, "CREATE OR REPLACE VIEW verdicts AS\n"),
        journal = journal.display(),
    );
    let output = Command::new("duckdb")
        .args(["-csv", "-noheader", "-c", &script])
        .output();
    std::fs::remove_dir_all(&directory).unwrap();
    let output = output.expect("duckdb is on the path, as devenv provides it");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        [
            "14:30,first,refuted,1.0,14:00,0",
            "15:30,first,live,0.1,15:00,0",
            "16:00,undeclared,inconclusive,none,none,0",
        ]
    );
}

/// A researcher journal line of `run` at `instant`, UTC.
fn ran(run: &str, instant: &str, label: &str) -> String {
    format!(
        "SELECT '{run}' AS run_id, TIMESTAMPTZ '{instant}+00' AS timestamp, 'abc' AS \"commit\", \
         'experiment_ran' AS event_type, '{{\"label\":\"{label}\",\"parameters\":{{}},\"metrics\":{{}}}}' AS payload"
    )
}

/// Each journaled experiment is one row, whichever session's file holds it, so a run whose lines span two session files
/// and another run under the same label count their lines and no more.
#[test]
fn test_each_journaled_experiment_is_one_row() {
    let directory = std::env::temp_dir().join(format!("experiments-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let day = |day: u32| {
        records.join(format!(
            "records/journal/producer=researcher/year=2026/month=12/day={day:02}"
        ))
    };
    let sessions = [
        (
            day(5),
            [
                ran("spanning", "2026-12-06 03:36:00", "read"),
                ran("spanning", "2026-12-06 04:21:00", "read"),
            ]
            .join(" UNION ALL "),
        ),
        (
            day(6),
            [
                ran("spanning", "2026-12-06 10:31:00", "read"),
                ran("spanning", "2026-12-06 10:32:00", "read"),
                ran("spanning", "2026-12-06 10:33:00", "other"),
            ]
            .join(" UNION ALL "),
        ),
        (day(14), ran("later", "2026-12-14 15:39:00", "read")),
    ];
    let mut copies = String::new();
    for (journal, lines) in &sessions {
        std::fs::create_dir_all(journal).unwrap();
        copies.push_str(&format!(
            "COPY ({lines}) TO '{}/data.parquet';\n",
            journal.display()
        ));
    }
    let script = format!(
        "SET TimeZone = 'UTC';\n{copies}{}\n\
         SELECT session, run_id, count(*) FROM experiments WHERE label = 'read' GROUP BY ALL ORDER BY session;\n",
        pointed(&records, "CREATE OR REPLACE VIEW experiments AS\n"),
    );
    let output = Command::new("duckdb")
        .args(["-csv", "-noheader", "-c", &script])
        .output();
    std::fs::remove_dir_all(&directory).unwrap();
    let output = output.expect("duckdb is on the path, as devenv provides it");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        [
            "2026-12-05,spanning,2",
            "2026-12-06,spanning,2",
            "2026-12-14,later,1",
        ]
    );
}

/// An experiment of `label` at `minute` past 14:00 on 2026-12-06 UTC, with `checks` where it journaled any, journaled
/// before the behaviour digest was.
fn experiment(label: &str, minute: u32, checks: Option<&str>) -> String {
    behaved(label, minute, checks, None)
}

/// An experiment as `experiment` journals it, with `behaviour` as its digest where it carries one.
fn behaved(label: &str, minute: u32, checks: Option<&str>, behaviour: Option<char>) -> String {
    sequenced(label, minute, minute, checks, behaviour)
}

/// An experiment as `behaved` journals it, at `sequence` in its run.
fn sequenced(
    label: &str,
    minute: u32,
    sequence: u32,
    checks: Option<&str>,
    behaviour: Option<char>,
) -> String {
    let checks = checks.map_or(String::new(), |checks| format!(r#","checks":{checks}"#));
    let behaviour = behaviour.map_or(String::new(), |digit| {
        format!(r#","behaviour":"{}""#, digit.to_string().repeat(64))
    });
    format!(
        "SELECT 'run' AS run_id, {sequence} AS sequence, TIMESTAMPTZ '2026-12-06 14:{minute:02}:00+00' AS timestamp, \
         'abc' AS \"commit\", \
         'experiment_ran' AS event_type, '{{\"label\":\"{label}\",\"parameters\":{{}},\"metrics\":{{}}{checks}{behaviour}}}' AS payload"
    )
}

/// Checks as the crate journals them, read for `question` at a family of `size`, or for none.
fn checks(read_for: Option<(&str, u32)>) -> String {
    let checks = Checks::new(1, 0, NullReading::Measured(Metric::new(0.0).unwrap())).unwrap();
    let checks = match read_for {
        Some((question, size)) => checks.haircut_at(
            Haircut::new(NonZeroU32::new(size).unwrap()),
            Question::new(question).unwrap(),
        ),
        None => checks,
    };
    serde_json::to_string(&checks).unwrap()
}

/// A researcher journal under `records` whose label `study` asks three questions, one read at a family that grew from
/// 1 to 3 over two experiments, one read three times at 3 and one read twice at 1, beside the first question's text
/// under `other` and the second's under `another` each read twice at 1, four experiments read for no question, one
/// journaled before the family was, and one declaration and one verdict; the four overruns are journaled out of order.
/// Under `resumed` one behaviour journaled twice at a family of 1 is one trial, and under `tweaked` two behaviours
/// are two; under `repeated` three experiments of two behaviours are two trials, and under `stamped` two experiments
/// journaled before the digest at one instant are two; two of the experiments read for no question share a behaviour.
fn families_journal(records: &Path) {
    let journal = records.join("records/journal/producer=researcher/year=2026/month=12/day=06");
    std::fs::create_dir_all(&journal).unwrap();
    let (grown_small, grown_large, held, other) = (
        checks(Some(("grown, then read", 1))),
        checks(Some(("grown, then read", 3))),
        checks(Some(("held", 3))),
        checks(Some(("grown, then read", 1))),
    );
    let (later, another) = (checks(Some(("later", 1))), checks(Some(("held", 1))));
    let unfamilied = checks(None);
    let once = checks(Some(("read once", 1)));
    let repeated = checks(Some(("repeated", 1)));
    let lines = [
        behaved("repeated", 20, Some(&repeated), Some('a')),
        behaved("repeated", 21, Some(&repeated), Some('a')),
        behaved("repeated", 22, Some(&repeated), Some('b')),
        sequenced("stamped", 18, 1, Some(&once), None),
        sequenced("stamped", 18, 2, Some(&once), None),
        behaved("resumed", 14, Some(&once), Some('a')),
        behaved("tweaked", 15, Some(&once), Some('b')),
        behaved("resumed", 16, Some(&once), Some('a')),
        behaved("tweaked", 17, Some(&once), Some('c')),
        experiment("study", 10, Some(&later)),
        experiment("other", 9, Some(&other)),
        experiment("another", 12, Some(&another)),
        experiment("study", 11, Some(&later)),
        experiment("another", 13, Some(&another)),
        experiment("study", 0, Some(&grown_small)),
        experiment("study", 1, Some(&grown_large)),
        experiment("study", 2, Some(&held)),
        experiment("study", 3, Some(&held)),
        experiment("study", 4, Some(&held)),
        experiment("other", 5, Some(&other)),
        experiment("study", 6, Some(&unfamilied)),
        behaved("study", 23, Some(&unfamilied), Some('d')),
        behaved("study", 24, Some(&unfamilied), Some('d')),
        experiment("study", 7, None),
        experiment(
            "study",
            8,
            Some(r#"{"population":1,"undefined":0,"null":{"measured":0.0}}"#),
        ),
        declared("14:09:00", "study", "held", "1.0"),
        reached(
            "14:10:00",
            "held",
            r#"{"kind":"refuted","scope":"every name","reopen":"a lower cost"}"#,
        ),
    ];
    let output = Command::new("duckdb")
        .args([
            "-c",
            &format!(
                "SET TimeZone = 'UTC'; COPY ({}) TO '{}/data.parquet';",
                lines.join(" UNION ALL "),
                journal.display()
            ),
        ])
        .output()
        .expect("duckdb is on the path, as devenv provides it");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// A declared question counts the experiments read for it against the smallest family any declared, so a family that
/// grew after an earlier read overruns, one read exactly its family's size does not, the same question under another
/// label is its own family, and experiments read for no question or journaled before the family are counted beside
/// them; declarations and verdicts are not experiments.
#[test]
fn test_each_declared_question_counts_its_experiments_against_its_smallest_family() {
    let directory = std::env::temp_dir().join(format!("families-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    families_journal(&records);
    // The view is created with only the macros it calls, as `check-views` creates it.
    let script = format!(
        "SET TimeZone = 'UTC';\n{}\n\
         SELECT label, standing, coalesce(question, 'none'), experiments, trials, coalesce(family::VARCHAR, 'none'), \
         coalesce(overrun::VARCHAR, 'none') FROM families ORDER BY label, standing, question;\n",
        pointed(&records, "CREATE OR REPLACE VIEW families AS\n"),
    );
    let output = Command::new("duckdb")
        .args(["-csv", "-noheader", "-c", &script])
        .output();
    std::fs::remove_dir_all(&directory).unwrap();
    let output = output.expect("duckdb is on the path, as devenv provides it");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        stdout.lines().collect::<Vec<_>>(),
        [
            "another,declared,held,2,2,1,true",
            "other,declared,\"grown, then read\",2,2,1,true",
            "repeated,declared,repeated,3,2,1,true",
            "resumed,declared,read once,2,1,1,false",
            "stamped,declared,read once,2,2,1,true",
            "study,declared,\"grown, then read\",2,2,1,true",
            "study,declared,held,3,3,3,false",
            "study,declared,later,2,2,1,true",
            "study,predated,none,1,1,none,none",
            "study,undeclared,none,4,3,none,none",
            "tweaked,declared,read once,2,2,1,true",
        ]
    );
}

/// `check-families` run whole over the same journal, with a `duckdb` that runs the real binary on what the script sends
/// after pointing the preamble's S3 reads at the local journal, prints the overrun questions in order and the totals
/// and fails.
#[test]
fn test_check_families_reads_the_journal_and_fails_on_the_overrun_questions() {
    let directory = std::env::temp_dir().join(format!("check-families-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    families_journal(&records);
    let answers = directory.join("answers.sh");
    std::fs::write(
        &answers,
        // One thread, so a query that drops its ORDER BY prints the same unsorted order on every run.
        "{ echo 'SET threads = 1;'; sed -E -e \"s#'s3://' [|][|] ##\" \
         -e '/^(INSTALL|LOAD|CREATE OR REPLACE SECRET) /d'; } | duckdb \"$@\"\n",
    )
    .unwrap();
    let output = Command::new("bash")
        .arg(root().join("checks/families"))
        .env("DUCKDB", root().join("tests/fixtures/fake-duckdb"))
        .env("FAKE_DUCKDB_ANSWERS", &answers)
        .env("AWS_S3_ARCHIVE_BUCKET_NAME", "archive")
        .env("AWS_S3_PROFILE_BUCKET_NAME", &records)
        .output();
    std::fs::remove_dir_all(&directory).unwrap();
    let output = output.unwrap();
    assert_eq!(
        (
            output.status.code(),
            String::from_utf8_lossy(&output.stdout).as_ref(),
            String::from_utf8_lossy(&output.stderr).as_ref(),
        ),
        (
            Some(3),
            "another: held: 2 trials of 2 experiments over a family of 1\n\
             other: grown, then read: 2 trials of 2 experiments over a family of 1\n\
             repeated: repeated: 2 trials of 3 experiments over a family of 1\n\
             stamped: read once: 2 trials of 2 experiments over a family of 1\n\
             study: grown, then read: 2 trials of 2 experiments over a family of 1\n\
             study: later: 2 trials of 2 experiments over a family of 1\n\
             tweaked: read once: 2 trials of 2 experiments over a family of 1\n\
             Questions within their family: 2; over it: 7; experiments unfamilied: 4 (3 trials); predating the \
             family: 1 (1 trials)\n",
            "",
        )
    );
}

/// A verdict `question` journaled at `time` as `VerdictReached` writes it, with `deflated` as its deflated reading.
fn deflated_verdict(time: &str, question: &str, deflated: DeflatedReading) -> String {
    let outcome: Outcome = serde_json::from_str(r#"{"kind":"live","reading":2.0}"#).unwrap();
    let reached = VerdictReached::new(
        Label::new("study").unwrap(),
        Question::new(question).unwrap(),
        outcome,
        vec![],
        deflated,
    );
    line(
        time,
        "verdict_reached",
        &serde_json::to_string(&reached).unwrap(),
    )
}

/// Each verdict's deflated reading is read off its payload: its kind, and the bar, trials and confidence of a read or
/// the cause of a refusal, a unit cause and data causes flat and nested, while a verdict journaled before the reading
/// reads null.
#[test]
fn test_each_verdict_reads_its_deflated_reading() {
    let directory = std::env::temp_dir().join(format!("deflated-{}", uuid::Uuid::new_v4()));
    let records = directory.join("records");
    let journal = records.join("records/journal/producer=researcher/year=2026/month=11/day=02");
    std::fs::create_dir_all(&journal).unwrap();
    let read =
        serde_json::from_str(r#"{"read":{"bar":1.25,"trials":4,"confidence":0.75}}"#).unwrap();
    let lines = [
        reached("14:00:00", "predated", r#"{"kind":"live","reading":2.0}"#),
        deflated_verdict("14:10:00", "read", read),
        deflated_verdict("14:20:00", "unread", DeflatedReading::Unread),
        deflated_verdict(
            "14:30:00",
            "too few trials",
            DeflatedReading::Refused {
                cause: DeflatedRefusal::TooFewTrials { trials: 1 },
            },
        ),
        deflated_verdict(
            "14:40:00",
            "moments predated",
            DeflatedReading::Refused {
                cause: DeflatedRefusal::MomentsPredated,
            },
        ),
        deflated_verdict(
            "14:50:00",
            "residual refused",
            DeflatedReading::Refused {
                cause: DeflatedRefusal::ResidualRefused {
                    cause: SharpeRefusal::NoDispersion { sessions: 60 },
                },
            },
        ),
    ];
    let script = format!(
        "SET TimeZone = 'UTC';\n\
         COPY ({}) TO '{journal}/data.parquet';\n\
         {}\n\
         SELECT question, coalesce(deflated_reading, 'none'), coalesce(deflated_bar_annualized::VARCHAR, 'none'), \
         coalesce(deflated_trials::VARCHAR, 'none'), coalesce(deflated_confidence::VARCHAR, 'none'), \
         coalesce(deflated_refusal, 'none') FROM verdicts ORDER BY timestamp;\n",
        lines.join(" UNION ALL "),
        pointed(&records, "CREATE OR REPLACE VIEW verdicts AS\n"),
        journal = journal.display(),
    );
    let output = Command::new("duckdb")
        .args(["-csv", "-noheader", "-c", &script])
        .output();
    std::fs::remove_dir_all(&directory).unwrap();
    let output = output.expect("duckdb is on the path, as devenv provides it");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let rows = stdout.lines().collect::<Vec<_>>();
    assert_eq!(
        rows.iter()
            .map(|row| row.split(',').next().unwrap())
            .collect::<Vec<_>>(),
        [
            "predated",
            "read",
            "unread",
            "too few trials",
            "moments predated",
            "residual refused"
        ]
    );
    assert_eq!(
        rows,
        [
            "predated,none,none,none,none,none",
            "read,read,1.25,4,0.75,none",
            "unread,unread,none,none,none,none",
            "too few trials,refused,none,none,none,too_few_trials",
            "moments predated,refused,none,none,none,moments_predated",
            "residual refused,refused,none,none,none,residual_refused",
        ]
    );
}
