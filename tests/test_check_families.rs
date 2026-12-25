//! What `check-families` reports on each exit path, run whole against a scripted `duckdb` in place of S3; its query
//! against a real `duckdb` is read in tests/test_verdicts_view.rs.

use std::path::PathBuf;
use std::process::Command;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Runs the check with a `duckdb` that prints `lines` as the families query's rows, or fails with `error`, after
/// confirming it was sent the view and `checks/families.sql`.
fn check(answer: Result<&[&str], &str>) -> (i32, String, String) {
    let directory = std::env::temp_dir().join(format!("check-families-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let reply = match answer {
        Ok(lines) => lines
            .iter()
            .map(|line| format!("echo '{line}'\n"))
            .collect::<String>(),
        Err(error) => format!("echo '{error}' >&2; exit 1\n"),
    };
    let answers = directory.join("answers.sh");
    std::fs::write(
        &answers,
        format!(
            "input=\"$(cat)\"\n\
             if [[ \"$input\" != *'CREATE OR REPLACE VIEW families AS'* ]]; then\n\
               echo 'the families view was not sent' >&2; exit 1\n\
             fi\n\
             if [[ \"$input\" != *\"$(cat checks/families.sql)\"* ]]; then\n\
               echo 'the families query was not sent' >&2; exit 1\n\
             fi\n{reply}"
        ),
    )
    .unwrap();
    let output = Command::new("bash")
        .arg(root().join("checks/families"))
        .env("DUCKDB", root().join("tests/fixtures/fake-duckdb"))
        .env("FAKE_DUCKDB_ANSWERS", &answers)
        .env("AWS_S3_ARCHIVE_BUCKET_NAME", "archive")
        .env("AWS_S3_PROFILE_BUCKET_NAME", "records")
        .output()
        .unwrap();
    std::fs::remove_dir_all(&directory).unwrap();
    (
        output.status.code().unwrap(),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

/// A question over its family fails the check naming it and its counts; questions within theirs pass, and the
/// preamble's own rows are not read as the query's.
#[test]
fn test_a_question_over_its_family_fails_and_one_within_passes() {
    let totals = "Questions within their family: 1; over it: 1; experiments unfamilied: 4 (3 trials); \
                  predating the family: 2 (2 trials)";
    let (code, stdout, _) = check(Ok(&[
        "true",
        "overrun study: grown: 3 trials of 4 experiments over a family of 2",
        totals,
    ]));
    assert_eq!(
        (code, stdout.as_str()),
        (
            3,
            "study: grown: 3 trials of 4 experiments over a family of 2\n\
             Questions within their family: 1; over it: 1; experiments unfamilied: 4 (3 trials); predating the \
             family: 2 (2 trials)\n"
        )
    );
    let totals = "Questions within their family: 2; over it: 0; experiments unfamilied: 0 (0 trials); \
                  predating the family: 0 (0 trials)";
    let (code, stdout, _) = check(Ok(&["true", totals]));
    assert_eq!((code, stdout), (0, format!("{totals}\n")));
}

/// A view that cannot be read, or a query that printed no totals, is the check not made, never a pass.
#[test]
fn test_an_unreadable_view_is_the_check_not_made() {
    let (code, stdout, stderr) = check(Err("IO Error: Connection refused"));
    assert_eq!((code, stdout.as_str()), (1, ""));
    assert!(stderr.contains("Connection refused"), "{stderr}");
    let (code, stdout, stderr) = check(Ok(&["true"]));
    assert_eq!((code, stdout.as_str()), (1, ""));
    assert!(stderr.contains("printed no totals"), "{stderr}");
}

/// A profile whose researcher has journaled nothing has no experiments to count, as `check-views` reads it.
#[test]
fn test_no_researcher_journal_is_nothing_to_count() {
    let (code, stdout, stderr) = check(Err(
        "IO Error: No files found that match the pattern \"s3://records/records/journal/producer=researcher/\"",
    ));
    assert_eq!(
        (code, stdout.as_str(), stderr.as_str()),
        (0, "No researcher journal; nothing to count\n", "")
    );
}
