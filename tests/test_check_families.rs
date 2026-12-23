//! What `check-families` reports, run whole against a scripted `duckdb` in place of S3: the script is the contract, so
//! only the binary it shells out to is replaced.

use std::path::PathBuf;
use std::process::Command;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Runs the check with a `duckdb` that prints `lines` as the families query's rows, or fails with `error`, after
/// confirming it was sent both views the query reads.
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
             for view in experiments families; do\n\
               if [[ \"$input\" != *\"CREATE OR REPLACE VIEW $view AS\"* ]]; then\n\
                 echo \"the $view view was not sent\" >&2; exit 1\n\
               fi\n\
             done\n{reply}"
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

/// A label over its family fails the check naming it and both counts; labels within theirs or declaring none pass.
#[test]
fn test_a_label_over_its_family_fails_and_one_within_passes() {
    let (code, stdout, _) = check(Ok(&[
        "overrun over: 3 experiments over a family of 2",
        "undeclared undeclared",
        "within within",
    ]));
    assert_eq!(
        (code, stdout.as_str()),
        (
            3,
            "over: 3 experiments over a family of 2\n\
             Labels within their family: 1; over it: 1; declaring none: 1\n"
        )
    );
    let (code, stdout, _) = check(Ok(&["undeclared undeclared", "within within"]));
    assert_eq!(
        (code, stdout.as_str()),
        (
            0,
            "Labels within their family: 1; over it: 0; declaring none: 1\n"
        )
    );
}

/// A view that cannot be read is the check not made, never a pass.
#[test]
fn test_an_unreadable_view_is_the_check_not_made() {
    let (code, stdout, stderr) = check(Err("IO Error: No files found"));
    assert_eq!((code, stdout.as_str()), (1, ""));
    assert!(stderr.contains("No files found"), "{stderr}");
}
