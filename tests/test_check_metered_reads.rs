//! What `check-metered-reads` reports against a scratch repository: a billed read of the ticks family outside a study's
//! tape fails it, as does a view reading the family's rows, while the readers it allows and a listing-only view pass.

use std::path::{Path, PathBuf};
use std::process::Command;

fn script() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("checks/metered-reads")
}

/// A command that ignores the `GIT_*` variables a hook exports, so it acts on the scratch repository it names.
fn isolated(program: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(program);
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("GIT_") {
            command.env_remove(name);
        }
    }
    command
}

fn git(repository: &Path, arguments: &[&str]) {
    let status = isolated("git")
        .arg("-C")
        .arg(repository)
        .args(arguments)
        .status()
        .unwrap();
    assert!(status.success(), "git {arguments:?}");
}

/// A repository tracking each of `files` with its contents, and the script's exit code and output over it.
fn check(files: &[(&str, &str)]) -> (i32, String) {
    let repository = std::env::temp_dir().join(format!("check-metered-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&repository).unwrap();
    git(&repository, &["init", "--quiet"]);
    for (path, contents) in files {
        let file = repository.join(path);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, contents).unwrap();
        git(&repository, &["add", "--force", path]);
    }
    let output = isolated(script()).arg(&repository).output().unwrap();
    std::fs::remove_dir_all(&repository).unwrap();
    (
        output.status.code().unwrap(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    )
}

const LISTING_VIEW: &str =
    "SELECT * FROM held_sessions('data/equity/stage=parsed/ticks/kind=quotes/provider=alpaca/');\n";

#[test]
fn test_the_allowed_readers_and_a_listing_view_pass() {
    let (code, output) = check(&[
        (
            "src/storage.rs",
            "pub(crate) async fn get_range_billed() {}\n",
        ),
        (
            "src/storage/ticks.rs",
            "archive.get_range_billed(key, &tag, 0..length)\n",
        ),
        (
            "src/laboratory/tape.rs",
            "storage::ticks::fetch(archive, &key)\n",
        ),
        (
            "src/laboratory/tape/stream.rs",
            "archive.get_range_billed(key, tag, start..end)\n",
        ),
        ("src/heal.rs", "clients.archive.list(&key.series())\n"),
        ("views.sql", LISTING_VIEW),
    ]);
    assert_eq!(code, 0, "{output}");
}

#[test]
fn test_a_billed_read_outside_the_tape_fails_and_is_named() {
    for (path, line) in [
        ("src/heal.rs", "archive.get_range_billed(&key, &tag, 0..8)"),
        (
            "src/common/heal.rs",
            "let bytes = crate::storage::ticks::fetch(&archive, &key);",
        ),
        (
            "src/bin/archive_nightly.rs",
            "use fund::storage::ticks::{MinuteStage, fetch};",
        ),
        ("src/laboratory/walk.rs", "ticks::fetch(archive, &key)"),
    ] {
        let (code, output) = check(&[(path, line)]);
        assert_eq!(code, 3, "{path}: {output}");
        assert!(output.contains(path), "{output}");
    }
}

/// The depth clean may read a delivered file through either billed path, while a file beside it may not.
#[test]
fn test_only_the_depth_clean_reads_a_delivered_file_billed() {
    let (code, output) = check(&[(
        "src/laboratory/depth.rs",
        "bucket.stream_billed(&order_book).await?\nbucket.get_range_billed(&definitions, &tag, 0..8)\n",
    )]);
    assert_eq!(code, 0, "{output}");
    for line in [
        "bucket.stream_billed(&order_book).await?",
        "bucket.get_range_billed(&definitions, &tag, 0..8)",
    ] {
        let (code, output) = check(&[("src/laboratory/depth/instruments.rs", line)]);
        assert_eq!(code, 3, "{line}: {output}");
        assert!(
            output.contains("src/laboratory/depth/instruments.rs: 1:"),
            "{output}"
        );
    }
}

/// A grouped import formatted across lines, with a nested group before `fetch`, and a glob or aliased import each fail,
/// the grouped one named at the line it opens on.
#[test]
fn test_a_multiline_or_glob_import_of_fetch_fails() {
    let grouped = "use crate::common::storage::TicksKey;\nuse crate::storage::ticks::{\n    scratch::{from_scratch},\n    MinuteStage,\n    fetch,\n};\n\nfn read() { fetch(archive, &key); }\n";
    let (code, output) = check(&[("src/heal.rs", grouped)]);
    assert_eq!(code, 3, "{output}");
    assert!(output.contains("src/heal.rs: 2:"), "{output}");
    let (code, output) = check(&[("src/heal.rs", "use crate::storage::ticks::*;\n")]);
    assert_eq!(code, 3, "{output}");
    for aliased in [
        "use fund::storage::ticks as stored;\n",
        "use fund::storage::ticks::{\n    self as stored,\n    MinuteStage,\n};\n",
    ] {
        let (code, output) = check(&[("src/heal.rs", aliased)]);
        assert_eq!(code, 3, "{aliased}: {output}");
    }
    let (code, output) = check(&[(
        "src/heal.rs",
        "use crate::storage::ticks::{\n    MinuteStage,\n    store_minutes,\n};\n",
    )]);
    assert_eq!(code, 0, "{output}");
}

/// A footer read is allowed to the one-time copy alone: the copy may call `stored_footer` but nothing else billed, and
/// any other caller of it is caught.
#[test]
fn test_only_the_copy_reads_a_footer() {
    let footer = "let footer = stored_footer(archive, &key).await?;\n";
    let (code, output) = check(&[("src/bin/copy_scratch_ticks.rs", footer)]);
    assert_eq!(code, 0, "{output}");
    let (code, output) = check(&[("src/heal.rs", footer)]);
    assert_eq!(code, 3, "{output}");
    assert!(output.contains("src/heal.rs: 1:"), "{output}");
    let (code, output) = check(&[(
        "src/bin/copy_scratch_ticks.rs",
        "archive.get_range_billed(&key, &tag, 0..8)\n",
    )]);
    assert_eq!(code, 3, "{output}");
}

#[test]
fn test_a_view_reading_the_familys_rows_fails() {
    let view = "SELECT * FROM sessions('archive_bucket', 'data/equity/stage=parsed/ticks/kind=quotes/provider=alpaca/');\n";
    let (code, output) = check(&[("views.sql", &format!("{LISTING_VIEW}{view}"))]);
    assert_eq!(code, 3, "{output}");
    assert!(output.contains("views.sql: 2:"), "{output}");
}

/// The repository's own tracked files pass.
#[test]
fn test_this_repository_passes() {
    let output = isolated(script()).output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
