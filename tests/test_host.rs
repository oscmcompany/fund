//! What the `host/` scripts answer for each role and command, and what the provisioner writes, run whole against a
//! scripted `aws` in place of AWS.

use std::path::{Path, PathBuf};
use std::process::Command;

use fund::common::storage::{Host, Service};
use fund::common::time::SessionDate;
use fund::records::log_file_name;
use strum::IntoEnumIterator;

fn script(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("host")
        .join(name)
}

/// The exit code and output of `name` run with `arguments`, with no `FUND_PROFILE` in its environment.
fn run(name: &str, arguments: &[&str]) -> (i32, String) {
    let output = Command::new("bash")
        .arg(script(name))
        .args(arguments)
        .env_remove("FUND_PROFILE")
        .output()
        .unwrap();
    (
        output.status.code().unwrap(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
    )
}

/// The provisioner's answer for `role` under a malformed profile, which stops it before any AWS call.
fn provision(role: &str) -> (i32, String) {
    run(
        "provision-host",
        &["--role", role, "--profile", "not-a-profile"],
    )
}

/// The role runner's answer for `role` without a profile, which stops it before any build.
fn run_role(role: &str) -> (i32, String) {
    run("run-role", &[role])
}

/// Each role beside its exit code and first line of output from `answer`.
fn answers(answer: fn(&str) -> (i32, String)) -> Vec<(String, i32, String)> {
    ["archiver", "trader", "researcher", "accountant"]
        .into_iter()
        .map(|role| {
            let (code, output) = answer(role);
            (
                role.to_string(),
                code,
                output.lines().next().unwrap_or("").to_string(),
            )
        })
        .collect()
}

#[test]
fn test_each_role_is_answered_before_any_aws_call() {
    assert_eq!(
        answers(provision),
        [
            (
                "archiver".to_string(),
                1,
                "Error: --profile must be production or development/<name>; got \"not-a-profile\""
                    .to_string()
            ),
            (
                "trader".to_string(),
                1,
                "Error: --profile must be production or development/<name>; got \"not-a-profile\""
                    .to_string()
            ),
            (
                "researcher".to_string(),
                1,
                "Error: --profile must be production or development/<name>; got \"not-a-profile\""
                    .to_string()
            ),
            (
                "accountant".to_string(),
                1,
                "Error: --role must be archiver, trader or researcher; got \"accountant\""
                    .to_string()
            ),
        ]
    );
}

#[test]
fn test_each_role_is_answered_before_any_build() {
    assert_eq!(
        answers(run_role),
        [
            (
                "archiver".to_string(),
                1,
                "Error: FUND_PROFILE is not set; it names the profile whose secrets the archiver reads"
                    .to_string()
            ),
            (
                "trader".to_string(),
                1,
                "Error: FUND_PROFILE is not set; it names the profile whose secrets the trader reads"
                    .to_string()
            ),
            (
                "researcher".to_string(),
                1,
                "Error: FUND_PROFILE is not set; it names the profile whose secrets the researcher reads"
                    .to_string()
            ),
            (
                "accountant".to_string(),
                1,
                "Error: the role is \"accountant\", not archiver, trader or researcher".to_string()
            ),
        ]
    );
}

#[test]
fn test_an_unheld_researcher_runs_nothing_and_builds_nothing() {
    let directory = std::env::temp_dir().join(format!("run-role-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let cargo = directory.join("cargo");
    std::fs::write(
        &cargo,
        "#!/usr/bin/env bash\necho \"cargo was called\"\nexit 99\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&cargo).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&cargo, permissions).unwrap();
    let output = Command::new("bash")
        .arg(script("run-role"))
        .arg("researcher")
        .env(
            "PATH",
            format!("{}:{}", directory.display(), std::env::var("PATH").unwrap()),
        )
        .env("FUND_PROFILE", "development/a.b")
        .output()
        .unwrap();
    std::fs::remove_dir_all(&directory).unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(
        String::from_utf8_lossy(&output.stdout),
        "The researcher runs only what host/researcher sends it; nothing to run\n"
    );
}

#[test]
fn test_a_researcher_command_is_refused_before_any_aws_call() {
    let directory = std::env::temp_dir().join(format!("researcher-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    let aws = directory.join("aws");
    std::fs::write(
        &aws,
        "#!/usr/bin/env bash\necho \"aws was called\"\nexit 99\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&aws).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&aws, permissions).unwrap();
    let path = format!("{}:{}", directory.display(), std::env::var("PATH").unwrap());
    let usage = "Usage: researcher <command>";
    let study = |study: &str| {
        format!(
            "Error: the study is \"{study}\", not a name starting with a lowercase letter followed by lowercase letters, digits or underscores"
        )
    };
    let hours =
        |hours: &str| format!("Error: the hours are \"{hours}\", not a whole number from 1 to 24");
    let profile = |profile: &str| {
        format!("Error: FUND_PROFILE must be production or development/<name>; got \"{profile}\"")
    };
    let help = Command::new("bash")
        .arg(script("researcher"))
        .arg("--help")
        .env("PATH", &path)
        .output()
        .unwrap();
    let help_text = String::from_utf8_lossy(&help.stdout);
    assert_eq!(help.status.code(), Some(0));
    for expected in [
        "resuming on exit 75 or signals (>= 128) until exit 0",
        "72-hour backstop and 4310-minute timeout per iteration",
        "crash-loop stop after 3 consecutive runs under 10 minutes [FUND_CRASH_LOOP_SECONDS]",
        "20-iteration cap [FUND_MAXIMUM_ITERATIONS]",
    ] {
        assert!(
            help_text.contains(expected),
            "missing {expected:?} in --help:\n{help_text}"
        );
    }
    for (arguments, fund_profile, refusal) in [
        (vec![], "development/a.b", usage.to_string()),
        (vec!["launch"], "development/a.b", usage.to_string()),
        (vec!["start", "extra"], "development/a.b", usage.to_string()),
        (vec!["run"], "development/a.b", usage.to_string()),
        (
            vec!["run", "../trader"],
            "development/a.b",
            study("../trader"),
        ),
        (vec!["run", "12probe"], "development/a.b", study("12probe")),
        (vec!["log", "Study"], "development/a.b", study("Study")),
        (vec!["log", "_probe"], "development/a.b", study("_probe")),
        (vec!["detach"], "development/a.b", usage.to_string()),
        (vec!["detach", "a b"], "development/a.b", study("a b")),
        (
            vec!["detach", "../trader"],
            "development/a.b",
            study("../trader"),
        ),
        (
            vec!["detach", "12probe"],
            "development/a.b",
            study("12probe"),
        ),
        (vec!["detach", "_probe"], "development/a.b", study("_probe")),
        (vec!["detach", "0", "probe"], "development/a.b", hours("0")),
        (
            vec!["detach", "25", "probe"],
            "development/a.b",
            hours("25"),
        ),
        (vec!["detach", "1"], "development/a.b", usage.to_string()),
        (vec!["detach", "1", "a b"], "development/a.b", study("a b")),
        (vec!["detach", "1", "12"], "development/a.b", study("12")),
        (vec!["push"], "", profile("")),
        (vec!["push"], "development", profile("development")),
        (vec!["stop"], "staging", profile("staging")),
    ] {
        let output = Command::new("bash")
            .arg(script("researcher"))
            .args(&arguments)
            .env("PATH", &path)
            .env("FUND_PROFILE", fund_profile)
            .env_remove("FUND_CRASH_LOOP_SECONDS")
            .env_remove("FUND_MAXIMUM_ITERATIONS")
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.status.code(), Some(1), "{arguments:?}");
        assert_eq!(text.lines().next(), Some(refusal.as_str()), "{arguments:?}");
    }
    for bad_seconds in [
        "0",
        "01",
        "08",
        "-1",
        "abc",
        "258601",
        "9223372036854775808",
        "18446744073709551616",
    ] {
        let output = Command::new("bash")
            .arg(script("researcher"))
            .args(["detach", "probe"])
            .env("PATH", &path)
            .env("FUND_PROFILE", "development/a.b")
            .env("FUND_CRASH_LOOP_SECONDS", bad_seconds)
            .env_remove("FUND_MAXIMUM_ITERATIONS")
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.status.code(), Some(1), "{bad_seconds}");
        assert_eq!(
            text,
            format!(
                "Error: FUND_CRASH_LOOP_SECONDS must be a whole number from 1 to 258600; got \"{bad_seconds}\"\n"
            ),
            "{bad_seconds}"
        );
    }
    for valid_seconds in ["1", "258600"] {
        let output = Command::new("bash")
            .arg(script("researcher"))
            .args(["detach", "probe"])
            .env("PATH", &path)
            .env("FUND_PROFILE", "development/a.b")
            .env("FUND_CRASH_LOOP_SECONDS", valid_seconds)
            .env_remove("FUND_MAXIMUM_ITERATIONS")
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(99),
            "{valid_seconds}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    for bad_iterations in [
        "0",
        "01",
        "-1",
        "abc",
        "101",
        "9223372036854775808",
        "18446744073709551616",
    ] {
        let output = Command::new("bash")
            .arg(script("researcher"))
            .args(["detach", "probe"])
            .env("PATH", &path)
            .env("FUND_PROFILE", "development/a.b")
            .env_remove("FUND_CRASH_LOOP_SECONDS")
            .env("FUND_MAXIMUM_ITERATIONS", bad_iterations)
            .output()
            .unwrap();
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.status.code(), Some(1), "{bad_iterations}");
        assert_eq!(
            text,
            format!(
                "Error: FUND_MAXIMUM_ITERATIONS must be a whole number from 1 to 100; got \"{bad_iterations}\"\n"
            ),
            "{bad_iterations}"
        );
    }
    for valid_iterations in ["1", "100"] {
        let output = Command::new("bash")
            .arg(script("researcher"))
            .args(["detach", "probe"])
            .env("PATH", &path)
            .env("FUND_PROFILE", "development/a.b")
            .env_remove("FUND_CRASH_LOOP_SECONDS")
            .env("FUND_MAXIMUM_ITERATIONS", valid_iterations)
            .output()
            .unwrap();
        assert_eq!(
            output.status.code(),
            Some(99),
            "{valid_iterations}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let bounded_ignores_resuming_environment = Command::new("bash")
        .arg(script("researcher"))
        .args(["detach", "1", "probe"])
        .env("PATH", &path)
        .env("FUND_PROFILE", "development/a.b")
        .env("FUND_CRASH_LOOP_SECONDS", "invalid")
        .env("FUND_MAXIMUM_ITERATIONS", "invalid")
        .output()
        .unwrap();
    assert_eq!(
        bounded_ignores_resuming_environment.status.code(),
        Some(99),
        "{}",
        String::from_utf8_lossy(&bounded_ignores_resuming_environment.stderr)
    );
    std::fs::remove_dir_all(&directory).unwrap();
}

/// A temporary home for `researcher`, where `ssh` runs its command with the upload on its input, so a push really
/// unpacks into `working-tree`; `devenv`, `secretspec`, `cargo`, `sudo` and `flock` are stubs, and `cargo`, a blank
/// line ending each call, and `sudo` record their arguments; `sudo` fails unless `sudo_succeeds` exists, the ship fails
/// while `ship_fails` exists, and `ssh` rewrites `.upload` before any but a push while `replace` exists; `df` reports
/// the KiB in `free_kib` free (ample without it), `du` totals the KiB each existing directory argument holds in its
/// `kib` file and prints nothing when none exists, and `cargo build` fills the disk and hangs while `build_fills` exists.
fn researcher_home() -> PathBuf {
    let directory = std::env::temp_dir().join(format!("researcher-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    for (name, stub) in [
        (
            "aws",
            "#!/usr/bin/env bash\n[[ \"$1 $2\" != \"ec2 describe-instances\" ]] || echo i-0123abcd\n",
        ),
        (
            "ssh",
            "#!/usr/bin/env bash\ncd \"$HOME\"\nif [[ -e replace && \"${@: -1}\" != *\"> .upload\"* ]]; then echo other > working-tree/.upload; fi\nexec bash -c \"${@: -1}\"\n",
        ),
        (
            "df",
            "#!/usr/bin/env bash\nprintf 'Filesystem 1024-blocks Used Available Capacity Mounted on\\nstub 0 0 %s 0%% /\\n' \"$(cat \"$HOME/free_kib\" 2>/dev/null || echo 999999999)\"\n",
        ),
        (
            "du",
            "#!/usr/bin/env bash\ntotal=0 found=\nfor path in \"$@\"; do\n  [[ -d \"$path\" ]] || continue\n  found=yes total=$((total + $(cat \"$path/kib\" 2>/dev/null || echo 0)))\ndone\n[[ -z \"$found\" ]] || printf '%s\\ttotal\\n' \"$total\"\n",
        ),
        (
            "ssh-keygen",
            "#!/usr/bin/env bash\ntouch \"${@: -1}\" \"${@: -1}.pub\"\n",
        ),
        (
            "sudo",
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$*\" >> \"$HOME/sudo_history\"\nprintf '%s\\n' \"$@\" > \"$HOME/sudoed\"\n[[ -e \"$HOME/sudo_succeeds\" ]]\n",
        ),
        (
            "flock",
            "#!/usr/bin/env bash\n[[ \"$1 $#\" == \"-n 2\" ]] || exit 2\nexec perl -MFcntl=:flock -e 'open(my $lock, \">&=\", $ARGV[0]) or exit 2; flock($lock, LOCK_EX | LOCK_NB) or exit 1' \"$2\"\n",
        ),
        (
            ".nix-profile/bin/devenv",
            "#!/usr/bin/env bash\nshift 2\nexec \"$@\"\n",
        ),
        (
            ".nix-profile/bin/secretspec",
            "#!/usr/bin/env bash\necho called >> \"$HOME/secretspec_calls\"\nwhile [[ \"$1\" != -- ]]; do shift; done\nshift\nUNDER_SECRETSPEC=yes exec \"$@\"\n",
        ),
        (
            ".nix-profile/bin/cargo",
            "#!/usr/bin/env bash\nprintf '%s\\n' \"$@\" '' >> \"$HOME/cargo\"\nif [[ -e \"$HOME/build_fails\" && \"$1\" == build ]]; then echo 'compile error' >&2; exit 101; fi\nif [[ -e \"$HOME/build_fills\" && \"$1\" == build ]]; then echo 1048576 > \"$HOME/free_kib\"; sleep 60; fi\n[[ ! -e \"$HOME/ship_fails\" || \"$*\" != *ship_study_log* ]]\n",
        ),
    ] {
        let path = directory.join(name);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, stub).unwrap();
        let mut permissions = std::fs::metadata(&path).unwrap().permissions();
        std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
        std::fs::set_permissions(&path, permissions).unwrap();
    }
    directory
}

/// Held by each test that pushes, since a push tars the repository while `job_run` adds a job to it and removes it.
static PUSHING: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Runs `researcher` with `arguments` and extra environment entries from the repository against the stubs in `home`.
fn researcher_with_environment(
    home: &Path,
    arguments: &[&str],
    environment: &[(&str, &str)],
) -> std::process::Output {
    let mut command = Command::new("bash");
    command
        .arg(script("researcher"))
        .args(arguments)
        .env(
            "PATH",
            format!("{}:{}", home.display(), std::env::var("PATH").unwrap()),
        )
        .env("HOME", home)
        .env("FUND_PROFILE", "development/a.b")
        .env("FUND_LOG_DIRECTORY", home.join("logs"))
        .env_remove("FUND_CRASH_LOOP_SECONDS")
        .env_remove("FUND_MAXIMUM_ITERATIONS");
    for (key, value) in environment {
        command.env(key, value);
    }
    command.output().unwrap()
}

/// Runs `researcher` with `arguments` from the repository against the stubs in `home`.
fn researcher(home: &Path, arguments: &[&str]) -> std::process::Output {
    researcher_with_environment(home, arguments, &[])
}

/// What a throwaway `studies/jobs/<name>.sh` pushed and run by `researcher run` with `arguments` saw: whether it ran under
/// secretspec, whether the working tree's lock was held, then its argument count and arguments.
fn job_run(arguments: &[&str]) -> Vec<String> {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = researcher_home();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    let body = format!(
        "printf '%s\\n' \"${{UNDER_SECRETSPEC:-no}}\" \"$({TRY_LOCK} \"$HOME/working-tree.lock\")\" \"$#\" \"$@\" > \"$HOME/job\"\n"
    );
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    std::fs::write(jobs.join(format!("{job}.sh")), body).unwrap();
    let output = researcher(&home, &[&["run", job.as_str()], arguments].concat());
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    let seen = std::fs::read_to_string(home.join("job"));
    let uploaded = home
        .join(format!("working-tree/studies/jobs/{job}.sh"))
        .exists();
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(uploaded, "the job was not unpacked into the working tree");
    seen.unwrap().lines().map(str::to_string).collect()
}

#[test]
fn test_a_job_runs_under_secretspec_with_exactly_the_arguments_it_was_given() {
    assert_eq!(job_run(&[]), ["yes", "held", "0"]);
    assert_eq!(
        job_run(&["a b", "it's", ""]),
        ["yes", "held", "3", "a b", "it's", ""]
    );
}

#[test]
fn test_a_study_receives_its_arguments_after_cargo_has_read_its_own() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = researcher_home();
    let output = researcher(&home, &["run", "probe", "--help", "a b"]);
    let cargo = std::fs::read_to_string(home.join("cargo"));
    let key = home.join(".ssh/fund-researcher").exists();
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(key, "no key was generated in a home without ~/.ssh");
    assert_eq!(
        cargo.unwrap().lines().collect::<Vec<_>>(),
        [
            "run",
            "-q",
            "--profile",
            "study",
            "-p",
            "studies",
            "--bin",
            "probe",
            "--",
            "--help",
            "a b",
            "",
            "run",
            "-q",
            "--profile",
            "study",
            "-p",
            "fund",
            "--bin",
            "ship_study_log",
            "--",
            "probe",
            ""
        ]
    );
}

/// A study's output reaches the operator and the study's file of the session in the box's log directory, named as the
/// records module names a service's, and ships once the study ends, whose status the run still ends with.
#[test]
fn test_a_study_logs_its_output_and_ships_it_once_it_ends() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = researcher_home();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    std::fs::write(
        jobs.join(format!("{job}.sh")),
        "echo 'haircut 1.9'\necho 'null refused' >&2\nexit 3\n",
    )
    .unwrap();
    let output = researcher(&home, &["run", job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    let session = SessionDate::at(chrono::Utc::now());
    let logged = std::fs::read_to_string(
        home.join("logs")
            .join(log_file_name(&Service::new(&job).unwrap(), session)),
    );
    let cargo = std::fs::read_to_string(home.join("cargo"));
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(3),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .filter(|line| !line.starts_with("Pushed "))
            .collect::<Vec<_>>(),
        ["haircut 1.9", "null refused"]
    );
    assert_eq!(logged.unwrap(), "haircut 1.9\nnull refused\n");
    assert_eq!(
        cargo
            .unwrap()
            .split("\n\n")
            .map(|call| call.replace('\n', " "))
            .collect::<Vec<_>>(),
        [
            "build -q --profile study --workspace".to_string(),
            format!("run -q --profile study -p fund --bin ship_study_log -- {job}"),
            String::new()
        ]
    );
}

/// A ship that fails is reported without changing the study's status, and a log directory that cannot be made stops
/// the run before the study starts, since its output would reach no file to ship.
#[test]
fn test_a_failed_ship_is_reported_and_an_unmade_log_directory_runs_nothing() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = researcher_home();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    std::fs::write(
        jobs.join(format!("{job}.sh")),
        "echo ran >> \"$HOME/ran\"\nexit 3\n",
    )
    .unwrap();
    std::fs::write(home.join("ship_fails"), "").unwrap();
    let unshipped = researcher(&home, &["run", job.as_str()]);
    std::fs::remove_file(home.join("ship_fails")).unwrap();
    std::fs::remove_file(home.join("ran")).unwrap();
    std::fs::remove_dir_all(home.join("logs")).unwrap();
    std::fs::write(home.join("logs"), "a file where the directory goes").unwrap();
    let unmade = researcher(&home, &["run", job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    let ran = home.join("ran").exists();
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(unshipped.status.code(), Some(3));
    assert_eq!(
        String::from_utf8_lossy(&unshipped.stderr).lines().last(),
        Some("Error: the study log was not shipped")
    );
    assert_eq!(unmade.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&unmade.stderr).lines().last(),
        Some("Error: the log directory was not made, so the study did not run")
    );
    assert!(
        !ran,
        "the study ran with no log directory to keep its output"
    );
}

/// A detached study's output reaches its file of the session in the box's log directory and ships once it ends, before
/// the box powers off; bounded `detach <hours>` truncates `~/runs/<study>.log`, arms `hours*60+10`, and never retries.
#[test]
fn test_a_detached_study_logs_its_output_and_ships_it() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = detached_home();
    std::fs::create_dir_all(home.join("runs")).unwrap();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(home.join(format!("runs/{job}.log")), "stale bounded log\n").unwrap();
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    std::fs::write(jobs.join(format!("{job}.sh")), "echo 'detached 2.1'\n").unwrap();
    let output = researcher(&home, &["detach", "1", job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    let powered_off = wait_for_poweroff(&home);
    let session = SessionDate::at(chrono::Utc::now());
    let logged = std::fs::read_to_string(
        home.join("logs")
            .join(log_file_name(&Service::new(&job).unwrap(), session)),
    );
    let cargo = std::fs::read_to_string(home.join("cargo"));
    let detached = std::fs::read_to_string(home.join(format!("runs/{job}.log")));
    let sudo_history = std::fs::read_to_string(home.join("sudo_history"));
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(&format!(
            "Started {job} for at most 1 h, then power-off; follow it with: researcher log {job}"
        )),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(powered_off, "the detached run never ended: {detached:?}");
    let detached = detached.unwrap();
    assert!(
        !detached.contains("stale bounded log"),
        "bounded detach did not truncate prior log:\n{detached}"
    );
    assert_eq!(detached, "detached 2.1\n");
    assert_eq!(logged.unwrap(), "detached 2.1\n");
    assert_eq!(
        sudo_history.unwrap().lines().collect::<Vec<_>>(),
        ["shutdown -P +70", "systemctl poweroff"]
    );
    assert_eq!(
        cargo
            .unwrap()
            .split("\n\n")
            .map(|call| call.replace('\n', " "))
            .collect::<Vec<_>>(),
        [
            "build -q --profile study --workspace".to_string(),
            format!("run -q --profile study -p fund --bin ship_study_log -- {job}"),
            String::new()
        ]
    );

    let failed_home = detached_home();
    let failed_job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(
        jobs.join(format!("{failed_job}.sh")),
        "count=0\n[[ -f \"$HOME/count\" ]] && count=\"$(cat \"$HOME/count\")\"\ncount=$((count + 1))\necho \"$count\" > \"$HOME/count\"\nexit 75\n",
    )
    .unwrap();
    let failed = researcher(&failed_home, &["detach", "1", failed_job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{failed_job}.sh"))).unwrap();
    let failed_powered_off = wait_for_poweroff(&failed_home);
    let failed_count = std::fs::read_to_string(failed_home.join("count"));
    let failed_sudo = std::fs::read_to_string(failed_home.join("sudo_history"));
    std::fs::remove_dir_all(&failed_home).unwrap();
    assert_eq!(
        failed.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&failed.stderr)
    );
    assert!(
        failed_powered_off,
        "bounded failing study never powered off"
    );
    assert_eq!(
        failed_count.unwrap().trim(),
        "1",
        "bounded detach retried a non-zero exit"
    );
    assert_eq!(
        failed_sudo.unwrap().lines().collect::<Vec<_>>(),
        ["shutdown -P +70", "systemctl poweroff"]
    );
}

/// Checks that `line` starts with a UTC `YYYY-MM-DDTHH:MM:SSZ ` timestamp and returns the remainder.
fn strip_utc_timestamp(line: &str) -> &str {
    assert!(line.len() >= 21, "missing UTC timestamp in {line:?}");
    let (stamp, rest) = line.split_at(20);
    assert!(
        rest.starts_with(' '),
        "expected space after UTC timestamp in {line:?}"
    );
    assert!(
        stamp.ends_with('Z') && chrono::DateTime::parse_from_rfc3339(stamp).is_ok(),
        "malformed UTC timestamp {stamp:?} in {line:?}"
    );
    &rest[1..]
}

/// Asserts that `log` contains lines in order where each line contains every fragment in its slice.
fn assert_ordered_lines(log: &str, expected: &[&[&str]]) {
    let lines: Vec<&str> = log.lines().collect();
    let mut cursor = 0;
    for fragments in expected {
        let matched = lines[cursor..]
            .iter()
            .position(|line| fragments.iter().all(|fragment| line.contains(fragment)))
            .unwrap_or_else(|| panic!("missing {fragments:?} after line {cursor} in:\n{log}"));
        cursor += matched + 1;
    }
}

/// Prepares a temporary researcher home for a detached run with a pass-through `setsid` and succeeding `sudo`.
fn detached_home() -> PathBuf {
    let home = researcher_home();
    std::fs::write(home.join("sudo_succeeds"), "").unwrap();
    let setsid = home.join("setsid");
    std::fs::write(&setsid, "#!/usr/bin/env bash\nexec \"$@\"\n").unwrap();
    let mut permissions = std::fs::metadata(&setsid).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&setsid, permissions).unwrap();
    home
}

/// Polls until the detached run in `home` invokes `sudo systemctl poweroff`, returning whether it did within 30 s.
fn wait_for_poweroff(home: &Path) -> bool {
    (0..300).any(|_| {
        let sudoed = std::fs::read_to_string(home.join("sudoed")).unwrap_or_default();
        let done = sudoed == "systemctl\npoweroff\n";
        if !done {
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        done
    })
}

/// A resuming detached run builds once under secretspec, repeats on exit 75 and signals until exit 0, re-arms the
/// 72-hour backstop, mirrors supervisor lines to the shipped session log, and preserves arguments, lock and log append.
#[test]
fn test_a_resuming_detached_study_repeats_until_zero_and_rearms_the_backstop() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = detached_home();
    std::fs::create_dir_all(home.join("runs")).unwrap();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(home.join(format!("runs/{job}.log")), "prior run\n").unwrap();
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    let script_body = format!(
        "count=0\n\
         [[ -f \"$HOME/count\" ]] && count=\"$(cat \"$HOME/count\")\"\n\
         count=$((count + 1))\n\
         echo \"$count\" > \"$HOME/count\"\n\
         printf '%s|%s|%s|%s|%s|%s\\n' \"${{UNDER_SECRETSPEC:-no}}\" \"$({TRY_LOCK} \"$HOME/working-tree.lock\")\" \"$#\" \"$1\" \"$2\" \"$3:$4\" >> \"$HOME/seen\"\n\
         echo \"attempt $count\"\n\
         case \"$count\" in\n\
           1) exit 75 ;;\n\
           2) kill -KILL \"$$\" ;;\n\
           *) exit 0 ;;\n\
         esac\n"
    );
    std::fs::write(jobs.join(format!("{job}.sh")), script_body).unwrap();
    let output = researcher(&home, &["detach", job.as_str(), "a b", "it's", "", "$HOME"]);
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    let powered_off = wait_for_poweroff(&home);
    let session = SessionDate::at(chrono::Utc::now());
    let logged = std::fs::read_to_string(
        home.join("logs")
            .join(log_file_name(&Service::new(&job).unwrap(), session)),
    );
    let detached = std::fs::read_to_string(home.join(format!("runs/{job}.log")));
    let sudo_history = std::fs::read_to_string(home.join("sudo_history"));
    let secretspec_calls = std::fs::read_to_string(home.join("secretspec_calls"));
    let seen = std::fs::read_to_string(home.join("seen"));
    let cargo = std::fs::read_to_string(home.join("cargo"));
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(&format!(
            "Started {job}, resuming on exit 75 or signals until exit 0 (72 h backstop per iteration, 20-iteration cap), then power-off; follow it with: researcher log {job}"
        )),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(powered_off, "the detached run never ended: {detached:?}");
    let detached = detached.unwrap();
    assert_eq!(detached.lines().next(), Some("prior run"), "{detached}");
    let resuming_line = format!("Resuming {job}");
    let ordered: &[&[&str]] = &[
        &["Iteration 1 starting"],
        &["attempt 1"],
        &["Iteration 1 exited 75 after ", "(short failure 1 of 3)"],
        &[resuming_line.as_str()],
        &["Iteration 2 starting"],
        &["attempt 2"],
        &["Killed"],
        &["Iteration 2 exited 137 after ", "(short failure 2 of 3)"],
        &[resuming_line.as_str()],
        &["Iteration 3 starting"],
        &["attempt 3"],
        &["Iteration 3 exited 0 after "],
        &["Study completed cleanly; powering off"],
    ];
    let logged = logged.unwrap();
    for (label, text) in [
        ("runs log", detached.as_str()),
        ("session log", logged.as_str()),
    ] {
        assert_ordered_lines(text, ordered);
        assert_eq!(
            text.lines()
                .filter(|line| line.contains(&resuming_line))
                .count(),
            2,
            "{label} should contain exactly two Resuming lines:\n{text}"
        );
        for line in text.lines().filter(|line| {
            line.contains("Iteration ")
                || line.contains(&resuming_line)
                || line.contains("Study completed cleanly")
        }) {
            let body = strip_utc_timestamp(line);
            assert!(!body.is_empty(), "empty body in {line:?}");
        }
    }
    assert_eq!(
        secretspec_calls.unwrap().lines().count(),
        1,
        "secretspec should be entered once for the whole resuming run"
    );
    assert_eq!(
        seen.unwrap().lines().collect::<Vec<_>>(),
        [
            "yes|held|4|a b|it's|:$HOME",
            "yes|held|4|a b|it's|:$HOME",
            "yes|held|4|a b|it's|:$HOME",
        ]
    );
    assert_eq!(
        sudo_history.unwrap().lines().collect::<Vec<_>>(),
        [
            "shutdown -P +4320",
            "shutdown -P +4320",
            "shutdown -P +4320",
            "shutdown -P +4320",
            "systemctl poweroff",
        ]
    );
    let ship = format!("run -q --profile study -p fund --bin ship_study_log -- {job}");
    assert_eq!(
        cargo
            .unwrap()
            .split("\n\n")
            .map(|call| call.replace('\n', " "))
            .collect::<Vec<_>>(),
        [
            "build -q --profile study --workspace".to_string(),
            ship.clone(),
            ship.clone(),
            ship,
            String::new()
        ]
    );
}

/// Three consecutive short resumable failures power off with the crash-loop cause logged and shipped, while an
/// iteration reaching the threshold resets the consecutive count so a later recovery can finish cleanly.
#[test]
fn test_a_resuming_detached_study_stops_on_a_crash_loop_and_resets_after_a_long_run() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();

    let crash_home = detached_home();
    let crash_job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(
        jobs.join(format!("{crash_job}.sh")),
        "count=0\n[[ -f \"$HOME/count\" ]] && count=\"$(cat \"$HOME/count\")\"\ncount=$((count + 1))\necho \"$count\" > \"$HOME/count\"\nexit 75\n",
    )
    .unwrap();
    let crashed = researcher(&crash_home, &["detach", crash_job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{crash_job}.sh"))).unwrap();
    let crash_powered_off = wait_for_poweroff(&crash_home);
    let crash_session = SessionDate::at(chrono::Utc::now());
    let crash_count = std::fs::read_to_string(crash_home.join("count"));
    let crash_log = std::fs::read_to_string(crash_home.join(format!("runs/{crash_job}.log")));
    let crash_shipped = std::fs::read_to_string(crash_home.join("logs").join(log_file_name(
        &Service::new(&crash_job).unwrap(),
        crash_session,
    )));
    let crash_sudo = std::fs::read_to_string(crash_home.join("sudo_history"));
    std::fs::remove_dir_all(&crash_home).unwrap();
    assert_eq!(
        crashed.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&crashed.stderr)
    );
    assert!(
        crash_powered_off,
        "crash loop never powered off: {crash_log:?}"
    );
    assert_eq!(crash_count.unwrap().trim(), "3");
    assert_eq!(
        crash_sudo.unwrap().lines().collect::<Vec<_>>(),
        [
            "shutdown -P +4320",
            "shutdown -P +4320",
            "shutdown -P +4320",
            "shutdown -P +4320",
            "systemctl poweroff",
        ]
    );
    let crash_log = crash_log.unwrap();
    let crash_shipped = crash_shipped.unwrap();
    let crash_expected: &[&[&str]] = &[
        &["Iteration 1 exited 75 after ", "(short failure 1 of 3)"],
        &["Iteration 2 exited 75 after ", "(short failure 2 of 3)"],
        &["Iteration 3 exited 75 after ", "(short failure 3 of 3)"],
        &["Stopping: crash loop (3 consecutive iterations under 600 s); powering off"],
    ];
    assert_ordered_lines(&crash_log, crash_expected);
    assert_ordered_lines(&crash_shipped, crash_expected);

    let reset_home = detached_home();
    let reset_job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(
        jobs.join(format!("{reset_job}.sh")),
        "count=0\n[[ -f \"$HOME/count\" ]] && count=\"$(cat \"$HOME/count\")\"\ncount=$((count + 1))\necho \"$count\" > \"$HOME/count\"\ncase \"$count\" in\n  3) sleep 5; exit 137 ;;\n  6) exit 0 ;;\n  *) exit 75 ;;\nesac\n",
    )
    .unwrap();
    let reset = researcher_with_environment(
        &reset_home,
        &["detach", reset_job.as_str()],
        &[("FUND_CRASH_LOOP_SECONDS", "4")],
    );
    std::fs::remove_file(jobs.join(format!("{reset_job}.sh"))).unwrap();
    let reset_powered_off = wait_for_poweroff(&reset_home);
    let reset_count = std::fs::read_to_string(reset_home.join("count"));
    let reset_log = std::fs::read_to_string(reset_home.join(format!("runs/{reset_job}.log")));
    std::fs::remove_dir_all(&reset_home).unwrap();
    assert_eq!(
        reset.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&reset.stderr)
    );
    assert!(
        reset_powered_off,
        "reset run never powered off: {reset_log:?}"
    );
    assert_eq!(reset_count.unwrap().trim(), "6");
    let reset_log = reset_log.unwrap();
    let iteration_line = |iteration: usize| -> &str {
        let marker = format!("Iteration {iteration} exited ");
        reset_log
            .lines()
            .find(|line| line.contains(&marker))
            .unwrap_or_else(|| panic!("missing {marker:?} in:\n{reset_log}"))
    };
    assert!(
        iteration_line(1).ends_with("(short failure 1 of 3)"),
        "{reset_log}"
    );
    assert!(
        iteration_line(2).ends_with("(short failure 2 of 3)"),
        "{reset_log}"
    );
    assert!(
        iteration_line(3).contains("Iteration 3 exited 137 after ")
            && !iteration_line(3).contains("short failure"),
        "{reset_log}"
    );
    assert!(
        iteration_line(4).ends_with("(short failure 1 of 3)"),
        "{reset_log}"
    );
    assert!(
        iteration_line(5).ends_with("(short failure 2 of 3)"),
        "{reset_log}"
    );
    assert!(
        iteration_line(6).contains("Iteration 6 exited 0 after "),
        "{reset_log}"
    );
    assert!(
        reset_log.contains("Study completed cleanly; powering off"),
        "{reset_log}"
    );
    assert!(!reset_log.contains("crash loop"), "{reset_log}");
}

/// Even when every failure exceeds `FUND_CRASH_LOOP_SECONDS`, the non-resetting total iteration cap stops the loop
/// and powers off instead of retrying forever.
#[test]
fn test_a_resuming_detached_study_stops_at_the_iteration_cap_even_after_long_runs() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = detached_home();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    std::fs::write(
        jobs.join(format!("{job}.sh")),
        "count=0\n[[ -f \"$HOME/count\" ]] && count=\"$(cat \"$HOME/count\")\"\ncount=$((count + 1))\necho \"$count\" > \"$HOME/count\"\nsleep 2\nexit 75\n",
    )
    .unwrap();
    let output = researcher_with_environment(
        &home,
        &["detach", job.as_str()],
        &[
            ("FUND_CRASH_LOOP_SECONDS", "1"),
            ("FUND_MAXIMUM_ITERATIONS", "4"),
        ],
    );
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    let powered_off = wait_for_poweroff(&home);
    let session = SessionDate::at(chrono::Utc::now());
    let count = std::fs::read_to_string(home.join("count"));
    let detached = std::fs::read_to_string(home.join(format!("runs/{job}.log")));
    let shipped = std::fs::read_to_string(
        home.join("logs")
            .join(log_file_name(&Service::new(&job).unwrap(), session)),
    );
    let sudo_history = std::fs::read_to_string(home.join("sudo_history"));
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        String::from_utf8_lossy(&output.stdout).contains(&format!(
            "Started {job}, resuming on exit 75 or signals until exit 0 (72 h backstop per iteration, 4-iteration cap), then power-off; follow it with: researcher log {job}"
        )),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(powered_off, "cap run never powered off: {detached:?}");
    assert_eq!(count.unwrap().trim(), "4");
    assert_eq!(
        sudo_history.unwrap().lines().collect::<Vec<_>>(),
        [
            "shutdown -P +4320",
            "shutdown -P +4320",
            "shutdown -P +4320",
            "shutdown -P +4320",
            "shutdown -P +4320",
            "systemctl poweroff",
        ]
    );
    let detached = detached.unwrap();
    let shipped = shipped.unwrap();
    for text in [&detached, &shipped] {
        assert!(!text.contains("short failure"), "{text}");
        assert_ordered_lines(
            text,
            &[
                &["Iteration 1 exited 75 after "],
                &["Iteration 2 exited 75 after "],
                &["Iteration 3 exited 75 after "],
                &["Iteration 4 exited 75 after "],
                &["Stopping: reached the 4-iteration cap; powering off"],
            ],
        );
    }
}

/// A resuming detached binary study (no `.sh` job) builds once with `cargo build -p studies --bin <study>` and runs
/// `./target/study/<study>` across retries with exact arguments.
#[test]
fn test_a_resuming_detached_binary_builds_once_and_runs_with_its_arguments() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = detached_home();
    let binary = home.join("working-tree/target/study/probe");
    std::fs::create_dir_all(binary.parent().unwrap()).unwrap();
    std::fs::write(
        &binary,
        "#!/usr/bin/env bash\ncount=0\n[[ -f \"$HOME/count\" ]] && count=\"$(cat \"$HOME/count\")\"\ncount=$((count + 1))\necho \"$count\" > \"$HOME/count\"\nprintf '%s|%s|%s\\n' \"$#\" \"$1\" \"$2\" >> \"$HOME/seen\"\n[[ \"$count\" -eq 1 ]] && exit 75\nexit 0\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&binary).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&binary, permissions).unwrap();
    let output = researcher(&home, &["detach", "probe", "a b", "it's"]);
    let powered_off = wait_for_poweroff(&home);
    let seen = std::fs::read_to_string(home.join("seen"));
    let cargo = std::fs::read_to_string(home.join("cargo"));
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(powered_off, "resuming binary study never powered off");
    assert_eq!(
        seen.unwrap().lines().collect::<Vec<_>>(),
        ["2|a b|it's", "2|a b|it's"]
    );
    let ship = "run -q --profile study -p fund --bin ship_study_log -- probe";
    assert_eq!(
        cargo
            .unwrap()
            .split("\n\n")
            .map(|call| call.replace('\n', " "))
            .collect::<Vec<_>>(),
        [
            "build -q --profile study -p studies --bin probe".to_string(),
            ship.to_string(),
            ship.to_string(),
            String::new(),
        ]
    );
}

/// Non-resumable exits (`1`, `2`, `101`), compile errors, and per-iteration timeouts stop immediately without retry,
/// ship the failure reason to S3, and power off.
#[test]
fn test_a_resuming_detached_study_fails_fast_on_non_resumable_exits_build_errors_and_timeouts() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();

    for exit_code in [1, 2, 101] {
        let home = detached_home();
        let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
        std::fs::write(
            jobs.join(format!("{job}.sh")),
            format!(
                "count=0\n[[ -f \"$HOME/count\" ]] && count=\"$(cat \"$HOME/count\")\"\ncount=$((count + 1))\necho \"$count\" > \"$HOME/count\"\nexit {exit_code}\n"
            ),
        )
        .unwrap();
        let output = researcher(&home, &["detach", job.as_str()]);
        std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
        let powered_off = wait_for_poweroff(&home);
        let session = SessionDate::at(chrono::Utc::now());
        let count = std::fs::read_to_string(home.join("count"));
        let detached = std::fs::read_to_string(home.join(format!("runs/{job}.log")));
        let shipped = std::fs::read_to_string(
            home.join("logs")
                .join(log_file_name(&Service::new(&job).unwrap(), session)),
        );
        let sudo_history = std::fs::read_to_string(home.join("sudo_history"));
        std::fs::remove_dir_all(&home).unwrap();
        assert_eq!(output.status.code(), Some(0), "exit {exit_code}");
        assert!(powered_off, "exit {exit_code} never powered off");
        assert_eq!(count.unwrap().trim(), "1", "exit {exit_code} retried");
        assert_eq!(
            sudo_history.unwrap().lines().collect::<Vec<_>>(),
            [
                "shutdown -P +4320",
                "shutdown -P +4320",
                "systemctl poweroff"
            ],
            "exit {exit_code}"
        );
        let stop = format!("Stopping: exit {exit_code} is not resumable; powering off");
        for text in [detached.unwrap(), shipped.unwrap()] {
            assert!(text.contains(&stop), "missing {stop:?} in:\n{text}");
            assert!(!text.contains("Resuming "), "unexpected resume in:\n{text}");
        }
    }

    // Build failure stops before iteration 1 without retrying or running the study.
    let build_home = detached_home();
    std::fs::write(build_home.join("build_fails"), "").unwrap();
    let build_job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(
        jobs.join(format!("{build_job}.sh")),
        "echo ran > \"$HOME/ran\"\n",
    )
    .unwrap();
    let build_output = researcher(&build_home, &["detach", build_job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{build_job}.sh"))).unwrap();
    let build_powered_off = wait_for_poweroff(&build_home);
    let build_session = SessionDate::at(chrono::Utc::now());
    let build_ran = build_home.join("ran").exists();
    let build_log = std::fs::read_to_string(build_home.join(format!("runs/{build_job}.log")));
    let build_shipped = std::fs::read_to_string(build_home.join("logs").join(log_file_name(
        &Service::new(&build_job).unwrap(),
        build_session,
    )));
    let build_cargo = std::fs::read_to_string(build_home.join("cargo"));
    std::fs::remove_dir_all(&build_home).unwrap();
    assert_eq!(build_output.status.code(), Some(0));
    assert!(build_powered_off, "build failure never powered off");
    assert!(!build_ran, "study ran after failed build");
    let build_expected: &[&[&str]] = &[
        &["compile error"],
        &["Stopping: build failed with exit 101; powering off"],
    ];
    assert_ordered_lines(&build_log.unwrap(), build_expected);
    assert_ordered_lines(&build_shipped.unwrap(), build_expected);
    assert_eq!(
        build_cargo
            .unwrap()
            .split("\n\n")
            .map(|call| call.replace('\n', " "))
            .collect::<Vec<_>>(),
        [
            "build -q --profile study --workspace".to_string(),
            format!("run -q --profile study -p fund --bin ship_study_log -- {build_job}"),
            String::new()
        ]
    );

    // Per-iteration timeout (exit 124) is terminal, ships the output and stop reason, and passes 4310m to `timeout`
    // for the build and the run.
    let timeout_home = detached_home();
    let timeout_stub = timeout_home.join("timeout");
    std::fs::write(
        &timeout_stub,
        "#!/usr/bin/env bash\nif [[ \"$5\" == 'cargo build '* ]]; then printf '%s\\n' \"$1\" \"$2\" > \"$HOME/build_timeout_arguments\"; shift 2; exec \"$@\"; fi\nprintf '%s\\n' \"$1\" \"$2\" > \"$HOME/timeout_arguments\"\necho 'hung study output'\nexit 124\n",
    )
    .unwrap();
    let mut permissions = std::fs::metadata(&timeout_stub).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&timeout_stub, permissions).unwrap();
    let timeout_job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(jobs.join(format!("{timeout_job}.sh")), "exit 0\n").unwrap();
    let timeout_output = researcher(&timeout_home, &["detach", timeout_job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{timeout_job}.sh"))).unwrap();
    let timeout_powered_off = wait_for_poweroff(&timeout_home);
    let timeout_session = SessionDate::at(chrono::Utc::now());
    let timeout_arguments = std::fs::read_to_string(timeout_home.join("timeout_arguments"));
    let build_timeout_arguments =
        std::fs::read_to_string(timeout_home.join("build_timeout_arguments"));
    let timeout_log = std::fs::read_to_string(timeout_home.join(format!("runs/{timeout_job}.log")));
    let timeout_shipped = std::fs::read_to_string(timeout_home.join("logs").join(log_file_name(
        &Service::new(&timeout_job).unwrap(),
        timeout_session,
    )));
    let timeout_sudo = std::fs::read_to_string(timeout_home.join("sudo_history"));
    std::fs::remove_dir_all(&timeout_home).unwrap();
    assert_eq!(timeout_output.status.code(), Some(0));
    assert!(timeout_powered_off, "timeout never powered off");
    assert_eq!(
        timeout_arguments.unwrap().lines().collect::<Vec<_>>(),
        ["--kill-after=60", "4310m"]
    );
    assert_eq!(
        build_timeout_arguments.unwrap().lines().collect::<Vec<_>>(),
        ["--kill-after=60", "4310m"]
    );
    assert_eq!(
        timeout_sudo.unwrap().lines().collect::<Vec<_>>(),
        [
            "shutdown -P +4320",
            "shutdown -P +4320",
            "systemctl poweroff"
        ]
    );
    let timeout_expected: &[&[&str]] = &[
        &["Iteration 1 starting"],
        &["hung study output"],
        &["Iteration 1 timed out (exit 124) after "],
        &["Stopping: iteration exceeded the 4310-minute timeout; powering off"],
    ];
    assert_ordered_lines(&timeout_log.unwrap(), timeout_expected);
    assert_ordered_lines(&timeout_shipped.unwrap(), timeout_expected);

    // An unwritable log directory stops before building or running the study and still powers off.
    let unmade_home = detached_home();
    std::fs::write(unmade_home.join("logs"), "a file where the directory goes").unwrap();
    let unmade_job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(
        jobs.join(format!("{unmade_job}.sh")),
        "echo ran > \"$HOME/ran\"\n",
    )
    .unwrap();
    let unmade_output = researcher(&unmade_home, &["detach", unmade_job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{unmade_job}.sh"))).unwrap();
    let unmade_powered_off = wait_for_poweroff(&unmade_home);
    let unmade_cargo = unmade_home.join("cargo").exists();
    let unmade_ran = unmade_home.join("ran").exists();
    let unmade_log = std::fs::read_to_string(unmade_home.join(format!("runs/{unmade_job}.log")));
    let unmade_sudo = std::fs::read_to_string(unmade_home.join("sudo_history"));
    std::fs::remove_dir_all(&unmade_home).unwrap();
    assert_eq!(unmade_output.status.code(), Some(0));
    assert!(unmade_powered_off, "unmade log directory never powered off");
    assert!(!unmade_cargo, "cargo ran despite unwritable log directory");
    assert!(!unmade_ran, "study ran despite unwritable log directory");
    assert_eq!(
        unmade_sudo.unwrap().lines().collect::<Vec<_>>(),
        ["shutdown -P +4320", "systemctl poweroff"]
    );
    assert!(
        unmade_log
            .unwrap()
            .contains("Error: the log directory was not made, so the study did not run"),
        "missing log directory refusal in runs log"
    );
}

/// Both bounded and resuming `detach` verify `~/runs` and `~/runs/<study>.log` are writable before arming
/// `sudo shutdown -P`, refusing with exit 1 and no shutdown call if either is blocked.
#[test]
fn test_a_detach_refuses_an_unwritable_run_log_before_arming_shutdown() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for arguments in [&["detach", "1", "probe"][..], &["detach", "probe"][..]] {
        let file_runs_home = detached_home();
        std::fs::write(file_runs_home.join("runs"), "blocking file").unwrap();
        let blocked_directory = researcher(&file_runs_home, arguments);
        let directory_sudo = file_runs_home.join("sudo_history").exists();
        let directory_cargo = file_runs_home.join("cargo").exists();
        std::fs::remove_dir_all(&file_runs_home).unwrap();
        assert_eq!(
            blocked_directory.status.code(),
            Some(1),
            "runs file: {arguments:?}"
        );
        assert!(
            !directory_sudo,
            "sudo shutdown was called despite unwritable ~/runs: {arguments:?}"
        );
        assert!(
            !directory_cargo,
            "study ran despite unwritable ~/runs: {arguments:?}"
        );

        let directory_log_home = detached_home();
        std::fs::create_dir_all(directory_log_home.join("runs/probe.log")).unwrap();
        let blocked_log = researcher(&directory_log_home, arguments);
        let log_sudo = directory_log_home.join("sudo_history").exists();
        let log_cargo = directory_log_home.join("cargo").exists();
        std::fs::remove_dir_all(&directory_log_home).unwrap();
        assert_eq!(
            blocked_log.status.code(),
            Some(1),
            "log directory: {arguments:?}"
        );
        assert!(
            !log_sudo,
            "sudo shutdown was called despite unwritable ~/runs/probe.log: {arguments:?}"
        );
        assert!(
            !log_cargo,
            "study ran despite unwritable ~/runs/probe.log: {arguments:?}"
        );
    }
}

/// A box under the 10 GiB floor or with its free space unread refuses `run`, either `detach` and a plain `push` before
/// any file of the working tree is replaced or a shutdown armed, and one just at it is let through.
#[test]
fn test_a_box_under_the_disk_floor_refuses_before_the_push() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for arguments in [
        &["run", "probe"][..],
        &["detach", "1", "probe"][..],
        &["detach", "probe"][..],
    ] {
        let home = detached_home();
        std::fs::write(home.join("free_kib"), "10485759").unwrap();
        let refused = researcher(&home, arguments);
        let pushed = home.join("working-tree").exists();
        let sudo = home.join("sudo_history").exists();
        std::fs::remove_dir_all(&home).unwrap();
        assert_eq!(refused.status.code(), Some(1), "{arguments:?}");
        assert_eq!(
            String::from_utf8_lossy(&refused.stderr),
            "Error: the box has 9 GiB free, under the 10 GiB a run needs\n",
            "{arguments:?}"
        );
        assert!(!pushed, "pushed despite the floor: {arguments:?}");
        assert!(!sudo, "armed a shutdown despite the floor: {arguments:?}");
    }
    let home = detached_home();
    std::fs::write(home.join("free_kib"), "unknown").unwrap();
    let unread = researcher(&home, &["run", "probe"]);
    let pushed = home.join("working-tree").exists();
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(unread.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&unread.stderr),
        "Error: the box's free space read as \"unknown\", not a number of KiB\n"
    );
    assert!(!pushed, "pushed with the free space unread");
    let home = detached_home();
    std::fs::write(home.join("free_kib"), "10485759").unwrap();
    std::fs::create_dir_all(home.join("working-tree")).unwrap();
    std::fs::write(home.join("working-tree/kept"), "earlier").unwrap();
    let push = researcher(&home, &["push"]);
    let kept = std::fs::read_to_string(home.join("working-tree/kept"));
    let entries = std::fs::read_dir(home.join("working-tree"))
        .unwrap()
        .count();
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(push.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&push.stderr),
        "Error: the box has 9 GiB free, under the 10 GiB a run needs\n"
    );
    assert_eq!(kept.ok().as_deref(), Some("earlier"));
    assert_eq!(entries, 1, "a refused push unpacked into the working tree");
    let home = detached_home();
    std::fs::write(home.join("free_kib"), "10485760").unwrap();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    std::fs::write(jobs.join(format!("{job}.sh")), "echo ran\n").unwrap();
    let output = researcher(&home, &["run", job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("ran\n"));
}

/// A journal at the 50 GiB warning size, in `studies/journal` or split with a root `journal` a push has yet to move, is
/// reported and still runs; one just under it, or no journal at all, says nothing.
#[test]
fn test_a_large_journal_is_warned_of_and_still_runs() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    std::fs::write(jobs.join(format!("{job}.sh")), "echo ran\n").unwrap();
    let cases: [(&[(&str, &str)], bool); 4] = [
        (&[("studies/journal", "52428800")], true),
        (&[("studies/journal", "52428799")], false),
        (
            &[("studies/journal", "26214400"), ("journal", "26214400")],
            true,
        ),
        (&[], false),
    ];
    let mut outputs = Vec::new();
    for (journals, _) in cases {
        let home = detached_home();
        for (journal, kib) in journals {
            let directory = home.join("working-tree").join(journal);
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join("kib"), kib).unwrap();
        }
        outputs.push(researcher(&home, &["run", job.as_str()]));
        std::fs::remove_dir_all(&home).unwrap();
    }
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    assert_eq!(outputs.len(), 4);
    for ((journals, warned), output) in cases.iter().zip(&outputs) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(0), "{journals:?}: {stderr}");
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("ran\n"),
            "{journals:?}"
        );
        let expected = match warned {
            true => "Warning: the box's study journal holds 50 GiB, which nothing expires\n",
            false => "",
        };
        assert_eq!(stderr, expected, "{journals:?}");
    }
}

/// A study whose box falls under the floor while it runs is sent SIGTERM by the guard and powered off, never resumed,
/// under either detach, and one that exits 0 on that SIGTERM still reads as stopped rather than completed.
#[test]
fn test_a_study_that_fills_the_disk_is_stopped_and_not_resumed() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    for bounded in [true, false] {
        let home = detached_home();
        std::fs::create_dir_all(home.join("runs")).unwrap();
        let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
        std::fs::write(
            jobs.join(format!("{job}.sh")),
            "trap 'echo TERM >> \"$HOME/trapped\"; exit 0' TERM\necho started >> \"$HOME/count\"\necho 1048576 > \"$HOME/free_kib\"\nsleep 60 &\nwait\necho 'ran to the end'\n",
        )
        .unwrap();
        let arguments: &[&str] = if bounded {
            &["detach", "1", job.as_str()]
        } else {
            &["detach", job.as_str()]
        };
        let output = researcher(&home, arguments);
        std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
        let powered_off = wait_for_poweroff(&home);
        let count = std::fs::read_to_string(home.join("count"));
        let trapped = std::fs::read_to_string(home.join("trapped"));
        let detached = std::fs::read_to_string(home.join(format!("runs/{job}.log")));
        std::fs::remove_dir_all(&home).unwrap();
        assert_eq!(
            output.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            powered_off,
            "bounded {bounded}: never powered off: {detached:?}"
        );
        assert_eq!(count.unwrap(), "started\n", "bounded {bounded}: resumed");
        assert_eq!(trapped.unwrap(), "TERM\n", "bounded {bounded}");
        let detached = detached.unwrap();
        assert!(!detached.contains("ran to the end"), "{detached}");
        assert!(
            detached.contains("Stopped: free space fell under 10 GiB\n"),
            "bounded {bounded}: {detached}"
        );
        assert_eq!(
            detached.contains("Stopping: free space fell under 10 GiB; powering off"),
            !bounded,
            "bounded {bounded}: {detached}"
        );
        // Only the resuming mode runs the job itself, so only there does the job's exit 0 reach the loop.
        assert_eq!(
            detached.contains("Iteration 1 stopped by the disk guard (exit 0) after "),
            !bounded,
            "bounded {bounded}: {detached}"
        );
        assert!(!detached.contains("completed cleanly"), "{detached}");
    }
}

/// A resuming detach whose build fills the disk is stopped by the guard before any iteration and powered off.
#[test]
fn test_a_build_that_fills_the_disk_is_stopped_before_the_study_runs() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    let home = detached_home();
    std::fs::create_dir_all(home.join("runs")).unwrap();
    std::fs::write(home.join("build_fills"), "").unwrap();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(
        jobs.join(format!("{job}.sh")),
        "echo started >> \"$HOME/count\"\n",
    )
    .unwrap();
    let output = researcher(&home, &["detach", job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    let powered_off = wait_for_poweroff(&home);
    let started = home.join("count").exists();
    let detached = std::fs::read_to_string(home.join(format!("runs/{job}.log")));
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(powered_off, "never powered off: {detached:?}");
    assert!(!started, "the study ran after its build was stopped");
    let detached = detached.unwrap();
    assert_ordered_lines(
        &detached,
        &[
            &["Stopped: free space fell under 10 GiB"],
            &["Build stopped by the disk guard (exit 143)"],
            &["Stopping: free space fell under 10 GiB; powering off"],
        ],
    );
    assert!(!detached.contains("Iteration 1 starting"), "{detached}");
}

/// A marker left by an earlier stop is cleared when the next run of that study starts, so a resumable exit resumes and a
/// clean one completes rather than reading as stopped by the disk guard.
#[test]
fn test_a_stale_disk_marker_neither_stops_nor_reports_the_next_run() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    let home = detached_home();
    std::fs::create_dir_all(home.join("runs")).unwrap();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    std::fs::write(home.join(format!("runs/{job}.disk-low")), "").unwrap();
    std::fs::write(
        jobs.join(format!("{job}.sh")),
        "echo started >> \"$HOME/count\"\n[[ \"$(wc -l < \"$HOME/count\")\" -ge 2 ]] || exit 75\n",
    )
    .unwrap();
    let output = researcher(&home, &["detach", job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    let powered_off = wait_for_poweroff(&home);
    let count = std::fs::read_to_string(home.join("count"));
    let detached = std::fs::read_to_string(home.join(format!("runs/{job}.log")));
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(powered_off, "never powered off: {detached:?}");
    assert_eq!(count.unwrap(), "started\nstarted\n");
    let detached = detached.unwrap();
    assert_ordered_lines(
        &detached,
        &[
            &["Iteration 1 exited 75 after "],
            &["Iteration 2 exited 0 after "],
            &["Study completed cleanly; powering off"],
        ],
    );
    assert!(!detached.contains("Stopped"), "{detached}");
    assert!(!detached.contains("disk guard"), "{detached}");
}

/// If the initial backstop fails, `detach` refuses before launching; if re-arming fails before a retry, the loop
/// leaves the prior backstop intact, ships the stop reason, and powers off rather than running unprotected.
#[test]
fn test_a_resuming_detached_study_powers_off_when_rearming_the_backstop_fails() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let unarmed_home = researcher_home();
    let unarmed = researcher(&unarmed_home, &["detach", "probe"]);
    let unarmed_sudo = std::fs::read_to_string(unarmed_home.join("sudo_history"));
    let unarmed_cargo = unarmed_home.join("cargo").exists();
    let unarmed_log = std::fs::read_to_string(unarmed_home.join("runs/probe.log"));
    std::fs::remove_dir_all(&unarmed_home).unwrap();
    assert_eq!(unarmed.status.code(), Some(1));
    assert_eq!(
        unarmed_sudo.unwrap(),
        "shutdown -P +4320\n",
        "initial backstop refusal should fail specifically at sudo shutdown"
    );
    assert!(
        !unarmed_cargo,
        "resuming detach launched without an initial backstop"
    );
    assert_eq!(unarmed_log.unwrap(), "");

    let home = detached_home();
    let job = format!("probe_{}", uuid::Uuid::new_v4().simple());
    let jobs = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("studies/jobs");
    std::fs::create_dir_all(&jobs).unwrap();
    std::fs::write(
        jobs.join(format!("{job}.sh")),
        "count=0\n[[ -f \"$HOME/count\" ]] && count=\"$(cat \"$HOME/count\")\"\ncount=$((count + 1))\necho \"$count\" > \"$HOME/count\"\nrm -f \"$HOME/sudo_succeeds\"\nexit 75\n",
    )
    .unwrap();
    let output = researcher(&home, &["detach", job.as_str()]);
    std::fs::remove_file(jobs.join(format!("{job}.sh"))).unwrap();
    let powered_off = wait_for_poweroff(&home);
    let session = SessionDate::at(chrono::Utc::now());
    let count = std::fs::read_to_string(home.join("count"));
    let detached = std::fs::read_to_string(home.join(format!("runs/{job}.log")));
    let shipped = std::fs::read_to_string(
        home.join("logs")
            .join(log_file_name(&Service::new(&job).unwrap(), session)),
    );
    let sudo_history = std::fs::read_to_string(home.join("sudo_history"));
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(powered_off, "never powered off: {detached:?}");
    assert_eq!(count.unwrap().trim(), "1");
    assert_eq!(
        sudo_history.unwrap().lines().collect::<Vec<_>>(),
        [
            "shutdown -P +4320",
            "shutdown -P +4320",
            "shutdown -P +4320",
            "systemctl poweroff",
        ]
    );
    let stop = "Stopping: could not re-arm the 72-hour backstop power-off; powering off";
    for text in [detached.unwrap(), shipped.unwrap()] {
        assert!(text.contains(stop), "missing {stop:?} in:\n{text}");
    }
}

/// A shell command that prints `held` when another open file holds the lock on the file it is given, else `free`.
const TRY_LOCK: &str = "perl -MFcntl=:flock -e 'open(my $lock, \">>\", $ARGV[0]) or die; print flock($lock, LOCK_EX | LOCK_NB) ? \"free\" : \"held\"'";

#[test]
fn test_a_push_refuses_while_a_study_holds_the_working_tree_and_proceeds_once_it_ends() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = researcher_home();
    std::fs::create_dir_all(home.join("working-tree")).unwrap();
    std::fs::write(home.join("working-tree/running"), "").unwrap();
    let mut study = Command::new("perl")
        .args([
            "-MFcntl=:flock",
            "-e",
            "open(my $lock, '>>', $ARGV[0]) or die; flock($lock, LOCK_EX) or die; $| = 1; print \"held\\n\"; <STDIN>",
        ])
        .arg(home.join("working-tree.lock"))
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut held = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(study.stdout.take().unwrap()),
        &mut held,
    )
    .unwrap();
    assert_eq!(held, "held\n");
    let refused = researcher(&home, &["push"]);
    let kept = home.join("working-tree/running").exists();
    drop(study.stdin.take());
    study.wait().unwrap();
    let pushed = researcher(&home, &["push"]);
    let replaced = !home.join("working-tree/running").exists();
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(refused.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&refused.stderr).lines().next(),
        Some("Error: a study is still running in ~/working-tree; wait for it or stop the box")
    );
    assert!(kept, "the running study's files were replaced");
    assert_eq!(
        pushed.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&pushed.stderr)
    );
    assert!(replaced, "the push after the study ended left the old tree");
}

/// A push replaces the tree but keeps the box's study journal, moving a root `journal/` under `studies/` and deleting
/// neither when both exist.
#[test]
fn test_a_push_keeps_the_study_journal_wherever_it_was() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (before, after) in [
        (&["journal/root"][..], &["studies/journal/root"][..]),
        (&["studies/journal/kept"][..], &["studies/journal/kept"][..]),
        (
            &["journal/root", "studies/journal/kept"][..],
            &["journal/root", "studies/journal/kept"][..],
        ),
    ] {
        let home = researcher_home();
        let tree = home.join("working-tree");
        for file in before.iter().chain(["studies/stale", "stale"].iter()) {
            std::fs::create_dir_all(tree.join(file).parent().unwrap()).unwrap();
            std::fs::write(tree.join(file), file).unwrap();
        }
        let pushed = researcher(&home, &["push"]);
        let kept: Vec<&str> = [
            "journal/root",
            "studies/journal/root",
            "studies/journal/kept",
        ]
        .into_iter()
        .filter(|file| tree.join(file).exists())
        .collect();
        let stale = ["stale", "studies/stale"].map(|file| tree.join(file).exists());
        std::fs::remove_dir_all(&home).unwrap();
        assert_eq!(
            pushed.status.code(),
            Some(0),
            "{}",
            String::from_utf8_lossy(&pushed.stderr)
        );
        assert_eq!(kept, after, "from {before:?}");
        assert_eq!(stale, [false, false], "from {before:?}");
    }
}

#[test]
fn test_a_run_refuses_a_tree_another_push_replaced_before_it_ran() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let home = researcher_home();
    std::fs::write(home.join("replace"), "").unwrap();
    let output = researcher(&home, &["run", "probe"]);
    let ran = home.join("cargo").exists();
    std::fs::remove_dir_all(&home).unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr).lines().last(),
        Some("Error: another push replaced this upload before it could run")
    );
    assert!(!ran, "the study ran from another push's files");
}

#[test]
fn test_a_detach_refuses_a_tree_another_push_replaced_before_it_started() {
    let _pushing = PUSHING
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for arguments in [&["detach", "1", "probe"][..], &["detach", "probe"][..]] {
        let home = researcher_home();
        std::fs::write(home.join("replace"), "").unwrap();
        let output = researcher(&home, arguments);
        let started = home.join("runs").exists() || home.join("sudoed").exists();
        std::fs::remove_dir_all(&home).unwrap();
        assert_eq!(output.status.code(), Some(1), "{arguments:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr).lines().last(),
            Some("Error: another push replaced this upload before it could run"),
            "{arguments:?}"
        );
        assert!(
            !started,
            "the detached run started from another push's files: {arguments:?}"
        );
    }
}

#[test]
fn test_every_host_is_a_role_of_both_scripts() {
    for host in Host::iter() {
        let (_, provisioned) = provision(&host.to_string());
        assert!(
            !provisioned.contains("--role must be"),
            "{host}: {provisioned}"
        );
        let (_, ran) = run_role(&host.to_string());
        assert!(
            !ran.contains("not archiver, trader or researcher"),
            "{host}: {ran}"
        );
    }
}

/// Stands in for the `aws` CLI: answers each call from `STUB_*`, saves every policy, new role's trust, schedule target,
/// lifecycle configuration, alarm and subscription it is handed under `STUB_DIRECTORY`, and logs each call's service and
/// operation to `calls`.
const STUB: &str = r#"#!/usr/bin/env bash
echo "$1 $2" >> "$STUB_DIRECTORY/calls"
value_of() {
  local flag="$1"; shift
  while [[ $# -gt 0 ]]; do [[ "$1" == "$flag" ]] && { echo "$2"; return; }; shift; done
}
case "$1 $2" in
  "sts get-caller-identity") echo 123456789012 ;;
  "iam get-role") [[ -n "${STUB_ROLE_OWNER+set}" ]] || exit 254 ;;
  "iam list-role-tags") echo "${STUB_ROLE_OWNER}" ;;
  "iam get-instance-profile") exit 254 ;;
  "scheduler get-schedule")
    case "${STUB_SCHEDULE:-}" in
      "") echo "An error occurred (ResourceNotFoundException) when calling the GetSchedule operation" >&2; exit 254 ;;
      denied) echo "An error occurred (AccessDeniedException) when calling the GetSchedule operation" >&2; exit 254 ;;
    esac ;;
  "ec2 describe-vpcs") echo vpc-1 ;;
  "ec2 describe-security-groups") echo None ;;
  "ec2 create-security-group") echo sg-1 ;;
  "ssm get-parameter") echo ami-1 ;;
  "ec2 run-instances") echo i-0new ;;
  "ec2 describe-instances")
    case "$*" in
      *State.Name*) echo "${STUB_STATE:-stopped}" ;;
      *tag:fund-role*) echo "${STUB_INSTANCE:-}" ;;
      *) echo sg-1 ;;
    esac ;;
  "iam create-role")
    value_of --assume-role-policy-document "$@" > "$STUB_DIRECTORY/trust-$(value_of --role-name "$@").trust" ;;
  "iam put-role-policy")
    value_of --policy-document "$@" > "$STUB_DIRECTORY/policy-$(value_of --policy-name "$@").json" ;;
  "s3api put-bucket-lifecycle-configuration")
    value_of --lifecycle-configuration "$@" > "$STUB_DIRECTORY/lifecycle-$(value_of --bucket "$@").json"
    value_of --transition-default-minimum-object-size "$@" > "$STUB_DIRECTORY/lifecycle-$(value_of --bucket "$@").size" ;;
  "sns get-topic-attributes")
    [[ -n "${STUB_NO_TOPIC+set}" ]] || exit 0
    echo "An error occurred (NotFound) when calling the GetTopicAttributes operation" >&2; exit 254 ;;
  "sns list-tags-for-resource") echo "${STUB_TOPIC_OWNER}" ;;
  "sns list-subscriptions-by-topic")
    printf '%b\n' "${STUB_SUBSCRIBED-pager@example.com\tarn:aws:sns:us-east-1:123456789012:fund-alarms-production:1}" ;;
  "sns subscribe") value_of --notification-endpoint "$@" >> "$STUB_DIRECTORY/subscribed" ;;
  "cloudwatch describe-alarms") echo "${STUB_ALARMS:-}" ;;
  "cloudwatch put-metric-alarm")
    name="$(value_of --alarm-name "$@")"
    value_of --metrics "$@" > "$STUB_DIRECTORY/alarm-$name.metrics"
    printf '%s\n' "$@" > "$STUB_DIRECTORY/alarm-$name.arguments" ;;
  "scheduler create-schedule" | "scheduler update-schedule")
    value_of --target "$@" > "$STUB_DIRECTORY/target-$(value_of --name "$@").json"
    echo "$(value_of --schedule-expression "$@") $(value_of --schedule-expression-timezone "$@")" \
      > "$STUB_DIRECTORY/schedule-$(value_of --name "$@").txt" ;;
  *) echo None ;;
esac
"#;

/// A run of the provisioner for the archiver under `profile`, with `--apply` unless planned, the stub answering from
/// `environment`.
struct Provisioned {
    code: i32,
    output: String,
    directory: PathBuf,
}

impl Provisioned {
    fn run(profile: &str, environment: &[(&str, &str)]) -> Self {
        Self::run_role("archiver", profile, environment)
    }

    fn run_role(role: &str, profile: &str, environment: &[(&str, &str)]) -> Self {
        Self::invoke(
            &["--role", role, "--profile", profile, "--apply"],
            environment,
        )
    }

    fn invoke(arguments: &[&str], environment: &[(&str, &str)]) -> Self {
        let directory =
            std::env::temp_dir().join(format!("provision-host-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&directory).unwrap();
        for (name, body) in [
            ("aws", STUB),
            ("uuidgen", "#!/usr/bin/env bash\necho token\n"),
        ] {
            let path = directory.join(name);
            std::fs::write(&path, body).unwrap();
            let mut permissions = std::fs::metadata(&path).unwrap().permissions();
            std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
            std::fs::set_permissions(&path, permissions).unwrap();
        }
        let path = format!("{}:{}", directory.display(), std::env::var("PATH").unwrap());
        let profile = arguments
            .iter()
            .skip_while(|argument| **argument != "--profile")
            .nth(1)
            .unwrap();
        let output = Command::new("bash")
            .arg(script("provision-host"))
            .args(arguments)
            .env("PATH", path)
            .env("STUB_DIRECTORY", &directory)
            .env("STUB_TOPIC_OWNER", profile)
            .env("BOOTSTRAP_POLL_SECONDS", "0")
            .envs(environment.iter().copied())
            .output()
            .unwrap();
        Self {
            code: output.status.code().unwrap(),
            output: format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ),
            directory,
        }
    }

    fn calls(&self) -> Vec<String> {
        std::fs::read_to_string(self.directory.join("calls"))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn json(&self, name: &str) -> serde_json::Value {
        let text = std::fs::read_to_string(self.directory.join(name)).unwrap();
        serde_json::from_str(&text).unwrap_or_else(|error| panic!("{name}: {error}: {text}"))
    }

    /// The flags alarm `name` was last written with, each beside its value, and apart from them its `--metrics` if any.
    fn alarm(&self, name: &str) -> (Vec<(String, String)>, Option<serde_json::Value>) {
        let read = |extension: &str| {
            std::fs::read_to_string(self.directory.join(format!("alarm-{name}.{extension}")))
                .unwrap_or_else(|error| panic!("{name}: {error}"))
        };
        let arguments = read("arguments");
        let arguments: Vec<&str> = arguments.lines().collect();
        let mut flags = Vec::new();
        let mut index = arguments
            .iter()
            .position(|argument| argument.starts_with("--"))
            .unwrap();
        while index < arguments.len() {
            let flag = arguments[index];
            let mut values = Vec::new();
            index += 1;
            while index < arguments.len() && !arguments[index].starts_with("--") {
                values.push(arguments[index]);
                index += 1;
            }
            if flag != "--metrics" {
                flags.push((flag.to_string(), values.join(" ")));
            }
        }
        let metrics = read("metrics");
        let metrics = (!metrics.trim().is_empty()).then(|| serde_json::from_str(&metrics).unwrap());
        (flags, metrics)
    }

    /// The expression and timezone the schedule `name` was last written with, space-separated.
    fn schedule(&self, name: &str) -> String {
        let path = self.directory.join(format!("schedule-{name}.txt"));
        std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("{name}: {error}"))
            .trim_end()
            .to_string()
    }
}

impl Drop for Provisioned {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// Whether `policy` holds an `Allow` statement granting `action` on exactly `resource`.
fn allows(policy: &serde_json::Value, action: &str, resource: &str) -> bool {
    policy["Statement"]
        .as_array()
        .unwrap()
        .iter()
        .any(|statement| {
            let listed = |field: &str, wanted: &str| match &statement[field] {
                serde_json::Value::String(value) => value == wanted,
                serde_json::Value::Array(values) => values.iter().any(|value| value == wanted),
                serde_json::Value::Null
                | serde_json::Value::Bool(_)
                | serde_json::Value::Number(_)
                | serde_json::Value::Object(_) => false,
            };
            statement["Effect"] == "Allow"
                && listed("Action", action)
                && listed("Resource", resource)
        })
}

/// Every resource an unconditional `Allow` statement grants `action` on, its action listed outright or matched by a `*` wildcard.
fn allowed_resources(policy: &serde_json::Value, action: &str) -> Vec<String> {
    let strings = |value: &serde_json::Value| -> Vec<String> {
        match value {
            serde_json::Value::String(value) => vec![value.clone()],
            serde_json::Value::Array(values) => values
                .iter()
                .filter_map(|value| value.as_str().map(String::from))
                .collect(),
            serde_json::Value::Null
            | serde_json::Value::Bool(_)
            | serde_json::Value::Number(_)
            | serde_json::Value::Object(_) => Vec::new(),
        }
    };
    policy["Statement"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|statement| statement["Effect"] == "Allow" && statement["Condition"].is_null())
        .filter(|statement| {
            strings(&statement["Action"]).iter().any(|pattern| {
                wildcard_matches(&pattern.to_ascii_lowercase(), &action.to_ascii_lowercase())
            })
        })
        .flat_map(|statement| strings(&statement["Resource"]))
        .collect()
}

/// Whether IAM's `*` wildcard `pattern` matches `value`, case-sensitively as resource ARNs are.
fn wildcard_matches(pattern: &str, value: &str) -> bool {
    let pieces: Vec<&str> = pattern.split('*').collect();
    let (first, wildcarded) = pieces.split_first().unwrap();
    let Some(mut rest) = value.strip_prefix(first) else {
        return false;
    };
    match wildcarded.split_last() {
        None => rest.is_empty(),
        Some((last, middle)) => {
            for piece in middle {
                match rest.find(piece) {
                    Some(index) => rest = &rest[index + piece.len()..],
                    None => return false,
                }
            }
            rest.ends_with(last)
        }
    }
}

#[test]
fn test_an_iam_wildcard_matches_the_actions_it_names() {
    for (pattern, matches) in [
        ("s3:DeleteObject", true),
        ("s3:*Object", true),
        ("s3:*", true),
        ("*", true),
        ("S3:deleteobject", false),
        ("*Object", true),
        ("s3:**Object", true),
        ("s3:DeleteObject*", true),
        ("s3:*e*e*Object", true),
        ("s3:Delete*teObject", false),
        ("s3:DeleteObj*Object", false),
        ("s3:DeleteObjec", false),
        ("s3:Delete*Version", false),
        ("s3:DeleteObjectVersion", false),
        ("s3:Get*", false),
    ] {
        assert_eq!(
            wildcard_matches(pattern, "s3:DeleteObject"),
            matches,
            "{pattern}"
        );
    }
}

/// Whether a `Deny` statement listing `action` refuses `resource` because it falls outside the statement's `NotResource`.
/// Models only a single `NotResource` string ending in `*`, matched as a prefix; any other shape refuses nothing.
fn denies_outside(policy: &serde_json::Value, action: &str, resource: &str) -> bool {
    policy["Statement"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|statement| statement["Effect"] == "Deny")
        .any(|statement| {
            let listed = statement["Action"]
                .as_array()
                .is_some_and(|actions| actions.iter().any(|value| value == action));
            let outside = statement["NotResource"]
                .as_str()
                .and_then(|pattern| pattern.strip_suffix('*'))
                .is_some_and(|prefix| !resource.starts_with(prefix));
            listed && outside
        })
}

#[test]
fn test_a_new_archiver_is_granted_its_prefixes_and_scheduled_once_bootstrapped() {
    let provisioned = Provisioned::run("production", &[]);
    assert_eq!(provisioned.code, 0, "{}", provisioned.output);

    let mut written: Vec<String> = std::fs::read_dir(&provisioned.directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".json"))
        .collect();
    written.sort();
    assert_eq!(
        written,
        [
            "lifecycle-oscm-fund-archive.json",
            "policy-archiver.json",
            "policy-start-and-stop.json",
            "target-fund-archiver-production-start.json",
            "target-fund-archiver-production-stop.json",
        ]
    );

    let grant = provisioned.json("policy-archiver.json");
    for (bucket, prefix) in [
        ("oscm-fund-archive", "data/equity/"),
        ("oscm-fund-production", "records/journal/producer=archiver/"),
        ("oscm-fund-production", "records/logs/producer=archiver/"),
    ] {
        let resource = format!("arn:aws:s3:::{bucket}/{prefix}*");
        assert!(
            allows(&grant, "s3:PutObject", &resource),
            "{resource} is not writable: {grant}"
        );
    }
    // The one-time copy reads and lists its own profile bucket's scratch ticks, and no other part of scratch.
    let scratch_ticks = "arn:aws:s3:::oscm-fund-production/scratch/ticks/*";
    assert!(allows(&grant, "s3:GetObject", scratch_ticks), "{grant}");
    let mut readable = allowed_resources(&grant, "s3:GetObject");
    readable.sort();
    assert_eq!(
        readable,
        [
            "arn:aws:s3:::oscm-fund-archive/data/equity/*",
            "arn:aws:s3:::oscm-fund-production/records/*",
            scratch_ticks,
        ],
        "{grant}"
    );
    let scratch_listing: Vec<&serde_json::Value> = grant["Statement"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|statement| statement["Resource"] == "arn:aws:s3:::oscm-fund-production")
        .map(|statement| &statement["Condition"]["StringLike"]["s3:prefix"])
        .collect();
    assert_eq!(
        scratch_listing,
        [
            &serde_json::json!(["records/*"]),
            &serde_json::json!(["scratch/ticks/*"])
        ],
        "{grant}"
    );
    // The heal deletes a session's parsed key before re-fetching it, and nothing may delete the raw tee.
    let parsed = "arn:aws:s3:::oscm-fund-archive/data/equity/stage=parsed/*";
    assert!(allows(&grant, "s3:DeleteObject", parsed), "{grant}");
    assert_eq!(
        allowed_resources(&grant, "s3:DeleteObject"),
        [parsed],
        "{grant}"
    );
    let mut granted: Vec<String> = Host::Archiver.writable_prefixes();
    granted.sort();
    assert_eq!(
        granted,
        [
            "data/equity/",
            "records/journal/producer=archiver/",
            "records/logs/producer=archiver/",
        ]
    );

    let secrets = "arn:aws:ssm:us-east-1:123456789012:parameter/secretspec/fund/production/*";
    assert!(allows(&grant, "ssm:GetParameter", secrets), "{grant}");
    assert!(allows(&grant, "ssm:GetParameters", secrets), "{grant}");
    let parameters = "arn:aws:ssm:us-east-1:123456789012:parameter/secretspec/fund/";
    for action in [
        "ssm:GetParameter",
        "ssm:GetParameters",
        "ssm:GetParametersByPath",
        "ssm:GetParameterHistory",
    ] {
        assert!(
            !denies_outside(
                &grant,
                action,
                &format!("{parameters}production/ALPACA_API_SECRET")
            ),
            "{grant}"
        );
        assert!(
            denies_outside(
                &grant,
                action,
                &format!("{parameters}development/john.forstmeier/ALPACA_API_SECRET")
            ),
            "{grant}"
        );
    }

    let scheduler = provisioned.json("policy-start-and-stop.json");
    let instance = "arn:aws:ec2:us-east-1:123456789012:instance/i-0new";
    assert!(
        allows(&scheduler, "ec2:StartInstances", instance),
        "{scheduler}"
    );
    assert!(
        allows(&scheduler, "ec2:StopInstances", instance),
        "{scheduler}"
    );
    for (schedule, action) in [("start", "startInstances"), ("stop", "stopInstances")] {
        let target = provisioned.json(&format!("target-fund-archiver-production-{schedule}.json"));
        assert_eq!(
            target["Arn"],
            format!("arn:aws:scheduler:::aws-sdk:ec2:{action}")
        );
        let input: serde_json::Value =
            serde_json::from_str(target["Input"].as_str().unwrap()).unwrap();
        assert_eq!(input, serde_json::json!({"InstanceIds": ["i-0new"]}));
    }
    assert_eq!(
        provisioned.schedule("fund-archiver-production-start"),
        "cron(0 3 * * ? *) America/New_York"
    );
    assert_eq!(
        provisioned.schedule("fund-archiver-production-stop"),
        "cron(0 8 * * ? *) America/New_York"
    );

    let calls = provisioned.calls();
    let granted_at = calls
        .iter()
        .position(|call| call == "iam put-role-policy")
        .unwrap();
    let launched = calls
        .iter()
        .position(|call| call == "ec2 run-instances")
        .unwrap();
    assert!(
        granted_at < launched,
        "the bootstrap ran without its grant: {calls:?}"
    );
    let bootstrapped = calls
        .iter()
        .position(|call| call == "ec2 create-tags")
        .unwrap();
    let scheduled = calls
        .iter()
        .position(|call| call == "scheduler create-schedule")
        .unwrap();
    assert!(bootstrapped < scheduled, "{calls:?}");
}

#[test]
fn test_an_untagged_role_is_tagged_and_an_owned_one_is_left_alone() {
    let untagged = Provisioned::run("production", &[("STUB_ROLE_OWNER", "")]);
    let owned = Provisioned::run("production", &[("STUB_ROLE_OWNER", "production")]);
    for (provisioned, tagged) in [(&untagged, true), (&owned, false)] {
        assert_eq!(provisioned.code, 0, "{}", provisioned.output);
        let calls = provisioned.calls();
        assert!(
            calls
                .iter()
                .any(|call| call == "iam update-assume-role-policy"),
            "{calls:?}"
        );
        assert_eq!(
            calls.iter().any(|call| call == "iam tag-role"),
            tagged,
            "{calls:?}"
        );
    }
}

#[test]
fn test_only_production_provisions_an_archiver() {
    let development = Provisioned::run("development/a.b", &[]);
    assert_eq!(development.code, 1, "{}", development.output);
    assert_eq!(
        development.output,
        "Error: --role archiver writes the archive bucket, which only --profile production may; got \"development/a.b\"\n"
    );
    assert_eq!(development.calls(), Vec::<String>::new());
    let researcher = Provisioned::run_role("researcher", "development/a.b", &[]);
    assert!(!researcher.calls().is_empty(), "{}", researcher.output);
}

#[test]
fn test_a_refused_box_is_never_scheduled_and_only_a_bootstrapping_one_is_granted() {
    let unfinished = Provisioned::run(
        "production",
        &[(
            "STUB_INSTANCE",
            "i-0old r6i.2xlarge arn:aws:iam::1:instance-profile/fund-archiver-production required enabled None",
        )],
    );
    let still_running = Provisioned::run(
        "production",
        &[("STUB_STATE", "running"), ("BOOTSTRAP_POLLS", "2")],
    );
    let collided = Provisioned::run_role(
        "trader",
        "development/a.b",
        &[("STUB_ROLE_OWNER", "development/a-b")],
    );
    // A box still bootstrapping holds its grant already, since its bootstrap enters devenv and reads secrets.
    let every_write = [
        "iam put-role-policy",
        "iam tag-role",
        "ec2 create-tags",
        "iam update-assume-role-policy",
        "scheduler create-schedule",
    ];
    for (provisioned, refusal, forbidden) in [
        (
            &unfinished,
            "never finished its bootstrap",
            &every_write[..],
        ),
        (
            &still_running,
            "its bootstrap failed or is still running",
            &["ec2 create-tags", "scheduler create-schedule"][..],
        ),
        (
            &collided,
            "belongs to profile development/a-b",
            &every_write[..],
        ),
    ] {
        assert_eq!(provisioned.code, 1, "{}", provisioned.output);
        assert!(
            provisioned.output.contains(refusal),
            "{}",
            provisioned.output
        );
        let calls = provisioned.calls();
        assert!(!calls.is_empty());
        for write in forbidden {
            assert!(
                !calls.iter().any(|call| call == write),
                "{write} ran: {calls:?}"
            );
        }
    }
}

/// Every `(action, resource, condition)` an `Allow` statement of `policy` grants on S3, sorted, the condition as JSON.
fn s3_grants(policy: &serde_json::Value) -> Vec<(String, String, String)> {
    let mut granted: Vec<(String, String, String)> = policy["Statement"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|statement| statement["Effect"] == "Allow")
        .flat_map(|statement| {
            let listed = |field: &str| match &statement[field] {
                serde_json::Value::Array(values) => values
                    .iter()
                    .map(|value| value.as_str().unwrap().to_string())
                    .collect(),
                serde_json::Value::String(value) => vec![value.clone()],
                serde_json::Value::Null
                | serde_json::Value::Bool(_)
                | serde_json::Value::Number(_)
                | serde_json::Value::Object(_) => panic!("{field} is not a string or a list"),
            };
            let condition = statement["Condition"].to_string();
            listed("Action")
                .into_iter()
                .filter(|action| action.starts_with("s3:"))
                .flat_map(|action| {
                    listed("Resource")
                        .into_iter()
                        .map(move |resource| (action.clone(), resource))
                })
                .map(move |(action, resource)| (action, resource, condition.clone()))
                .collect::<Vec<_>>()
        })
        .collect();
    granted.sort();
    granted
}

#[test]
fn test_a_new_researcher_reads_the_archive_writes_its_records_and_scratch_and_is_never_scheduled() {
    let provisioned = Provisioned::run_role("researcher", "development/john.forstmeier", &[]);
    assert_eq!(provisioned.code, 0, "{}", provisioned.output);
    let mut written: Vec<String> = std::fs::read_dir(&provisioned.directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".json"))
        .collect();
    written.sort();
    assert_eq!(
        written,
        [
            "lifecycle-oscm-fund-development-john-forstmeier.json",
            "policy-researcher.json"
        ]
    );

    let records = "arn:aws:s3:::oscm-fund-development-john-forstmeier";
    let grant = |action: &str, resource: String| (action.to_string(), resource, "null".to_string());
    assert_eq!(
        s3_grants(&provisioned.json("policy-researcher.json")),
        [
            grant("s3:AbortMultipartUpload", format!("{records}/scratch/*")),
            grant("s3:DeleteObject", format!("{records}/scratch/*")),
            grant(
                "s3:GetObject",
                "arn:aws:s3:::oscm-fund-archive/data/*".to_string()
            ),
            grant(
                "s3:GetObject",
                format!("{records}/records/journal/producer=researcher/*")
            ),
            grant(
                "s3:GetObject",
                format!("{records}/records/logs/producer=researcher/*")
            ),
            grant(
                "s3:GetObject",
                format!("{records}/records/sources/producer=researcher/*")
            ),
            grant("s3:GetObject", format!("{records}/scratch/*")),
            grant(
                "s3:ListBucket",
                "arn:aws:s3:::oscm-fund-archive".to_string()
            ),
            grant("s3:ListBucket", records.to_string()),
            grant(
                "s3:PutObject",
                format!("{records}/records/journal/producer=researcher/*")
            ),
            grant(
                "s3:PutObject",
                format!("{records}/records/logs/producer=researcher/*")
            ),
            grant(
                "s3:PutObject",
                format!("{records}/records/sources/producer=researcher/*")
            ),
            grant("s3:PutObject", format!("{records}/scratch/*")),
        ]
    );
    let policy = provisioned.json("policy-researcher.json");
    for prefix in Host::Researcher.writable_prefixes() {
        let resource = format!("{records}/{prefix}*");
        assert!(
            allows(&policy, "s3:PutObject", &resource),
            "{resource} is not writable: {policy}"
        );
    }

    let calls = provisioned.calls();
    assert!(
        calls.iter().any(|call| call == "ec2 run-instances"),
        "{calls:?}"
    );
    for call in &calls {
        assert!(
            !call.starts_with("scheduler ") || call == "scheduler get-schedule",
            "{call}: {calls:?}"
        );
    }
    assert!(
        provisioned.output.contains("Start:    on demand"),
        "{}",
        provisioned.output
    );

    let stale = Provisioned::run_role("researcher", "production", &[("STUB_SCHEDULE", "found")]);
    assert_eq!(stale.code, 0, "{}", stale.output);
    let deleted = stale
        .calls()
        .iter()
        .filter(|call| *call == "scheduler delete-schedule")
        .count();
    assert_eq!(deleted, 2, "{:?}", stale.calls());
}

#[test]
fn test_an_unreadable_schedule_stops_the_researcher_before_any_delete() {
    let denied = Provisioned::run_role("researcher", "production", &[("STUB_SCHEDULE", "denied")]);
    assert_eq!(denied.code, 1, "{}", denied.output);
    assert!(
        denied.output.contains(
            "Error: could not read schedule fund-researcher-production-start: An error occurred \
             (AccessDeniedException)"
        ),
        "{}",
        denied.output
    );
    assert!(
        !denied
            .calls()
            .iter()
            .any(|call| call == "scheduler delete-schedule"),
        "{:?}",
        denied.calls()
    );
}

#[test]
fn test_a_new_trader_reads_its_playbook_and_writes_only_its_own_records_and_cost_models() {
    let provisioned = Provisioned::run_role("trader", "development/a.b", &[]);
    assert_eq!(provisioned.code, 0, "{}", provisioned.output);
    let grant = provisioned.json("policy-trader.json");
    let records = "arn:aws:s3:::oscm-fund-development-a-b";
    let unconditioned = "null".to_string();
    assert_eq!(
        s3_grants(&grant),
        [
            (
                "s3:GetObject".to_string(),
                "arn:aws:s3:::oscm-fund-archive/data/equity/*".to_string(),
                unconditioned.clone()
            ),
            (
                "s3:GetObject".to_string(),
                format!("{records}/configuration/capital_flows.toml"),
                unconditioned.clone()
            ),
            (
                "s3:GetObject".to_string(),
                format!("{records}/configuration/costs/*"),
                unconditioned.clone()
            ),
            (
                "s3:GetObject".to_string(),
                format!("{records}/configuration/models/*"),
                unconditioned.clone()
            ),
            (
                "s3:GetObject".to_string(),
                format!("{records}/configuration/playbook.toml"),
                unconditioned.clone()
            ),
            (
                "s3:GetObject".to_string(),
                format!("{records}/records/journal/producer=operator/*"),
                unconditioned.clone()
            ),
            (
                "s3:GetObject".to_string(),
                format!("{records}/records/journal/producer=trader/*"),
                unconditioned.clone()
            ),
            (
                "s3:GetObject".to_string(),
                format!("{records}/records/logs/producer=trader/*"),
                unconditioned.clone()
            ),
            (
                "s3:ListBucket".to_string(),
                "arn:aws:s3:::oscm-fund-archive".to_string(),
                r#"{"StringLike":{"s3:prefix":["data/equity/*"]}}"#.to_string()
            ),
            (
                "s3:ListBucket".to_string(),
                records.to_string(),
                r#"{"StringLike":{"s3:prefix":["configuration/capital_flows.toml"]}}"#.to_string()
            ),
            (
                "s3:ListBucket".to_string(),
                records.to_string(),
                r#"{"StringLike":{"s3:prefix":["configuration/costs/*"]}}"#.to_string()
            ),
            (
                "s3:ListBucket".to_string(),
                records.to_string(),
                r#"{"StringLike":{"s3:prefix":["records/journal/producer=operator/*"]}}"#
                    .to_string()
            ),
            (
                "s3:ListBucket".to_string(),
                records.to_string(),
                r#"{"StringLike":{"s3:prefix":["records/journal/producer=trader/*"]}}"#.to_string()
            ),
            (
                "s3:PutObject".to_string(),
                format!("{records}/configuration/costs/*"),
                r#"{"StringEquals":{"s3:if-none-match":"*"}}"#.to_string()
            ),
            (
                "s3:PutObject".to_string(),
                format!("{records}/records/journal/producer=trader/*"),
                unconditioned.clone()
            ),
            (
                "s3:PutObject".to_string(),
                format!("{records}/records/logs/producer=trader/*"),
                unconditioned
            ),
        ]
    );
    let start = provisioned.json("target-fund-trader-development-a-b-start.json");
    assert_eq!(
        start["Arn"],
        "arn:aws:scheduler:::aws-sdk:ec2:startInstances"
    );
    assert_eq!(
        provisioned.schedule("fund-trader-development-a-b-start"),
        "cron(30 8 * * ? *) America/New_York"
    );
    assert_eq!(
        provisioned.schedule("fund-trader-development-a-b-stop"),
        "cron(30 16 * * ? *) America/New_York"
    );
}

/// The trader's daily-check role is assumable by the account, reads only the trader's shipped journal and logs, lists
/// only their prefixes and the archive's daily bars, and reads alarms and run metrics; no other role gets one, and a
/// plan writes none.
#[test]
fn test_a_trader_grants_its_daily_check_only_reads_of_its_records_alarms_and_metrics() {
    let provisioned = Provisioned::run_role("trader", "development/a.b", &[]);
    assert_eq!(provisioned.code, 0, "{}", provisioned.output);
    let trust = provisioned.json("trust-fund-trader-development-a-b-daily-check.trust");
    assert_eq!(
        trust["Statement"],
        serde_json::json!([{
            "Effect": "Allow",
            "Principal": {"AWS": "arn:aws:iam::123456789012:root"},
            "Action": "sts:AssumeRole"
        }])
    );
    let grant = provisioned.json("policy-daily-check.json");
    let records = "arn:aws:s3:::oscm-fund-development-a-b";
    assert_eq!(
        s3_grants(&grant),
        [
            (
                "s3:GetObject".to_string(),
                format!("{records}/records/journal/producer=trader/*"),
                "null".to_string()
            ),
            (
                "s3:GetObject".to_string(),
                format!("{records}/records/logs/producer=trader/*"),
                "null".to_string()
            ),
            (
                "s3:ListBucket".to_string(),
                "arn:aws:s3:::oscm-fund-archive".to_string(),
                r#"{"StringLike":{"s3:prefix":["data/equity/stage=parsed/trades/provider=alpaca/interval=one_day/*"]}}"#
                    .to_string()
            ),
            (
                "s3:ListBucket".to_string(),
                records.to_string(),
                r#"{"StringLike":{"s3:prefix":["records/journal/producer=trader/*","records/logs/producer=trader/*"]}}"#
                    .to_string()
            ),
        ]
    );
    let actions: Vec<String> = grant["Statement"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|statement| {
            assert_eq!(statement["Effect"], "Allow", "{statement}");
            statement["Action"]
                .as_array()
                .unwrap()
                .iter()
                .map(|action| action.as_str().unwrap().to_string())
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        actions,
        [
            "s3:GetObject",
            "s3:ListBucket",
            "s3:ListBucket",
            "cloudwatch:DescribeAlarms",
            "cloudwatch:GetMetricStatistics"
        ]
    );
    for role in ["archiver", "researcher"] {
        let other = Provisioned::run_role(role, "production", &[]);
        assert_eq!(other.code, 0, "{}", other.output);
        assert!(
            !other.directory.join("policy-daily-check.json").exists(),
            "{role}"
        );
    }
    let planned = Provisioned::invoke(&["--role", "trader", "--profile", "development/a.b"], &[]);
    assert_eq!(planned.code, 0, "{}", planned.output);
    assert!(
        planned.output.lines().any(|line| line
            == "    WOULD CHANGE: put inline policy daily-check on fund-trader-development-a-b-daily-check"),
        "{}",
        planned.output
    );
    assert!(!planned.directory.join("policy-daily-check.json").exists());
}

/// A trader's profile is refused when its daily-check role's name would pass IAM's 64 characters, where every other
/// role's longest name is its scheduler role's.
#[test]
fn test_a_trader_name_leaves_room_for_its_daily_check_role() {
    let profile = format!("development/{}", "a".repeat(29));
    let trader = Provisioned::run_role("trader", &profile, &[]);
    assert_eq!(trader.code, 1, "{}", trader.output);
    assert_eq!(
        trader.output,
        format!(
            "Error: \"fund-trader-development-{name}\" is 53 characters; fund-trader-development-{name}-daily-check would exceed IAM's 64\n",
            name = "a".repeat(29)
        )
    );
    assert_eq!(trader.calls(), Vec::<String>::new());
    let researcher = Provisioned::run_role(
        "researcher",
        &format!("development/{}", "a".repeat(25)),
        &[],
    );
    assert_eq!(researcher.code, 0, "{}", researcher.output);
}

/// Each S3 operation the crate calls on an `s3_client` field, by file: a call on it that names a bucket next.
fn s3_operations(directory: &std::path::Path) -> Vec<(String, String)> {
    struct Calls(Vec<String>);
    impl<'a> syn::visit::Visit<'a> for Calls {
        fn visit_expr_method_call(&mut self, call: &'a syn::ExprMethodCall) {
            if call.method == "bucket"
                && let syn::Expr::MethodCall(operation) = &*call.receiver
                && let syn::Expr::Field(field) = &*operation.receiver
                && matches!(&field.member, syn::Member::Named(name) if name == "s3_client")
            {
                self.0.push(operation.method.to_string());
            }
            syn::visit::visit_expr_method_call(self, call);
        }
    }
    let mut operations = Vec::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            operations.extend(s3_operations(&path));
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            let file = syn::parse_file(&std::fs::read_to_string(&path).unwrap()).unwrap();
            let mut calls = Calls(Vec::new());
            syn::visit::Visit::visit_file(&mut calls, &file);
            let relative = path.strip_prefix(env!("CARGO_MANIFEST_DIR")).unwrap();
            operations.extend(
                calls
                    .0
                    .into_iter()
                    .map(|operation| (relative.display().to_string(), operation)),
            );
        }
    }
    operations
}

/// Each distinct `(file, operation)` the crate's S3 clients call on our own buckets.
fn our_s3_operations() -> Vec<(String, String)> {
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut operations: Vec<(String, String)> = s3_operations(&source);
    operations.sort();
    operations.dedup();
    operations
}

#[test]
fn test_every_s3_operation_the_archive_calls_is_granted_to_the_archiver() {
    let operations = our_s3_operations();
    let mut found: Vec<&str> = operations
        .iter()
        .map(|(_, operation)| operation.as_str())
        .collect();
    found.sort();
    found.dedup();
    assert_eq!(
        found,
        [
            "abort_multipart_upload",
            "complete_multipart_upload",
            "create_multipart_upload",
            "delete_object",
            "get_object",
            "head_object",
            "list_objects_v2",
            "put_object",
            "upload_part",
        ]
    );

    let provisioned = Provisioned::run("production", &[]);
    assert_eq!(provisioned.code, 0, "{}", provisioned.output);
    let grant = provisioned.json("policy-archiver.json");
    assert_eq!(
        ungranted(&grant, &operations, archiver_reach),
        Vec::<String>::new()
    );
}

#[test]
fn test_every_s3_operation_a_study_can_call_is_granted_to_the_researcher() {
    let operations = our_s3_operations();
    assert!(!operations.is_empty());
    let provisioned = Provisioned::run_role("researcher", "production", &[]);
    assert_eq!(provisioned.code, 0, "{}", provisioned.output);
    let grant = provisioned.json("policy-researcher.json");
    assert_eq!(
        ungranted(&grant, &operations, researcher_reach),
        Vec::<String>::new()
    );
    // Of everything the archiver does to the archive, the researcher may only read and list.
    let refused = ungranted(&grant, &operations, archiver_reach);
    for (file, operation) in &operations {
        let (action, _) = archiver_reach(file, operation);
        assert_eq!(
            refused.contains(&format!("{file} {operation}")),
            !["s3:GetObject", "s3:ListBucket"].contains(&action),
            "{file} {operation}: {grant}"
        );
    }
}

const ARCHIVE_RAW: &str = "arn:aws:s3:::oscm-fund-archive/data/equity/stage=raw/key";
const ARCHIVE_PARSED: &str = "arn:aws:s3:::oscm-fund-archive/data/equity/stage=parsed/key";
const ARCHIVE_BUCKET: &str = "arn:aws:s3:::oscm-fund-archive";
const RESEARCHER_JOURNAL: &str =
    "arn:aws:s3:::oscm-fund-production/records/journal/producer=researcher/key";
const PRODUCTION_SCRATCH: &str = "arn:aws:s3:::oscm-fund-production/scratch/key";
const PRODUCTION_PROFILE_BUCKET: &str = "arn:aws:s3:::oscm-fund-production";

/// The IAM action `operation` needs and every resource the archiver reaches with it; the heal deletes only parsed keys.
fn archiver_reach(file: &str, operation: &str) -> (&'static str, &'static [&'static str]) {
    match operation {
        "get_object" | "head_object" => ("s3:GetObject", &[ARCHIVE_RAW, ARCHIVE_PARSED]),
        "put_object" | "create_multipart_upload" | "upload_part" | "complete_multipart_upload" => {
            ("s3:PutObject", &[ARCHIVE_RAW, ARCHIVE_PARSED])
        }
        "abort_multipart_upload" => ("s3:AbortMultipartUpload", &[ARCHIVE_RAW, ARCHIVE_PARSED]),
        "delete_object" => ("s3:DeleteObject", &[ARCHIVE_PARSED]),
        "list_objects_v2" => ("s3:ListBucket", &[ARCHIVE_BUCKET]),
        unmapped => panic!("{file} calls `{unmapped}`, which needs its IAM action named here"),
    }
}

/// The IAM action `operation` needs and every resource a production study reaches with it: it reads the archive and
/// writes only its journal and the scratch prefix.
fn researcher_reach(file: &str, operation: &str) -> (&'static str, &'static [&'static str]) {
    match operation {
        "get_object" | "head_object" => (
            "s3:GetObject",
            &[
                ARCHIVE_RAW,
                ARCHIVE_PARSED,
                RESEARCHER_JOURNAL,
                PRODUCTION_SCRATCH,
            ],
        ),
        "put_object" | "create_multipart_upload" | "upload_part" | "complete_multipart_upload" => {
            ("s3:PutObject", &[RESEARCHER_JOURNAL, PRODUCTION_SCRATCH])
        }
        "abort_multipart_upload" => ("s3:AbortMultipartUpload", &[PRODUCTION_SCRATCH]),
        "delete_object" => ("s3:DeleteObject", &[PRODUCTION_SCRATCH]),
        "list_objects_v2" => (
            "s3:ListBucket",
            &[ARCHIVE_BUCKET, PRODUCTION_PROFILE_BUCKET],
        ),
        unmapped => panic!("{file} calls `{unmapped}`, which needs its IAM action named here"),
    }
}

/// Each `(file, operation)` whose IAM action `policy` does not grant on every resource `reach` names for it.
fn ungranted(
    policy: &serde_json::Value,
    operations: &[(String, String)],
    reach: fn(&str, &str) -> (&'static str, &'static [&'static str]),
) -> Vec<String> {
    operations
        .iter()
        .filter(|(file, operation)| {
            let (action, resources) = reach(file, operation);
            let granted = allowed_resources(policy, action);
            !resources.iter().all(|resource| {
                granted
                    .iter()
                    .any(|pattern| wildcard_matches(pattern, resource))
            })
        })
        .map(|(file, operation)| format!("{file} {operation}"))
        .collect()
}

#[test]
fn test_a_grant_on_another_prefix_leaves_the_operation_ungranted() {
    let operations = [(
        "src/storage/raw.rs".to_string(),
        "abort_multipart_upload".to_string(),
    )];
    let policy = |resource: &str| serde_json::json!({"Statement": [{"Effect": "Allow", "Action": ["s3:AbortMultipartUpload"], "Resource": resource}]});
    assert_eq!(
        ungranted(
            &policy("arn:aws:s3:::oscm-fund-archive/data/equity/*"),
            &operations,
            archiver_reach
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        ungranted(
            &policy("arn:aws:s3:::oscm-fund-archive/data/equity/stage=parsed/*"),
            &operations,
            archiver_reach
        ),
        ["src/storage/raw.rs abort_multipart_upload"]
    );
}

#[test]
fn test_a_conditioned_grant_leaves_the_operation_ungranted() {
    let operations = [("src/storage.rs".to_string(), "list_objects_v2".to_string())];
    let statement = serde_json::json!({"Effect": "Allow", "Action": "S3:listbucket", "Resource": "arn:aws:s3:::oscm-fund-archive"});
    let mut conditioned = statement.clone();
    conditioned["Condition"] = serde_json::json!({"StringLike": {"s3:prefix": ["records/*"]}});
    assert_eq!(
        ungranted(
            &serde_json::json!({"Statement": [statement]}),
            &operations,
            archiver_reach
        ),
        Vec::<String>::new()
    );
    assert_eq!(
        ungranted(
            &serde_json::json!({"Statement": [conditioned]}),
            &operations,
            archiver_reach
        ),
        ["src/storage.rs list_objects_v2"]
    );
}

#[test]
fn test_the_archive_backstop_covers_exactly_the_keys_written_in_deep_archive() {
    use fund::common::storage::{
        JournalKey, Key, LogsKey, Provider, QuotesKey, ReferenceKey, ReferenceTable, Service,
        StorageClass, TickKind, TickProvider, TicksKey, TradesKey,
    };
    use fund::common::{market::record::BarInterval, time::SessionDate};

    let provisioned = Provisioned::run("production", &[]);
    assert_eq!(provisioned.code, 0, "{}", provisioned.output);
    let rules = provisioned.json("lifecycle-oscm-fund-archive.json")["Rules"].clone();
    let mut identifiers: Vec<&str> = rules
        .as_array()
        .unwrap()
        .iter()
        .map(|rule| rule["ID"].as_str().unwrap())
        .collect();
    identifiers.sort();
    assert_eq!(
        identifiers,
        [
            "abort-incomplete-multipart-uploads",
            "raw-to-deep-archive-backstop"
        ]
    );
    let rule = |identifier: &str| {
        rules
            .as_array()
            .unwrap()
            .iter()
            .find(|rule| rule["ID"] == identifier)
            .unwrap()
            .clone()
    };
    let backstop = rule("raw-to-deep-archive-backstop");
    assert_eq!(backstop["Status"], "Enabled");
    assert_eq!(backstop["Transitions"][0]["StorageClass"], "DEEP_ARCHIVE");
    assert_eq!(backstop["Transitions"][0]["Days"], 1);
    assert_eq!(
        std::fs::read_to_string(
            provisioned
                .directory
                .join("lifecycle-oscm-fund-archive.size")
        )
        .unwrap()
        .trim(),
        "varies_by_storage_class"
    );
    let abort = rule("abort-incomplete-multipart-uploads");
    assert_eq!(abort["Status"], "Enabled");
    assert_eq!(abort["Filter"]["Prefix"], "");
    assert_eq!(
        abort["AbortIncompleteMultipartUpload"]["DaysAfterInitiation"],
        7
    );

    let prefix = backstop["Filter"]["Prefix"].as_str().unwrap();
    let session = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2026, 10, 14).unwrap());
    let mut keys: Vec<Key> = vec![
        JournalKey::new(Host::Archiver, session).into(),
        LogsKey::new(
            Host::Archiver,
            Service::new("archive_nightly").unwrap(),
            session,
        )
        .into(),
    ];
    for provider in Provider::iter() {
        keys.push(Key::RawQuotes { provider, session });
        keys.push(Key::RawTrades { provider, session });
        keys.push(QuotesKey::new(provider, BarInterval::OneDay, session).into());
        keys.push(TradesKey::new(provider, BarInterval::OneDay, session).into());
        for table in ReferenceTable::iter() {
            keys.push(Key::RawReference(ReferenceKey::new(
                provider, table, session,
            )));
            keys.push(Key::Reference(ReferenceKey::new(provider, table, session)));
        }
    }
    for kind in TickKind::iter() {
        for provider in TickProvider::iter() {
            keys.push(Key::Ticks(TicksKey::new(kind, provider, session)));
        }
    }
    // No wildcard, so a new variant fails to compile here; the set proves every variant above was built.
    let variants: std::collections::BTreeSet<&str> = keys
        .iter()
        .map(|key| match key {
            Key::Quotes(..) => "quotes",
            Key::Trades(..) => "trades",
            Key::Reference(..) => "reference",
            Key::RawQuotes { .. } => "raw_quotes",
            Key::RawTrades { .. } => "raw_trades",
            Key::RawReference(..) => "raw_reference",
            Key::Ticks(..) => "ticks",
            Key::Journal(..) => "journal",
            Key::Logs(..) => "logs",
        })
        .collect();
    assert_eq!(
        variants.into_iter().collect::<Vec<_>>(),
        [
            "journal",
            "logs",
            "quotes",
            "raw_quotes",
            "raw_reference",
            "raw_trades",
            "reference",
            "ticks",
            "trades"
        ]
    );
    let deep = keys
        .iter()
        .filter(|key| key.storage_class() == StorageClass::DeepArchive)
        .count();
    assert!(deep > 0 && deep < keys.len(), "{deep} of {}", keys.len());
    for key in &keys {
        assert_eq!(
            key.path().starts_with(prefix),
            key.storage_class() == StorageClass::DeepArchive,
            "{} under {prefix}",
            key.path()
        );
    }
}

#[test]
fn test_the_researcher_tiers_cleaned_ticks_and_databento_pulls_in_its_profile_bucket() {
    let provisioned = Provisioned::run_role("researcher", "development/john.forstmeier", &[]);
    assert_eq!(provisioned.code, 0, "{}", provisioned.output);
    let rules =
        provisioned.json("lifecycle-oscm-fund-development-john-forstmeier.json")["Rules"].clone();
    let mut identifiers: Vec<&str> = rules
        .as_array()
        .unwrap()
        .iter()
        .map(|rule| rule["ID"].as_str().unwrap())
        .collect();
    identifiers.sort();
    assert_eq!(
        identifiers,
        [
            "abort-incomplete-multipart-uploads",
            "databento-to-glacier-instant-retrieval",
            "expire-noncurrent-versions",
            "expire-sample-tables",
            "ticks-to-intelligent-tiering"
        ]
    );
    let rule = |identifier: &str| {
        rules
            .as_array()
            .unwrap()
            .iter()
            .find(|rule| rule["ID"] == identifier)
            .unwrap()
            .clone()
    };
    let tiering = rule("ticks-to-intelligent-tiering");
    assert_eq!(tiering["Status"], "Enabled");
    assert_eq!(tiering["Filter"]["Prefix"], "scratch/ticks/");
    assert_eq!(
        tiering["Transitions"][0]["StorageClass"],
        "INTELLIGENT_TIERING"
    );
    assert_eq!(tiering["Transitions"][0]["Days"], 0);
    let databento = rule("databento-to-glacier-instant-retrieval");
    assert_eq!(databento["Status"], "Enabled");
    assert_eq!(databento["Filter"]["Prefix"], "scratch/databento/");
    assert_eq!(databento["Transitions"][0]["StorageClass"], "GLACIER_IR");
    assert_eq!(databento["Transitions"][0]["Days"], 30);
    assert_eq!(
        std::fs::read_to_string(
            provisioned
                .directory
                .join("lifecycle-oscm-fund-development-john-forstmeier.size")
        )
        .unwrap()
        .trim(),
        "all_storage_classes_128K"
    );
    let samples = rule("expire-sample-tables");
    assert_eq!(samples["Status"], "Enabled");
    assert_eq!(samples["Filter"]["Prefix"], "scratch/samples/");
    assert_eq!(samples["Expiration"]["Days"], 30);
    let versions = rule("expire-noncurrent-versions");
    assert_eq!(versions["Status"], "Enabled");
    // Only scratch: the records keep every version.
    assert_eq!(versions["Filter"]["Prefix"], "scratch/");
    assert_eq!(
        versions["NoncurrentVersionExpiration"]["NoncurrentDays"],
        30
    );
    assert_eq!(versions["Expiration"]["ExpiredObjectDeleteMarker"], true);
    let abort = rule("abort-incomplete-multipart-uploads");
    assert_eq!(abort["Status"], "Enabled");
    assert_eq!(abort["Filter"]["Prefix"], "");
    assert_eq!(
        abort["AbortIncompleteMultipartUpload"]["DaysAfterInitiation"],
        7
    );
}

#[test]
fn test_the_trader_sets_no_lifecycle() {
    let provisioned = Provisioned::run_role("trader", "production", &[]);
    assert_eq!(provisioned.code, 0, "{}", provisioned.output);
    assert!(
        !provisioned
            .calls()
            .contains(&"s3api put-bucket-lifecycle-configuration".to_string()),
        "{:?}",
        provisioned.calls()
    );
}

/// Each flag of an alarm beside its value, as `Provisioned::alarm` reads them.
fn flags(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(flag, value)| (flag.to_string(), value.to_string()))
        .collect()
}

#[test]
fn test_each_role_pages_on_a_failure_and_a_scheduled_one_on_a_missing_success() {
    let archiver = Provisioned::run("production", &[]);
    assert_eq!(archiver.code, 0, "{}", archiver.output);
    let about = "the production archiver on instance i-0new; read \
                 s3://oscm-fund-production/records/logs/producer=archiver/ first. Managed by host/provision-host.";
    let topic = "arn:aws:sns:us-east-1:123456789012:fund-alarms-production";
    assert_eq!(
        archiver.alarm("fund-archiver-production-run-failed"),
        (
            flags(&[
                ("--region", "us-east-1"),
                ("--alarm-name", "fund-archiver-production-run-failed"),
                (
                    "--alarm-description",
                    &format!("A run exited non-zero on {about}")
                ),
                ("--alarm-actions", topic),
                ("--namespace", "fund/archiver/production"),
                ("--metric-name", "RunFailed"),
                ("--statistic", "Sum"),
                ("--period", "300"),
                ("--evaluation-periods", "1"),
                ("--threshold", "1"),
                ("--comparison-operator", "GreaterThanOrEqualToThreshold"),
                ("--treat-missing-data", "notBreaching"),
            ]),
            None
        )
    );
    let completed =
        |namespace: &str| serde_json::json!({"Namespace": namespace, "MetricName": "RunCompleted"});
    let (missing, metrics) = archiver.alarm("fund-archiver-production-run-missing");
    assert_eq!(
        missing[1..],
        flags(&[
            ("--alarm-name", "fund-archiver-production-run-missing"),
            (
                "--alarm-description",
                &format!("No success in 32 hours on {about}")
            ),
            ("--alarm-actions", topic),
            ("--evaluation-periods", "32"),
            ("--datapoints-to-alarm", "32"),
            ("--threshold", "1"),
            ("--comparison-operator", "LessThanThreshold"),
            ("--treat-missing-data", "breaching"),
        ])
    );
    assert_eq!(
        metrics.unwrap(),
        serde_json::json!([{"Id": "completed", "ReturnData": true, "MetricStat": {
            "Metric": completed("fund/archiver/production"), "Period": 3600, "Stat": "Sum"}}])
    );

    let trader = Provisioned::run_role("trader", "development/a.b", &[]);
    assert_eq!(trader.code, 0, "{}", trader.output);
    let (missing, metrics) = trader.alarm("fund-trader-development-a-b-run-missing");
    assert_eq!(
        missing[3..],
        flags(&[
            (
                "--alarm-actions",
                "arn:aws:sns:us-east-1:123456789012:fund-alarms-development-a-b"
            ),
            ("--evaluation-periods", "36"),
            ("--datapoints-to-alarm", "36"),
            ("--threshold", "1"),
            ("--comparison-operator", "LessThanThreshold"),
            ("--treat-missing-data", "breaching"),
        ])
    );
    assert_eq!(
        metrics.unwrap(),
        serde_json::json!([
            {"Id": "completed", "ReturnData": true, "MetricStat": {
                "Metric": completed("fund/trader/development/a.b"), "Period": 3600, "Stat": "Sum"}}
        ])
    );

    let researcher = Provisioned::run_role("researcher", "production", &[]);
    assert_eq!(researcher.code, 0, "{}", researcher.output);
    let mut written: Vec<String> = std::fs::read_dir(&researcher.directory)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("alarm-"))
        .collect();
    written.sort();
    assert_eq!(
        written,
        [
            "alarm-fund-researcher-production-run-failed.arguments",
            "alarm-fund-researcher-production-run-failed.metrics",
        ]
    );

    for (provisioned, role, namespace) in [
        (&archiver, "archiver", "fund/archiver/production"),
        (&trader, "trader", "fund/trader/development/a.b"),
        (&researcher, "researcher", "fund/researcher/production"),
    ] {
        let grant = provisioned.json(&format!("policy-{role}.json"));
        let publishing: Vec<&serde_json::Value> = grant["Statement"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|statement| statement["Action"].to_string().contains("cloudwatch:"))
            .collect();
        assert_eq!(
            publishing,
            [
                &serde_json::json!({"Sid": "PublishRunOutcome", "Effect": "Allow",
                "Action": ["cloudwatch:PutMetricData"], "Resource": "*",
                "Condition": {"StringEquals": {"cloudwatch:namespace": namespace}}})
            ],
            "{role}"
        );
    }
}

#[test]
fn test_the_plan_names_each_alarm_and_writes_nothing() {
    let planned = Provisioned::invoke(
        &[
            "--role",
            "archiver",
            "--profile",
            "production",
            "--alert-email",
            "new@example.com",
        ],
        &[
            ("STUB_NO_TOPIC", ""),
            ("STUB_ALARMS", "fund-archiver-production-run-failed"),
        ],
    );
    assert_eq!(planned.code, 0, "{}", planned.output);
    let alarms: Vec<&str> = planned
        .output
        .lines()
        .skip_while(|line| !line.starts_with("==> Alarms"))
        .take_while(|line| !line.starts_with("==> Done"))
        .collect();
    assert_eq!(
        alarms,
        [
            "==> Alarms for fund-archiver-production on fund-alarms-production",
            "    WOULD CHANGE: create topic fund-alarms-production",
            "    WOULD CHANGE: subscribe new@example.com, which is paged only once it confirms the email AWS sends",
            "    WOULD CHANGE: refresh alarm fund-archiver-production-run-failed: RunFailed in fund/archiver/production at least 1 in 5 minutes",
            "    WOULD CHANGE: create alarm fund-archiver-production-run-missing: no RunCompleted in fund/archiver/production in 32 hours",
            "",
        ]
    );
    for call in planned.calls() {
        assert!(
            ![
                "sns create-topic",
                "sns subscribe",
                "cloudwatch put-metric-alarm"
            ]
            .contains(&call.as_str()),
            "{call}"
        );
    }

    let trader = Provisioned::invoke(
        &[
            "--role",
            "trader",
            "--profile",
            "production",
            "--alert-email",
            "pager@example.com",
        ],
        &[],
    );
    assert_eq!(trader.code, 0, "{}", trader.output);
    for line in [
        "    ok: topic fund-alarms-production",
        "    ok: pager@example.com subscribed",
        "    WOULD CHANGE: create alarm fund-trader-production-run-missing: no RunCompleted in fund/trader/production in 36 hours",
    ] {
        assert!(
            trader.output.lines().any(|output| output == line),
            "{line}: {}",
            trader.output
        );
    }

    let researcher = Provisioned::invoke(&["--role", "researcher", "--profile", "production"], &[]);
    assert_eq!(researcher.code, 0, "{}", researcher.output);
    assert!(
        researcher
            .output
            .contains("    ok: subscribed: pager@example.com"),
        "{}",
        researcher.output
    );
    assert!(
        researcher.output.contains("run-failed"),
        "{}",
        researcher.output
    );
    assert!(
        !researcher.output.contains("run-missing"),
        "{}",
        researcher.output
    );
}

#[test]
fn test_a_topic_without_a_subscriber_stops_before_any_alarm() {
    let unsubscribed = Provisioned::run("production", &[("STUB_SUBSCRIBED", "")]);
    assert_eq!(unsubscribed.code, 1, "{}", unsubscribed.output);
    assert!(
        unsubscribed.output.contains(
            "Error: fund-alarms-production has no email subscription, so its alarms would page no one; \
             pass --alert-email"
        ),
        "{}",
        unsubscribed.output
    );
    assert!(
        !unsubscribed
            .calls()
            .contains(&"cloudwatch put-metric-alarm".to_string()),
        "{:?}",
        unsubscribed.calls()
    );

    let subscribing = Provisioned::invoke(
        &[
            "--role",
            "archiver",
            "--profile",
            "production",
            "--alert-email",
            "new@example.com",
            "--apply",
        ],
        &[("STUB_SUBSCRIBED", "")],
    );
    assert_eq!(subscribing.code, 0, "{}", subscribing.output);
    assert_eq!(
        std::fs::read_to_string(subscribing.directory.join("subscribed")).unwrap(),
        "new@example.com\n"
    );
    assert!(
        subscribing.output.contains(
            "    CHANGED: subscribe new@example.com, which is paged only once it confirms the email AWS sends"
        ) && !subscribing.output.contains("DRIFT"),
        "{}",
        subscribing.output
    );
}

#[test]
fn test_an_unconfirmed_subscription_is_drift_and_never_resubscribed() {
    let pending = "pager@example.com\tPendingConfirmation";
    for arguments in [
        &["--alert-email", "pager@example.com", "--apply"][..],
        &["--apply"][..],
    ] {
        let provisioned = Provisioned::invoke(
            &[
                &["--role", "archiver", "--profile", "production"][..],
                arguments,
            ]
            .concat(),
            &[("STUB_SUBSCRIBED", pending)],
        );
        assert_eq!(provisioned.code, 1, "{arguments:?}: {}", provisioned.output);
        assert!(
            provisioned.output.lines().any(|line| line
                == "    DRIFT: pager@example.com has not confirmed the email AWS sent, so \
                    fund-alarms-production pages no one there until it does"),
            "{arguments:?}: {}",
            provisioned.output
        );
        assert!(
            !provisioned.output.contains("has no email subscription")
                && !provisioned
                    .output
                    .contains("ok: pager@example.com subscribed")
                && !provisioned.output.contains("ok: subscribed:"),
            "{arguments:?}: {}",
            provisioned.output
        );
        assert!(
            !provisioned.calls().contains(&"sns subscribe".to_string()),
            "{arguments:?}: {:?}",
            provisioned.calls()
        );
    }
}

#[test]
fn test_a_topic_another_profile_owns_is_refused_before_any_alarm() {
    for owner in ["development/a-b", ""] {
        let refused = Provisioned::invoke(
            &[
                "--role",
                "trader",
                "--profile",
                "development/a.b",
                "--alert-email",
                "new@example.com",
                "--apply",
            ],
            &[("STUB_TOPIC_OWNER", owner)],
        );
        assert_eq!(refused.code, 1, "{owner}: {}", refused.output);
        let expected = format!(
            "Error: topic fund-alarms-development-a-b belongs to profile {}, which shares this profile's slug",
            if owner.is_empty() {
                "<untagged>"
            } else {
                owner
            }
        );
        assert!(
            refused.output.lines().any(|line| line == expected),
            "{owner}: {}",
            refused.output
        );
        let calls = refused.calls();
        assert!(
            calls.contains(&"sns list-tags-for-resource".to_string())
                && !calls.contains(&"sns subscribe".to_string())
                && !calls.contains(&"cloudwatch put-metric-alarm".to_string()),
            "{owner}: {calls:?}"
        );
    }
}

/// Stands in for `curl` against the instance metadata service, answering the tags from `STUB_*`.
const METADATA: &str = r#"#!/usr/bin/env bash
case "${*: -1}" in
  */api/token) echo token ;;
  */tags/instance)
    [[ -z "${STUB_UNREADABLE+set}" ]] || exit 22
    printf '%s\n' fund-role fund-profile ${STUB_HELD+fund-hold} ;;
  */tags/instance/fund-role) echo "$STUB_ROLE" ;;
  */tags/instance/fund-profile) echo "$STUB_PROFILE" ;;
  */tags/instance/fund-hold) echo operator ;;
  */placement/region) [[ -z "${STUB_NO_REGION+set}" ]] || exit 22; echo eu-west-2 ;;
  *) exit 22 ;;
esac
"#;

/// Stands in for `devenv`: reports the pinned release, exits the role with `STUB_RUN_STATUS` (after stopping `run-host`
/// when `STUB_RUN_SIGNAL` is set) and logs any publish.
const DEVENV: &str = r#"#!/usr/bin/env bash
source "$STUB_DIRECTORY/host/versions"
case "$1" in
  version) echo "devenv $DEVENV_VERSION" ;;
  shell)
    shift 2
    case "$1" in
      host/run-role)
        echo "run $2" >> "$STUB_DIRECTORY/events"
        [[ -z "${STUB_RUN_SIGNAL+set}" ]] || kill -TERM "$PPID"
        exit "${STUB_RUN_STATUS:-0}" ;;
      aws)
        echo publish >> "$STUB_DIRECTORY/events"
        printf '%s\n' "$@" > "$STUB_DIRECTORY/published"
        exit "${STUB_PUBLISH_STATUS:-0}" ;;
    esac ;;
esac
"#;

/// A boot of a copy of `run-host` under a scratch `HOME`, whose profile holds a stub for every command it reaches.
struct Booted {
    code: i32,
    output: String,
    directory: PathBuf,
}

impl Booted {
    fn run(environment: &[(&str, &str)]) -> Self {
        let directory = std::env::temp_dir().join(format!("run-host-{}", uuid::Uuid::new_v4()));
        let stubs = directory.join(".nix-profile").join("bin");
        std::fs::create_dir_all(&stubs).unwrap();
        std::fs::create_dir_all(directory.join("host")).unwrap();
        for name in ["run-host", "versions"] {
            std::fs::copy(script(name), directory.join("host").join(name)).unwrap();
        }
        let nix = "#!/usr/bin/env bash\nsource \"$STUB_DIRECTORY/host/versions\"\n\
                   echo \"nix (Determinate Nix ${NIX_VERSION}) 2.0\"\n";
        for (name, body) in [
            ("curl", METADATA),
            ("devenv", DEVENV),
            ("nix", nix),
            (
                "sudo",
                "#!/usr/bin/env bash\necho \"sudo $*\" >> \"$STUB_DIRECTORY/events\"\n\
                 [[ \"$1\" != tee ]] || cat >> \"$STUB_DIRECTORY/events\"\n\
                 [[ -z \"${STUB_UPGRADE_SIGNAL+set}\" || \"$3\" != unattended-upgrade ]] || kill -TERM \"$PPID\"\n",
            ),
            (
                "git",
                "#!/usr/bin/env bash\n[[ \"$1\" != rev-parse ]] || echo abc1234\n",
            ),
        ] {
            let path = stubs.join(name);
            std::fs::write(&path, body).unwrap();
            let mut permissions = std::fs::metadata(&path).unwrap().permissions();
            std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
            std::fs::set_permissions(&path, permissions).unwrap();
        }
        let output = Command::new("bash")
            .arg(directory.join("host").join("run-host"))
            .env("HOME", &directory)
            .env(
                "PATH",
                format!("{}:{}", stubs.display(), std::env::var("PATH").unwrap()),
            )
            .env("STUB_DIRECTORY", &directory)
            .env("STUB_ROLE", "trader")
            .env("STUB_PROFILE", "development/a.b")
            .envs(environment.iter().copied())
            .output()
            .unwrap();
        Self {
            code: output.status.code().unwrap(),
            output: format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            ),
            directory,
        }
    }

    fn events(&self) -> Vec<String> {
        std::fs::read_to_string(self.directory.join("events"))
            .unwrap_or_default()
            .lines()
            .map(str::to_string)
            .collect()
    }

    fn published(&self) -> Vec<String> {
        std::fs::read_to_string(self.directory.join("published"))
            .unwrap()
            .lines()
            .map(str::to_string)
            .collect()
    }
}

impl Drop for Booted {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// The publish `run-host` hands devenv's AWS CLI for `metric`.
fn publish(metric: &str) -> Vec<String> {
    [
        "aws",
        "cloudwatch",
        "put-metric-data",
        "--region",
        "eu-west-2",
        "--namespace",
        "fund/trader/development/a.b",
        "--metric-name",
        metric,
        "--value",
        "1",
        "--unit",
        "Count",
    ]
    .map(str::to_string)
    .to_vec()
}

/// The boot's events: the backstop, then the upgrade steps a placed, unheld box takes before its role, then `rest`.
fn boot_events(rest: &[&str]) -> Vec<String> {
    [
        "sudo shutdown -P +1560",
        "sudo tee /etc/needrestart/conf.d/fund-host.conf",
        "$nrconf{restart} = 'l';",
        "sudo systemctl stop apt-daily.timer apt-daily-upgrade.timer",
        "sudo timeout 900 bash -c while systemctl is-active apt-daily.service apt-daily-upgrade.service | grep -qx activating; do sleep 5; done",
        "sudo timeout 300 apt-get update -q",
        "sudo timeout 900 unattended-upgrade",
    ]
    .iter()
    .chain(rest)
    .map(|event| event.to_string())
    .collect()
}

#[test]
fn test_a_run_publishes_its_outcome_before_powering_off() {
    let completed = Booted::run(&[]);
    assert_eq!(completed.code, 0, "{}", completed.output);
    assert_eq!(completed.published(), publish("RunCompleted"));
    assert_eq!(
        completed.events(),
        boot_events(&["run trader", "publish", "sudo systemctl poweroff"])
    );

    let failed = Booted::run(&[("STUB_RUN_STATUS", "3")]);
    assert_eq!(failed.code, 3, "{}", failed.output);
    assert_eq!(failed.published(), publish("RunFailed"));
    assert_eq!(
        failed.events(),
        boot_events(&["run trader", "publish", "sudo systemctl poweroff"])
    );

    let unpublished = Booted::run(&[("STUB_PUBLISH_STATUS", "1")]);
    assert_eq!(unpublished.code, 0, "{}", unpublished.output);
    assert!(
        unpublished
            .output
            .contains("Error: RunCompleted could not be published to fund/trader/development/a.b"),
        "{}",
        unpublished.output
    );
    assert_eq!(
        unpublished.events().last().unwrap(),
        "sudo systemctl poweroff"
    );

    let unplaced = Booted::run(&[("STUB_NO_REGION", "")]);
    assert_ne!(unplaced.code, 0, "{}", unplaced.output);
    let mut unregioned = publish("RunFailed");
    unregioned.drain(3..5);
    assert_eq!(unplaced.published(), unregioned);
    assert_eq!(
        unplaced.events(),
        [
            "sudo shutdown -P +1560",
            "publish",
            "sudo systemctl poweroff"
        ]
    );
}

#[test]
fn test_a_run_stopped_by_a_signal_publishes_its_failure_to_its_own_role() {
    let stopped = Booted::run(&[("STUB_RUN_SIGNAL", "")]);
    assert_eq!(stopped.code, 143, "{}", stopped.output);
    assert!(
        stopped.output.contains("Run stopped by a signal"),
        "{}",
        stopped.output
    );
    assert_eq!(stopped.published(), publish("RunFailed"));
    assert_eq!(
        stopped.events(),
        boot_events(&["run trader", "publish", "sudo systemctl poweroff"])
    );

    let upgrading = Booted::run(&[("STUB_UPGRADE_SIGNAL", "")]);
    assert_eq!(upgrading.code, 143, "{}", upgrading.output);
    assert_eq!(upgrading.published(), publish("RunFailed"));
    assert_eq!(
        upgrading.events(),
        boot_events(&["publish", "sudo systemctl poweroff"])
    );
}

#[test]
fn test_a_held_or_unreadable_box_publishes_nothing_and_stays_up() {
    for (environment, expected) in [
        (
            [("STUB_HELD", "")],
            &["sudo shutdown -P +1560", "sudo shutdown -c"][..],
        ),
        ([("STUB_UNREADABLE", "")], &["sudo shutdown -P +1560"][..]),
    ] {
        let booted = Booted::run(&environment);
        assert_eq!(booted.events(), expected, "{}", booted.output);
    }
}

/// Stands in for the `aws` CLI the daily check reads CloudWatch through: Monday's one `RunCompleted`, the run-missing
/// alarm firing, and each call's arguments logged to `calls`.
const CLOUDWATCH_STUB: &str = r#"#!/usr/bin/env bash
printf '%s\n' "$*" >> "$STUB_DIRECTORY/calls"
case "$1 $2" in
  "cloudwatch get-metric-statistics")
    if [[ -n "${STUB_METRICS_REFUSED:-}" ]]; then
      echo "An error occurred (AccessDenied) when calling the GetMetricStatistics operation" >&2
      exit 254
    fi
    case "$*" in
      *RunCompleted*) printf '2027-01-04T21:00:00+00:00\t1.0\n' ;;
    esac ;;
  "cloudwatch describe-alarms")
    printf 'fund-trader-development-a-b-run-failed\tOK\nfund-trader-development-a-b-run-missing\t%s\n' "${STUB_MISSING_ALARM:-ALARM}" ;;
  *) exit 254 ;;
esac
"#;

/// The runs of the shipped Monday, whose ids lead with `a` and `b`.
const FIRST_RUN: u128 = 0xa << 124;
const SECOND_RUN: u128 = 0xb << 124;

/// The line `observation` makes as run `run` at a commit of `digit` repeated, journaled at `time` on 2027-01-04.
fn monday_line(
    run: u128,
    digit: char,
    sequence: u64,
    time: &str,
    observation: fund::common::journal::Observation,
) -> fund::common::journal::ReadLine {
    let record = fund::common::journal::Record::new(
        fund::common::journal::RunId::new(uuid::Uuid::from_u128(run)),
        std::num::NonZeroU64::new(sequence).unwrap(),
        format!("2027-01-04T{time}Z").parse().unwrap(),
        Some(fund::common::journal::Commit::new(&digit.to_string().repeat(40)).unwrap()),
        observation,
    );
    fund::common::journal::read_one(1, &record.encode())
}

/// The refusal the trader journals when its session's refit has `refusal`, under the cost model `by_name`.
fn refit_refused(
    refusal: fund::common::cost::refit::RefitRefusal,
) -> fund::common::journal::Observation {
    fund::common::journal::Observation::CostModelRefitRefused(
        fund::common::cost::refit::CostModelRefitRefused::new(
            fund::common::learning::registry::ModelName::new("by_name").unwrap(),
            refusal,
        ),
    )
}

/// A refit that costed no fill, its only fill an increasing leg's: the routine refusal.
fn nothing_costed() -> fund::common::journal::Observation {
    refit_refused(fund::common::cost::refit::RefitRefusal::NothingCosted {
        uncosted: fund::common::monoid::Tally::of(fund::common::cost::refit::Uncosted::Increasing),
    })
}

/// The trader's journal of `day` holding `lines` and its logs holding `logs`, written under `directory` as the host
/// ships them.
fn ship_trader(
    directory: &std::path::Path,
    day: SessionDate,
    lines: &[fund::common::journal::ReadLine],
    logs: &str,
) {
    use fund::common::storage::{JournalKey, Key, LogsKey, ObjectKey};
    let journal = JournalKey::new(Host::Trader, day);
    let logged = LogsKey::new(Host::Trader, Service::new("trader").unwrap(), day);
    for (key, bytes) in [
        (
            Key::from(journal),
            fund::storage::journal::encode(&journal, lines).unwrap(),
        ),
        (
            Key::from(logged),
            fund::storage::logs::encode(&fund::storage::logs::parse(logs)).unwrap(),
        ),
    ] {
        let path = directory.join(ObjectKey::path(&key));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
}

/// The log line the trader writes as run `run` at a commit of `digit` repeated.
fn trader_log(run: u128, digit: char, at: &str, level: &str, message: &str) -> String {
    format!(
        r#"{{"timestamp":"{at}","level":"{level}","fields":{{"message":"{message}"}},"target":"trader","span":{{"commit":"{}","run_id":"{}","name":"run"}}}}"#,
        digit.to_string().repeat(40),
        uuid::Uuid::from_u128(run)
    )
}

/// A profile bucket's `records/` holding the trader's journal and logs of Monday 2027-01-04 as the host ships them: a
/// run halted on a divergence and a second run to the close whose refit costed nothing, an error, a warning and the
/// unrefit cost model logged.
fn shipped_monday(directory: &std::path::Path) {
    use fund::common::book::{Book, Cash};
    use fund::common::capital::EquityObserved;
    use fund::common::journal::{Observation, SessionOpened};
    use fund::common::standing::{HaltCause, SessionClosed, SessionEnding, SessionHalted};
    let monday = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2027, 1, 4).unwrap());
    let dollars = |amount: i128| Cash::from_units(amount * Cash::PER_DOLLAR);
    let opened = |amount| {
        Observation::SessionOpened(SessionOpened::new(
            monday,
            &Book::default(),
            dollars(amount),
        ))
    };
    let ended = |ending: SessionEnding, amount, time: &str| {
        [
            Observation::EquityObserved(EquityObserved::new(
                monday,
                dollars(amount),
                format!("2027-01-04T{time}Z").parse().unwrap(),
                ending,
            )),
            Observation::SessionClosed(SessionClosed::new(monday, ending)),
        ]
    };
    let [halted_equity, halted_closed] = ended(SessionEnding::Halted, 1000, "15:01:00");
    let [closed_equity, closed_closed] = ended(SessionEnding::ToTheClose, 990, "21:00:00");
    let lines = [
        monday_line(FIRST_RUN, 'a', 1, "14:30:00", opened(1000)),
        monday_line(
            FIRST_RUN,
            'a',
            2,
            "15:00:00",
            Observation::SessionHalted(SessionHalted::new(HaltCause::Diverged)),
        ),
        monday_line(FIRST_RUN, 'a', 3, "15:01:00", halted_equity),
        monday_line(FIRST_RUN, 'a', 4, "15:01:00", halted_closed),
        monday_line(SECOND_RUN, 'b', 1, "15:30:00", opened(1000)),
        monday_line(SECOND_RUN, 'b', 2, "21:00:00", nothing_costed()),
        monday_line(SECOND_RUN, 'b', 3, "21:00:00", closed_equity),
        monday_line(SECOND_RUN, 'b', 4, "21:00:01", closed_closed),
    ];
    let logs = [
        trader_log(
            FIRST_RUN,
            'a',
            "2027-01-04T15:00:00Z",
            "ERROR",
            "Session stopped",
        ),
        trader_log(
            SECOND_RUN,
            'b',
            "2027-01-04T15:30:00Z",
            "WARN",
            "Stream subscribed after the halt window opened",
        ),
        trader_log(
            SECOND_RUN,
            'b',
            "2027-01-04T21:00:00Z",
            "INFO",
            "Cost model not refit",
        ),
    ]
    .join("\n");
    ship_trader(directory, monday, &lines, &logs);
}

/// A profile bucket's `records/` holding one healthy Monday: a run to the close whose refit costed nothing, logging
/// nothing above INFO, followed by `extra` from the same run.
fn shipped_healthy_monday(
    directory: &std::path::Path,
    extra: &[fund::common::journal::Observation],
) {
    use fund::common::book::{Book, Cash};
    use fund::common::capital::EquityObserved;
    use fund::common::journal::{Observation, SessionOpened};
    use fund::common::standing::{SessionClosed, SessionEnding};
    let monday = SessionDate::from_date(chrono::NaiveDate::from_ymd_opt(2027, 1, 4).unwrap());
    let dollars = |amount: i128| Cash::from_units(amount * Cash::PER_DOLLAR);
    let mut observations = vec![
        Observation::SessionOpened(SessionOpened::new(monday, &Book::default(), dollars(1000))),
        nothing_costed(),
    ];
    observations.extend(extra.iter().cloned());
    observations.extend([
        Observation::EquityObserved(EquityObserved::new(
            monday,
            dollars(1010),
            "2027-01-04T21:00:00Z".parse().unwrap(),
            SessionEnding::ToTheClose,
        )),
        Observation::SessionClosed(SessionClosed::new(monday, SessionEnding::ToTheClose)),
    ]);
    let lines: Vec<_> = observations
        .into_iter()
        .zip(1..)
        .map(|(observation, sequence)| {
            monday_line(SECOND_RUN, 'b', sequence, "21:00:00", observation)
        })
        .collect();
    let logs = trader_log(
        SECOND_RUN,
        'b',
        "2027-01-04T21:00:00Z",
        "INFO",
        "Cost model not refit",
    );
    ship_trader(directory, monday, &lines, &logs);
}

/// The exit code and output of `daily-check` with `arguments` against the CloudWatch stub, and the calls it made, over
/// the shipped Monday and an archive holding every weekday from Monday 2027-01-04 to Friday the 8th but Thursday the 7th.
fn daily_check(arguments: &[&str]) -> (i32, String, Vec<String>) {
    daily_check_of(shipped_monday, &[4, 5, 6, 8], &[], arguments)
}

/// The exit code, output and CloudWatch calls of `daily-check` with `arguments` over the records `ship` writes, an
/// archive holding the daily bars of each of `archived` in January 2027, and the stub's `environment`.
fn daily_check_of(
    ship: impl FnOnce(&std::path::Path),
    archived: &[u32],
    environment: &[(&str, &str)],
    arguments: &[&str],
) -> (i32, String, Vec<String>) {
    let directory = std::env::temp_dir().join(format!("daily-check-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&directory).unwrap();
    ship(&directory);
    let stub = directory.join("aws");
    std::fs::write(&stub, CLOUDWATCH_STUB).unwrap();
    let mut permissions = std::fs::metadata(&stub).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    std::fs::set_permissions(&stub, permissions).unwrap();
    let records = directory.join("records");
    let archive = directory.join("archive");
    for day in archived {
        let partition = archive.join(format!(
            "stage=parsed/trades/provider=alpaca/interval=one_day/year=2027/month=01/day={day:02}"
        ));
        std::fs::create_dir_all(&partition).unwrap();
        std::fs::write(partition.join("data.parquet"), b"").unwrap();
    }
    let arguments: Vec<&str> = arguments
        .iter()
        .map(|argument| match *argument {
            "<records>" => records.to_str().unwrap(),
            "<archive>" => archive.to_str().unwrap(),
            "<file>" => stub.to_str().unwrap(),
            other => other,
        })
        .collect();
    let output = Command::new("bash")
        .arg(script("daily-check"))
        .args(&arguments)
        .env(
            "PATH",
            format!("{}:{}", directory.display(), std::env::var("PATH").unwrap()),
        )
        .env("STUB_DIRECTORY", &directory)
        .env("AWS_REGION", "us-east-1")
        .envs(environment.iter().copied())
        .output()
        .unwrap();
    let calls = std::fs::read_to_string(directory.join("calls")).unwrap_or_default();
    std::fs::remove_dir_all(&directory).unwrap();
    (
        output.status.code().unwrap(),
        format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        ),
        calls.lines().map(str::to_string).collect(),
    )
}

/// A malformed profile or date stops the check before any AWS call.
#[test]
fn test_the_daily_check_refuses_a_malformed_argument_before_any_aws_call() {
    for (arguments, refusal) in [
        (
            ["--profile", "not-a-profile", "--session", "2027-01-04"],
            "Error: --profile must be production or development/<name>; got \"not-a-profile\"",
        ),
        (
            ["--profile", "development/a.b", "--session", "Monday"],
            "Error: --session and --today must be dates as YYYY-MM-DD; got \"Monday\"",
        ),
    ] {
        let (code, output, calls) = daily_check(&arguments);
        assert_eq!(code, 1, "{output}");
        assert_eq!(output.lines().next(), Some(refusal));
        assert_eq!(calls, Vec::<String>::new());
    }
}

/// The check of Monday made on Wednesday reads both runs, the halt, the refit and the errors from what was shipped,
/// reads CloudWatch over Monday and Tuesday in Eastern days, and needs attention for Tuesday's missing boot, the halt,
/// the error and the firing alarm, but not for the first run's halt ending, which a later run ran past to the close,
/// nor for the refit that costed nothing, which is routine.
#[test]
fn test_the_daily_check_reads_a_session_and_names_what_needs_attention() {
    let (code, output, calls) = daily_check(&[
        "--profile",
        "development/a.b",
        "--session",
        "2027-01-04",
        "--today",
        "2027-01-06",
        "--records",
        "<records>",
        "--archive",
        "<archive>",
    ]);
    assert_eq!(code, 3, "{output}");
    assert_eq!(
        output.lines().collect::<Vec<_>>(),
        [
            "Daily check of the development/a.b trader, session 2027-01-04, boots through 2027-01-05",
            "",
            "Boots",
            "  2027-01-04  2 run(s) ending halted, to_the_close  logs shipped  RunCompleted 1  RunFailed 0",
            "  2027-01-05  no journal shipped  logs not shipped  RunCompleted 0  RunFailed 0",
            "  alarm fund-trader-development-a-b-run-failed is OK",
            "  alarm fund-trader-development-a-b-run-missing is ALARM",
            "",
            "Runs of the session",
            "  a0000000  commit aaaaaaaa  14:30:00 to 15:01:00 UTC  ended halted",
            "  b0000000  commit bbbbbbbb  15:30:00 to 21:00:01 UTC  ended to_the_close",
            "  equity opened $1000.00, observed $990.00 at the last run's end (to_the_close)",
            "",
            "Orders: 0 decisions, 0 submitted, 0 acknowledged, 0 closed, 0 refused, 0 unresolved, 0 guarded",
            "Fills: 0 filled, 0 unmatched, 0 uncosted, 0 marked out",
            "Halts: 1",
            "  halted at 15:00:00: diverged",
            "Refit",
            "  not refit by_name: nothing costed, uncosted {\"increasing\":1}",
            "  logged at 21:00:00: Cost model not refit {}",
            "Cost lineage",
            "Errors and warnings by message",
            "  ERROR  1x  Session stopped",
            "  WARN  1x  Stream subscribed after the halt window opened",
            "",
            "Attention: 6",
            "  2027-01-04: 1 session_halted",
            "  2027-01-04: logged ERROR 1x: Session stopped",
            "  2027-01-05: no RunCompleted",
            "  2027-01-05: no journal shipped, so the trader did not boot or did not ship",
            "  2027-01-05: no logs shipped",
            "  alarm fund-trader-development-a-b-run-missing is ALARM",
        ]
    );
    let window = "--start-time 2027-01-04T05:00:00Z --end-time 2027-01-06T05:00:00Z --period 3600 --statistics Sum";
    assert_eq!(
        calls,
        [
            format!(
                "cloudwatch get-metric-statistics --region us-east-1 --namespace fund/trader/development/a.b \
                 --metric-name RunCompleted {window} --query Datapoints[].[Timestamp,Sum] --output text"
            ),
            format!(
                "cloudwatch get-metric-statistics --region us-east-1 --namespace fund/trader/development/a.b \
                 --metric-name RunFailed {window} --query Datapoints[].[Timestamp,Sum] --output text"
            ),
            "cloudwatch describe-alarms --region us-east-1 --alarm-name-prefix fund-trader-development-a-b-run- \
             --query MetricAlarms[].[AlarmName,StateValue] --output text"
                .to_string(),
        ]
    );
}

/// The check made on Tuesday 2027-01-12 looks for a boot on every weekday but not the weekend, and names Thursday the
/// 7th and Monday the 11th, whose daily bars the archive does not hold.
#[test]
fn test_the_daily_check_looks_for_a_boot_on_every_weekday() {
    let (code, output, _) = daily_check(&[
        "--profile",
        "development/a.b",
        "--session",
        "2027-01-04",
        "--today",
        "2027-01-12",
        "--records",
        "<records>",
        "--archive",
        "<archive>",
    ]);
    assert_eq!(code, 3, "{output}");
    let lines: Vec<&str> = output.lines().collect();
    let boots = lines.iter().position(|line| *line == "Boots").unwrap();
    assert_eq!(
        lines[boots + 1..boots + 7]
            .iter()
            .map(|line| &line[2..12])
            .collect::<Vec<_>>(),
        [
            "2027-01-04",
            "2027-01-05",
            "2027-01-06",
            "2027-01-07",
            "2027-01-08",
            "2027-01-11"
        ]
    );
    assert!(lines[boots + 7].starts_with("  alarm "), "{output}");
    let missing: Vec<&str> = lines
        .iter()
        .filter(|line| {
            line.ends_with(": no journal shipped, so the trader did not boot or did not ship")
        })
        .map(|line| &line[2..12])
        .collect();
    assert_eq!(
        missing,
        [
            "2027-01-05",
            "2027-01-06",
            "2027-01-07",
            "2027-01-08",
            "2027-01-11"
        ]
    );
    let unarchived: Vec<&str> = lines
        .iter()
        .filter(|line| line.ends_with(": no daily bars archived"))
        .map(|line| &line[2..12])
        .collect();
    assert_eq!(unarchived, ["2027-01-07", "2027-01-11"]);
}

/// The arguments checking Monday 2027-01-04 on Tuesday against the local records and archive.
const MONDAY_ON_TUESDAY: [&str; 10] = [
    "--profile",
    "development/a.b",
    "--session",
    "2027-01-04",
    "--today",
    "2027-01-05",
    "--records",
    "<records>",
    "--archive",
    "<archive>",
];

/// A healthy Monday checked on Tuesday, its alarms quiet and its refit having costed nothing, needs no attention and
/// exits 0.
#[test]
fn test_the_daily_check_of_a_healthy_session_exits_zero() {
    let (code, output, _) = daily_check_of(
        |directory| shipped_healthy_monday(directory, &[]),
        &[4],
        &[("STUB_MISSING_ALARM", "OK")],
        &MONDAY_ON_TUESDAY,
    );
    assert_eq!(code, 0, "{output}");
    assert_eq!(
        output.lines().collect::<Vec<_>>(),
        [
            "Daily check of the development/a.b trader, session 2027-01-04, boots through 2027-01-04",
            "",
            "Boots",
            "  2027-01-04  1 run(s) ending to_the_close  logs shipped  RunCompleted 1  RunFailed 0",
            "  alarm fund-trader-development-a-b-run-failed is OK",
            "  alarm fund-trader-development-a-b-run-missing is OK",
            "",
            "Runs of the session",
            "  b0000000  commit bbbbbbbb  21:00:00 to 21:00:00 UTC  ended to_the_close",
            "  equity opened $1000.00, observed $1010.00 at the last run's end (to_the_close)",
            "",
            "Orders: 0 decisions, 0 submitted, 0 acknowledged, 0 closed, 0 refused, 0 unresolved, 0 guarded",
            "Fills: 0 filled, 0 unmatched, 0 uncosted, 0 marked out",
            "Halts: 0",
            "Refit",
            "  not refit by_name: nothing costed, uncosted {\"increasing\":1}",
            "  logged at 21:00:00: Cost model not refit {}",
            "Cost lineage",
            "Errors and warnings by message",
            "",
            "Attention: 0",
        ]
    );
}

/// A refit refused for any cause but costing nothing is a finding, printed under Refit with its refusal.
#[test]
fn test_the_daily_check_names_a_refit_refused_for_another_cause() {
    let spent = refit_refused(fund::common::cost::refit::RefitRefusal::VersionsSpent {
        version: std::num::NonZeroU32::new(4).unwrap(),
    });
    let (code, output, _) = daily_check_of(
        |directory| shipped_healthy_monday(directory, &[spent]),
        &[4],
        &[("STUB_MISSING_ALARM", "OK")],
        &MONDAY_ON_TUESDAY,
    );
    assert_eq!(code, 3, "{output}");
    let lines: Vec<&str> = output.lines().collect();
    let refit = lines.iter().position(|line| *line == "Refit").unwrap();
    assert_eq!(
        lines[refit + 1..refit + 3],
        [
            "  not refit by_name: nothing costed, uncosted {\"increasing\":1}",
            "  refused by_name: {\"refusal\":\"versions_spent\",\"version\":4}",
        ]
    );
    let attention = lines
        .iter()
        .position(|line| line.starts_with("Attention: "))
        .unwrap();
    assert_eq!(
        lines[attention..],
        [
            "Attention: 1",
            "  2027-01-04: 1 cost_model_refit_refused (versions_spent)",
        ]
    );
}

/// With no `--session`, the check takes the latest day before today whose shipped journal opened a session.
#[test]
fn test_the_daily_check_finds_the_last_session_by_default() {
    let (_, output, _) = daily_check(&[
        "--profile",
        "development/a.b",
        "--today",
        "2027-01-06",
        "--records",
        "<records>",
        "--archive",
        "<archive>",
    ]);
    assert_eq!(
        output.lines().next(),
        Some(
            "Daily check of the development/a.b trader, session 2027-01-04, boots through 2027-01-05"
        ),
        "{output}"
    );
}

/// A CloudWatch metric that does not read is a finding naming the refusal, never a quiet zero.
#[test]
fn test_the_daily_check_names_an_unread_metric() {
    let (code, output, _) = daily_check_of(
        |directory| shipped_healthy_monday(directory, &[]),
        &[4],
        &[("STUB_MISSING_ALARM", "OK"), ("STUB_METRICS_REFUSED", "1")],
        &MONDAY_ON_TUESDAY,
    );
    assert_eq!(code, 3, "{output}");
    let lines: Vec<&str> = output.lines().collect();
    let attention = lines
        .iter()
        .position(|line| line.starts_with("Attention: "))
        .unwrap();
    let refused = "An error occurred (AccessDenied) when calling the GetMetricStatistics operation";
    assert_eq!(
        lines[attention..],
        [
            "Attention: 3".to_string(),
            "  2027-01-04: no RunCompleted".to_string(),
            format!("  CloudWatch RunCompleted unread: {refused}"),
            format!("  CloudWatch RunFailed unread: {refused}"),
        ]
    );
}

/// `--records` naming a file rather than a directory stops the check before any AWS call.
#[test]
fn test_the_daily_check_refuses_records_naming_a_file() {
    let (code, output, calls) = daily_check(&[
        "--profile",
        "development/a.b",
        "--session",
        "2027-01-04",
        "--records",
        "<file>",
    ]);
    assert_eq!(code, 1, "{output}");
    assert!(
        output.starts_with("Error: --records and --archive must name directories; got \""),
        "{output}"
    );
    assert_eq!(calls, Vec::<String>::new());
}

/// A Tuesday between two archived weekdays with no daily bars and no journal is named, not skipped: the check of
/// Monday made on Thursday needs attention for it and exits 3.
#[test]
fn test_the_daily_check_names_an_unarchived_weekday_between_archived_ones() {
    let (code, output, _) = daily_check_of(
        |directory| shipped_healthy_monday(directory, &[]),
        &[4, 6],
        &[("STUB_MISSING_ALARM", "OK")],
        &[
            "--profile",
            "development/a.b",
            "--session",
            "2027-01-04",
            "--today",
            "2027-01-07",
            "--records",
            "<records>",
            "--archive",
            "<archive>",
        ],
    );
    assert_eq!(code, 3, "{output}");
    let tuesday: Vec<&str> = output
        .lines()
        .filter(|line| line.starts_with("  2027-01-05: "))
        .collect();
    assert_eq!(
        tuesday,
        [
            "  2027-01-05: no RunCompleted",
            "  2027-01-05: no daily bars archived",
            "  2027-01-05: no journal shipped, so the trader did not boot or did not ship",
            "  2027-01-05: no logs shipped",
        ]
    );
}
