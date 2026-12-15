//! Ships a study's recent log files from the researcher's log directory to the profile bucket under
//! `producer=researcher` and the study as `service=`, once `host/researcher` has run it: `ship_study_log <study>`.

use std::process::ExitCode;

use tracing_subscriber::EnvFilter;

use fund::common::storage::{Host, Service};
use fund::parameter::log_directory_from_environment;
use fund::records::{RefusedToStart, ship_logs_logged};
use fund::storage::Bucket;

#[tokio::main]
async fn main() -> ExitCode {
    // Logs to standard output alone, which `host/researcher` shows the operator, since it ships the files it would join.
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let study = match arguments.as_slice() {
        [study] => match Service::new(study) {
            Ok(study) => study,
            Err(refusal) => {
                tracing::error!(?refusal, "Study name refused");
                return RefusedToStart.into();
            }
        },
        _ => {
            tracing::error!(
                ?arguments,
                usage = "ship_study_log <study>",
                "Usage refused"
            );
            return RefusedToStart.into();
        }
    };
    let log_directory = match log_directory_from_environment() {
        Ok(directory) => directory,
        Err(refusal) => {
            tracing::error!(%refusal, "Log directory refused");
            return RefusedToStart.into();
        }
    };
    let profile = match Bucket::profile(&aws_config::load_from_env().await) {
        Ok(profile) => profile,
        Err(refusal) => {
            tracing::error!(%refusal, "Records configuration refused");
            return RefusedToStart.into();
        }
    };
    match ship_logs_logged(&profile, Host::Researcher, &study, &log_directory).await {
        true => ExitCode::SUCCESS,
        false => ExitCode::FAILURE,
    }
}
