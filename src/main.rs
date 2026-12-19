//! One binary, one Docker image, several roles:
//!
//! ```text
//! benefit-evaluator migrate      one-shot: apply migrations, seed default rules
//! benefit-evaluator api          HTTP API (default when no command is given)
//! benefit-evaluator worker       scheduled + requested batch scans, audit export
//! benefit-evaluator healthcheck  probe a /health URL (for Docker healthchecks)
//! ```
//!
//! The API and the worker scale and restart independently; they only share
//! the database.

mod cmd;

use std::process::ExitCode;

const USAGE: &str = "usage: benefit-evaluator [api | worker | migrate | healthcheck [URL]]

  api          serve the HTTP API (default)
  worker       run the batch scheduler, manual scan requests and the audit export
  migrate      apply database migrations and seed the default rules, then exit
  healthcheck  GET URL (default http://127.0.0.1:8080/health/ready); exit 0 if 2xx";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let command = args.first().map(String::as_str).unwrap_or("api");

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("failed to start the async runtime: {e}");
            return ExitCode::FAILURE;
        }
    };

    let result = match command {
        "api" => runtime.block_on(cmd::api::run()),
        "worker" => runtime.block_on(cmd::worker::run()),
        "migrate" => runtime.block_on(cmd::migrate::run()),
        "healthcheck" => {
            return runtime.block_on(cmd::healthcheck::run(args.get(1).map(String::as_str)));
        }
        "help" | "-h" | "--help" => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        other => {
            eprintln!("unknown command {other:?}\n\n{USAGE}");
            return ExitCode::from(2);
        }
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!(error = %format!("{e:#}"), "exiting with error");
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    }
}
