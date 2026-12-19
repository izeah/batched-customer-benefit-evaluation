//! `benefit-evaluator healthcheck [URL]`: the runtime image is distroless (no
//! shell, no curl), so Docker's healthcheck calls the binary itself.

use std::{process::ExitCode, time::Duration};

const DEFAULT_URL: &str = "http://127.0.0.1:8080/health/ready";

pub async fn run(url: Option<&str>) -> ExitCode {
    let url = url.unwrap_or(DEFAULT_URL);
    let client = match reqwest::Client::builder()
        .timeout(Duration::from_secs(3))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            eprintln!("healthcheck: {e}");
            return ExitCode::FAILURE;
        }
    };
    match client.get(url).send().await {
        Ok(r) if r.status().is_success() => {
            println!("{}", r.text().await.unwrap_or_default());
            ExitCode::SUCCESS
        }
        Ok(r) => {
            eprintln!("healthcheck: {url} -> {}", r.status());
            ExitCode::FAILURE
        }
        Err(e) => {
            eprintln!("healthcheck: {url}: {e}");
            ExitCode::FAILURE
        }
    }
}
