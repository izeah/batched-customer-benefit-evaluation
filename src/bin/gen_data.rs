//! Generate a monthly customer events file for demos and load tests.
//!
//! ```text
//! cargo run --release --bin gen-data -- --customers 100000 --period 202612 --out ./data/sftp/inbound
//! ```
//!
//! Writes `customer_events_YYYYMM.csv`, a `.done` marker containing the file's
//! SHA-256, and `customer_events_YYYYMM.expected.json` with the benefits the
//! default rules should grant (kept next to, not inside, the inbound folder).

use std::{fs::File, path::PathBuf, time::Instant};

use anyhow::{Context, bail};
use benefit_evaluator::{
    domain::{evaluation::sha256_hex, period::Period},
    testdata::{GenSpec, file_name, generate},
};

fn main() -> anyhow::Result<()> {
    let mut spec = GenSpec {
        customers: 10_000,
        period: Period::parse("202612")?,
        avg_events: 5,
        seed: 2026,
        invalid_rows: 0,
    };
    let mut out = PathBuf::from("./data/sftp/inbound");
    let mut expected_dir: Option<PathBuf> = None;

    let mut args = std::env::args().skip(1);
    while let Some(flag) = args.next() {
        let mut value = || args.next().with_context(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "--customers" => spec.customers = value()?.replace('_', "").parse()?,
            "--period" => spec.period = Period::parse(&value()?)?,
            "--events" => spec.avg_events = value()?.parse()?,
            "--seed" => spec.seed = value()?.parse()?,
            "--invalid" => spec.invalid_rows = value()?.parse()?,
            "--out" => out = PathBuf::from(value()?),
            "--expected-dir" => expected_dir = Some(PathBuf::from(value()?)),
            "-h" | "--help" => {
                println!(
                    "gen-data [--customers N] [--period YYYYMM] [--events AVG] [--seed N] \
                     [--invalid N] [--out DIR] [--expected-dir DIR]"
                );
                return Ok(());
            }
            other => bail!("unknown flag {other}, see --help"),
        }
    }

    std::fs::create_dir_all(&out)?;
    let name = file_name(spec.period);
    let path = out.join(&name);
    // Write under a temporary name so a poller never sees a half-written file.
    let tmp = out.join(format!(".{name}.tmp"));
    let started = Instant::now();
    let expected = generate(&spec, File::create(&tmp)?)?;
    let sha = sha256_hex(std::fs::read(&tmp)?);
    std::fs::rename(&tmp, &path)?;

    let expected_dir = expected_dir.unwrap_or_else(|| {
        out.parent()
            .map(PathBuf::from)
            .unwrap_or_else(|| out.clone())
    });
    std::fs::create_dir_all(&expected_dir)?;
    let expected_path = expected_dir.join(name.replace(".csv", ".expected.json"));
    std::fs::write(&expected_path, serde_json::to_string_pretty(&expected)?)?;
    // Marker last: it tells the evaluator the upload is complete.
    std::fs::write(out.join(format!("{name}.done")), &sha)?;

    let size = std::fs::metadata(&path)?.len();
    eprintln!(
        "wrote {} ({:.1} MB, {} rows, {} customers) in {:.1}s",
        path.display(),
        size as f64 / 1e6,
        expected.rows,
        expected.customers,
        started.elapsed().as_secs_f64()
    );
    eprintln!("expected results: {}", expected_path.display());
    println!("{}", serde_json::to_string_pretty(&expected)?);
    Ok(())
}
