//! Deterministic test data for end-to-end and load tests.
//!
//! Generates a realistic-looking monthly `customer_events_YYYYMM.csv` and, at
//! the same time, computes the benefits the seeded rules *should* grant, so a
//! test can check the evaluator's output exactly, at any size.

use std::io::Write;

use rust_decimal::{Decimal, RoundingStrategy};
use serde::Serialize;

use crate::domain::period::Period;

#[derive(Debug, Clone)]
pub struct GenSpec {
    pub customers: u64,
    pub period: Period,
    /// Average events per customer (actual count varies 1..=2*avg).
    pub avg_events: u32,
    pub seed: u64,
    /// Number of deliberately invalid rows mixed in.
    pub invalid_rows: u64,
}

#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct Expected {
    pub rows: u64,
    pub valid_rows: u64,
    pub invalid_rows: u64,
    pub customers: u64,
    pub cashback_eligible: u64,
    pub mortgage_eligible: u64,
    pub benefits_total: u64,
    /// Sum of all cashback amounts (IDR), as a decimal string.
    pub cashback_total: String,
}

/// SplitMix64: tiny, fast, deterministic. Not for cryptography.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

pub fn file_name(period: Period) -> String {
    format!("customer_events_{}.csv", period.compact())
}

/// Write the CSV to `out` and return what the evaluator should produce.
pub fn generate(spec: &GenSpec, out: impl Write) -> std::io::Result<Expected> {
    let mut w = std::io::BufWriter::with_capacity(1 << 20, out);
    let mut rng = Rng(spec.seed);
    let mut exp = Expected::default();
    let mut cashback_total = Decimal::ZERO;
    let days = days_in_month(spec.period);
    let mut event_no = 0u64;

    // Spread invalid rows evenly through the file.
    let invalid_every = spec
        .customers
        .checked_div(spec.invalid_rows)
        .map_or(u64::MAX, |n| n.max(1));
    let mut invalid_left = spec.invalid_rows;

    writeln!(
        w,
        "customer_id,event_id,event_date,product,event_type,amount"
    )?;

    for c in 0..spec.customers {
        let customer = format!("C{:09}", c + 1);
        let n_events = 1 + rng.below(u64::from(spec.avg_events) * 2);
        // Profile: ~20% heavy card users, ~50% light, ~30% no card activity.
        let profile = rng.below(100);
        let mortgage = rng.chance(3);
        let mut card_sum = Decimal::ZERO;

        for _ in 0..n_events {
            event_no += 1;
            let day = 1 + rng.below(u64::from(days)) as u32;
            let date = format!(
                "{:04}-{:02}-{:02}",
                spec.period.year, spec.period.month, day
            );
            let (product, event_type, amount) = match profile {
                0..=19 => (
                    "CREDIT_CARD",
                    "PURCHASE",
                    cents(&mut rng, 500_000, 3_000_000),
                ),
                20..=69 if rng.chance(70) => {
                    ("CREDIT_CARD", "PURCHASE", cents(&mut rng, 10_000, 800_000))
                }
                _ if rng.chance(50) => ("SAVINGS", "DEPOSIT", cents(&mut rng, 100_000, 20_000_000)),
                _ => ("DEBIT_CARD", "PURCHASE", cents(&mut rng, 10_000, 2_000_000)),
            };
            if product == "CREDIT_CARD" {
                card_sum += amount;
            }
            writeln!(
                w,
                "{customer},E{event_no:012},{date},{product},{event_type},{amount}"
            )?;
            exp.rows += 1;
            exp.valid_rows += 1;
        }

        if mortgage {
            event_no += 1;
            let day = 1 + rng.below(u64::from(days)) as u32;
            let amount = cents(&mut rng, 200_000_000, 2_000_000_000);
            writeln!(
                w,
                "{customer},E{event_no:012},{:04}-{:02}-{day:02},MORTGAGE,APPLICATION,{amount}",
                spec.period.year, spec.period.month
            )?;
            exp.rows += 1;
            exp.valid_rows += 1;
        }

        if invalid_left > 0 && (c + 1) % invalid_every == 0 {
            event_no += 1;
            // Rotate through a few kinds of bad data.
            let bad = match invalid_left % 4 {
                0 => format!("{customer},E{event_no:012},2026-02-30,CREDIT_CARD,PURCHASE,100.00"),
                1 => format!(
                    "{customer},E{event_no:012},{:04}-{:02}-01,credit card,PURCHASE,100.00",
                    spec.period.year, spec.period.month
                ),
                2 => format!(
                    "{customer},E{event_no:012},{:04}-{:02}-01,CREDIT_CARD,PURCHASE,-5.00",
                    spec.period.year, spec.period.month
                ),
                _ => format!(
                    "{customer},E{event_no:012},{:04}-{:02}-01,CREDIT_CARD,PURCHASE",
                    spec.period.year, spec.period.month
                ),
            };
            writeln!(w, "{bad}")?;
            exp.rows += 1;
            exp.invalid_rows += 1;
            invalid_left -= 1;
        }

        exp.customers += 1;
        if card_sum >= Decimal::from(10_000_000) {
            exp.cashback_eligible += 1;
            let amount = (card_sum * Decimal::new(1, 2))
                .min(Decimal::from(500_000))
                .round_dp_with_strategy(2, RoundingStrategy::MidpointAwayFromZero);
            cashback_total += amount;
        }
        if mortgage && spec.period.month == 12 {
            exp.mortgage_eligible += 1;
        }
    }
    w.flush()?;
    exp.benefits_total = exp.cashback_eligible + exp.mortgage_eligible;
    exp.cashback_total = cashback_total.normalize().to_string();
    Ok(exp)
}

/// Random amount between `min` and `max` rupiah, with cents.
fn cents(rng: &mut Rng, min: u64, max: u64) -> Decimal {
    let rupiah = min + rng.below(max - min);
    let cents = rng.below(100);
    Decimal::new((rupiah * 100 + cents) as i64, 2)
}

fn days_in_month(p: Period) -> u32 {
    let next = if p.month == 12 {
        chrono::NaiveDate::from_ymd_opt(p.year + 1, 1, 1)
    } else {
        chrono::NaiveDate::from_ymd_opt(p.year, p.month + 1, 1)
    }
    .expect("valid date");
    next.pred_opt()
        .map(|d| chrono::Datelike::day(&d))
        .unwrap_or(28)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn deterministic_and_consistent() {
        let spec = GenSpec {
            customers: 2_000,
            period: Period::parse("202612").unwrap(),
            avg_events: 5,
            seed: 42,
            invalid_rows: 10,
        };
        let mut a = Vec::new();
        let mut b = Vec::new();
        let ea = generate(&spec, &mut a).unwrap();
        let eb = generate(&spec, &mut b).unwrap();
        assert_eq!(a, b);
        assert_eq!(ea, eb);
        assert_eq!(ea.invalid_rows, 10);
        assert_eq!(ea.rows, ea.valid_rows + ea.invalid_rows);
        let lines = String::from_utf8(a).unwrap().lines().count() as u64;
        assert_eq!(lines, ea.rows + 1); // + header
        assert!(ea.cashback_eligible > 0 && ea.mortgage_eligible > 0);
    }
}
