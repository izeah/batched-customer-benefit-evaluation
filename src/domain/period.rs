//! The calendar month a batch covers.

use std::fmt;

use chrono::{Datelike, NaiveDate};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Period {
    pub year: i32,
    pub month: u32,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("invalid period {0:?}: expected YYYYMM or YYYY-MM")]
pub struct InvalidPeriod(pub String);

impl Period {
    pub fn new(year: i32, month: u32) -> Result<Self, InvalidPeriod> {
        if !(1..=12).contains(&month) || !(2000..=2100).contains(&year) {
            return Err(InvalidPeriod(format!("{year}-{month}")));
        }
        Ok(Self { year, month })
    }

    /// Parse `202612` or `2026-12`.
    pub fn parse(s: &str) -> Result<Self, InvalidPeriod> {
        let digits: String = s.chars().filter(|c| *c != '-').collect();
        if digits.len() != 6 || !digits.chars().all(|c| c.is_ascii_digit()) {
            return Err(InvalidPeriod(s.to_string()));
        }
        let year = digits[..4]
            .parse()
            .map_err(|_| InvalidPeriod(s.to_string()))?;
        let month = digits[4..]
            .parse()
            .map_err(|_| InvalidPeriod(s.to_string()))?;
        Self::new(year, month).map_err(|_| InvalidPeriod(s.to_string()))
    }

    /// Find the period in a file name such as `customer_events_202612.csv`.
    pub fn from_file_name(name: &str) -> Result<Self, InvalidPeriod> {
        name.split(|c: char| !c.is_ascii_digit())
            .find(|part| part.len() == 6)
            .ok_or_else(|| InvalidPeriod(name.to_string()))
            .and_then(Self::parse)
    }

    pub fn contains(&self, date: NaiveDate) -> bool {
        date.year() == self.year && date.month() == self.month
    }

    /// `YYYYMM`, used in file names.
    pub fn compact(&self) -> String {
        format!("{:04}{:02}", self.year, self.month)
    }
}

/// `YYYY-MM`, used in APIs, the database and rule inputs.
impl fmt::Display for Period {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04}-{:02}", self.year, self.month)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_both_formats() {
        assert_eq!(
            Period::parse("202612").unwrap(),
            Period {
                year: 2026,
                month: 12
            }
        );
        assert_eq!(
            Period::parse("2026-01").unwrap(),
            Period {
                year: 2026,
                month: 1
            }
        );
        assert!(Period::parse("202613").is_err());
        assert!(Period::parse("2026").is_err());
    }

    #[test]
    fn finds_period_in_file_name() {
        let p = Period::from_file_name("customer_events_202612.csv").unwrap();
        assert_eq!(p.to_string(), "2026-12");
        assert_eq!(p.compact(), "202612");
        assert!(Period::from_file_name("customer_events.csv").is_err());
    }

    #[test]
    fn contains_only_dates_in_the_month() {
        let p = Period::parse("202612").unwrap();
        assert!(p.contains(NaiveDate::from_ymd_opt(2026, 12, 31).unwrap()));
        assert!(!p.contains(NaiveDate::from_ymd_opt(2027, 1, 1).unwrap()));
    }
}
