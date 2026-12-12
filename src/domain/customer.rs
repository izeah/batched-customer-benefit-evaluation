//! Inbound customer events and the per-customer monthly aggregate.
//!
//! The Customer Data system sends one row per event (a card purchase, a
//! mortgage application, ...). Rules do not look at single rows; they look at
//! what a customer did in the month. The [`Aggregator`] folds rows into one
//! [`CustomerAggregate`] per customer in a single streaming pass.
//!
//! The aggregate is generic: `events[PRODUCT][EVENT_TYPE] = {count, sum, firstDate, lastDate}`.
//! A new benefit programme on a new product (say `SAVINGS/DEPOSIT`) needs only a
//! new rule, not a code change.

use std::{
    collections::{BTreeMap, HashMap},
    str::FromStr,
    sync::Arc,
};

use chrono::NaiveDate;
use rust_decimal::Decimal;

use super::period::Period;

/// Expected CSV header of the inbound file, in order.
pub const INBOUND_HEADER: [&str; 6] = [
    "customer_id",
    "event_id",
    "event_date",
    "product",
    "event_type",
    "amount",
];

/// One validated row of the inbound file.
#[derive(Debug, Clone, PartialEq)]
pub struct CustomerEvent<'a> {
    pub customer_id: &'a str,
    pub event_id: &'a str,
    pub event_date: NaiveDate,
    pub product: &'a str,
    pub event_type: &'a str,
    pub amount: Decimal,
}

/// Why a row was rejected. Kept short: it is stored and shown to operators.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RowError {
    #[error("expected 6 columns, found {0}")]
    ColumnCount(usize),
    #[error("{0} is empty")]
    Empty(&'static str),
    #[error("{0} is longer than {1} characters")]
    TooLong(&'static str, usize),
    #[error("event_date {0:?} is not a YYYY-MM-DD date")]
    BadDate(String),
    #[error("event_date {0} is outside the file period {1}")]
    OutsidePeriod(NaiveDate, Period),
    #[error("{0} {1:?} must be UPPER_SNAKE_CASE")]
    BadCode(&'static str, String),
    #[error("amount {0:?} is not a decimal number")]
    BadAmount(String),
    #[error("amount {0} must not be negative")]
    NegativeAmount(Decimal),
    #[error("amount {0} has more than 2 decimal places")]
    AmountScale(Decimal),
}

impl<'a> CustomerEvent<'a> {
    /// Validate one CSV record against the file's period.
    pub fn parse(fields: &[&'a str], period: Period) -> Result<Self, RowError> {
        let [customer_id, event_id, date, product, event_type, amount] = fields else {
            return Err(RowError::ColumnCount(fields.len()));
        };

        let customer_id = required("customer_id", customer_id, 64)?;
        let event_id = required("event_id", event_id, 64)?;

        let date = required("event_date", date, 10)?;
        let event_date = NaiveDate::parse_from_str(date, "%Y-%m-%d")
            .map_err(|_| RowError::BadDate(date.to_string()))?;
        if !period.contains(event_date) {
            return Err(RowError::OutsidePeriod(event_date, period));
        }

        let product = code("product", product)?;
        let event_type = code("event_type", event_type)?;

        let amount_str = required("amount", amount, 32)?;
        let amount = Decimal::from_str(amount_str)
            .map_err(|_| RowError::BadAmount(amount_str.to_string()))?;
        if amount.is_sign_negative() {
            return Err(RowError::NegativeAmount(amount));
        }
        if amount.scale() > 2 {
            return Err(RowError::AmountScale(amount));
        }

        Ok(Self {
            customer_id,
            event_id,
            event_date,
            product,
            event_type,
            amount,
        })
    }
}

fn required<'a>(name: &'static str, value: &'a str, max: usize) -> Result<&'a str, RowError> {
    let value = value.trim();
    if value.is_empty() {
        return Err(RowError::Empty(name));
    }
    if value.len() > max {
        return Err(RowError::TooLong(name, max));
    }
    Ok(value)
}

fn code<'a>(name: &'static str, value: &'a str) -> Result<&'a str, RowError> {
    let value = required(name, value, 32)?;
    let valid = value.starts_with(|c: char| c.is_ascii_uppercase())
        && value
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_');
    if valid {
        Ok(value)
    } else {
        Err(RowError::BadCode(name, value.to_string()))
    }
}

/// Count, total and date range of one kind of event for one customer.
#[derive(Debug, Clone, PartialEq)]
pub struct EventStats {
    pub count: u64,
    pub sum: Decimal,
    pub first_date: NaiveDate,
    pub last_date: NaiveDate,
}

/// Everything a customer did in one month, keyed by `(product, event_type)`.
#[derive(Debug, Clone, PartialEq)]
pub struct CustomerAggregate {
    pub customer_id: String,
    pub events: BTreeMap<(Arc<str>, Arc<str>), EventStats>,
}

impl CustomerAggregate {
    pub fn new(customer_id: impl Into<String>) -> Self {
        Self {
            customer_id: customer_id.into(),
            events: BTreeMap::new(),
        }
    }

    /// Convenience for tests and the preview API.
    pub fn with(mut self, product: &str, event_type: &str, stats: EventStats) -> Self {
        self.events
            .insert((Arc::from(product), Arc::from(event_type)), stats);
        self
    }
}

/// Streaming fold of events into per-customer aggregates.
///
/// Memory grows with the number of customers, not the number of rows
/// (roughly 200 to 300 bytes per customer per event kind).
#[derive(Default)]
pub struct Aggregator {
    customers: HashMap<String, CustomerAggregate>,
    /// Product and event-type codes repeat millions of times; store each once.
    interned: HashMap<String, Arc<str>>,
    events_added: u64,
}

impl Aggregator {
    pub fn add(&mut self, event: &CustomerEvent<'_>) {
        let product = self.intern(event.product);
        let event_type = self.intern(event.event_type);

        // Look up first so the common case (existing customer) does not allocate.
        let customer = match self.customers.get_mut(event.customer_id) {
            Some(c) => c,
            None => self
                .customers
                .entry(event.customer_id.to_string())
                .or_insert_with(|| CustomerAggregate::new(event.customer_id)),
        };

        customer
            .events
            .entry((product, event_type))
            .and_modify(|s| {
                s.count += 1;
                s.sum += event.amount;
                s.first_date = s.first_date.min(event.event_date);
                s.last_date = s.last_date.max(event.event_date);
            })
            .or_insert(EventStats {
                count: 1,
                sum: event.amount,
                first_date: event.event_date,
                last_date: event.event_date,
            });
        self.events_added += 1;
    }

    fn intern(&mut self, s: &str) -> Arc<str> {
        if let Some(a) = self.interned.get(s) {
            return a.clone();
        }
        let a: Arc<str> = Arc::from(s);
        self.interned.insert(s.to_string(), a.clone());
        a
    }

    pub fn customer_count(&self) -> usize {
        self.customers.len()
    }

    pub fn events_added(&self) -> u64 {
        self.events_added
    }

    /// Aggregates sorted by customer id, so output files are deterministic.
    pub fn finish(self) -> Vec<CustomerAggregate> {
        let mut all: Vec<_> = self.customers.into_values().collect();
        all.sort_unstable_by(|a, b| a.customer_id.cmp(&b.customer_id));
        all
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    fn period() -> Period {
        Period::parse("202612").unwrap()
    }

    fn parse(row: &str) -> Result<CustomerEvent<'_>, RowError> {
        let fields: Vec<&str> = row.split(',').collect();
        CustomerEvent::parse(&fields, period())
    }

    #[test]
    fn parses_valid_row() {
        let e = parse("C001,E1,2026-12-03,CREDIT_CARD,PURCHASE,1500000.50").unwrap();
        assert_eq!(e.customer_id, "C001");
        assert_eq!(e.amount, dec!(1500000.50));
    }

    #[test]
    fn rejects_bad_rows_with_reason() {
        assert_eq!(
            parse("C001,E1,2026-12-03,CREDIT_CARD,PURCHASE").unwrap_err(),
            RowError::ColumnCount(5)
        );
        assert_eq!(
            parse(",E1,2026-12-03,CREDIT_CARD,PURCHASE,1").unwrap_err(),
            RowError::Empty("customer_id")
        );
        assert!(matches!(
            parse("C1,E1,2026-13-03,CREDIT_CARD,PURCHASE,1").unwrap_err(),
            RowError::BadDate(_)
        ));
        assert!(matches!(
            parse("C1,E1,2026-11-30,CREDIT_CARD,PURCHASE,1").unwrap_err(),
            RowError::OutsidePeriod(..)
        ));
        assert!(matches!(
            parse("C1,E1,2026-12-01,credit_card,PURCHASE,1").unwrap_err(),
            RowError::BadCode(..)
        ));
        assert!(matches!(
            parse("C1,E1,2026-12-01,CREDIT_CARD,PURCHASE,abc").unwrap_err(),
            RowError::BadAmount(_)
        ));
        assert!(matches!(
            parse("C1,E1,2026-12-01,CREDIT_CARD,PURCHASE,-5").unwrap_err(),
            RowError::NegativeAmount(_)
        ));
        assert!(matches!(
            parse("C1,E1,2026-12-01,CREDIT_CARD,PURCHASE,1.234").unwrap_err(),
            RowError::AmountScale(_)
        ));
    }

    #[test]
    fn aggregates_per_customer_and_event_kind() {
        let mut agg = Aggregator::default();
        for row in [
            "C2,E1,2026-12-05,CREDIT_CARD,PURCHASE,6000000.00",
            "C1,E2,2026-12-01,CREDIT_CARD,PURCHASE,100.10",
            "C2,E3,2026-12-02,CREDIT_CARD,PURCHASE,4000000.00",
            "C2,E4,2026-12-09,MORTGAGE,APPLICATION,850000000",
        ] {
            agg.add(&parse(row).unwrap());
        }
        assert_eq!(agg.events_added(), 4);
        assert_eq!(agg.customer_count(), 2);

        let all = agg.finish();
        assert_eq!(all[0].customer_id, "C1"); // sorted
        let c2 = &all[1];
        let cc = &c2.events[&(Arc::from("CREDIT_CARD"), Arc::from("PURCHASE"))];
        assert_eq!(cc.count, 2);
        assert_eq!(cc.sum, dec!(10000000.00)); // exact decimal arithmetic
        assert_eq!(cc.first_date.to_string(), "2026-12-02");
        assert_eq!(cc.last_date.to_string(), "2026-12-05");
        assert_eq!(c2.events.len(), 2);
    }
}
