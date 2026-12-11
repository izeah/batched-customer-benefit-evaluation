//! Turning a customer's month into benefits with Zen Engine.
//!
//! ## The rule contract
//!
//! Every benefit rule is a Zen decision (JDM JSON). It receives the context
//! built by [`build_context`]:
//!
//! ```json
//! {
//!   "customerId": "C0000001",
//!   "period": { "year": 2026, "month": 12, "key": "2026-12" },
//!   "events": {
//!     "CREDIT_CARD": { "PURCHASE":    { "count": 14, "sum": 12500000.00, "firstDate": "2026-12-01", "lastDate": "2026-12-30" } },
//!     "MORTGAGE":    { "APPLICATION": { "count": 1,  "sum": 850000000,   "firstDate": "2026-12-09", "lastDate": "2026-12-09" } }
//!   }
//! }
//! ```
//!
//! and must return an object with a boolean `eligible`. When `eligible` is
//! true, every other field of the result becomes the benefit payload sent to
//! Core Banking. Numbers in the payload are written as decimal strings so no
//! precision is lost on the way (`"cashbackAmount": "125000.00"`).

use std::sync::Arc;

use serde::Serialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use zen_engine::{Decision, DecisionEngine, model::DecisionContent};
use zen_expression::variable::{Variable, VariableMap};

use super::{
    customer::{CustomerAggregate, EventStats},
    period::Period,
};

#[derive(Debug, thiserror::Error)]
pub enum RuleError {
    #[error("decision is not valid JDM JSON: {0}")]
    InvalidJson(String),
    #[error("decision failed to compile: {0}")]
    Compile(String),
    #[error("decision does not follow the benefit contract: {0}")]
    Contract(String),
}

#[derive(Debug, thiserror::Error)]
#[error("rule {rule_code} v{rule_version} failed for customer {customer_id}: {message}")]
pub struct EvaluationError {
    pub rule_code: String,
    pub rule_version: i32,
    pub customer_id: String,
    pub message: String,
}

/// One benefit granted to one customer by one rule version.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct BenefitGrant {
    pub customer_id: String,
    pub rule_id: i64,
    pub rule_code: String,
    pub rule_version: i32,
    pub payload: Value,
}

/// A rule version ready to run.
pub struct CompiledRule {
    pub rule_id: i64,
    pub code: String,
    pub version: i32,
    decision: Decision,
}

/// The set of active rule versions for one batch. Compiled once, shared
/// read-only by all evaluation threads (`Decision` is `Send + Sync`).
#[derive(Clone, Default)]
pub struct RuleSet {
    rules: Arc<Vec<CompiledRule>>,
}

/// Input for [`RuleSet::compile`].
pub struct RuleSource<'a> {
    pub rule_id: i64,
    pub code: &'a str,
    pub version: i32,
    pub decision_json: &'a str,
}

impl RuleSet {
    pub fn compile<'a>(
        sources: impl IntoIterator<Item = RuleSource<'a>>,
    ) -> Result<Self, RuleError> {
        let rules = sources
            .into_iter()
            .map(|s| {
                Ok(CompiledRule {
                    rule_id: s.rule_id,
                    code: s.code.to_string(),
                    version: s.version,
                    decision: compile_decision(s.decision_json)?,
                })
            })
            .collect::<Result<Vec<_>, RuleError>>()?;
        Ok(Self {
            rules: Arc::new(rules),
        })
    }

    pub fn len(&self) -> usize {
        self.rules.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// `(code, version)` of every rule, recorded on the batch for audit.
    pub fn versions(&self) -> Vec<(i64, String, i32)> {
        self.rules
            .iter()
            .map(|r| (r.rule_id, r.code.clone(), r.version))
            .collect()
    }

    /// Evaluate one customer against every rule (blocking, CPU only).
    pub fn evaluate(
        &self,
        aggregate: &CustomerAggregate,
        period: Period,
    ) -> Result<Vec<BenefitGrant>, EvaluationError> {
        let mut grants = Vec::new();
        // Build the input once; each rule gets its own deep copy so one
        // decision can never see changes made by another.
        let context = build_context(aggregate, period);
        for rule in self.rules.iter() {
            let result = run_decision(&rule.decision, context.deep_clone()).map_err(|message| {
                EvaluationError {
                    rule_code: rule.code.clone(),
                    rule_version: rule.version,
                    customer_id: aggregate.customer_id.clone(),
                    message,
                }
            })?;
            if let Some(payload) = result {
                grants.push(BenefitGrant {
                    customer_id: aggregate.customer_id.clone(),
                    rule_id: rule.rule_id,
                    rule_code: rule.code.clone(),
                    rule_version: rule.version,
                    payload,
                });
            }
        }
        Ok(grants)
    }

    /// Evaluate many customers on `workers` OS threads. Order of the output
    /// follows the order of the input, so results are deterministic.
    ///
    /// Plain threads (not Tokio tasks) because this is pure CPU work; it is
    /// called from `spawn_blocking` so the async runtime keeps serving HTTP.
    pub fn evaluate_all(
        &self,
        aggregates: &[CustomerAggregate],
        period: Period,
        workers: usize,
    ) -> Result<Vec<BenefitGrant>, EvaluationError> {
        if aggregates.is_empty() {
            return Ok(Vec::new());
        }
        let workers = workers.clamp(1, aggregates.len());
        let chunk_size = aggregates.len().div_ceil(workers);

        std::thread::scope(|scope| {
            let handles: Vec<_> = aggregates
                .chunks(chunk_size)
                .map(|chunk| {
                    scope.spawn(move || {
                        let mut out = Vec::new();
                        for aggregate in chunk {
                            out.extend(self.evaluate(aggregate, period)?);
                        }
                        Ok::<_, EvaluationError>(out)
                    })
                })
                .collect();

            let mut all = Vec::new();
            for handle in handles {
                all.extend(handle.join().expect("evaluation thread panicked")?);
            }
            Ok(all)
        })
    }
}

/// Parse and compile a JDM decision.
pub fn compile_decision(decision_json: &str) -> Result<Decision, RuleError> {
    let content: DecisionContent =
        serde_json::from_str(decision_json).map_err(|e| RuleError::InvalidJson(e.to_string()))?;
    let mut decision = DecisionEngine::default()
        .create_decision(content.into())
        .map_err(|e| RuleError::Compile(e.to_string()))?;
    decision
        .validate()
        .map_err(|e| RuleError::Compile(e.to_string()))?;
    decision.compile();
    Ok(decision)
}

/// Check a decision before it is stored: it must compile and return a boolean
/// `eligible` for a range of sample customers (no activity, heavy card
/// spender, December mortgage applicant).
pub fn validate_decision(decision_json: &str) -> Result<(), RuleError> {
    let decision = compile_decision(decision_json)?;
    let period = Period {
        year: 2026,
        month: 12,
    };
    let day = |d| chrono::NaiveDate::from_ymd_opt(2026, 12, d).expect("valid date");
    let stats = |count, sum: i64| EventStats {
        count,
        sum: sum.into(),
        first_date: day(1),
        last_date: day(28),
    };
    let samples = [
        CustomerAggregate::new("SAMPLE-EMPTY"),
        CustomerAggregate::new("SAMPLE-CARD").with(
            "CREDIT_CARD",
            "PURCHASE",
            stats(20, 25_000_000),
        ),
        CustomerAggregate::new("SAMPLE-MORTGAGE").with(
            "MORTGAGE",
            "APPLICATION",
            stats(1, 900_000_000),
        ),
    ];
    for sample in &samples {
        run_decision(&decision, build_context(sample, period))
            .map_err(|e| RuleError::Contract(format!("{}: {e}", sample.customer_id)))?;
    }
    Ok(())
}

/// Evaluate and apply the contract. `Ok(None)` means "not eligible".
fn run_decision(decision: &Decision, context: Variable) -> Result<Option<Value>, String> {
    // Zen's evaluate is async in signature but does no I/O for table and
    // expression nodes, so driving it to completion on this thread is cheap.
    let response =
        futures::executor::block_on(decision.evaluate(context)).map_err(|e| e.to_string())?;
    interpret(&response.result)
}

fn interpret(result: &Variable) -> Result<Option<Value>, String> {
    let Some(object) = result.as_object() else {
        return Err(format!(
            "result must be an object, got {}",
            result.type_name()
        ));
    };
    let object = object.borrow();
    let eligible = object
        .get_str("eligible")
        .and_then(Variable::as_bool)
        .ok_or("result must contain a boolean `eligible`")?;
    if !eligible {
        return Ok(None);
    }
    let mut payload = Map::new();
    for (key, value) in object.iter() {
        if &**key != "eligible" && !matches!(value, Variable::Null) {
            payload.insert(key.to_string(), to_json(value));
        }
    }
    Ok(Some(Value::Object(payload)))
}

/// Variable -> JSON, with numbers as exact decimal strings.
fn to_json(v: &Variable) -> Value {
    match v {
        Variable::Number(n) => Value::String(n.normalize().to_string()),
        Variable::Array(items) => Value::Array(items.borrow().iter().map(to_json).collect()),
        Variable::Object(map) => Value::Object(
            map.borrow()
                .iter()
                .map(|(k, v)| (k.to_string(), to_json(v)))
                .collect(),
        ),
        other => other.to_value(),
    }
}

/// Build the rule input for one customer. Numbers stay `Decimal` end to end,
/// so `10000000.00` is exactly ten million when the rule compares it.
pub fn build_context(aggregate: &CustomerAggregate, period: Period) -> Variable {
    let mut events = VariableMap::new();
    for ((product, event_type), stats) in &aggregate.events {
        let mut s = VariableMap::new();
        s.insert_str("count", Variable::Number(stats.count.into()));
        s.insert_str("sum", Variable::Number(stats.sum));
        s.insert_str(
            "firstDate",
            Variable::String(stats.first_date.to_string().as_str().into()),
        );
        s.insert_str(
            "lastDate",
            Variable::String(stats.last_date.to_string().as_str().into()),
        );

        let entry = events
            .entry(product.as_ref().into())
            .or_insert_with(Variable::empty_object);
        if let Some(by_type) = entry.as_object() {
            by_type
                .borrow_mut()
                .insert_str(event_type, Variable::from_object(s));
        }
    }

    let mut period_map = VariableMap::new();
    period_map.insert_str("year", Variable::Number(period.year.into()));
    period_map.insert_str("month", Variable::Number(period.month.into()));
    period_map.insert_str("key", Variable::String(period.to_string().as_str().into()));

    let mut root = VariableMap::new();
    root.insert_str(
        "customerId",
        Variable::String(aggregate.customer_id.as_str().into()),
    );
    root.insert_str("period", Variable::from_object(period_map));
    root.insert_str("events", Variable::from_object(events));
    Variable::from_object(root)
}

/// Canonical form of a JSON document (sorted keys, no whitespace), used for
/// checksums and the audit hash chain.
pub fn canonical_json(value: &Value) -> String {
    // serde_json's default `Map` is a BTreeMap, so keys are already sorted.
    serde_json::to_string(value).expect("JSON values always serialize")
}

pub fn sha256_hex(bytes: impl AsRef<[u8]>) -> String {
    hex::encode(Sha256::digest(bytes.as_ref()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;
    use rust_decimal_macros::dec;

    const CASHBACK: &str = include_str!("../../rules/CC_CASHBACK.json");
    const MORTGAGE: &str = include_str!("../../rules/MORTGAGE_DEC_RATE.json");

    fn rules() -> RuleSet {
        RuleSet::compile([
            RuleSource {
                rule_id: 1,
                code: "CC_CASHBACK",
                version: 1,
                decision_json: CASHBACK,
            },
            RuleSource {
                rule_id: 2,
                code: "MORTGAGE_DEC_RATE",
                version: 1,
                decision_json: MORTGAGE,
            },
        ])
        .unwrap()
    }

    fn stats(count: u64, sum: rust_decimal::Decimal) -> EventStats {
        let d = NaiveDate::from_ymd_opt(2026, 12, 10).unwrap();
        EventStats {
            count,
            sum,
            first_date: d,
            last_date: d,
        }
    }

    fn december() -> Period {
        Period {
            year: 2026,
            month: 12,
        }
    }

    #[test]
    fn seed_rules_pass_contract_validation() {
        validate_decision(CASHBACK).unwrap();
        validate_decision(MORTGAGE).unwrap();
    }

    #[test]
    fn cashback_boundary_is_inclusive_and_exact() {
        let rules = rules();
        let just_below =
            CustomerAggregate::new("A").with("CREDIT_CARD", "PURCHASE", stats(3, dec!(9999999.99)));
        let exactly = CustomerAggregate::new("B").with(
            "CREDIT_CARD",
            "PURCHASE",
            stats(3, dec!(10000000.00)),
        );
        assert!(rules.evaluate(&just_below, december()).unwrap().is_empty());

        let grants = rules.evaluate(&exactly, december()).unwrap();
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].rule_code, "CC_CASHBACK");
        assert_eq!(grants[0].payload["cashbackAmount"], "100000");
        assert_eq!(grants[0].payload["currency"], "IDR");
    }

    #[test]
    fn cashback_is_capped() {
        let whale = CustomerAggregate::new("W").with(
            "CREDIT_CARD",
            "PURCHASE",
            stats(9, dec!(987654321.55)),
        );
        let grants = rules().evaluate(&whale, december()).unwrap();
        assert_eq!(grants[0].payload["cashbackAmount"], "500000");
    }

    #[test]
    fn mortgage_discount_only_in_december() {
        let applicant =
            CustomerAggregate::new("M").with("MORTGAGE", "APPLICATION", stats(1, dec!(850000000)));
        let dec_grants = rules().evaluate(&applicant, december()).unwrap();
        assert_eq!(dec_grants.len(), 1);
        assert_eq!(
            dec_grants[0].payload["benefitType"],
            "MORTGAGE_RATE_DISCOUNT"
        );
        assert_eq!(dec_grants[0].payload["rateDiscountPct"], "0.5");

        let november = Period {
            year: 2026,
            month: 11,
        };
        assert!(rules().evaluate(&applicant, november).unwrap().is_empty());
    }

    #[test]
    fn customer_can_receive_both_benefits() {
        let both = CustomerAggregate::new("X")
            .with("CREDIT_CARD", "PURCHASE", stats(5, dec!(12000000)))
            .with("MORTGAGE", "APPLICATION", stats(1, dec!(500000000)));
        let codes: Vec<_> = rules()
            .evaluate(&both, december())
            .unwrap()
            .into_iter()
            .map(|g| g.rule_code)
            .collect();
        assert_eq!(codes, ["CC_CASHBACK", "MORTGAGE_DEC_RATE"]);
    }

    #[test]
    fn parallel_evaluation_matches_sequential() {
        let rules = rules();
        let customers: Vec<_> = (0..1000)
            .map(|i| {
                CustomerAggregate::new(format!("C{i:05}")).with(
                    "CREDIT_CARD",
                    "PURCHASE",
                    stats(1, rust_decimal::Decimal::from(i * 20_000)),
                )
            })
            .collect();
        let sequential: Vec<_> = customers
            .iter()
            .flat_map(|c| rules.evaluate(c, december()).unwrap())
            .collect();
        let parallel = rules.evaluate_all(&customers, december(), 4).unwrap();
        assert_eq!(sequential, parallel);
        assert_eq!(parallel.len(), 500); // i * 20,000 >= 10,000,000 for i >= 500
    }

    #[test]
    fn rejects_decisions_that_break_the_contract() {
        let no_eligible = CASHBACK.replace("\"field\": \"eligible\"", "\"field\": \"isEligible\"");
        assert!(matches!(
            validate_decision(&no_eligible),
            Err(RuleError::Contract(_))
        ));
        assert!(matches!(
            validate_decision("{not json"),
            Err(RuleError::InvalidJson(_))
        ));
    }

    #[test]
    fn canonical_json_sorts_keys() {
        let v: Value = serde_json::from_str(r#"{"b":1,"a":{"d":2,"c":3}}"#).unwrap();
        assert_eq!(canonical_json(&v), r#"{"a":{"c":3,"d":2},"b":1}"#);
    }
}
