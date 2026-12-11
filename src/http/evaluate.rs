//! `POST /api/evaluate`: dry-run one customer against the active rules (or a
//! specific rule version) without storing anything. Lets rule authors test a
//! new version before activating it, and gives a simple endpoint to load test.

use axum::{
    Json,
    extract::{Query, State},
};
use chrono::NaiveDate;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{
    domain::{
        customer::{Aggregator, CustomerEvent},
        evaluation::{BenefitGrant, RuleSet, RuleSource},
        period::Period,
    },
    error::{AppError, AppResult},
    infra::rule_store,
    state::AppState,
};

#[derive(Deserialize)]
pub struct PreviewRequest {
    pub customer_id: String,
    /// `YYYY-MM`
    pub period: String,
    pub events: Vec<PreviewEvent>,
}

#[derive(Deserialize)]
pub struct PreviewEvent {
    #[serde(default)]
    pub event_id: Option<String>,
    pub event_date: NaiveDate,
    pub product: String,
    pub event_type: String,
    pub amount: Decimal,
}

#[derive(Deserialize)]
pub struct PreviewQuery {
    /// Evaluate only this rule...
    pub rule: Option<String>,
    /// ...at this version (default: its active version).
    pub version: Option<i32>,
}

#[derive(Serialize)]
pub struct PreviewResponse {
    pub customer_id: String,
    pub period: String,
    pub rules_evaluated: Vec<String>,
    pub benefits: Vec<BenefitGrant>,
}

pub async fn preview(
    State(state): State<AppState>,
    Query(query): Query<PreviewQuery>,
    Json(req): Json<PreviewRequest>,
) -> AppResult<Json<PreviewResponse>> {
    let period = Period::parse(&req.period).map_err(|e| AppError::BadRequest(e.to_string()))?;
    if req.events.len() > 10_000 {
        return Err(AppError::BadRequest(
            "at most 10,000 events per preview".into(),
        ));
    }

    // Same validation and aggregation as the batch path.
    let mut aggregator = Aggregator::default();
    for (i, e) in req.events.iter().enumerate() {
        let date = e.event_date.to_string();
        let amount = e.amount.to_string();
        let event_id = e.event_id.clone().unwrap_or_else(|| format!("preview-{i}"));
        let fields = [
            req.customer_id.as_str(),
            event_id.as_str(),
            date.as_str(),
            e.product.as_str(),
            e.event_type.as_str(),
            amount.as_str(),
        ];
        let event = CustomerEvent::parse(&fields, period)
            .map_err(|err| AppError::BadRequest(format!("events[{i}]: {err}")))?;
        aggregator.add(&event);
    }
    let aggregate = aggregator
        .finish()
        .pop()
        .unwrap_or_else(|| crate::domain::customer::CustomerAggregate::new(req.customer_id.trim()));

    let rules = match query.rule {
        None => state.active_rules.get().await?,
        Some(code) => {
            let rule = rule_store::find(&state.db, &code)
                .await?
                .ok_or_else(|| AppError::NotFound(format!("rule {code} not found")))?;
            let version = query.version.or(rule.active_version).ok_or_else(|| {
                AppError::BadRequest(format!("rule {code} has no active version; pass ?version="))
            })?;
            let v = rule_store::version(&state.db, rule.id, version)
                .await?
                .ok_or_else(|| {
                    AppError::NotFound(format!("rule {code} has no version {version}"))
                })?;
            RuleSet::compile([RuleSource {
                rule_id: rule.id,
                code: &rule.code,
                version: v.version,
                decision_json: &v.decision_json,
            }])
            .map_err(anyhow::Error::from)?
        }
    };

    let benefits = rules
        .evaluate(&aggregate, period)
        .map_err(anyhow::Error::from)?;
    Ok(Json(PreviewResponse {
        customer_id: aggregate.customer_id,
        period: period.to_string(),
        rules_evaluated: rules
            .versions()
            .into_iter()
            .map(|(_, code, v)| format!("{code}@v{v}"))
            .collect(),
        benefits,
    }))
}
