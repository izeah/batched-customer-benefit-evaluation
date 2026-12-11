//! Day 1 smoke test: proves Zen Engine compiles and evaluates a decision table
//! in our toolchain. The real rules (and loading them from OceanBase) come on
//! Day 3; this only de-risks the dependency early.

use serde_json::json;
use zen_engine::{DecisionEngine, model::DecisionContent};

/// "Credit card spend of at least 10 million in a month earns cashback."
fn credit_card_cashback_decision() -> DecisionContent {
    serde_json::from_value(json!({
        "nodes": [
            { "id": "in", "name": "Request", "type": "inputNode", "content": {} },
            { "id": "dt", "name": "Credit card cashback", "type": "decisionTableNode", "content": {
                "hitPolicy": "first",
                "inputs": [
                    { "id": "spend", "name": "Monthly credit card spend", "field": "creditCardSpend" }
                ],
                "outputs": [
                    { "id": "eligible", "name": "Eligible", "field": "eligible" }
                ],
                "rules": [
                    { "_id": "r1", "spend": ">= 10000000", "eligible": "true" },
                    { "_id": "r2", "spend": "",            "eligible": "false" }
                ]
            } },
            { "id": "out", "name": "Response", "type": "outputNode", "content": {} }
        ],
        "edges": [
            { "id": "e1", "sourceId": "in", "targetId": "dt" },
            { "id": "e2", "sourceId": "dt", "targetId": "out" }
        ]
    }))
    .expect("valid decision JSON")
}

#[tokio::test]
async fn cashback_threshold_is_inclusive() {
    let engine = DecisionEngine::default();
    let decision = engine
        .create_decision(credit_card_cashback_decision().into())
        .expect("decision compiles");

    for (spend, expected) in [(9_999_999, false), (10_000_000, true), (25_000_000, true)] {
        let response = decision
            .evaluate(json!({ "creditCardSpend": spend }).into())
            .await
            .expect("evaluation succeeds");
        let result = serde_json::to_value(&response.result).unwrap();
        assert_eq!(result["eligible"], json!(expected), "spend = {spend}");
    }
}
