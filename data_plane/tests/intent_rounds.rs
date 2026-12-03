//! The intent round loop over a real installed plan, from the planner's
//! intent output: an upstream query's answer binds a downstream query
//! planned grouped by the bound label, and the downstream answer is the
//! engine's grouped answer filtered by the values the upstream issued.

mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use asap_planner::PlanningWorkload;
use control_plane::plan_workload;
use data_plane::engine::EngineOptions;
use data_plane::intent::{
    BindMode, IntentLoop, IntentPlan, IntentSchedule, QueryRunner, QueryStatus, VALUE_COLUMN,
};
use data_plane::remote_write::{Label, Sample, TimeSeries};
use data_plane::{router, DataPlane};

/// The evaluation time of the round.
const EVALUATION_MS: i64 = 3_600_000;

/// The upstream: the region with the largest 100 s sum.
const UPSTREAM: &str = "topk(1, sum by (region) (sum_over_time(data[100s])))";
/// The downstream, planned grouped by the bound label `region`.
const DOWNSTREAM: &str = "sum by (region, service) (sum_over_time(data[100s]))";

/// `queries` every 10 s, exact, over six series of `data`, planned jointly.
fn workload(queries: &[&str]) -> PlanningWorkload {
    let entries: Vec<String> = queries
        .iter()
        .map(|query| {
            format!(
                r#"{{"query": {query:?}, "demand": {{"fixed_interval_at": {{"interval": 10000, "evaluation_phase": 0}}}},
                  "requirements": {{}},
                  "predictability": {{"predictable": {{"known_at": null}}}}}}"#
            )
        })
        .collect();
    serde_json::from_str(&format!(
        r#"{{"query_workload": {{"language": "promql", "repeating_queries": [{}]}},
            "data_workload": {{"arrival": {{"ingesting": {{"rows_per_second": 0.6}}}},
              "sources": {{"data": {{"series_count": 6, "sample_interval": 10000,
                "metric_type": "gauge", "column_signs": {{"value": "non_negative"}}}}}}}}}}"#,
        entries.join(",")
    ))
    .unwrap()
}

/// Six series (region east/west x service api/web/db), one sample every
/// 10 s over the two minutes before `EVALUATION_MS`; west's are larger.
fn series() -> Vec<TimeSeries> {
    let mut all = Vec::new();
    for (s, (region, service)) in [
        ("east", "api"),
        ("east", "web"),
        ("east", "db"),
        ("west", "api"),
        ("west", "web"),
        ("west", "db"),
    ]
    .into_iter()
    .enumerate()
    {
        let labels = [
            ("__name__", "data"),
            ("region", region),
            ("service", service),
        ]
        .iter()
        .map(|(name, value)| Label {
            name: name.to_string(),
            value: value.to_string(),
        })
        .collect();
        let samples = (0..12)
            .map(|step| Sample {
                timestamp: EVALUATION_MS - 120_000 + 5_000 + step * 10_000,
                value: (s as f64 + 1.0) * 10.0 + step as f64,
            })
            .collect();
        all.push(TimeSeries { labels, samples });
    }
    all
}

/// One round over the installed plan: the downstream query is answered
/// for the region the upstream picked (west) only, and equals the engine's
/// grouped answer filtered by that binding.
#[tokio::test]
async fn round_over_installed_plan_filters_by_upstream_answer() {
    let mut inputs = common::inputs(false);
    inputs.ignore_accuracy_guarantees = true;
    let plan = plan_workload(&workload(&[UPSTREAM, DOWNSTREAM]), &inputs)
        .unwrap_or_else(|e| panic!("{e}"))
        .0;
    let state = Arc::new(
        DataPlane::with_options(
            serde_json::to_string(&plan).unwrap(),
            "http://127.0.0.1:1".into(),
            EngineOptions {
                no_forward: true,
                ..EngineOptions::default()
            },
        )
        .unwrap(),
    );
    let app = router(state.clone());
    // One request per sample time, in time order, as a paced feeder sends.
    let mut by_time: BTreeMap<i64, Vec<TimeSeries>> = BTreeMap::new();
    for series in series() {
        for sample in &series.samples {
            by_time
                .entry(sample.timestamp)
                .or_default()
                .push(TimeSeries {
                    labels: series.labels.clone(),
                    samples: vec![sample.clone()],
                });
        }
    }
    for timeseries in by_time.into_values() {
        common::remote_write(&app, timeseries).await;
    }
    for _ in 0..1000 {
        if state.engine.queued_samples() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    common::barrier(&app, EVALUATION_MS).await;

    // The planner's intent output (SIL contract, final schema v1) over
    // this plan: q2 reads $R, bound to q1's `region` column (position 1 of
    // `topk`'s output: the value, then `region`).
    let index = |text: &str| {
        plan.query_texts
            .iter()
            .position(|q| q.trim() == text)
            .unwrap()
    };
    let intent_plan: IntentPlan = serde_json::from_value(serde_json::json!({
        "planning_mode": "intent_full",
        "plan": plan,
        "lightcone_query_indices": [],
        "intent_rounds": [{
            "intent_name": "triage",
            "round_interval_ms": 10_000,
            "round_phase_ms": 0,
            "queries": [
                {"query_id": "q1", "query_index": index(UPSTREAM),
                 "plan_root": plan.dag.roots[index(UPSTREAM)],
                 "output_variables": [null, "R"], "depends_on": [], "bind_slots": [],
                 "rate": 1.0, "planned_rate": 1.0, "when_condition": null,
                 "skip_if_empty": false, "accuracy": null, "max_latency_ms": null},
                {"query_id": "q2", "query_index": index(DOWNSTREAM),
                 "plan_root": plan.dag.roots[index(DOWNSTREAM)],
                 "output_variables": [null, null, null],
                 "depends_on": [{"variable": "R", "upstream_query_id": "q1", "output_position": 1}],
                 "bind_slots": [{"variable": "R", "position": "in_list", "planned_value_count": 1,
                                 "placeholder_values": [{"Utf8": "__sil_R_0"}], "plan_node_ids": []}],
                 "rate": 1.0, "planned_rate": 1.0, "when_condition": null,
                 "skip_if_empty": true, "accuracy": null, "max_latency_ms": null}
            ],
            "group_latency_ms": [{"query_ids": ["q1", "q2"], "max_latency_ms": 60_000.0}]
        }]
    }))
    .unwrap();
    let schedule = IntentSchedule::from_intent_plan(&intent_plan, "triage").unwrap();
    assert_eq!(schedule.queries[0].query, UPSTREAM);
    assert_eq!(schedule.queries[1].depends_on[0].output_column, "region");
    assert_eq!(schedule.queries[1].bind_slots[0].column, "region");
    assert!(IntentSchedule::from_intent_plan(&intent_plan, "other").is_err());
    // A lightcone query of the planner's is never issued: a round that
    // lists one is refused.
    let mut with_lightcone = intent_plan.clone();
    with_lightcone.lightcone_query_indices = vec![index(UPSTREAM)];
    let error = IntentSchedule::from_intent_plan(&with_lightcone, "triage").unwrap_err();
    assert!(error.to_string().contains("lightcone"), "{error}");
    let intent = IntentLoop::new(
        schedule,
        BindMode::FilterGroupedResult,
        Duration::from_secs(30),
    )
    .unwrap();
    let round = intent.run_round(&state.engine, 0, EVALUATION_MS).await;
    let q1 = &round.queries[0];
    let q2 = &round.queries[1];
    assert_eq!(q1.status, QueryStatus::Answered, "{q1:?}");
    assert_eq!(q2.status, QueryStatus::Answered, "{q2:?}");
    assert_eq!(
        q2.bindings["R"].iter().collect::<Vec<_>>(),
        ["west"],
        "{q1:?}"
    );
    let grouped = state
        .engine
        .answer(DOWNSTREAM, EVALUATION_MS)
        .await
        .unwrap();
    assert_eq!(grouped.len(), 6, "{grouped:?}");
    let mut expected: Vec<(String, f64)> = grouped
        .iter()
        .filter(|s| s.labels["region"] == "west")
        .map(|s| (s.labels["service"].clone(), s.value))
        .collect();
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    let mut answered: Vec<(String, f64)> = q2
        .answer
        .iter()
        .map(|row| (row.labels["service"].clone(), row.value))
        .collect();
    answered.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(answered, expected);
    assert!(q1.latency_ms.is_some() && q2.latency_ms.is_some());
    assert!(round.groups[0].complete && round.groups[0].met);

    // Position 0 of `topk`'s output is its value column.
    let mut by_value = intent_plan.clone();
    by_value.intent_rounds[0].queries[1].depends_on[0].output_position = 0;
    let schedule = IntentSchedule::from_intent_plan(&by_value, "triage").unwrap();
    assert_eq!(
        schedule.queries[1].depends_on[0].output_column,
        VALUE_COLUMN
    );
}
