//! A SIL intent whose queries read a window shifted back in time and a
//! window ratio (a sum conditional on a narrower trailing window), planned
//! by the Planner as one intent at production scale, installed on the data
//! plane and run: the shifted window and both windows of the ratio are read
//! from the tumbling-window chains the plan keeps (no query-time scan), and
//! every answer equals the exact answer over the raw rows.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use asap_executor::planner::ir::schema::{DataType, Field, Schema};
use asap_executor::planner::ir::{NonASAPOp, Operator};
use asap_planner::intent::{plan_intents, IntentPlanningMode, IntentPlanningOptions};
use asap_planner::{ExecutionTiming, PlanningModels, SqlCatalog};
use data_plane::intent::{BindMode, IntentLoop, IntentPlan, IntentSchedule, QueryStatus};
use data_plane::remote_write::{Label, Sample, TimeSeries};
use data_plane::{router, DataPlane};

/// The round's evaluation time.
const EVALUATION_MS: i64 = 3_600_000;

/// `now`: the rows per host in the last 100 s; `ago`: in the 100 s before
/// those; `ratio`: the share of the last 100 s's rows in its last 50 s,
/// times 2.
const INTENT: &str = "INTENT shifts EVERY 10s;
now: SELECT host, count(*) AS v FROM flows
    WHERE ts > $now - INTERVAL '100 seconds' GROUP BY host
    REQUIRE EXACT;
ago: SELECT host, count(*) AS v FROM flows
    WHERE ts > $now - INTERVAL '200 seconds' AND ts <= $now - INTERVAL '100 seconds' GROUP BY host
    REQUIRE EXACT;
ratio: SELECT host, sum(CASE WHEN ts > $now - INTERVAL '50 seconds' THEN 1.0 ELSE 0.0 END) * 2.0 / count(*) AS v FROM flows
    WHERE ts > $now - INTERVAL '100 seconds' GROUP BY host
    REQUIRE EXACT;";

/// `(ts, host, user, value)`.
fn table_schema() -> Schema {
    Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("host", DataType::Utf8, false),
            Field::plain("user", DataType::Utf8, false),
            Field::plain("value", DataType::Float64, false),
        ],
        0,
        vec![],
    )
}

/// `(host, user, ts)` of each row of `flows`: over the 5 minutes before
/// [`EVALUATION_MS`], host `h{i}` writes one row per user every `5 + i`
/// seconds, so the hosts' counts and ratios differ.
fn rows() -> Vec<(String, String, i64)> {
    let mut rows = Vec::new();
    for h in 0..4i64 {
        let every_ms = (5 + h) * 1_000;
        let mut ts = EVALUATION_MS - 300_000 + every_ms;
        while ts <= EVALUATION_MS {
            for u in 0..3 {
                rows.push((format!("h{h}"), format!("u{u}"), ts));
            }
            ts += every_ms;
        }
    }
    rows
}

/// Per host, the rows in `(T - from_ms, T - to_ms]` at [`EVALUATION_MS`].
fn counts(from_ms: i64, to_ms: i64) -> BTreeMap<String, f64> {
    let mut counts = BTreeMap::new();
    for (host, _, ts) in rows() {
        if EVALUATION_MS - from_ms < ts && ts <= EVALUATION_MS - to_ms {
            *counts.entry(host).or_insert(0.0) += 1.0;
        }
    }
    counts
}

/// The plan of [`INTENT`] at production scale, so that keeping chains pays.
async fn planned() -> IntentPlan {
    let catalog = SqlCatalog::new().with_table("flows", table_schema());
    let data = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 100_000.0}},
        "sources": {
            "flows": {"distinct_values_per_label": {"host": 300, "user": 1000}, "rows_held": 1_000_000_000u64},
        },
    }))
    .unwrap();
    let inputs = common::inputs(true);
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(&inputs.deployment_capabilities)
        .with_cost_inputs(&inputs.cost_inputs);
    let intents = asap_frontend_sil::parse_intents(INTENT).unwrap();
    let options = IntentPlanningOptions {
        mode: IntentPlanningMode::IntentFull,
        ..IntentPlanningOptions::default()
    };
    let (plan, _) = plan_intents(&intents, &catalog, &data, models, &options)
        .await
        .unwrap();
    serde_json::from_value(serde_json::to_value(&plan).unwrap()).unwrap()
}

/// Whether `query_id`'s plan root reads a table `Scan` at query time.
fn scans_at_query_time(plan: &IntentPlan, query_id: &str) -> bool {
    let dag = &plan.plan.dag;
    let query = plan
        .intent_rounds
        .iter()
        .flat_map(|round| &round.queries)
        .find(|q| q.query_id == query_id)
        .unwrap();
    let mut pending = vec![dag.roots[query.query_index]];
    let mut seen = BTreeSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        pending.extend(
            dag.edges
                .iter()
                .filter(|e| e.consumer == id)
                .map(|e| e.producer),
        );
    }
    dag.nodes.iter().any(|n| {
        seen.contains(&n.id)
            && matches!(n.payload, Operator::NonASAP(NonASAPOp::Scan { .. }))
            && n.output_state.timing == ExecutionTiming::QueryTime
    })
}

/// Writes [`rows`] by Remote Write in time order (each row a sample of
/// `{__name__="flows", host, user}`), closes them at [`EVALUATION_MS`], and
/// waits until the ingest shards have taken them.
async fn install(plan: &IntentPlan) -> Arc<DataPlane> {
    let state = Arc::new(
        DataPlane::with_options(
            serde_json::to_string(&plan.plan).unwrap(),
            "http://127.0.0.1:1".into(),
            data_plane::engine::EngineOptions {
                no_forward: true,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let app = router(state.clone());
    let mut by_time: BTreeMap<i64, Vec<TimeSeries>> = BTreeMap::new();
    for (host, user, ts) in rows() {
        let labels = [("__name__", "flows"), ("host", &host), ("user", &user)]
            .iter()
            .map(|(name, value)| Label {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect();
        by_time.entry(ts).or_default().push(TimeSeries {
            labels,
            samples: vec![Sample {
                timestamp: ts,
                value: 1.0,
            }],
        });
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
    state
}

/// The shifted window and the window ratio read kept chains, and the data
/// plane answers each query exactly.
#[tokio::test(flavor = "multi_thread")]
async fn shifted_windows_and_window_ratios_answer_exactly_from_kept_chains() {
    let plan = planned().await;
    for query_id in ["now", "ago", "ratio"] {
        assert!(
            !scans_at_query_time(&plan, query_id),
            "{query_id} scans raw rows at query time"
        );
    }
    let state = install(&plan).await;
    let schedule = IntentSchedule::per_clock_from_intent_plan(&plan, "shifts")
        .unwrap()
        .remove(0);
    let intent =
        IntentLoop::new(schedule, BindMode::ParameterSlot, Duration::from_secs(30)).unwrap();
    let round = intent.run_round(&state.engine, 0, EVALUATION_MS).await;
    let recent = counts(50_000, 0);
    let window = counts(100_000, 0);
    let ratio: BTreeMap<String, f64> = window
        .iter()
        .map(|(host, n)| {
            (
                host.clone(),
                recent.get(host).copied().unwrap_or(0.0) * 2.0 / n,
            )
        })
        .collect();
    for (query_id, exact) in [
        ("now", window.clone()),
        ("ago", counts(200_000, 100_000)),
        ("ratio", ratio),
    ] {
        let record = round
            .queries
            .iter()
            .find(|q| q.query_id == query_id)
            .unwrap();
        assert_eq!(record.status, QueryStatus::Answered, "{record:?}");
        let answered: BTreeMap<String, f64> = record
            .answer
            .iter()
            .map(|row| (row.labels["host"].clone(), row.value))
            .collect();
        assert_eq!(
            answered.keys().collect::<Vec<_>>(),
            exact.keys().collect::<Vec<_>>(),
            "{query_id}: {answered:?} vs {exact:?}"
        );
        for (host, value) in &exact {
            assert!(
                (answered[host] - value).abs() <= 1e-9 * value.abs().max(1.0),
                "{query_id} {host}: {} vs exact {value}",
                answered[host]
            );
        }
    }
    state.engine.stop();
}
