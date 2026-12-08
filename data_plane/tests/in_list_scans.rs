//! Raw scans filtered by `IN` lists answer exactly, whatever applies the
//! filter: the store selects series or field values it recognizes
//! (`label_selection`), the executor applies every predicate to the rows it
//! returns. Every filter is compared with a filter over the written rows,
//! for each layout of the table (a series per label set, or a series key
//! with the other columns as fields), with the store's selection on and
//! off, for lists in the query and lists bound when it runs.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use asap_executor::planner::ir::schema::{DataType, Field, Schema};
use asap_planner::intent::{plan_intents, IntentPlanningMode, IntentPlanningOptions};
use asap_planner::{PlanningModels, SqlCatalog};
use data_plane::engine::EngineOptions;
use data_plane::intent::{
    BindMode, IntentLoop, IntentPlan, IntentSchedule, QueryRunner, QueryStatus,
};
use data_plane::placeholders::{SlotBinding, SlotPosition};
use data_plane::remote_write::{Label, Sample, TimeSeries};
use data_plane::{router, DataPlane};

const EVALUATION_MS: i64 = 3_600_000;

/// `(host, user, ts, value)`; `""` is a label the row does not have.
type Row = (&'static str, &'static str, i64, f64);

/// Rows of five hosts and four users every 10 s over two minutes, among
/// them rows without a host and rows without a user.
fn rows() -> Vec<Row> {
    let hosts = ["h0", "h1", "h2", "", "H0"];
    let users = ["u0", "u1", "", "u3"];
    let mut rows = Vec::new();
    for step in 0..12 {
        for (h, host) in hosts.iter().enumerate() {
            for (u, user) in users.iter().enumerate() {
                // Some pairs skip steps, so the counts differ.
                if (step + h * u) % (1 + (h + u) % 3) != 0 {
                    continue;
                }
                let ts = EVALUATION_MS - 115_000 + step as i64 * 10_000;
                rows.push((*host, *user, ts, (h * 10 + u) as f64));
            }
        }
    }
    rows
}

/// Rows per user of the window's rows `keep` keeps.
fn exact(keep: impl Fn(&str, &str) -> bool) -> BTreeMap<String, f64> {
    let mut counts = BTreeMap::new();
    for (host, user, ts, _) in rows() {
        if ts > EVALUATION_MS - 100_000 && ts <= EVALUATION_MS && keep(host, user) {
            *counts.entry(user.to_string()).or_insert(0.0) += 1.0;
        }
    }
    counts
}

async fn planned(table: &str, text: &str) -> IntentPlan {
    planned_in(IntentPlanningMode::QueryAtATime, table, text).await
}

async fn planned_in(mode: IntentPlanningMode, table: &str, text: &str) -> IntentPlan {
    let schema = Schema::with_time_index(
        vec![
            Field::plain("ts", DataType::Timestamp, false),
            Field::plain("host", DataType::Utf8, false),
            Field::plain("user", DataType::Utf8, false),
            Field::plain("value", DataType::Float64, false),
        ],
        0,
        vec![],
    );
    let data = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 100_000.0}},
        "sources": {table: {"distinct_values_per_label": {"host": 300, "user": 1000},
            "rows_held": 1_000_000_000u64}},
    }))
    .unwrap();
    let inputs = common::inputs(true);
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(&inputs.deployment_capabilities)
        .with_cost_inputs(&inputs.cost_inputs);
    let options = IntentPlanningOptions {
        mode,
        ..IntentPlanningOptions::default()
    };
    let (plan, _) = plan_intents(
        &asap_frontend_sil::parse_intents(text).unwrap(),
        &SqlCatalog::new().with_table(table, schema),
        &data,
        models,
        &options,
    )
    .await
    .unwrap_or_else(|e| panic!("{text}: {e}"));
    serde_json::from_value(serde_json::to_value(&plan).unwrap()).unwrap()
}

/// A data plane with `plan` and the table's rows; `key`: its series key.
async fn installed(
    table: &str,
    plan: &IntentPlan,
    key: Option<&str>,
    label_pushdown: bool,
) -> Arc<DataPlane> {
    let state = started(table, plan, key, label_pushdown);
    write_through(&state, table, &rows(), EVALUATION_MS).await;
    state
}

/// A data plane with `plan` and no rows yet.
fn started(
    table: &str,
    plan: &IntentPlan,
    key: Option<&str>,
    label_pushdown: bool,
) -> Arc<DataPlane> {
    let layouts = match key {
        Some(key) => serde_json::json!({ table: {"series_key": [key]} }),
        None => serde_json::json!({}),
    };
    Arc::new(
        DataPlane::with_options(
            serde_json::to_string(&plan.plan).unwrap(),
            "http://127.0.0.1:1".into(),
            EngineOptions {
                no_forward: true,
                label_pushdown,
                table_layouts: data_plane::table_layout::TableLayouts::from_json(
                    &layouts.to_string(),
                )
                .unwrap(),
                ..EngineOptions::default()
            },
        )
        .unwrap(),
    )
}

/// Writes `rows` in time order and closes the table through `time_ms`.
async fn write_through(state: &Arc<DataPlane>, table: &str, rows: &[Row], time_ms: i64) {
    let app = router(state.clone());
    let mut by_time: BTreeMap<i64, Vec<TimeSeries>> = BTreeMap::new();
    for &(host, user, ts, value) in rows {
        let labels = [("__name__", table), ("host", host), ("user", user)]
            .into_iter()
            .filter(|(_, value)| !value.is_empty())
            .map(|(name, value)| Label {
                name: name.into(),
                value: value.into(),
            })
            .collect();
        by_time.entry(ts).or_default().push(TimeSeries {
            labels,
            samples: vec![Sample {
                timestamp: ts,
                value,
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
    common::barrier(&app, time_ms).await;
}

/// Every layout of the table, with the store's selection on and off.
fn layouts() -> impl Iterator<Item = (Option<&'static str>, bool)> {
    [None, Some("host"), Some("user")]
        .into_iter()
        .flat_map(|key| [true, false].map(|pushdown| (key, pushdown)))
}

fn per_user(answer: &[data_plane::query::ResultSample]) -> BTreeMap<String, f64> {
    answer
        .iter()
        .map(|s| (s.labels.get("user").cloned().unwrap_or_default(), s.value))
        .collect()
}

type Keep = fn(&str, &str) -> bool;

#[tokio::test(flavor = "multi_thread")]
async fn lists_in_the_query_keep_exactly_their_rows() {
    // 300 values no row has, around two that some have.
    let long: String = (0..300)
        .map(|i| format!("'none{i}', "))
        .chain(["'h1', 'h2'".to_string()])
        .collect();
    let filters: Vec<(String, Keep)> = vec![
        ("host IN ('h0', 'h2')".into(), |h, _| h == "h0" || h == "h2"),
        ("host IN ('h1', 'h1', 'h1')".into(), |h, _| h == "h1"),
        ("host IN ('none')".into(), |_, _| false),
        (format!("host IN ({long})"), |h, _| h == "h1" || h == "h2"),
        // A missing label reads as ''.
        ("host IN ('')".into(), |h, _| h.is_empty()),
        ("host IN ('h0', '')".into(), |h, _| {
            h == "h0" || h.is_empty()
        }),
        ("host NOT IN ('h0', 'h1')".into(), |h, _| {
            h != "h0" && h != "h1"
        }),
        ("host NOT IN ('')".into(), |h, _| !h.is_empty()),
        (format!("host NOT IN ({long})"), |h, _| {
            h != "h1" && h != "h2"
        }),
        // With other predicates, on the same and on another column.
        (
            "host IN ('h0', 'h1') AND user IN ('u1', 'u3')".into(),
            |h, u| (h == "h0" || h == "h1") && (u == "u1" || u == "u3"),
        ),
        (
            "host IN ('h0', 'h1', 'h2') AND host NOT IN ('h1')".into(),
            |h, _| h == "h0" || h == "h2",
        ),
        ("host IN ('h0', 'h1') AND user <> 'u0'".into(), |h, u| {
            (h == "h0" || h == "h1") && u != "u0"
        }),
        ("(host IN ('h0') OR user IN ('u3'))".into(), |h, u| {
            h == "h0" || u == "u3"
        }),
        ("host IN ('h0', 'h1') AND value > 1.0".into(), |h, u| {
            // value = 10 * host index + user index.
            let user = ["u0", "u1", "", "u3"].iter().position(|x| *x == u).unwrap();
            h == "h1" || h == "h0" && user > 1
        }),
        ("user IN ('u0', 'u3')".into(), |_, u| u == "u0" || u == "u3"),
        ("user IN ('')".into(), |_, u| u.is_empty()),
    ];
    for (i, (filter, keep)) in filters.iter().enumerate() {
        for (l, (key, pushdown)) in layouts().enumerate() {
            let table = format!("events_{i}_{l}");
            let text = format!(
                "INTENT i EVERY 10s;\nq: SELECT user, count(*) AS c FROM {table}
                 WHERE {filter} AND ts > $now - INTERVAL '100 seconds' GROUP BY user REQUIRE EXACT;"
            );
            let plan = planned(&table, &text).await;
            let state = installed(&table, &plan, key, pushdown).await;
            let query = plan.plan.query_texts[0].clone();
            let answer = state.engine.answer(&query, EVALUATION_MS).await.unwrap();
            assert_eq!(
                per_user(&answer),
                exact(keep),
                "{filter}, key {key:?}, pushdown {pushdown}"
            );
            state.engine.stop();
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn lists_bound_at_run_time_keep_exactly_their_rows() {
    for (l, (key, pushdown)) in layouts().enumerate() {
        let table = format!("bound_{l}");
        let text = format!(
            "INTENT i EVERY 10s;
             q1: ($Y, _) := SELECT host, count(*) AS c FROM {table}
                 WHERE ts > $now - INTERVAL '100 seconds' GROUP BY host ORDER BY c DESC LIMIT 2
                 REQUIRE EXACT;
             q2: SELECT user, count(*) AS c FROM {table}
                 WHERE host IN $Y AND ts > $now - INTERVAL '100 seconds' GROUP BY user
                 REQUIRE EXACT;"
        );
        let plan = planned(&table, &text).await;
        let state = installed(&table, &plan, key, pushdown).await;
        let schedule = IntentSchedule::per_clock_from_intent_plan(&plan, "i")
            .unwrap()
            .remove(0);
        let q2 = schedule
            .queries
            .iter()
            .find(|q| q.query_id == "q2")
            .unwrap();
        let long: Vec<String> = (0..2000).map(|i| format!("none{i}")).collect();
        let bindings: Vec<Vec<String>> = vec![
            vec!["h0".into()],
            vec!["h0".into(), "h2".into(), "H0".into()],
            vec!["none".into()],
            vec!["".into()],
            vec!["".into(), "h1".into()],
            vec![],
            [long, vec!["h1".into()]].concat(),
        ];
        for values in bindings {
            let values: BTreeSet<String> = values.into_iter().collect();
            let slot = SlotBinding {
                position: SlotPosition::InList,
                placeholders: q2.bind_slots[0].placeholder_values.clone(),
                values: values.clone(),
            };
            let answer = state
                .engine
                .answer_bound(&q2.query, EVALUATION_MS, &[slot])
                .await
                .unwrap();
            assert_eq!(
                per_user(&answer),
                exact(|h, _| values.contains(h)),
                "{} values, key {key:?}, pushdown {pushdown}",
                values.len()
            );
        }
        state.engine.stop();
    }
}

/// Three rounds, each run when its rows have arrived, whose first query
/// returns `{h0, h1}`, `{h2, h3}` and `{h0, h1}` again: the second query is
/// answered for its own round's list each time, never for the list of the
/// round before (nothing compiled for one list serves the next), in every
/// planning mode and layout.
#[tokio::test(flavor = "multi_thread")]
async fn each_round_filters_by_its_own_list() {
    const FIRST_MS: i64 = EVALUATION_MS;
    // Each host has a user of its own: consecutive answers share none.
    let pair = |hosts: [(&'static str, &'static str); 2], ts: i64| {
        hosts.map(|(host, user)| (host, user, ts, 1.0))
    };
    let (a, b) = ([("h0", "u0"), ("h1", "u1")], [("h2", "u2"), ("h3", "u3")]);
    let counts = |hosts: [(&'static str, &'static str); 2], count: f64| {
        BTreeMap::from(hosts.map(|(_, user)| (user.to_string(), count)))
    };
    // By round: the rows that arrive before it, and its exact answer over
    // the 100 s before its evaluation time.
    let burst = |hosts, rows: i64, from_ms: i64| -> Vec<Row> {
        (0..rows)
            .flat_map(|i| pair(hosts, from_ms + 100 + i * 200))
            .collect()
    };
    let rounds: [(Vec<Row>, _, _); 3] = [
        (
            (0..13)
                .rev()
                .flat_map(|i| pair(a, FIRST_MS - 1_000 - i * 10_000))
                .collect(),
            a,
            counts(a, 10.0),
        ),
        (burst(b, 20, FIRST_MS), b, counts(b, 20.0)),
        // 8 of the first rows are still in the window.
        (burst(a, 30, FIRST_MS + 10_000), a, counts(a, 38.0)),
    ];
    for (m, mode) in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ]
    .into_iter()
    .enumerate()
    {
        for (l, (key, pushdown)) in layouts().enumerate() {
            let what = format!("{mode:?}, key {key:?}, pushdown {pushdown}");
            let table = format!("rounds_{m}_{l}");
            let text = format!(
                "INTENT i EVERY 10s;
                 q1: ($Y, _) := SELECT host, count(*) AS c FROM {table}
                     WHERE ts > $now - INTERVAL '100 seconds' GROUP BY host ORDER BY c DESC LIMIT 2
                     REQUIRE EXACT;
                 q2: SELECT user, count(*) AS c FROM {table}
                     WHERE host IN $Y AND ts > $now - INTERVAL '100 seconds' GROUP BY user
                     REQUIRE EXACT;"
            );
            let plan = planned_in(mode, &table, &text).await;
            let state = started(&table, &plan, key, pushdown);
            let schedule = IntentSchedule::per_clock_from_intent_plan(&plan, "i")
                .unwrap()
                .remove(0);
            let intent =
                IntentLoop::new(schedule, BindMode::ParameterSlot, Duration::from_secs(30))
                    .unwrap();
            for (round, (rows, hosts, expected)) in rounds.iter().enumerate() {
                let time_ms = FIRST_MS + round as i64 * 10_000;
                write_through(&state, &table, rows, time_ms).await;
                let record = intent.run_round(&state.engine, round as u64, time_ms).await;
                let what = format!("{what}, round {round}");
                let q2 = record.queries.iter().find(|q| q.query_id == "q2").unwrap();
                assert_eq!(q2.status, QueryStatus::Answered, "{what}: {record:?}");
                let hosts = BTreeSet::from(hosts.map(|(host, _)| host.to_string()));
                assert_eq!(q2.bindings["Y"], hosts, "{what}");
                let answer: BTreeMap<String, f64> = q2
                    .answer
                    .iter()
                    .map(|row| (row.labels["user"].clone(), row.value))
                    .collect();
                assert_eq!(answer, *expected, "{what}");
            }
            state.engine.stop();
        }
    }
}
