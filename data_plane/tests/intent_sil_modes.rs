//! A SIL intent planned by the Planner in each planning mode
//! (query-at-a-time, intent with on-demand holes, full intent), installed
//! on the data plane and run round by round with its holes bound in the
//! plan (`BindMode::ParameterSlot`): every answer equals the exact answer,
//! the dependent query's for the binding it was issued.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use asap_executor::planner::ir::schema::{DataType, Field, Schema};
use asap_planner::intent::{plan_intents, IntentPlanningMode, IntentPlanningOptions};
use asap_planner::{PlanningModels, SqlCatalog};
use data_plane::engine::EngineOptions;
use data_plane::intent::{
    BindMode, IntentLoop, IntentPlan, IntentSchedule, QueryRunner, QueryStatus, RoundRecord,
};
use data_plane::placeholders::{SlotBinding, SlotPosition};
use data_plane::remote_write::{Label, Sample, TimeSeries};
use data_plane::{router, DataPlane};

/// The last round's evaluation time.
const EVALUATION_MS: i64 = 3_600_000;
/// Every query's window.
const WINDOW_MS: i64 = 100_000;

/// q1 binds `$Y` to the two hosts with the largest `flows` sum; q2 sums
/// and q3 takes the largest `flows` value per user over those hosts only.
/// Planned jointly, q2 and q3 share the query-time scan of those hosts.
const INTENT: &str = "INTENT triage EVERY 10s;
q1: ($Y, _) := SELECT host, sum(value) AS s FROM flows
    WHERE ts > $now - INTERVAL '100 seconds' GROUP BY host ORDER BY s DESC LIMIT 2
    REQUIRE EXACT;
q2: SELECT user, sum(value) AS s FROM flows
    WHERE host IN $Y AND ts > $now - INTERVAL '100 seconds' GROUP BY user
    REQUIRE EXACT;
q3: SELECT user, max(value) AS m FROM flows
    WHERE host IN $Y AND ts > $now - INTERVAL '100 seconds' GROUP BY user
    REQUIRE EXACT;";

/// `(ts, host, user, value)`: the time series a table's rows are.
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

/// One row of a table: its host, user, time and value.
#[derive(Clone)]
struct Row {
    host: String,
    user: String,
    ts: i64,
    value: f64,
}

/// `flows`: 4 hosts x 3 users, one row per (host, user) every 10 s over
/// the two minutes before `EVALUATION_MS`. Host `h{i}`'s rows grow with
/// `i`, but h1's are the largest, so the top two hosts are h1 and h3.
fn tables() -> BTreeMap<&'static str, Vec<Row>> {
    let mut rows = Vec::new();
    for step in 0..12 {
        let ts = EVALUATION_MS - 120_000 + 5_000 + step * 10_000;
        for h in 0..4 {
            for u in 0..3 {
                let scale = if h == 1 { 100.0 } else { (h + 1) as f64 * 10.0 };
                rows.push(Row {
                    host: format!("h{h}"),
                    user: format!("u{u}"),
                    ts,
                    value: scale + u as f64 + step as f64,
                });
            }
        }
    }
    BTreeMap::from([("flows", rows)])
}

/// The rows of `rows` in the window ending at `time_ms`.
fn window(rows: &[Row], time_ms: i64) -> impl Iterator<Item = &Row> {
    rows.iter()
        .filter(move |r| r.ts > time_ms - WINDOW_MS && r.ts <= time_ms)
}

/// Exact q1 at `time_ms`: the two hosts with the largest sum, and the sums.
fn exact_q1(tables: &BTreeMap<&str, Vec<Row>>, time_ms: i64) -> BTreeMap<String, f64> {
    let mut sums: BTreeMap<String, f64> = BTreeMap::new();
    for row in window(&tables["flows"], time_ms) {
        *sums.entry(row.host.clone()).or_default() += row.value;
    }
    let mut ranked: Vec<(String, f64)> = sums.into_iter().collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1));
    ranked.into_iter().take(2).collect()
}

/// Exact q2 (`max`: q3) at `time_ms` for the hosts `bound`: the sum (the
/// largest value) per user.
fn exact_per_user(
    tables: &BTreeMap<&str, Vec<Row>>,
    time_ms: i64,
    bound: &BTreeSet<String>,
    max: bool,
) -> BTreeMap<String, f64> {
    let mut per_user: BTreeMap<String, f64> = BTreeMap::new();
    for row in window(&tables["flows"], time_ms).filter(|r| bound.contains(&r.host)) {
        let entry = per_user
            .entry(row.user.clone())
            .or_insert(if max { f64::MIN } else { 0.0 });
        *entry = if max {
            entry.max(row.value)
        } else {
            *entry + row.value
        };
    }
    per_user
}

/// `rows`' `label` -> value, compared with `exact` to 1e-9.
fn assert_answers(
    what: &str,
    rows: &[(BTreeMap<String, String>, f64)],
    label: &str,
    exact: &BTreeMap<String, f64>,
) {
    let answered: BTreeMap<String, f64> = rows
        .iter()
        .map(|(labels, value)| (labels[label].clone(), *value))
        .collect();
    assert_eq!(
        answered.keys().collect::<Vec<_>>(),
        exact.keys().collect::<Vec<_>>(),
        "{what}: {answered:?} vs exact {exact:?}"
    );
    for (key, value) in &answered {
        assert!(
            (value - exact[key]).abs() <= 1e-9 * exact[key].abs().max(1.0),
            "{what} {key}: {value} vs exact {}",
            exact[key]
        );
    }
}

fn rows_of(round: &RoundRecord, id: &str) -> Vec<(BTreeMap<String, String>, f64)> {
    let record = round.queries.iter().find(|q| q.query_id == id).unwrap();
    assert_eq!(record.status, QueryStatus::Answered, "{record:?}");
    record
        .answer
        .iter()
        .map(|row| (row.labels.clone(), row.value))
        .collect()
}

/// The planner's plan of [`INTENT`] in `mode`, as the data plane reads it.
async fn planned(mode: IntentPlanningMode) -> IntentPlan {
    planned_text(INTENT, mode).await
}

/// The planner's plan of the SIL program `text` in `mode`.
async fn planned_text(text: &str, mode: IntentPlanningMode) -> IntentPlan {
    planned_on("flows", text, mode).await
}

/// The planner's plan of `text` with its table `flows` named `table`.
async fn planned_on(table: &str, text: &str, mode: IntentPlanningMode) -> IntentPlan {
    let text = text.replace("FROM flows", &format!("FROM {table}"));
    let catalog = SqlCatalog::new().with_table(table, table_schema());
    // Declared at production scale, so that keeping state pays off.
    let data = serde_json::from_value(serde_json::json!({
        "arrival": {"ingesting": {"rows_per_second": 100_000.0}},
        "sources": {
            table: {"distinct_values_per_label": {"host": 300, "user": 1000}, "rows_held": 1_000_000_000u64},
        },
    }))
    .unwrap();
    let inputs = common::inputs(true);
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(&inputs.deployment_capabilities)
        .with_cost_inputs(&inputs.cost_inputs);
    let intents = asap_frontend_sil::parse_intents(&text).unwrap();
    let options = IntentPlanningOptions {
        mode,
        ..IntentPlanningOptions::default()
    };
    let (plan, _) = plan_intents(&intents, &catalog, &data, models, &options)
        .await
        .unwrap_or_else(|e| panic!("{mode:?}: {e}"));
    serde_json::from_value(serde_json::to_value(&plan).unwrap()).unwrap()
}

/// A data plane installing `plan`, the tables written by Remote Write (each
/// row a sample of the series `{__name__=table, host, user}`) and closed by
/// the barrier at `EVALUATION_MS`.
async fn install(plan: &IntentPlan, tables: &BTreeMap<&str, Vec<Row>>) -> Arc<DataPlane> {
    install_with(plan, tables, true).await
}

/// [`install`], with label predicate pushdown on or off.
async fn install_with(
    plan: &IntentPlan,
    tables: &BTreeMap<&str, Vec<Row>>,
    label_pushdown: bool,
) -> Arc<DataPlane> {
    install_options(
        plan,
        tables,
        EngineOptions {
            label_pushdown,
            ..EngineOptions::default()
        },
    )
    .await
}

/// [`install`] with `options` (never forwarding).
async fn install_options(
    plan: &IntentPlan,
    tables: &BTreeMap<&str, Vec<Row>>,
    options: EngineOptions,
) -> Arc<DataPlane> {
    let state = Arc::new(
        DataPlane::with_options(
            serde_json::to_string(&plan.plan).unwrap(),
            "http://127.0.0.1:1".into(),
            EngineOptions {
                no_forward: true,
                ..options
            },
        )
        .unwrap(),
    );
    let app = router(state.clone());
    write_rows(&state, &app, tables).await;
    common::barrier(&app, EVALUATION_MS).await;
    state
}

/// Writes `tables`' rows by Remote Write (each row a sample of the series
/// `{__name__=table, host, user}`), in time order, and waits until the
/// ingest shards have taken them.
async fn write_rows(state: &DataPlane, app: &axum::Router, tables: &BTreeMap<&str, Vec<Row>>) {
    let mut by_time: BTreeMap<i64, Vec<TimeSeries>> = BTreeMap::new();
    for (table, rows) in tables {
        for row in rows {
            let labels = [
                ("__name__", *table),
                ("host", &row.host),
                ("user", &row.user),
            ]
            .iter()
            .map(|(name, value)| Label {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect();
            by_time.entry(row.ts).or_default().push(TimeSeries {
                labels,
                samples: vec![Sample {
                    timestamp: row.ts,
                    value: row.value,
                }],
            });
        }
    }
    for timeseries in by_time.into_values() {
        common::remote_write(app, timeseries).await;
    }
    for _ in 0..1000 {
        if state.engine.queued_samples() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// In each planning mode: two rounds, each query's answer exact, q2's and
/// q3's for the hosts q1 issued; the planner's lightcone queries are never
/// issued; and q2 bound to different hosts at one evaluation time answers
/// each binding (the shared query-time result is keyed by its binding).
#[tokio::test(flavor = "multi_thread")]
async fn every_planning_mode_answers_exactly_round_by_round() {
    let tables = tables();
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let plan = planned(mode).await;
        let schedule = IntentSchedule::per_clock_from_intent_plan(&plan, "triage")
            .unwrap()
            .remove(0);
        let issued: Vec<&str> = schedule.queries.iter().map(|q| q.query.as_str()).collect();
        for &index in &plan.lightcone_query_indices {
            let lightcone = plan.plan.query_texts[index].trim();
            assert!(!issued.contains(&lightcone), "{mode:?} issues {lightcone}");
        }
        let q2_text = schedule.queries[1].query.clone();
        let q2_slot = schedule.queries[1].bind_slots[0].clone();
        let state = install(&plan, &tables).await;
        // Planned jointly, q2 and q3 share a query-time node that holds
        // `$Y`'s placeholders: the binding keys its result.
        if mode != IntentPlanningMode::QueryAtATime {
            assert!(state.engine.shared_nodes() > 0, "{mode:?} shares no node");
        }
        let intent =
            IntentLoop::new(schedule, BindMode::ParameterSlot, Duration::from_secs(30)).unwrap();
        for time_ms in [EVALUATION_MS - 10_000, EVALUATION_MS] {
            let round = intent.run_round(&state.engine, 0, time_ms).await;
            let what = format!("{mode:?} at {time_ms}");
            let top = exact_q1(&tables, time_ms);
            assert_answers(&format!("{what} q1"), &rows_of(&round, "q1"), "host", &top);
            let q2 = round.queries.iter().find(|q| q.query_id == "q2").unwrap();
            let bound = &q2.bindings["Y"];
            assert_eq!(
                bound,
                &top.keys().cloned().collect::<BTreeSet<_>>(),
                "{what}"
            );
            let exact = exact_per_user(&tables, time_ms, bound, false);
            assert_answers(
                &format!("{what} q2"),
                &rows_of(&round, "q2"),
                "user",
                &exact,
            );
            let q3 = round.queries.iter().find(|q| q.query_id == "q3").unwrap();
            assert_eq!(&q3.bindings["Y"], bound, "{what}");
            let exact = exact_per_user(&tables, time_ms, bound, true);
            assert_answers(
                &format!("{what} q3"),
                &rows_of(&round, "q3"),
                "user",
                &exact,
            );
        }
        // Two other bindings at one time, then the first again.
        for hosts in [&["h0"][..], &["h2", "h3"][..], &["h0"][..]] {
            let values: BTreeSet<String> = hosts.iter().map(|h| h.to_string()).collect();
            let slot = SlotBinding {
                position: SlotPosition::InList,
                placeholders: q2_slot.placeholder_values.clone(),
                values: values.clone(),
            };
            let answer = state
                .engine
                .answer_bound(&q2_text, EVALUATION_MS, &[slot])
                .await
                .unwrap_or_else(|e| panic!("{mode:?} {hosts:?}: {e}"));
            let rows: Vec<_> = answer
                .iter()
                .map(|s| ((*s.labels).clone(), s.value))
                .collect();
            let exact = exact_per_user(&tables, EVALUATION_MS, &values, false);
            assert_answers(
                &format!("{mode:?} q2 bound to {hosts:?}"),
                &rows,
                "user",
                &exact,
            );
        }
        state.engine.stop();
    }
}

/// The intent on two clocks: q1 (every 10 s) binds the top hosts, q2
/// counts them per user, triggered whenever q1 binds a host (its planned
/// rate 0.2 is not read here); q3 (every 20 s, reading no variable) takes
/// the largest value per user over every host.
const TWO_CLOCKS: &str = "INTENT triage;
q1 EVERY 10s: ($Y, _) := SELECT host, sum(value) AS s FROM flows
    WHERE ts > $now - INTERVAL '100 seconds' GROUP BY host ORDER BY s DESC LIMIT 2
    REQUIRE EXACT;
q2: WITH RATE 0.2 SELECT user, sum(value) AS s FROM flows
    WHERE host IN $Y AND ts > $now - INTERVAL '100 seconds' GROUP BY user
    REQUIRE EXACT;
q3 EVERY 20s: SELECT user, max(value) AS m FROM flows
    WHERE ts > $now - INTERVAL '100 seconds' GROUP BY user
    REQUIRE EXACT;";

/// Planned jointly, the intent's two clocks become two round loops over
/// one installed plan, each answering exactly at its own evaluation time.
#[tokio::test(flavor = "multi_thread")]
async fn each_clock_runs_its_queries_exactly() {
    let tables = tables();
    let plan = planned_text(TWO_CLOCKS, IntentPlanningMode::IntentFull).await;
    let schedules = IntentSchedule::per_clock_from_intent_plan(&plan, "triage").unwrap();
    let clocks: Vec<(u64, Vec<&str>)> = schedules
        .iter()
        .map(|s| {
            (
                s.round_interval_ms,
                s.queries.iter().map(|q| q.query_id.as_str()).collect(),
            )
        })
        .collect();
    assert_eq!(clocks, [(10_000, vec!["q1", "q2"]), (20_000, vec!["q3"])]);
    let state = install(&plan, &tables).await;
    let loops: Vec<IntentLoop> = schedules
        .into_iter()
        .map(|s| IntentLoop::new(s, BindMode::ParameterSlot, Duration::from_secs(30)).unwrap())
        .collect();
    let fast = loops[0].run_round(&state.engine, 0, EVALUATION_MS).await;
    assert_eq!(fast.round_interval_ms, 10_000);
    let top = exact_q1(&tables, EVALUATION_MS);
    assert_answers("q1", &rows_of(&fast, "q1"), "host", &top);
    let bound: BTreeSet<String> = top.keys().cloned().collect();
    let exact = exact_per_user(&tables, EVALUATION_MS, &bound, false);
    assert_answers("q2", &rows_of(&fast, "q2"), "user", &exact);
    let slow = loops[1].run_round(&state.engine, 0, EVALUATION_MS).await;
    assert_eq!(slow.round_interval_ms, 20_000);
    let every_host: BTreeSet<String> = tables["flows"].iter().map(|r| r.host.clone()).collect();
    let exact = exact_per_user(&tables, EVALUATION_MS, &every_host, true);
    assert_answers("q3", &rows_of(&slow, "q3"), "user", &exact);
    state.engine.stop();
}

/// The query runs' raw read rows so far: in the time ranges, returned.
fn raw_read_rows(state: &DataPlane) -> (u64, u64) {
    let counts = &state.engine.metrics().query_raw_reads;
    (
        counts.rows_in_time_range.load(Ordering::SeqCst),
        counts.rows_returned.load(Ordering::SeqCst),
    )
}

/// Label predicate pushdown: in each planning mode, the rounds' answers
/// and q2's answer bound to one host are the same with pushdown as
/// without; without it, q2's raw reads return every row in their time
/// range; with it, only the bound host's (one host of four: a quarter).
#[tokio::test(flavor = "multi_thread")]
async fn label_pushdown_reads_the_bound_series_only_and_answers_the_same() {
    let tables = tables();
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let plan = planned(mode).await;
        let schedule = IntentSchedule::per_clock_from_intent_plan(&plan, "triage")
            .unwrap()
            .remove(0);
        let q2_text = schedule.queries[1].query.clone();
        let q2_slot = schedule.queries[1].bind_slots[0].clone();
        let mut answers_by_pushdown = Vec::new();
        for label_pushdown in [false, true] {
            let what = format!("{mode:?}, pushdown {label_pushdown}");
            let state = install_with(&plan, &tables, label_pushdown).await;
            let intent = IntentLoop::new(
                schedule.clone(),
                BindMode::ParameterSlot,
                Duration::from_secs(30),
            )
            .unwrap();
            let mut answers = Vec::new();
            for time_ms in [EVALUATION_MS - 10_000, EVALUATION_MS] {
                let round = intent.run_round(&state.engine, 0, time_ms).await;
                for id in ["q1", "q2", "q3"] {
                    let mut rows = rows_of(&round, id)
                        .into_iter()
                        .map(|(labels, value)| format!("{labels:?} {value:?}"))
                        .collect::<Vec<_>>();
                    rows.sort();
                    answers.push((time_ms, id, rows));
                }
            }
            let (in_range_before, returned_before) = raw_read_rows(&state);
            let slot = SlotBinding {
                position: SlotPosition::InList,
                placeholders: q2_slot.placeholder_values.clone(),
                values: BTreeSet::from(["h0".to_string()]),
            };
            let answer = state
                .engine
                .answer_bound(&q2_text, EVALUATION_MS, &[slot])
                .await
                .unwrap_or_else(|e| panic!("{what}: {e}"));
            let mut rows: Vec<String> = answer
                .iter()
                .map(|s| format!("{:?} {:?}", s.labels, s.value))
                .collect();
            rows.sort();
            answers.push((EVALUATION_MS, "q2 bound to h0", rows));
            let (in_range_after, returned_after) = raw_read_rows(&state);
            let in_range = in_range_after - in_range_before;
            let returned = returned_after - returned_before;
            assert!(in_range > 0, "{what}: q2 read no raw rows");
            if label_pushdown {
                assert_eq!(returned * 4, in_range, "{what}: rows returned");
            } else {
                assert_eq!(returned, in_range, "{what}: rows returned");
            }
            state.engine.stop();
            answers_by_pushdown.push(answers);
        }
        assert_eq!(
            answers_by_pushdown[0], answers_by_pushdown[1],
            "{mode:?}: answers with and without pushdown"
        );
    }
}

/// Two rounds' answers of the plan installed on `state` and q2's answer
/// bound to `h0`, each sorted, and the raw rows q2's bound call read:
/// (in its time ranges, returned).
async fn rounds_and_bound_q2(
    plan: &IntentPlan,
    state: &DataPlane,
) -> (Vec<(i64, String, Vec<String>)>, (u64, u64)) {
    let schedule = IntentSchedule::per_clock_from_intent_plan(plan, "triage")
        .unwrap()
        .remove(0);
    let q2_text = schedule.queries[1].query.clone();
    let q2_slot = schedule.queries[1].bind_slots[0].clone();
    let intent =
        IntentLoop::new(schedule, BindMode::ParameterSlot, Duration::from_secs(30)).unwrap();
    let mut answers = Vec::new();
    for time_ms in [EVALUATION_MS - 10_000, EVALUATION_MS] {
        let round = intent.run_round(&state.engine, 0, time_ms).await;
        for id in ["q1", "q2", "q3"] {
            let mut rows = rows_of(&round, id)
                .into_iter()
                .map(|(labels, value)| format!("{labels:?} {value:?}"))
                .collect::<Vec<_>>();
            rows.sort();
            answers.push((time_ms, id.to_string(), rows));
        }
    }
    let (in_range_before, returned_before) = raw_read_rows(state);
    let slot = SlotBinding {
        position: SlotPosition::InList,
        placeholders: q2_slot.placeholder_values.clone(),
        values: BTreeSet::from(["h0".to_string()]),
    };
    let answer = state
        .engine
        .answer_bound(&q2_text, EVALUATION_MS, &[slot])
        .await
        .unwrap();
    let mut rows: Vec<String> = answer
        .iter()
        .map(|s| format!("{:?} {:?}", s.labels, s.value))
        .collect();
    rows.sort();
    answers.push((EVALUATION_MS, "q2 bound to h0".into(), rows));
    let (in_range_after, returned_after) = raw_read_rows(state);
    (
        answers,
        (
            in_range_after - in_range_before,
            returned_after - returned_before,
        ),
    )
}

/// A table stored by series key answers every query as the label layout
/// does (each `(host, user)` its own series), in each planning mode and
/// for keys the queries group or filter by (`host`), both columns (q1's
/// `host` dictionary then repeats values across series), or neither of
/// the filtered column (`user`: `host` is a field). It interns one series
/// per key value (4 hosts, 12 pairs, 3 users, against 12 label sets), and
/// q2 bound to one host of four still reads a quarter of the rows in its
/// time range, by series (key `host`) or by the field's values (key
/// `user`).
#[tokio::test(flavor = "multi_thread")]
async fn keyed_table_answers_equal_the_label_layout_and_exact() {
    let rows = tables().remove("flows").unwrap();
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let plan = planned(mode).await;
        let state = install(&plan, &tables()).await;
        let (expected, _) = rounds_and_bound_q2(&plan, &state).await;
        state.engine.stop();
        // The label layout's answers are exact (q1's top two hosts are h1, h3).
        assert_eq!(expected[0].2.len(), 2, "{mode:?}: {:?}", expected[0]);
        assert!(expected[0].2[0].contains("h1") && expected[0].2[1].contains("h3"));
        for (key, series) in [
            (vec!["host"], 4),
            (vec!["host", "user"], 12),
            (vec!["user"], 3),
        ] {
            let table = format!("flows_by_{}_{mode:?}", key.join("_")).to_lowercase();
            let what = format!("{mode:?}, key {key:?}");
            let plan = planned_on(&table, INTENT, mode).await;
            let layouts = serde_json::json!({ &table: {"series_key": key} }).to_string();
            let tables = BTreeMap::from([(table.as_str(), rows.clone())]);
            let state = install_options(
                &plan,
                &tables,
                EngineOptions {
                    table_layouts: data_plane::table_layout::TableLayouts::from_json(&layouts)
                        .unwrap(),
                    ..EngineOptions::default()
                },
            )
            .await;
            let (answers, (in_range, returned)) = rounds_and_bound_q2(&plan, &state).await;
            assert_eq!(answers, expected, "{what}: answers");
            assert_eq!(
                data_plane::series_ids::interned_count_of(&table),
                series,
                "{what}: series interned"
            );
            assert!(in_range > 0, "{what}: q2 read no raw rows");
            assert_eq!(returned * 4, in_range, "{what}: rows returned");
            state.engine.stop();
        }
    }
}

/// Query runs split over worker threads answer exactly as runs on one
/// thread: in each planning mode, every round's rows (in order, values to
/// the bit) are equal with `query_parallelism` 1 and 4; with 4 the runs
/// ran partition tasks, with 1 none.
#[tokio::test(flavor = "multi_thread")]
async fn parallel_query_runs_answer_like_sequential_runs() {
    let tables = tables();
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentOnDemandHoles,
        IntentPlanningMode::IntentFull,
    ] {
        let plan = planned(mode).await;
        let schedule = IntentSchedule::per_clock_from_intent_plan(&plan, "triage")
            .unwrap()
            .remove(0);
        let mut answers_by_parallelism = Vec::new();
        for query_parallelism in [1, 4] {
            let state = install_options(
                &plan,
                &tables,
                EngineOptions {
                    no_forward: true,
                    query_parallelism,
                    // The test's tables are small: split them anyway.
                    query_min_split_rows: Some(0),
                    ..EngineOptions::default()
                },
            )
            .await;
            let intent = IntentLoop::new(
                schedule.clone(),
                BindMode::ParameterSlot,
                Duration::from_secs(30),
            )
            .unwrap();
            let mut answers = Vec::new();
            for time_ms in [EVALUATION_MS - 10_000, EVALUATION_MS] {
                let round = intent.run_round(&state.engine, 0, time_ms).await;
                for id in ["q1", "q2", "q3"] {
                    let rows = rows_of(&round, id)
                        .into_iter()
                        .map(|(labels, value)| format!("{labels:?} {:016x}", value.to_bits()))
                        .collect::<Vec<_>>();
                    answers.push((time_ms, id, rows));
                }
            }
            let tasks = state
                .engine
                .metrics()
                .query_parallel_tasks
                .load(Ordering::SeqCst);
            let parallel_cpu_ns = state
                .engine
                .metrics()
                .query_parallel_cpu_ns
                .load(Ordering::SeqCst);
            // The query phases' CPU includes the worker threads' share.
            let text = state.engine.render_metrics();
            let query_cpu_s: f64 = text
                .lines()
                .filter(|l| l.starts_with("asap_phase_cpu_seconds_total{phase=\"query\""))
                .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
                .sum();
            if query_parallelism == 1 {
                assert_eq!(tasks, 0, "{mode:?}");
                assert_eq!(parallel_cpu_ns, 0, "{mode:?}");
            } else {
                assert!(tasks > 0, "{mode:?}: no partition task ran");
                assert!(parallel_cpu_ns > 0, "{mode:?}: worker CPU not counted");
                assert!(
                    query_cpu_s >= parallel_cpu_ns as f64 / 1e9,
                    "{mode:?}: query CPU {query_cpu_s} s < worker CPU {parallel_cpu_ns} ns"
                );
            }
            answers_by_parallelism.push(answers);
        }
        assert_eq!(
            answers_by_parallelism[0], answers_by_parallelism[1],
            "{mode:?}"
        );
    }
}

/// A data plane installing `plan` with nothing written yet.
fn empty_install(plan: &IntentPlan) -> (Arc<DataPlane>, axum::Router) {
    let state = Arc::new(
        DataPlane::with_options(
            serde_json::to_string(&plan.plan).unwrap(),
            "http://127.0.0.1:1".into(),
            EngineOptions {
                no_forward: true,
                ..EngineOptions::default()
            },
        )
        .unwrap(),
    );
    let app = router(state.clone());
    (state, app)
}

/// Late data: a round at T whose last 30 s of rows arrive after the round
/// started. Without waiting, q1 answers from the rows delivered so far
/// (a partial window: not the exact answer); with a data wait, the round
/// waits until the watermark passes T and the windows ending by then are
/// refreshed, then answers exactly (and records the wait).
#[tokio::test(flavor = "multi_thread")]
async fn a_round_waits_for_its_late_data_and_answers_exactly() {
    let all = tables();
    let exact = exact_q1(&all, EVALUATION_MS);
    let (early, late): (Vec<Row>, Vec<Row>) = all["flows"]
        .iter()
        .cloned()
        .partition(|r| r.ts <= EVALUATION_MS - 30_000);
    let q1_of = |round: &RoundRecord| -> BTreeMap<String, f64> {
        rows_of(round, "q1")
            .into_iter()
            .map(|(labels, value)| (labels["host"].clone(), value))
            .collect()
    };
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentFull,
    ] {
        let plan = planned(mode).await;
        let schedule = IntentSchedule::per_clock_from_intent_plan(&plan, "triage")
            .unwrap()
            .remove(0);
        for wait in [false, true] {
            let what = format!("{mode:?}, wait {wait}");
            let (state, app) = empty_install(&plan);
            write_rows(&state, &app, &BTreeMap::from([("flows", early.clone())])).await;
            let intent = IntentLoop::new(
                schedule.clone(),
                BindMode::ParameterSlot,
                Duration::from_secs(30),
            )
            .unwrap()
            .with_data_wait(Duration::from_secs(if wait { 20 } else { 0 }));
            let engine = state.clone();
            let round =
                tokio::spawn(
                    async move { intent.run_round(&engine.engine, 0, EVALUATION_MS).await },
                );
            tokio::time::sleep(Duration::from_millis(300)).await;
            write_rows(&state, &app, &BTreeMap::from([("flows", late.clone())])).await;
            common::barrier(&app, EVALUATION_MS).await;
            let round = round.await.unwrap();
            if wait {
                assert_eq!(q1_of(&round), exact, "{what}");
                assert!(
                    round.data_wait_ms >= 250.0,
                    "{what}: waited {}",
                    round.data_wait_ms
                );
            } else {
                let answered = round.queries[0].status == QueryStatus::Answered;
                assert!(
                    !answered || q1_of(&round) != exact,
                    "{what}: answered exactly from data not yet delivered?"
                );
            }
            state.engine.stop();
        }
    }
}

/// A round's queries read the store pinned when the round started: after
/// ingestion moved three hours ahead (evicting the raw samples and
/// windows of T's window), q1 at T no longer answers from the newest store,
/// but does, exactly, from the snapshot pinned before.
#[tokio::test(flavor = "multi_thread")]
async fn a_round_reads_the_store_pinned_when_it_started() {
    let all = tables();
    let exact = exact_q1(&all, EVALUATION_MS);
    for mode in [
        IntentPlanningMode::QueryAtATime,
        IntentPlanningMode::IntentFull,
    ] {
        let what = format!("{mode:?}");
        let plan = planned(mode).await;
        let schedule = IntentSchedule::per_clock_from_intent_plan(&plan, "triage")
            .unwrap()
            .remove(0);
        let q1_text = schedule.queries[0].query.clone();
        let state = install(&plan, &all).await;
        let app = router(state.clone());
        let (pinned, _) = state
            .engine
            .pin_round_snapshot(EVALUATION_MS, Duration::ZERO)
            .await;
        // Three hours later: rows of one host, then the barrier.
        let later = EVALUATION_MS + 3 * 3_600_000;
        let ahead: Vec<Row> = (0..30)
            .map(|i| Row {
                host: "h0".into(),
                user: "u0".into(),
                ts: later - 290_000 + i * 10_000,
                value: 1.0,
            })
            .collect();
        write_rows(&state, &app, &BTreeMap::from([("flows", ahead)])).await;
        common::barrier(&app, later).await;
        let newest = state.engine.evaluate(q1_text.clone(), EVALUATION_MS).await;
        assert!(
            newest.is_err(),
            "{what}: the newest store still holds T's window: {newest:?}"
        );
        let answer = state
            .engine
            .evaluate_in(q1_text, EVALUATION_MS, pinned, None)
            .await
            .unwrap_or_else(|e| panic!("{what}: {e}"));
        let got: BTreeMap<String, f64> = answer
            .iter()
            .map(|s| (s.labels["host"].clone(), s.value))
            .collect();
        assert_eq!(got, exact, "{what}");
        state.engine.stop();
    }
}
