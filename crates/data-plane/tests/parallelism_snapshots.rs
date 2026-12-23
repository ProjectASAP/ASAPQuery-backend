//! Pins how the engine parallelizes each installed plan today, so the
//! parallelism planner that will take these decisions out of the engines
//! can be checked against them.
//!
//! For every workload in `docs/examples/` and `tests/workloads/`, and for
//! the synthetic cases in [`synthetic_cases`], the plan is installed with
//! 1 and 4 threads per pool, with building as samples arrive allowed or
//! not, and what the engine decided is written in the text form the
//! parallelism viewer will print (`tests/parallelism/<case>.txt`):
//!
//! - per refresh group as the engine runs it (after splitting off
//!   order-sensitive views and collector views): its window and views; its
//!   data parallelism (copies by `series_id % N`, concatenated at window
//!   close) or none; when it is built (as samples arrive, when the window
//!   closes, or by the collector); and the groups it waits for (node
//!   parallelism: the groups whose views it reads);
//! - for the queries: the worker count, the range steps in flight
//!   (data parallelism by time), and the query-time `OneEvaluation` nodes
//!   cut into runs of their own because several queries read them.
//!
//! Everything is read from what the engine exposes: its measurements (the
//! refresh groups it runs and how many parts a window is split into) and
//! its install log (which groups the probe lets build as samples arrive,
//! and the shared query-time nodes). The groups a group waits for are the
//! groups holding the views its views read, from the plan. Whether a group
//! runs one window at a time is not exposed, and no plan the Planner makes
//! has an operator that carries state across windows, so it is not pinned.
//!
//! `UPDATE_PARALLELISM_SNAPSHOTS=1` rewrites the files instead of comparing.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use asap_planner::{InstallablePlan, PlanningWorkload};
use data_plane::engine::{EngineHandle, EngineOptions};
use ingest_engine::collector::CollectorViewOptions;
use ingest_engine::engine::PrecomputeMode;
use planner::{plan_workload, DeploymentInputs};
use serde_json::{json, Value};
use tracing::field::{Field, Visit};
use tracing_subscriber::layer::{Context, SubscriberExt};
use tracing_subscriber::Layer;

/// One plan to pin, with the collector views it is installed with.
struct Case {
    name: String,
    /// One line on what the case shows.
    about: String,
    plan: Result<InstallablePlan, String>,
    collector_views: BTreeSet<usize>,
    /// Also pin the plan with query-time sharing off.
    sharing_off_too: bool,
}

impl Case {
    fn planned(
        name: &str,
        about: &str,
        workload: &PlanningWorkload,
        inputs: &DeploymentInputs,
    ) -> Self {
        Self {
            name: name.into(),
            about: about.into(),
            plan: plan_workload(workload, inputs)
                .map(|(plan, _)| plan)
                .map_err(|error| format!("{error:#}")),
            collector_views: BTreeSet::new(),
            sharing_off_too: false,
        }
    }
}

/// The threads of each pool and the switches one installation is pinned with.
#[derive(Clone, Copy)]
struct Config {
    threads: usize,
    build_as_samples_arrive: bool,
    share_query_time_results: bool,
}

impl Config {
    fn header(&self) -> String {
        format!(
            "== threads: ingest {t}, close-time {t}, query {t}; build as samples arrive: {}; query-time sharing: {} ==",
            if self.build_as_samples_arrive {
                "allowed"
            } else {
                "off"
            },
            if self.share_query_time_results {
                "on"
            } else {
                "off"
            },
            t = self.threads,
        )
    }
}

fn configs(case: &Case) -> Vec<Config> {
    let mut configs = Vec::new();
    for threads in [1, 4] {
        for build_as_samples_arrive in [false, true] {
            configs.push(Config {
                threads,
                build_as_samples_arrive,
                share_query_time_results: true,
            });
        }
    }
    if case.sharing_off_too {
        configs.push(Config {
            threads: 4,
            build_as_samples_arrive: false,
            share_query_time_results: false,
        });
    }
    configs
}

// ── What the install log says ───────────────────────────────────────────

/// One log event's fields, by name, each as its `Debug` text.
type EventFields = BTreeMap<String, String>;

/// Each install log event's message and fields.
#[derive(Clone, Default)]
struct InstallLog(Arc<Mutex<Vec<(String, EventFields)>>>);

impl InstallLog {
    /// The fields of every event whose message starts with `message`.
    fn events(&self, message: &str) -> Vec<EventFields> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, _)| m.starts_with(message))
            .map(|(_, fields)| fields.clone())
            .collect()
    }
}

struct Fields(BTreeMap<String, String>);

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().into(), format!("{value:?}"));
    }
}

impl<S: tracing::Subscriber> Layer<S> for InstallLog {
    fn on_event(&self, event: &tracing::Event<'_>, _: Context<'_, S>) {
        let mut fields = Fields(BTreeMap::new());
        event.record(&mut fields);
        let message = fields.0.remove("message").unwrap_or_default();
        self.0.lock().unwrap().push((message, fields.0));
    }
}

// ── One installation, as text ───────────────────────────────────────────

/// `ms` as the shortest of `1h`, `5m`, `10s`, `250ms`.
fn duration(ms: i64) -> String {
    match ms {
        _ if ms > 0 && ms % 3_600_000 == 0 => format!("{}h", ms / 3_600_000),
        _ if ms > 0 && ms % 60_000 == 0 => format!("{}m", ms / 60_000),
        _ if ms > 0 && ms % 1_000 == 0 => format!("{}s", ms / 1_000),
        _ => format!("{ms}ms"),
    }
}

/// The value of label `name` in a Prometheus label list `labels`.
fn label<'a>(labels: &'a str, name: &str) -> &'a str {
    let start = labels
        .find(&format!("{name}=\""))
        .unwrap_or_else(|| panic!("no {name} in {labels}"))
        + name.len()
        + 2;
    let end = start + labels[start..].find('"').unwrap();
    &labels[start..end]
}

/// The operator of node `id` of `plan`, such as `SummaryEstimate`.
fn operator(plan: &InstallablePlan, id: usize) -> String {
    let node = plan.dag.nodes.iter().find(|n| n.id == id).unwrap();
    let payload = serde_json::to_value(&node.payload).unwrap();
    let kind = payload.as_object().and_then(|o| o.values().next()).unwrap();
    match kind {
        Value::Object(o) => o.keys().next().unwrap().clone(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// Installs `plan` as `config` says and writes what the engine decided.
fn installed(plan: &InstallablePlan, collector_views: &BTreeSet<usize>, config: Config) -> String {
    let options = EngineOptions {
        ingest_threads: config.threads,
        precompute_threads: config.threads,
        query_threads: config.threads,
        precompute_mode: if config.build_as_samples_arrive {
            PrecomputeMode::Push
        } else {
            PrecomputeMode::Window
        },
        share_one_evaluation_results: config.share_query_time_results,
        collector: CollectorViewOptions {
            views: collector_views.clone(),
            ..CollectorViewOptions::default()
        },
        ..common::no_forward_options()
    };
    let log = InstallLog::default();
    let subscriber = tracing_subscriber::registry().with(log.clone());
    let spawned = tracing::subscriber::with_default(subscriber, || {
        EngineHandle::spawn(serde_json::to_string(plan).unwrap(), options)
    });
    let mut out = String::new();
    let handle = match spawned {
        Ok((handle, _)) => handle,
        Err(error) => {
            writeln!(out, "install refused: {error:#}").unwrap();
            return out;
        }
    };

    // The refresh groups as the engine runs them, in its order.
    let metrics = handle.metrics();
    let groups: Vec<(i64, Vec<usize>)> = metrics
        .precompute
        .iter()
        .map(|(labels, _)| {
            let views = label(labels, "views")
                .split(',')
                .filter(|v| !v.is_empty())
                .map(|v| v.parse().unwrap())
                .collect();
            (label(labels, "window_ms").parse().unwrap(), views)
        })
        .collect();
    let group_of: BTreeMap<usize, usize> = groups
        .iter()
        .enumerate()
        .flat_map(|(group, (_, views))| views.iter().map(move |&v| (v, group)))
        .collect();
    // The groups the probe ran on, and whether it let each build as
    // samples arrive.
    let probed: BTreeMap<usize, bool> = log
        .events("push probe")
        .iter()
        .map(|fields| {
            (
                fields["group"].parse().unwrap(),
                fields["pushable"] == "true",
            )
        })
        .collect();
    let view_inputs: BTreeMap<usize, Vec<usize>> = plan
        .materialized_views()
        .unwrap()
        .into_iter()
        .map(|v| (v.node_id, v.inputs.materialized_views.clone()))
        .collect();

    writeln!(
        out,
        "ingest: shards {t}, close-time workers {t}",
        t = config.threads
    )
    .unwrap();
    for (group, (width_ms, views)) in groups.iter().enumerate() {
        let from_collector = views.iter().all(|v| collector_views.contains(v));
        let parts = metrics.precompute_windows[group]
            .parts
            .load(std::sync::atomic::Ordering::Relaxed) as usize;
        let (copies, built) = match probed.get(&group) {
            _ if from_collector => (1, "by the collector"),
            Some(true) => (config.threads, "as samples arrive"),
            Some(false) => (
                parts,
                "when the window closes (the probe refused building as samples arrive)",
            ),
            None if config.build_as_samples_arrive => (
                parts,
                "when the window closes (not a candidate to build as samples arrive)",
            ),
            None => (parts, "when the window closes"),
        };
        let parallelism = if copies > 1 {
            format!(
                "data parallelism ×{copies} by series_id % {copies}, merge: concatenate at window close"
            )
        } else {
            "no data parallelism".into()
        };
        let waits_for: BTreeSet<usize> = if from_collector {
            BTreeSet::new()
        } else {
            views
                .iter()
                .flat_map(|v| view_inputs.get(v).into_iter().flatten())
                .filter_map(|read| group_of.get(read).copied())
                .filter(|&read| read != group)
                .collect()
        };
        let waits_for = if waits_for.is_empty() {
            "-".to_string()
        } else {
            let groups: Vec<String> = waits_for.iter().map(|g| format!("g{g}")).collect();
            groups.join(",")
        };
        let views: Vec<String> = views.iter().map(ToString::to_string).collect();
        writeln!(
            out,
            "refresh group g{group} [{} views: {}]: {parallelism}; built: {built}; waits for: {waits_for}",
            duration(*width_ms),
            views.join(","),
        )
        .unwrap();
    }

    writeln!(
        out,
        "query: workers {t}, data parallelism by time: {t} range steps in flight",
        t = config.threads
    )
    .unwrap();
    let shared: Vec<usize> = log
        .events("query-time OneEvaluation nodes shared")
        .first()
        .map(|fields| {
            fields["shared"]
                .trim_matches(|c| c == '{' || c == '}')
                .split(',')
                .filter(|s| !s.trim().is_empty())
                .map(|s| s.trim().parse().unwrap())
                .collect()
        })
        .unwrap_or_default();
    assert_eq!(shared.len(), handle.shared_nodes());
    if shared.is_empty() {
        writeln!(out, "shared query-time nodes: none").unwrap();
    }
    for node in shared {
        writeln!(
            out,
            "shared query-time node {node} ({}): a run of its own, computed once per evaluation time by the first query run reading it; the other runs wait",
            operator(plan, node)
        )
        .unwrap();
    }
    handle.stop();
    assert!(handle.wait_stopped(Duration::from_secs(30)));
    out
}

fn snapshot(case: &Case) -> String {
    let mut out = format!("# {}: {}\n", case.name, case.about);
    if !case.collector_views.is_empty() {
        let views: Vec<String> = case
            .collector_views
            .iter()
            .map(ToString::to_string)
            .collect();
        writeln!(out, "# collector views: {}", views.join(",")).unwrap();
    }
    let plan = match &case.plan {
        Ok(plan) => plan,
        Err(error) => {
            writeln!(out, "planning failed: {error}").unwrap();
            return out;
        }
    };
    let views: Vec<String> = plan
        .materialized_views()
        .unwrap()
        .iter()
        .map(|v| format!("{} {}", v.node_id, operator(plan, v.node_id)))
        .collect();
    let views = if views.is_empty() {
        "none".to_string()
    } else {
        views.join(", ")
    };
    writeln!(out, "# plan views: {views}").unwrap();
    for config in configs(case) {
        writeln!(out, "\n{}", config.header()).unwrap();
        out.push_str(&installed(plan, &case.collector_views, config));
    }
    out
}

// ── The cases ───────────────────────────────────────────────────────────

/// A workload of PromQL `queries`, each evaluated every 10 s, over
/// `metrics` (`*_total` counters, the others gauges) of 16 series sampled
/// every second.
fn synthetic_workload(queries: &[&str], metrics: &[&str]) -> PlanningWorkload {
    let sources: serde_json::Map<String, Value> = metrics
        .iter()
        .map(|metric| {
            let kind = if metric.ends_with("_total") {
                "counter"
            } else {
                "gauge"
            };
            let source = json!({"series_count": 16, "sample_interval": 1000,
                "metric_type": kind, "column_signs": {"value": "non_negative"}});
            (metric.to_string(), source)
        })
        .collect();
    let queries: Vec<Value> = queries
        .iter()
        .map(|query| {
            json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.01,
                    "accuracy_scope": "whole_result"}},
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": queries},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 16.0 * metrics.len() as f64}},
          "sources": sources},
    }))
    .unwrap()
}

fn synthetic_cases() -> Vec<Case> {
    let raw_not_kept = common::inputs(false);
    let synthetic = |name: &str, about: &str, queries: &[&str], metrics: &[&str]| {
        Case::planned(
            name,
            about,
            &synthetic_workload(queries, metrics),
            &raw_not_kept,
        )
    };
    let mut cases = vec![
        synthetic(
            "synthetic-per-series-quantile",
            "a per-series quantile sketch: every node computes each series alone",
            &["quantile_over_time(0.99, lat[1m])"],
            &["lat"],
        ),
        synthetic(
            "synthetic-chain-reads-another-group",
            "a long quantile over a chain of windows: a group reads another group's views",
            &["quantile_over_time(0.99, lat[1h])"],
            &["lat"],
        ),
        synthetic(
            "synthetic-order-sensitive-mix",
            "an order-sensitive view planned in one group with a plain one: the engine splits them",
            &["sum_over_time(data[30s])", "rate(data_total[30s])"],
            &["data", "data_total"],
        ),
    ];

    // The Planner keeps every PromQL view per series; SQL GROUP BY
    // views combine rows of several series.
    let sql = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/sql");
    let read = |file: &str| std::fs::read_to_string(sql.join(file)).unwrap();
    cases.push(Case::planned(
        "sql-group-by-shapes",
        "SQL GROUP BY queries (tests/sql/clickhouse-sql-shapes.json), raw data not kept: views that combine series",
        &serde_json::from_str(&read("clickhouse-sql-shapes.json")).unwrap(),
        &DeploymentInputs {
            sql_tables: serde_json::from_str(&read("tables.json")).unwrap(),
            ..common::inputs(false)
        },
    ));

    // A collector builds the quantile view: it becomes a group of its own.
    let mut collector = Case::planned(
        "synthetic-collector-view",
        "a collector builds the per-series quantile view",
        &synthetic_workload(&["quantile_over_time(0.99, lat[1m])"], &["lat"]),
        &common::inputs_without_levels(false),
    );
    if let Ok(plan) = &collector.plan {
        collector.collector_views = plan
            .dag
            .nodes
            .iter()
            .filter(|node| operator(plan, node.id) == "SummaryTumblingWindowChain")
            .map(|node| node.id)
            .collect();
    }
    cases.push(collector);

    let mut shared = Case::planned(
        "synthetic-shared-one-evaluation",
        "two queries read one query-time OneEvaluation node (raw data kept)",
        &common::workload("example1"),
        &common::inputs(true),
    );
    shared.sharing_off_too = true;
    cases.push(shared);
    cases
}

/// Each corpus workload planned for a deployment that keeps raw data (the
/// backend's default; queries may read raw data) and for one that does not
/// (every query reads views).
fn corpus_cases() -> Vec<Case> {
    let mut cases = Vec::new();
    for (name, workload) in common::workloads("") {
        for (suffix, raw_data_retained) in [("raw-kept", true), ("raw-not-kept", false)] {
            cases.push(Case::planned(
                &format!("{name}.{suffix}"),
                &format!(
                    "corpus workload, raw data {}",
                    if raw_data_retained {
                        "kept"
                    } else {
                        "not kept"
                    }
                ),
                &workload,
                &common::inputs(raw_data_retained),
            ));
        }
    }
    cases
}

fn snapshots_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/parallelism")
}

/// Compares (or with `UPDATE_PARALLELISM_SNAPSHOTS` set, rewrites) each
/// case's snapshot, and fails listing every case that differs.
fn check(cases: Vec<Case>) {
    let update = std::env::var_os("UPDATE_PARALLELISM_SNAPSHOTS").is_some();
    let mut differ = Vec::new();
    for case in cases {
        let path = snapshots_dir().join(format!("{}.txt", case.name));
        let actual = snapshot(&case);
        if update {
            std::fs::create_dir_all(snapshots_dir()).unwrap();
            std::fs::write(&path, &actual).unwrap();
            continue;
        }
        let expected = std::fs::read_to_string(&path).unwrap_or_default();
        if actual != expected {
            differ.push(format!(
                "{}:\n--- expected\n{expected}\n+++ actual\n{actual}",
                path.display()
            ));
        }
    }
    assert!(
        differ.is_empty(),
        "parallelism decisions changed (UPDATE_PARALLELISM_SNAPSHOTS=1 rewrites them):\n{}",
        differ.join("\n")
    );
}

/// Every corpus workload's plan is parallelized as its snapshot records.
#[test]
fn corpus_parallelism_matches_snapshots() {
    check(corpus_cases());
}

/// Each synthetic case (one decision each: data parallelism by series,
/// waits, the order-sensitive and collector splits, series combined, shared
/// query-time nodes) is parallelized as its snapshot records.
#[test]
fn synthetic_parallelism_matches_snapshots() {
    check(synthetic_cases());
}
