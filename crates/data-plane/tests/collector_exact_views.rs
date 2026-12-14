//! Collector views of exact accumulators (`sum`, `count`, `avg`, `min` and
//! `max_over_time`): their states arrive over OTLP as the executor's view
//! layout of each state (`StateColumn::view_bytes`, the fixed-width record
//! this data plane stores the state as) behind the collector's sequence
//! frame, are checked, staged, deduplicated by state sequence and merged,
//! committed when their request ends, and answer every query as the views
//! the data plane builds from the same samples do. A correction of a
//! committed window (a delta of its state sequence) merges into it; its repeat is
//! a duplicate, and a later correction with the same bytes is not.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use asap_planner::InstallablePlan;
use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use control_plane::plan_workload;
use data_plane::engine::EngineOptions;
use data_plane::{router, DataPlane};
use http_body_util::BodyExt;
use otlp::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use otlp::proto::common::v1::{any_value, AnyValue, KeyValue};
use otlp::proto::metrics::v1::{
    metric::Data, Metric, ResourceMetrics, ScopeMetrics, Summary, SummaryDataPoint,
};
use precompute::collector::CollectorViewOptions;
use precompute::engine::PrecomputeMode;
use precompute::ingestion::IngestionOptions;
use prometheus_remote_write::{Label, Sample, TimeSeries};
use serde_json::{json, Value};
use tower::ServiceExt;

const QUERIES: [&str; 5] = [
    "sum_over_time(data[5m])",
    "count_over_time(data[5m])",
    "avg_over_time(data[5m])",
    "min_over_time(data[5m])",
    "max_over_time(data[5m])",
];
const JOBS: [&str; 2] = ["a", "b"];
const RANGE_MS: i64 = 300_000;

/// An exact family a chain of the plan builds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Kind {
    Sum,
    Count,
    Min,
    Max,
}

/// The plan of [`QUERIES`] with no raw data kept and one level per chain,
/// and its chains: node id and family; all of one width, returned too.
fn plan() -> (InstallablePlan, BTreeMap<usize, Kind>, i64) {
    let entries: Vec<Value> = QUERIES
        .iter()
        .map(|query| {
            json!({
                "query": query,
                "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
                "requirements": {},
                "predictability": {"predictable": {"known_at": null}},
            })
        })
        .collect();
    let workload = serde_json::from_value(json!({
        "query_workload": {"language": "promql", "repeating_queries": entries},
        "data_workload": {"arrival": {"ingesting": {"rows_per_second": 100000.0}},
          "sources": {"data": {"series_count": 10000, "sample_interval": 100,
            "metric_type": "gauge"}}},
    }))
    .unwrap();
    let plan = plan_workload(&workload, &common::inputs_without_levels(false))
        .unwrap()
        .0;
    let mut chains = BTreeMap::new();
    let mut widths = BTreeSet::new();
    for node in &plan.dag.nodes {
        let node = serde_json::to_value(node).unwrap();
        let chain = &node["payload"]["ASAP"]["SummaryTumblingWindowChain"];
        if chain.is_null() {
            continue;
        }
        let kind = match chain["summary_type"]["ExactAggregate"][0].as_str() {
            Some("Sum") => Kind::Sum,
            Some("Count") => Kind::Count,
            Some("Min") => Kind::Min,
            Some("Max") => Kind::Max,
            other => panic!("not an exact chain: {other:?}"),
        };
        widths.insert(chain["tumbling_window_width_ms"].as_i64().unwrap());
        chains.insert(node["id"].as_u64().unwrap() as usize, kind);
    }
    let mut kinds: Vec<Kind> = chains.values().copied().collect();
    kinds.sort();
    assert_eq!(kinds, [Kind::Sum, Kind::Count, Kind::Min, Kind::Max]);
    let [width_ms] = widths.into_iter().collect::<Vec<_>>()[..] else {
        panic!("chains of several widths")
    };
    (plan, chains, width_ms)
}

/// A sample value of `job` at second `s`, exact in binary, so every sum is
/// exact in any order.
fn value(job: &str, s: i64) -> f64 {
    (s % 97) as f64 + if job == "a" { 0.5 } else { -3.25 }
}

/// One second's samples of `job` in `(from_ms, to_ms]`.
fn samples(job: &str, from_ms: i64, to_ms: i64) -> Vec<(i64, f64)> {
    (from_ms / 1000 + 1..=to_ms / 1000)
        .map(|s| (s * 1000, value(job, s)))
        .collect()
}

/// The state of `kind` over `samples` on the wire ([`framed`]): the
/// executor's view layout, little-endian 8-byte words. `Sum`: sum, compensation, seen; `Count`:
/// count; `Min`/`Max`: present, value.
fn record(kind: Kind, samples: &[(i64, f64)]) -> Vec<u8> {
    let values = samples.iter().map(|(_, v)| *v);
    let present = u64::from(!samples.is_empty());
    let words: Vec<u64> = match kind {
        Kind::Sum => vec![values.sum::<f64>().to_bits(), 0, present],
        Kind::Count => vec![samples.len() as u64],
        Kind::Min => vec![present, values.fold(f64::INFINITY, f64::min).to_bits()],
        Kind::Max => vec![present, values.fold(f64::NEG_INFINITY, f64::max).to_bits()],
    };
    let record: Vec<u8> = words.iter().flat_map(|w| w.to_le_bytes()).collect();
    framed(1, kind.code(), &record)
}

/// The wire form of an exact state: format version, kind, record.
fn framed(version: u8, kind: u8, record: &[u8]) -> Vec<u8> {
    [&[version, kind][..], record].concat()
}

impl Kind {
    /// The kind byte of the wire form: 0 `Sum`, 1 `Count`, 2 `Min`, 3 `Max`.
    fn code(self) -> u8 {
        match self {
            Kind::Sum => 0,
            Kind::Count => 1,
            Kind::Min => 2,
            Kind::Max => 3,
        }
    }
}

/// The query time: a multiple of the 10 s evaluation interval, 20 s ago,
/// so every window it reads has ended.
fn query_time_ms() -> i64 {
    let now = precompute::ingestion::wall_clock_ms();
    now - now.rem_euclid(10_000) - 20_000
}

fn no_forward(stream_start_ms: i64) -> EngineOptions {
    EngineOptions {
        no_forward: true,
        ingestion: IngestionOptions {
            allowed_lateness_ms: 0,
            stream_start_ms: Some(stream_start_ms),
            ..IngestionOptions::default()
        },
        ..EngineOptions::default()
    }
}

fn data_plane(plan: &InstallablePlan, options: EngineOptions) -> (Router, Arc<DataPlane>) {
    let plan = serde_json::to_string(plan).unwrap();
    let state =
        Arc::new(DataPlane::with_options(plan, "http://127.0.0.1:1".into(), options).unwrap());
    (router(state.clone()), state)
}

/// A data plane whose collector builds every chain of `chains`.
fn collector_data_plane(
    plan: &InstallablePlan,
    chains: &BTreeMap<usize, Kind>,
) -> (Router, Arc<DataPlane>) {
    let options = EngineOptions {
        precompute_mode: PrecomputeMode::Push,
        collector: CollectorViewOptions {
            plan_id: Some(plan.dag.plan_id()),
            views: chains.keys().copied().collect(),
            ..CollectorViewOptions::default()
        },
        ..no_forward(0)
    };
    data_plane(plan, options)
}

/// Each query's answer at `time_ms` from a data plane that builds the
/// views itself from the samples in `(time_ms − 5 m, time_ms]`.
async fn built_here(plan: &InstallablePlan, time_ms: i64) -> Vec<Value> {
    let (app, _state) = data_plane(plan, no_forward(time_ms - RANGE_MS));
    let timeseries = JOBS
        .iter()
        .map(|job| TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "data".into(),
                },
                Label {
                    name: "job".into(),
                    value: (*job).into(),
                },
            ],
            samples: samples(job, time_ms - RANGE_MS, time_ms)
                .into_iter()
                .map(|(timestamp, value)| Sample { timestamp, value })
                .collect(),
        })
        .collect();
    common::remote_write(&app, timeseries).await;
    common::barrier(&app, time_ms).await;
    answers(&app, time_ms).await
}

/// Each query's answer at `time_ms`.
async fn answers(app: &Router, time_ms: i64) -> Vec<Value> {
    let mut out = Vec::new();
    for query in QUERIES {
        let (status, _, body) = common::get(app, &common::instant_uri(query, time_ms / 1000)).await;
        assert_eq!(status, StatusCode::OK, "{query}: {body}");
        assert_eq!(
            body["data"]["result"].as_array().unwrap().len(),
            JOBS.len(),
            "{query}: {body}"
        );
        out.push(body);
    }
    out
}

fn text(key: &str, value: &str) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue {
            value: Some(any_value::Value::StringValue(value.into())),
        }),
    }
}

/// One state: `job`'s state `bytes` of the window ending at `end_ms`,
/// record `sequence` of its state sequence from collector instance `instance_id`: a
/// full when 0, else a delta on the record before.
struct State {
    job: &'static str,
    end_ms: i64,
    bytes: Vec<u8>,
    instance_id: u64,
    sequence: u64,
}

/// The OTLP body of `states` of view `node`, as the collector's codec
/// writes it: one metric per collector instance (the instance id is metric
/// metadata), each state behind its sequence frame.
fn body(plan: &InstallablePlan, node: usize, width_ms: i64, states: &[State]) -> Vec<u8> {
    let view = plan
        .materialized_views()
        .unwrap()
        .into_iter()
        .find(|view| view.node_id == node)
        .unwrap();
    let key = serde_json::to_value(view.view_state_key()).unwrap();
    let instance_ids: BTreeSet<u64> = states.iter().map(|state| state.instance_id).collect();
    let metrics = instance_ids
        .into_iter()
        .map(|instance_id| {
            let metadata = vec![
                text("asap.plan_id", view.plan_id()),
                KeyValue {
                    key: "asap.node_id".into(),
                    value: Some(AnyValue {
                        value: Some(any_value::Value::IntValue(node as i64)),
                    }),
                },
                text("asap.view_state_key", &key.to_string()),
                text("asap.collector_instance_id", &instance_id.to_string()),
            ];
            let data_points = states
                .iter()
                .filter(|state| state.instance_id == instance_id)
                .map(|state| SummaryDataPoint {
                    attributes: vec![
                        text("job", state.job),
                        KeyValue {
                            key: "sketch.envelope".into(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::BytesValue(
                                    asap_collector_contract::StateSequence {
                                        collector_instance_id: state.instance_id,
                                        sequence: state.sequence,
                                    }
                                    .frame(&state.bytes),
                                )),
                            }),
                        },
                    ],
                    start_time_unix_nano: ((state.end_ms - width_ms) * 1_000_000) as u64,
                    time_unix_nano: (state.end_ms * 1_000_000) as u64,
                    count: 1,
                    ..Default::default()
                })
                .collect();
            Metric {
                name: format!("data.asap_view.{node}"),
                metadata,
                data: Some(Data::Summary(Summary { data_points })),
                ..Default::default()
            }
        })
        .collect();
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    prost::Message::encode_to_vec(&request)
}

/// Posts an OTLP body; returns the reply's rejected points.
async fn post(app: &Router, body: Vec<u8>) -> i64 {
    let response = app
        .clone()
        .oneshot(
            Request::post("/v1/metrics")
                .header(header::CONTENT_TYPE, "application/x-protobuf")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let reply: ExportMetricsServiceResponse = prost::Message::decode(&bytes[..]).unwrap();
    reply.partial_success.map_or(0, |p| p.rejected_data_points)
}

/// The value of `/metrics` line `line` (exactly that series), 0 if absent.
fn metric(state: &DataPlane, line: &str) -> f64 {
    state
        .engine
        .render_metrics()
        .lines()
        .find_map(|l| l.strip_prefix(line)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or(0.0)
}

/// Waits until `/metrics` line `line` reaches `at_least`.
async fn wait_for(state: &DataPlane, line: &str, at_least: f64) {
    for _ in 0..200 {
        if metric(state, line) >= at_least {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "{line} stayed below {at_least}:\n{}",
        state.engine.render_metrics()
    );
}

fn outcome(node: usize, outcome: &str) -> String {
    format!("asap_collector_states_total{{node_id=\"{node}\",outcome=\"{outcome}\"}}")
}

fn committed(node: usize) -> String {
    format!("asap_collector_view_windows_total{{node_id=\"{node}\",outcome=\"committed\"}}")
}

/// Each job's state of `kind` per window of `(time_ms − 5 m, time_ms]`;
/// job `a`'s newest window holds only the samples `keep` keeps of it.
fn states(
    kind: Kind,
    width_ms: i64,
    time_ms: i64,
    keep: impl Fn(&[(i64, f64)]) -> Vec<(i64, f64)>,
) -> Vec<State> {
    let mut states = Vec::new();
    for job in JOBS {
        let mut end_ms = time_ms - RANGE_MS + width_ms;
        while end_ms <= time_ms {
            let mut window = samples(job, end_ms - width_ms, end_ms);
            if job == "a" && end_ms == time_ms {
                window = keep(&window);
            }
            states.push(State {
                job,
                end_ms,
                bytes: record(kind, &window),
                instance_id: 1,
                sequence: 0,
            });
            end_ms += width_ms;
        }
    }
    states
}

/// The views the collector builds answer every query exactly as the views
/// the data plane builds from the same samples; `data`'s raw samples, read
/// by those views only, are not stored.
#[tokio::test(flavor = "multi_thread")]
async fn exact_collector_states_answer_as_the_views_built_here() {
    let (plan, chains, width_ms) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, &chains);
    for (&node, &kind) in &chains {
        let states = states(kind, width_ms, time_ms, <[_]>::to_vec);
        assert_eq!(post(&app, body(&plan, node, width_ms, &states)).await, 0);
        wait_for(&state, &committed(node), (RANGE_MS / width_ms) as f64).await;
        assert_eq!(
            metric(&state, &outcome(node, "staged")),
            states.len() as f64
        );
    }
    assert_eq!(answers(&app, time_ms).await, expected);

    let timeseries = vec![TimeSeries {
        labels: vec![Label {
            name: "__name__".into(),
            value: "data".into(),
        }],
        samples: vec![Sample {
            timestamp: time_ms,
            value: 1.0,
        }],
    }];
    common::remote_write(&app, timeseries).await;
    for _ in 0..100 {
        if state.engine.stats().samples_unrouted == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(state.engine.stats().samples_unrouted, 1);
}

/// Job `a`'s newest window arrives in one request as two partials, the
/// full of collector instance 1 and the full of instance 2 (merged at
/// staging), with a repeat of the first (a duplicate); after the windows
/// commit, a correction of the window before it (instance 1's delta of its
/// late samples) merges into it, and the correction sent again is a
/// duplicate. Every query then answers as if every sample had come on
/// time.
#[tokio::test(flavor = "multi_thread")]
async fn exact_partials_and_corrections_merge_and_repeats_are_duplicates() {
    let (plan, chains, width_ms) = plan();
    let time_ms = query_time_ms();
    let expected = built_here(&plan, time_ms).await;

    let (app, state) = collector_data_plane(&plan, &chains);
    let newest = samples("a", time_ms - width_ms, time_ms);
    let (first, second) = newest.split_at(2);
    let before = time_ms - width_ms;
    let older = samples("a", before - width_ms, before);
    let (on_time, late) = older.split_at(older.len() - 1);
    for (&node, &kind) in &chains {
        let mut all = states(kind, width_ms, time_ms, |_| first.to_vec());
        all.iter_mut()
            .find(|s| s.job == "a" && s.end_ms == before)
            .unwrap()
            .bytes = record(kind, on_time);
        let full = |instance_id: u64, samples: &[(i64, f64)]| State {
            job: "a",
            end_ms: time_ms,
            bytes: record(kind, samples),
            instance_id,
            sequence: 0,
        };
        all.push(full(2, second));
        all.push(full(1, first));
        assert_eq!(post(&app, body(&plan, node, width_ms, &all)).await, 0);
        wait_for(&state, &committed(node), (RANGE_MS / width_ms) as f64).await;
        assert_eq!(metric(&state, &outcome(node, "merged")), 1.0, "{kind:?}");
        assert_eq!(metric(&state, &outcome(node, "duplicate")), 1.0, "{kind:?}");
        let correction = || State {
            job: "a",
            end_ms: before,
            bytes: record(kind, late),
            instance_id: 1,
            sequence: 1,
        };
        for _ in 0..2 {
            assert_eq!(
                post(&app, body(&plan, node, width_ms, &[correction()])).await,
                0
            );
        }
        assert_eq!(
            metric(&state, &outcome(node, "merged_late")),
            1.0,
            "{kind:?}"
        );
        assert_eq!(metric(&state, &outcome(node, "duplicate")), 2.0, "{kind:?}");
    }
    assert_eq!(answers(&app, time_ms).await, expected);
}

/// Two corrections of one window with the same bytes (two late samples of
/// equal value, each sent alone: two `Count` 1 records, two `Sum`s of the
/// same value) are two records of their state sequence, sequences 1 and 2: both
/// merge, so the window counts both samples. Telling a repeat by its bytes
/// would drop the second.
#[tokio::test(flavor = "multi_thread")]
async fn equal_bytes_corrections_with_distinct_sequences_both_merge() {
    let (plan, chains, width_ms) = plan();
    let time_ms = query_time_ms();
    let (app, state) = collector_data_plane(&plan, &chains);
    let before = time_ms - width_ms;
    let window = samples("a", before - width_ms, before);
    // The last two samples late, given the same value.
    let (on_time, _) = window.split_at(window.len() - 2);
    let late_value = 42.5;
    let mut all_samples = on_time.to_vec();
    all_samples.extend(
        window[window.len() - 2..]
            .iter()
            .map(|(t, _)| (*t, late_value)),
    );
    for (&node, &kind) in &chains {
        let mut all = states(kind, width_ms, time_ms, <[_]>::to_vec);
        all.iter_mut()
            .find(|s| s.job == "a" && s.end_ms == before)
            .unwrap()
            .bytes = record(kind, on_time);
        assert_eq!(post(&app, body(&plan, node, width_ms, &all)).await, 0);
        wait_for(&state, &committed(node), (RANGE_MS / width_ms) as f64).await;
        let correction = |sequence: u64| State {
            job: "a",
            end_ms: before,
            bytes: record(kind, &[(before, late_value)]),
            instance_id: 1,
            sequence,
        };
        assert_eq!(correction(1).bytes, correction(2).bytes);
        for sequence in [1, 2] {
            assert_eq!(
                post(&app, body(&plan, node, width_ms, &[correction(sequence)])).await,
                0
            );
        }
        assert_eq!(
            metric(&state, &outcome(node, "merged_late")),
            2.0,
            "{kind:?}"
        );
        assert_eq!(metric(&state, &outcome(node, "duplicate")), 0.0, "{kind:?}");
    }
    // Job `a`'s samples over the range, the two late ones at their value:
    // the count and the sum include both.
    let mut range: Vec<f64> = samples("a", time_ms - RANGE_MS, time_ms)
        .into_iter()
        .filter(|(t, _)| *t <= before - width_ms || *t > before)
        .map(|(_, v)| v)
        .collect();
    range.extend(all_samples.iter().map(|(_, v)| *v));
    let job_a = |body: &Value| -> f64 {
        body["data"]["result"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["metric"]["job"] == "a")
            .unwrap()["value"][1]
            .as_str()
            .unwrap()
            .parse()
            .unwrap()
    };
    let answers = answers(&app, time_ms).await;
    assert_eq!(job_a(&answers[1]), range.len() as f64, "count_over_time");
    assert_eq!(
        job_a(&answers[0]),
        range.iter().sum::<f64>(),
        "sum_over_time"
    );
}

/// Bytes that are not a state of the view's family (a `Min` record sent
/// to the `Sum` view, three bytes, a `Sum` record without the header, of
/// format version 2, or framed as a `Max`; a `Max` state sent to the `Min`
/// view, a record of the same size) are rejected as `decode`.
#[tokio::test(flavor = "multi_thread")]
async fn bytes_that_are_not_the_views_record_are_rejected() {
    let (plan, chains, width_ms) = plan();
    let time_ms = query_time_ms();
    let (app, state) = collector_data_plane(&plan, &chains);
    let sum = *chains.iter().find(|(_, k)| **k == Kind::Sum).unwrap().0;
    let min = *chains.iter().find(|(_, k)| **k == Kind::Min).unwrap().0;
    let sum_record = record(Kind::Sum, &[(time_ms, 1.0)])[2..].to_vec();
    let max_state = record(Kind::Max, &[(time_ms, 1.0)]);
    let one = State {
        job: "a",
        end_ms: time_ms,
        bytes: max_state,
        instance_id: 6,
        sequence: 0,
    };
    assert_eq!(post(&app, body(&plan, min, width_ms, &[one])).await, 1);
    assert_eq!(
        metric(
            &state,
            &format!("asap_collector_states_rejected_total{{node_id=\"{min}\",reason=\"decode\"}}")
        ),
        1.0
    );
    for (instance_id, bytes) in [
        (1, record(Kind::Min, &[(time_ms, 1.0)])),
        (2, vec![1, 2, 3]),
        (3, sum_record.clone()),
        (4, framed(2, Kind::Sum.code(), &sum_record)),
        (5, framed(1, Kind::Max.code(), &sum_record)),
    ] {
        let one = State {
            job: "a",
            end_ms: time_ms,
            bytes,
            instance_id,
            sequence: 0,
        };
        assert_eq!(post(&app, body(&plan, sum, width_ms, &[one])).await, 1);
    }
    assert_eq!(
        metric(
            &state,
            &format!("asap_collector_states_rejected_total{{node_id=\"{sum}\",reason=\"decode\"}}")
        ),
        5.0
    );
}
