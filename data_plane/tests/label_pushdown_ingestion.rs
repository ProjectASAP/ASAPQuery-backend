//! Label predicate pushdown in ingestion runs: a view built at ingestion
//! from a `Scan` with a label matcher reads only the matching series'
//! rows, and `--no-label-pushdown` (`EngineOptions::label_pushdown`) turns
//! it off there too, with the same answers.

mod common;

use std::sync::Arc;

use axum::http::StatusCode;
use axum::Router;
use data_plane::engine::EngineOptions;
use data_plane::remote_write::{Label, Sample, TimeSeries};
use data_plane::{router, DataPlane};
use serde_json::{json, Value};

/// Four jobs of four series each; the query reads job `a`'s only.
const JOBS: [&str; 4] = ["a", "b", "c", "d"];
const PER_JOB: usize = 4;
const QUERY: &str = r#"sum by (instance) (sum_over_time(data{job="a"}[1m]))"#;

fn data_plane(label_pushdown: bool) -> (Router, Arc<DataPlane>) {
    // No raw data kept: the plan builds its views at ingestion.
    let plan = common::one_query_plan_json(QUERY, JOBS.len() * PER_JOB, json!({}));
    let options = EngineOptions {
        view_dir: None,
        label_pushdown,
        ..common::no_forward_options()
    };
    let state =
        Arc::new(DataPlane::with_options(plan, "http://127.0.0.1:1".into(), options).unwrap());
    (router(state.clone()), state)
}

/// One sample per second in `(0, to_s]` for every series, then a barrier
/// closing every window through `to_s`.
async fn write(app: &Router, to_s: i64) {
    let mut timeseries = Vec::new();
    for (j, job) in JOBS.iter().enumerate() {
        for i in 0..PER_JOB {
            let label = |name: &str, value: String| Label {
                name: name.into(),
                value,
            };
            timeseries.push(TimeSeries {
                labels: vec![
                    label("__name__", "data".into()),
                    label("instance", format!("i{i}")),
                    label("job", job.to_string()),
                ],
                samples: (1..=to_s)
                    .map(|s| Sample {
                        timestamp: s * 1000,
                        value: ((s * 7 + (j * PER_JOB + i) as i64) % 101) as f64,
                    })
                    .collect(),
            });
        }
    }
    common::remote_write(app, timeseries).await;
    common::barrier(app, to_s * 1000).await;
}

/// The ingestion runs' raw read rows: in the time ranges, returned.
fn ingestion_rows(state: &DataPlane) -> (f64, f64) {
    (
        common::metric(state, "asap_ingestion_raw_read_rows_in_time_range_total "),
        common::metric(state, "asap_ingestion_raw_read_rows_returned_total "),
    )
}

/// With pushdown, the ingestion runs return job `a`'s rows only (a quarter
/// of the rows in their time ranges); without it, every row; the answers
/// are the same.
#[tokio::test(flavor = "multi_thread")]
async fn ingestion_runs_follow_the_label_pushdown_switch() {
    let mut answers: Vec<Value> = Vec::new();
    for label_pushdown in [false, true] {
        let (app, state) = data_plane(label_pushdown);
        write(&app, 120).await;
        let (status, _, body) = common::get(&app, &common::instant_uri(QUERY, 120)).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body["data"]["result"].as_array().unwrap().len(),
            PER_JOB,
            "{body}"
        );
        let (in_range, returned) = ingestion_rows(&state);
        assert!(
            in_range > 0.0,
            "pushdown {label_pushdown}: no ingestion raw reads"
        );
        if label_pushdown {
            assert_eq!(returned * JOBS.len() as f64, in_range, "rows returned");
        } else {
            assert_eq!(returned, in_range, "rows returned");
        }
        state.engine.stop();
        answers.push(body["data"]["result"].clone());
    }
    assert_eq!(answers[0], answers[1], "answers with and without pushdown");
}
