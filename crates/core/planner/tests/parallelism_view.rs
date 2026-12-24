//! The parallelism viewer over the example workload of the parallelism
//! design (`tests/data/parallelism-example.json`): `q1`, a p99 of
//! `latency_seconds` over 1 h, and `q2`, its max by job where the job's
//! request rate is above 10.
//!
//! `UPDATE_PARALLELISM_VIEW=1` rewrites the snapshots instead of comparing.

use std::path::{Path, PathBuf};

use asap_planner::{InstallablePlan, PlanningWorkload};
use planner::parallelism_view::{DataParallelismView, EdgeKind, SCHEMA};
use planner::{
    parallelism_view, plan_parallelism, plan_workload, DeploymentInputs, ParallelismInputs,
    ParallelismView,
};

fn data(file: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data")
        .join(file)
}

fn example_plan() -> InstallablePlan {
    let text = std::fs::read_to_string(data("parallelism-example.json")).unwrap();
    let workload: PlanningWorkload = serde_json::from_str(&text).unwrap();
    plan_workload(&workload, &DeploymentInputs::default())
        .unwrap()
        .0
}

/// The example at the server's defaults on 16 cores: 4 shards, 4
/// close-time workers, 16 query workers, building as samples arrive allowed.
fn example_view(inputs: &ParallelismInputs) -> ParallelismView {
    let plan = example_plan();
    parallelism_view(&plan, &plan_parallelism(&plan, inputs).unwrap())
}

/// Compares `actual` with the file `name` (or rewrites it).
fn check_snapshot(name: &str, actual: &str) {
    let path = data(name);
    if std::env::var_os("UPDATE_PARALLELISM_VIEW").is_some() {
        std::fs::write(&path, actual).unwrap();
        return;
    }
    let expected = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        actual == expected,
        "{} differs (UPDATE_PARALLELISM_VIEW=1 rewrites it):\n--- expected\n{expected}\n+++ actual\n{actual}",
        path.display()
    );
}

/// The text the viewer prints for the example, pinned.
#[test]
fn text_of_the_example_matches_its_snapshot() {
    let view = example_view(&ParallelismInputs::defaults_for_cores(16));
    check_snapshot("parallelism-example.txt", &view.to_text());
}

/// The JSON document reads back to the same view, names its schema, and
/// is the fixture the page's script test (`viewer.test.js`) colors.
#[test]
fn json_round_trips_and_names_its_schema() {
    let view = example_view(&ParallelismInputs::defaults_for_cores(16));
    let json = serde_json::to_string_pretty(&view).unwrap();
    let back: ParallelismView = serde_json::from_str(&json).unwrap();
    assert_eq!(back, view);
    assert_eq!(view.schema, SCHEMA);
    check_snapshot("parallelism-example.view.json", &format!("{json}\n"));
}

/// The page is one file that opens offline: no URL at all (so no external
/// script or style), no `<script src>` or `<link>`, every placeholder
/// filled, and the view inline.
#[test]
fn the_html_page_has_no_external_url() {
    let view = example_view(&ParallelismInputs::defaults_for_cores(16));
    let html = view.to_html();
    for forbidden in [
        "http://",
        "https://",
        "<script src",
        "<link",
        "@import",
        "/*VIEW_JSON*/",
        "/*LEGEND_JSON*/",
        "/*VIEWER_JS*/",
    ] {
        assert!(!html.contains(forbidden), "the page holds {forbidden:?}");
    }
    assert!(html.contains(&format!("\"schema\":\"{SCHEMA}\"")));
    assert!(html.contains("function render("));
}

/// Building when the window closes, each copy of a task split by series
/// reads every sample of the window: its `Scan` is duplicated, once per
/// copy, and the task's views are merge points (concatenate).
#[test]
fn built_when_the_window_closes_a_split_tasks_scan_is_duplicated() {
    let inputs = ParallelismInputs {
        build_as_samples_arrive: false,
        ..ParallelismInputs::defaults_for_cores(16)
    };
    let view = example_view(&inputs);
    let split: Vec<_> = view
        .ingest
        .tasks
        .iter()
        .filter(|task| task.data_parallelism == DataParallelismView::BySeries { copies: 4 })
        .collect();
    assert!(!split.is_empty(), "{}", view.to_text());
    for task in split {
        for placement in &task.nodes {
            let node = view.nodes.iter().find(|n| n.id == placement.node).unwrap();
            let scan = node.operator == "Scan";
            assert_eq!(
                placement.duplicated.as_ref().map(|d| d.times),
                scan.then_some(4),
                "{task:?}"
            );
            assert_eq!(
                placement.merge_point.as_deref(),
                task.outputs
                    .contains(&placement.node)
                    .then_some("concatenate"),
                "{task:?}"
            );
        }
    }
}

/// #509 Example 1 with raw data kept (`docs/examples`): its two queries
/// read one query-time `OneEvaluation` node.
fn example1_view(inputs: &ParallelismInputs) -> ParallelismView {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../docs/examples/planner-layering-example1.json");
    let workload: PlanningWorkload =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let plan = plan_workload(&workload, &DeploymentInputs::default())
        .unwrap()
        .0;
    parallelism_view(&plan, &plan_parallelism(&plan, inputs).unwrap())
}

/// A node two queries read is a shared task both wait for (`waits`
/// edges); with query-time sharing off, it is computed in each of their
/// runs: duplicated, with an edge between its copies, and no task waits.
#[test]
fn with_sharing_off_a_node_two_queries_read_is_duplicated() {
    let on = example1_view(&ParallelismInputs::defaults_for_cores(16));
    let Some(shared) = on.query.tasks.iter().find(|task| task.shared) else {
        panic!("the example shares a node:\n{}", on.to_text());
    };
    assert!(on.edges.iter().any(|e| e.kind == EdgeKind::Waits
        && e.from.task == shared.id
        && e.from.node == shared.outputs[0]));

    let off = example1_view(&ParallelismInputs {
        share_one_evaluation_results: false,
        ..ParallelismInputs::defaults_for_cores(16)
    });
    assert!(off.query.tasks.iter().all(|task| task.waits_for.is_empty()));
    let node = shared.outputs[0];
    let copies: Vec<_> = off
        .query
        .tasks
        .iter()
        .filter_map(|task| task.nodes.iter().find(|p| p.node == node))
        .collect();
    assert!(copies.len() > 1, "{}", off.to_text());
    for copy in copies {
        assert_eq!(
            copy.duplicated.as_ref().map(|d| d.times),
            Some(2),
            "{copy:?}"
        );
    }
    assert!(off
        .edges
        .iter()
        .any(|e| e.kind == EdgeKind::Duplicates && e.from.node == node));
}
