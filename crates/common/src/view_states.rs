//! Collector view states: windowed summary states a collector built for a
//! materialized view of the installed plan, as the ingest adapter decoded
//! them (docs/design/collector-sketch-ingest.md, §4 and §6). Nested as the
//! OTAP tiers they travel in: view (Schema) → series (Dictionary) → state
//! (Record).

pub use asap_types::plan::materialized_view::ViewStateKey;

use crate::PhysicalASAPNodeId;

/// The collector states of one request: what an ingest adapter hands the
/// precompute engine, each series as `L`, the adapter's series handle
/// (interned once per request, as a raw sample's series is). Here
/// because the adapter depends only on `common` and builds it.
#[derive(Debug, Clone, PartialEq)]
pub struct ViewStateBatch<L> {
    pub views: Vec<CollectorViewStates<L>>,
}

impl<L> Default for ViewStateBatch<L> {
    fn default() -> Self {
        Self { views: Vec::new() }
    }
}

/// One collector view's states (Schema tier): the view identity its
/// metric's metadata carries.
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorViewStates<L> {
    /// `PhysicalASAPDAG::plan_id()` of the plan the collector loaded; for logs only.
    pub plan_id: String,
    /// The view's node in that plan; for logs only (node ids change with the plan).
    pub node_id: PhysicalASAPNodeId,
    /// The view's `MaterializedView::view_state_key()`, as the collector
    /// read it from its copy of the plan: what finds the installed view.
    pub view_state_key: ViewStateKey,
    /// The collector instance that sent the states (`asap.collector_instance_id`):
    /// a restarted collector has a new instance id, and new state sequences (§8).
    pub collector_instance_id: u64,
    pub series: Vec<CollectorSeriesStates<L>>,
}

/// One series' states (Dictionary tier).
#[derive(Debug, Clone, PartialEq)]
pub struct CollectorSeriesStates<L> {
    /// The series, its labels built as the adapter builds a raw sample's;
    /// `__name__` is the source metric (the metric's name before
    /// `.asap_view.`).
    pub labels: L,
    pub states: Vec<WindowState>,
}

/// One state of one window `(window_start_ms, window_end_ms]` (Record tier):
/// a record of its `(view, series, window)` state sequence (§8).
#[derive(Debug, Clone, PartialEq)]
pub struct WindowState {
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    /// The view's state encoding: ASAPv1 for a sketch, `[version][kind]`
    /// then the executor's one-record view layout for an exact accumulator.
    /// For a full, the state sequence's state so far; for a delta, the state of
    /// the samples since its base.
    pub state_bytes: Vec<u8>,
    /// Its place in its state sequence: 0 for a full, else a delta onto
    /// record `sequence - 1`.
    pub sequence: u64,
}
