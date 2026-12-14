//! Collector view states: windowed summary states a collector built for a
//! materialized view of the installed plan, as the ingest adapter decoded
//! them (docs/design/collector-sketch-ingest.md, §4 and §6). Nested as the
//! OTAP tiers they travel in: view (Schema) → series (Dictionary) → state
//! (Record).

pub use asap_types::plan::materialized_view::ViewStateKey;

use asap_types::ir::properties::selection::SelectionBox;
use asap_types::ir::schema::FieldDataType;
use asap_types::summary_type::{MergeInputRule, SummaryTypeCapability};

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
    /// `PhysicalASAPDAG::plan_id()` of the plan the collector loaded, and
    /// the view's node in it: for logs only, as they change with the plan.
    pub plan_id: String,
    pub node_id: PhysicalASAPNodeId,
    /// The view's `MaterializedView::view_state_key()` and its coverage's
    /// selection, as the collector read them from its copy of the plan:
    /// together, what finds the installed view (two views of one key and
    /// different label matchers differ by their selections).
    pub view_state_key: ViewStateKey,
    pub view_selection: Vec<SelectionBox>,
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
    /// Its place in its state sequence: 0 for a full.
    pub sequence: u64,
    /// Full or delta, with a delta's base.
    pub full_or_delta: FullOrDelta,
}

/// Whether a record starts its state sequence or applies onto its base.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FullOrDelta {
    /// Sequence 0: the state sequence's state so far.
    Full,
    /// The state of the samples since record `base_sequence`, which is
    /// `sequence - 1`.
    Delta { base_sequence: u64 },
}

/// Whether an exact state of `dtype` depends on the order of its samples:
/// its family's merge needs inputs that are consecutive in time (a
/// counter's resets) or it has no merge (an instant rate's last two
/// samples), as ASAPPlanner's `SummaryTypeCapability::merge_inputs` says.
/// Such a state is not built from collector partials, and its windows are
/// computed again from raw samples when late ones come. The one rule the
/// control plane's placement, the data plane's late merges and its
/// collector views use.
pub fn order_sensitive(dtype: &FieldDataType) -> bool {
    matches!(dtype, FieldDataType::ExactAggregate(..))
        && !matches!(
            SummaryTypeCapability::of(dtype).merge_inputs,
            Some(MergeInputRule::Disjoint | MergeInputRule::MayOverlap)
        )
}

#[cfg(test)]
mod tests {
    use asap_types::ir::schema::FieldDataType;
    use asap_types::summary_type::{ExactKind, ExactParams, SketchAlgorithm};

    use super::order_sensitive;

    #[test]
    fn counter_and_irate_states_are_order_sensitive_and_no_other_is() {
        let exact = |kind, params| FieldDataType::ExactAggregate(kind, params);
        assert!(order_sensitive(&exact(
            ExactKind::Counter,
            ExactParams::Counter
        )));
        assert!(order_sensitive(&exact(
            ExactKind::IRate,
            ExactParams::IRate
        )));
        for (kind, params) in [
            (ExactKind::Sum, ExactParams::Sum),
            (ExactKind::Count, ExactParams::Count),
            (ExactKind::Min, ExactParams::Min),
            (ExactKind::Max, ExactParams::Max),
        ] {
            assert!(!order_sensitive(&exact(kind, params)), "{kind:?}");
        }
        assert!(!order_sensitive(&FieldDataType::Sketch(
            SketchAlgorithm::KLL
        )));
    }
}
