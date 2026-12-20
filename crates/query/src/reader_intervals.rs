//! How long each view's decoded windows wait for their next read: until
//! after the next evaluation of the slowest query reading the view. The
//! installed plan does not carry its queries' repeat intervals, so they
//! are measured from the evaluation times the queries are asked at.
//! Periodic queries often repeat exactly at the window cache's default
//! idle time; without this, a window would leave just before each next
//! read.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use asap_executor::planner::plan::physical_asap_dag::PhysicalASAPNodeId;

/// The longest a view's windows are kept waiting for a reader: a reader
/// whose next evaluation is further away (twice its interval is longer)
/// raises no view's idle time, since holding its windows that long saves
/// one decode per evaluation for memory held all along.
pub(crate) const MAX_VIEW_IDLE: Duration = Duration::from_secs(30 * 60);

/// One query root's evaluations so far.
#[derive(Debug, Clone, Copy)]
struct QueryEvaluations {
    newest_evaluation_ms: i64,
    /// The interval between its two newest evaluations; `None` after one.
    latest_interval_ms: Option<i64>,
}

/// The query roots' repeat intervals and the views each reads.
pub(crate) struct ReaderIntervals {
    /// Each query root's materialized views: those its run, or a shared
    /// node's run below it, reads.
    views_read: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>>,
    /// Each view's reading query roots.
    readers: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>>,
    evaluations: Mutex<HashMap<PhysicalASAPNodeId, QueryEvaluations>>,
}

impl ReaderIntervals {
    pub(crate) fn new(views_read: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>>) -> Self {
        let mut readers: HashMap<PhysicalASAPNodeId, Vec<PhysicalASAPNodeId>> = HashMap::new();
        for (&root, views) in &views_read {
            for &view in views {
                readers.entry(view).or_default().push(root);
            }
        }
        Self {
            views_read,
            readers,
            evaluations: Mutex::default(),
        }
    }

    /// Notes `root` evaluated at `time_ms` (an instant query's time, a
    /// range query's end). When that is after its newest evaluation, its
    /// interval becomes the gap between the two, and each view it reads
    /// gets its idle time: twice the interval of its slowest reader whose
    /// twice is at most [`MAX_VIEW_IDLE`] (`None`: no such reader). An
    /// evaluation at or before the newest (a repeat, or another client's
    /// older time) changes nothing and returns nothing.
    pub(crate) fn note(
        &self,
        root: PhysicalASAPNodeId,
        time_ms: i64,
    ) -> Vec<(PhysicalASAPNodeId, Option<Duration>)> {
        let Some(views_read) = self.views_read.get(&root) else {
            return Vec::new();
        };
        let mut evaluations = self.evaluations.lock().unwrap_or_else(|e| e.into_inner());
        let evaluation = evaluations.entry(root).or_insert(QueryEvaluations {
            newest_evaluation_ms: time_ms,
            latest_interval_ms: None,
        });
        if time_ms <= evaluation.newest_evaluation_ms {
            return Vec::new();
        }
        evaluation.latest_interval_ms = Some(time_ms - evaluation.newest_evaluation_ms);
        evaluation.newest_evaluation_ms = time_ms;
        views_read
            .iter()
            .map(|&view| {
                let idle = self.readers[&view]
                    .iter()
                    .filter_map(|reader| evaluations.get(reader)?.latest_interval_ms)
                    .map(|interval_ms| Duration::from_millis(2 * interval_ms as u64))
                    .filter(|idle| *idle <= MAX_VIEW_IDLE)
                    .max();
                (view, idle)
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINUTE: i64 = 60_000;

    /// Roots 10 and 11 both read view 1; root 10 alone reads view 2.
    fn intervals() -> ReaderIntervals {
        ReaderIntervals::new(HashMap::from([(10, vec![1, 2]), (11, vec![1])]))
    }

    fn secs(s: u64) -> Option<Duration> {
        Some(Duration::from_secs(s))
    }

    /// A query evaluated every minute keeps its views for twice that; its
    /// first evaluation sets nothing.
    #[test]
    fn twice_the_interval_between_evaluations() {
        let intervals = intervals();
        assert_eq!(intervals.note(10, 4 * MINUTE), vec![]);
        assert_eq!(
            intervals.note(10, 5 * MINUTE),
            vec![(1, secs(120)), (2, secs(120))]
        );
    }

    /// The newest interval counts, not the longest: one long gap (a paused
    /// sender) does not keep the view's windows longer for good.
    #[test]
    fn the_newest_interval_replaces_an_older_longer_one() {
        let intervals = intervals();
        intervals.note(10, 0);
        assert_eq!(intervals.note(10, 10 * MINUTE)[1], (2, secs(1200)));
        assert_eq!(intervals.note(10, 11 * MINUTE)[1], (2, secs(120)));
    }

    /// A view read by two queries waits for the slower one.
    #[test]
    fn a_view_waits_for_its_slowest_reader() {
        let intervals = intervals();
        intervals.note(11, 0);
        intervals.note(11, 10 * MINUTE);
        intervals.note(10, 9 * MINUTE);
        assert_eq!(
            intervals.note(10, 10 * MINUTE),
            vec![(1, secs(1200)), (2, secs(120))]
        );
    }

    /// A reader whose twice-interval is past the cap raises nothing; a view
    /// it shares with a faster reader still waits for that one.
    #[test]
    fn a_reader_slower_than_the_cap_raises_nothing() {
        let intervals = intervals();
        intervals.note(10, 0);
        intervals.note(11, 0);
        intervals.note(11, MINUTE);
        assert_eq!(
            intervals.note(10, 120 * MINUTE),
            vec![(1, secs(120)), (2, None)]
        );
    }

    /// An evaluation at or before the newest (a repeated request, or one at
    /// an older time) changes nothing.
    #[test]
    fn equal_or_earlier_times_are_ignored() {
        let intervals = intervals();
        intervals.note(10, 5 * MINUTE);
        assert_eq!(intervals.note(10, 5 * MINUTE), vec![]);
        assert_eq!(intervals.note(10, 2 * MINUTE), vec![]);
        assert_eq!(intervals.note(10, 6 * MINUTE)[1], (2, secs(120)));
    }
}
