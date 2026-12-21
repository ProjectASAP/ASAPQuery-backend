//! The sign of each metric's values that the data workload declares, checked
//! at ingest. The Planner's accuracy guarantees rest on it (a DDSketch's
//! relative error on a quantile, a relative error on a sum), and the
//! deployment must ensure it; a sample of the other sign is refused, so it
//! cannot void the guarantee of every answer that reads its metric.

use std::collections::HashSet;
use std::fmt;

use asap_executor::planner::stages::ValueSign;
use asap_executor::planner::workload::bounds::declared_sign;
use asap_executor::planner::workload::DataWorkload;
use common::InstallablePlan;
use storage::store::RawSample;

/// The metrics a plan reads whose values the data workload declares
/// non-negative or non-positive: a `Scan` source's `value` sign as the
/// Planner reads it ([`declared_sign`]: the source's `column_signs`, a
/// histogram or summary family's for its series, else non-negative for a
/// counter). A counter reset drops to a smaller value, not below zero, so
/// raw counter samples keep the sign. A SQL table is its metric's samples,
/// its `value` column the samples' values.
#[derive(Debug, Default)]
pub struct DeclaredSigns {
    non_negative: HashSet<String>,
    non_positive: HashSet<String>,
}

impl DeclaredSigns {
    pub fn new(plan: &InstallablePlan, data: &DataWorkload) -> Self {
        let mut signs = Self::default();
        for metric in storage::store::scanned_metrics(&plan.dag.nodes) {
            match declared_sign(data, &metric, "value") {
                ValueSign::NonNegative => signs.non_negative.insert(metric),
                ValueSign::NonPositive => signs.non_positive.insert(metric),
                ValueSign::Unknown => false,
            };
        }
        signs
    }

    /// The sign `sample` breaks, if any. Zero and NaN (a staleness marker)
    /// break none. A metric is looked up only for a value of the rarer
    /// sign, so a sample of the declared sign costs a comparison or two.
    fn broken_sign(&self, sample: &RawSample) -> Option<ValueSign> {
        let metric = &*sample.labels.metric;
        if sample.value < 0.0 && self.non_negative.contains(metric) {
            Some(ValueSign::NonNegative)
        } else if sample.value > 0.0
            && !self.non_positive.is_empty()
            && self.non_positive.contains(metric)
        {
            Some(ValueSign::NonPositive)
        } else {
            None
        }
    }

    /// Removes from `samples` every sample whose value breaks the sign
    /// declared for its metric, keeping the others in order; `None` when
    /// there is none.
    pub fn remove_violations(&self, samples: &mut Vec<RawSample>) -> Option<SignViolations> {
        let (first, sign) = samples
            .iter()
            .enumerate()
            .find_map(|(index, sample)| Some((index, self.broken_sign(sample)?)))?;
        let example = &samples[first];
        let example = format!(
            "{} = {} at {} ms, declared {}",
            example.labels.identity,
            example.value,
            example.timestamp_ms,
            match sign {
                ValueSign::NonNegative => "non_negative",
                _ => "non_positive",
            }
        );
        let before = samples.len();
        samples.retain(|sample| self.broken_sign(sample).is_none());
        Some(SignViolations {
            samples: (before - samples.len()) as u64,
            example,
        })
    }
}

/// The samples of a request refused for breaking their metric's declared
/// sign: how many, and the first of them.
#[derive(Debug, Clone, PartialEq)]
pub struct SignViolations {
    pub samples: u64,
    example: String,
}

impl fmt::Display for SignViolations {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} samples were not ingested: their values break the sign the data \
             workload declares for their metric, which the plan's accuracy \
             guarantees rely on (first: {}); the other samples were ingested",
            self.samples, self.example
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(metric: &str, value: f64) -> RawSample {
        RawSample {
            labels: storage::series_ids::intern_pairs(&[("__name__", metric)]),
            timestamp_ms: 1_000,
            value,
        }
    }

    /// Only a value of the other sign than its metric's declared one is
    /// removed: zero, minus zero and NaN break no sign, and a metric with
    /// no declared sign is not checked.
    #[test]
    fn removes_only_values_of_the_other_sign() {
        let signs = DeclaredSigns {
            non_negative: HashSet::from(["up".to_string()]),
            non_positive: HashSet::from(["down".to_string()]),
        };
        let mut samples = vec![
            sample("up", 1.0),
            sample("up", 0.0),
            sample("up", -0.0),
            sample("up", f64::NAN),
            sample("up", -2.0),
            sample("down", -1.0),
            sample("down", 3.0),
            sample("other", -4.0),
        ];
        let violations = signs.remove_violations(&mut samples).unwrap();
        assert_eq!(violations.samples, 2);
        assert!(
            violations
                .to_string()
                .contains("= -2 at 1000 ms, declared non_negative"),
            "{violations}"
        );
        let kept: Vec<(&str, f64)> = samples
            .iter()
            .map(|s| (&*s.labels.metric, s.value))
            .collect();
        assert_eq!(kept.len(), 6);
        assert_eq!(kept[5], ("other", -4.0));
        assert!(!kept
            .iter()
            .any(|&(metric, value)| metric == "down" && value > 0.0));
        assert_eq!(signs.remove_violations(&mut samples), None);
    }
}
