//! [`PlanInstaller`]: installs a plan in one step, the ingest engine first,
//! then the query engine; queries see it only after both accepted it.

use std::sync::Arc;

use asap_executor::planner::plan::installable_plan::InstallablePlan;
use common::{InstallError, InstalledPlan, PlanId};
use ingest_engine::engine::IngestEngine;
use query_engine::QueryEngine;

/// Installs plans. v1 installs one: the plan file at startup.
pub(crate) struct PlanInstaller {
    ingest: Arc<IngestEngine>,
    query: Arc<QueryEngine>,
}

impl PlanInstaller {
    pub(crate) fn new(ingest: Arc<IngestEngine>, query: Arc<QueryEngine>) -> Self {
        Self { ingest, query }
    }

    /// Validates `plan`, then installs it into the ingest engine and then
    /// the query engine, stopping at the first failure. Queries reach a plan
    /// only through the query engine, which gets it last: on any failure no
    /// query is answered from it. When the query engine refuses the plan,
    /// the ingest engine, which already started ingesting for it, is
    /// stopped, so neither engine runs a plan only one of them holds. v1
    /// installs once: the engines refuse a second plan. A failed install at
    /// startup ends the data plane.
    pub(crate) fn install(&self, plan: InstallablePlan) -> Result<PlanId, InstallError> {
        plan.validate()
            .map_err(|error| InstallError::new(format!("{:#}", anyhow::Error::from(error))))?;
        // v1 installs one plan, as plan 1.
        let plan = InstalledPlan {
            id: PlanId(1),
            plan,
        };
        self.ingest.install(plan.clone())?;
        if let Err(error) = self.query.install(&plan) {
            if let Some(ingest) = self.ingest.installed() {
                ingest.stop();
            }
            return Err(error);
        }
        Ok(plan.id)
    }
}

#[cfg(test)]
mod tests {
    use query_engine::AnswerSource;
    use storage_engine::store::PublishedStore;

    use super::*;
    use crate::test_support;
    use planner::test_support::one_query_plan;

    const QUERY: &str = "sum_over_time(data[10s])";

    /// The two engines, over one published store.
    fn parts() -> (Arc<IngestEngine>, Arc<QueryEngine>) {
        let options = test_support::options();
        let published = Arc::new(PublishedStore::new(Arc::default()));
        let ingest = Arc::new(IngestEngine::new(
            options.precompute(),
            None,
            published.clone(),
        ));
        let query = Arc::new(QueryEngine::new(options.query(), published));
        (ingest, query)
    }

    /// The plan the query engine holds, if any.
    fn plan_of(query: &QueryEngine) -> Option<PlanId> {
        query.installed().map(|installed| installed.plan())
    }

    /// A plan installs into both engines as plan 1, and queries match it; a
    /// second plan is refused and the first stays.
    #[test]
    fn installs_one_plan_into_both_engines() {
        let (ingest, query) = parts();
        let installer = PlanInstaller::new(ingest.clone(), query.clone());
        let plan = one_query_plan(QUERY, false);
        let root = plan.dag.roots[0];
        assert_eq!(installer.install(plan), Ok(PlanId(1)));
        let other = one_query_plan("count_over_time(data[10s])", false);
        assert!(installer.install(other).is_err());
        assert!(ingest.installed().is_some());
        assert_eq!(plan_of(&query), Some(PlanId(1)));
        assert_eq!(
            query.resolve(QUERY),
            Some(AnswerSource::Planned {
                plan: PlanId(1),
                root
            })
        );
        assert_eq!(query.resolve("count_over_time(data[10s])"), None);
    }

    /// An invalid plan reaches neither engine. A plan the ingest engine
    /// refuses never reaches the query engine. A plan the query engine
    /// refuses matches no query, and the ingest engine that took it is
    /// stopped.
    #[test]
    fn a_failed_install_leaves_no_plan_answering() {
        let held = || InstalledPlan {
            id: PlanId(7),
            plan: one_query_plan("count_over_time(data[10s])", false),
        };
        let mut invalid = one_query_plan(QUERY, false);
        invalid.query_texts.push("up".into());
        // An invalid plan: neither engine gets it.
        let (ingest, query) = parts();
        let installer = PlanInstaller::new(ingest.clone(), query.clone());
        assert!(installer.install(invalid).is_err());
        assert!(ingest.installed().is_none());
        assert_eq!(plan_of(&query), None);
        // The ingest engine refuses: the query engine does not get it.
        let (ingest, query) = parts();
        ingest.install(held()).unwrap();
        let installer = PlanInstaller::new(ingest.clone(), query.clone());
        assert!(installer.install(one_query_plan(QUERY, false)).is_err());
        assert_eq!(plan_of(&query), None);
        assert!(query.resolve(QUERY).is_none());
        // The query engine refuses: no query matches the new plan, and the
        // ingest engine is stopped.
        let (ingest, query) = parts();
        query.install(&held()).unwrap();
        let installer = PlanInstaller::new(ingest.clone(), query.clone());
        assert!(installer.install(one_query_plan(QUERY, false)).is_err());
        assert!(query.resolve(QUERY).is_none());
        let ingest = ingest.installed().expect("installed");
        assert!(ingest.wait_stopped(std::time::Duration::from_secs(10)));
    }
}
