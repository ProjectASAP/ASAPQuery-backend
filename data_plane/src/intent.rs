//! Intent round loop: runs a planned intent's queries round by round.
//!
//! An intent is a set of planned queries with dependencies: a downstream
//! query reads a variable (`$Y`) bound to the values of one output column of
//! an upstream query's answer. At each round's evaluation time `T` the loop
//! runs the queries in topological order, binds each upstream answer's
//! column values into the downstream queries that read them, skips a query
//! whose binding is empty, and records each query's latency, each latency
//! group's latency, the bindings issued and the answers.
//!
//! The planner's intent output ([`IntentPlan`], the SIL contract's final
//! schema v1) is read into the loop's [`IntentSchedule`]
//! ([`IntentSchedule::from_intent_plan`]). No planning happens here: each
//! query is answered by the installed plan, as an HTTP query is.
//!
//! How a bound value reaches the plan is the binding step
//! ([`BindMode`]): today the downstream query's answer, grouped by the
//! bound column, is filtered by the binding
//! ([`BindMode::FilterGroupedResult`]); substituting the bound values for
//! the plan's placeholders each round ([`BindMode::ParameterSlot`]) is the
//! follow-up.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use asap_executor::planner::ir::scalar::expr_ir::ScalarValue;

use crate::placeholders::{SlotBinding, SlotPosition};
use crate::query::{ResultSample, Unanswered};
use crate::result_cache::Answer;

/// The output column naming an answer row's value rather than a label.
pub const VALUE_COLUMN: &str = "__value__";

/// One planned intent's rounds: the queries run every `round_interval_ms`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IntentSchedule {
    /// Time between two rounds' evaluation times.
    pub round_interval_ms: u64,
    /// The intent's queries, in any order (the loop orders them).
    pub queries: Vec<IntentQuery>,
    /// Latency targets over sets of queries of one round (`GROUP (q1, q2) <= L`).
    #[serde(default)]
    pub group_latency_ms: Vec<GroupLatency>,
}

/// One query of an intent.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IntentQuery {
    /// The query's name in the intent (`q1`).
    pub query_id: String,
    /// The installed plan's query text that answers it (the contract's
    /// `plan_root`, resolved to its query text).
    pub query: String,
    /// The variables it reads and the upstream answers that bind them.
    #[serde(default)]
    pub depends_on: Vec<Dependency>,
    /// Where each variable it reads is applied.
    #[serde(default)]
    pub bind_slots: Vec<BindSlot>,
    /// Fraction of rounds it runs in; only 1 (every round) is supported.
    #[serde(default = "every_round")]
    pub rate: f64,
    /// `1/k`: the planner costed it as running every k-th round.
    #[serde(default = "every_round")]
    pub planned_rate: f64,
    /// The opaque text of its `WHEN cond`: recorded, never evaluated.
    #[serde(default)]
    pub when_condition: Option<String>,
    /// Skip the query in a round where one of its bindings is empty
    /// (default true, as the contract requires).
    #[serde(default = "skip_if_empty")]
    pub skip_if_empty: bool,
}

fn every_round() -> f64 {
    1.0
}

fn skip_if_empty() -> bool {
    true
}

/// A variable bound to one output column of an upstream query's answer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Dependency {
    /// The variable's name (`Y` for `$Y`).
    pub variable: String,
    /// The query whose answer binds it.
    pub upstream_query_id: String,
    /// The upstream answer's column whose values bind it: a label name, or
    /// [`VALUE_COLUMN`] for the value. (The contract's `output_position`,
    /// resolved to the column it names.)
    pub output_column: String,
}

/// Where a variable's values are applied to the downstream query.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BindSlot {
    /// The variable applied.
    pub variable: String,
    /// The downstream answer's label the binding filters on
    /// ([`BindMode::FilterGroupedResult`]): `host` for `host IN $Y`.
    pub column: String,
    /// Where the hole sits ([`BindMode::ParameterSlot`]).
    #[serde(default = "in_list")]
    pub position: SlotPosition,
    /// The literals the planner put in the plan for this hole, which
    /// [`BindMode::ParameterSlot`] replaces with the bound values.
    #[serde(default)]
    pub placeholder_values: Vec<ScalarValue>,
}

fn in_list() -> SlotPosition {
    SlotPosition::InList
}

/// A latency target over queries of one round.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GroupLatency {
    pub query_ids: Vec<String>,
    /// From the round's start to the last of them ending.
    pub max_latency_ms: f64,
}

/// How a binding reaches the downstream query: the binding step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum BindMode {
    /// Run the downstream query as planned (grouped by each bound column)
    /// and keep the answer rows whose bound columns hold a bound value.
    /// Needs no planner or executor change.
    FilterGroupedResult,
    /// Replace the slot's placeholders with the bound values in a copy of
    /// the plan (`col IN (placeholders)` in the slot's query-time nodes) and
    /// compile and run the query's root each round
    /// ([`crate::placeholders`]). The default for the planner's intent
    /// plans.
    ParameterSlot,
}

/// What the loop runs a planned query with.
pub trait QueryRunner: Sync {
    /// The installed plan's answer to `query` at `time_ms`.
    fn answer(
        &self,
        query: &str,
        time_ms: i64,
    ) -> impl Future<Output = Result<Answer, Unanswered>> + Send;

    /// The answer to `query` at `time_ms` with its holes bound: each slot's
    /// placeholders replaced by its values ([`BindMode::ParameterSlot`]).
    fn answer_bound(
        &self,
        query: &str,
        time_ms: i64,
        slots: &[SlotBinding],
    ) -> impl Future<Output = Result<Answer, Unanswered>> + Send;
}

/// A variable's values in one round, deduplicated and sorted.
pub type Bindings = BTreeMap<String, BTreeSet<String>>;

/// An intent ready to run: its schedule checked and its queries ordered.
#[derive(Debug, Clone)]
pub struct IntentLoop {
    schedule: IntentSchedule,
    /// Indices into `schedule.queries`, every upstream before its consumers.
    order: Vec<usize>,
    mode: BindMode,
    query_timeout: Duration,
}

/// What happened to one query in one round.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QueryStatus {
    Answered,
    /// A binding it reads was empty: not run.
    SkippedEmptyBinding,
    /// An upstream query failed or was skipped: not run.
    SkippedUpstream,
    /// Its run failed or timed out (`error` says which).
    Failed,
    /// Not its round: it runs every k-th round (`planned_rate = 1/k`).
    NotTriggered,
}

/// One answer row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AnswerRow {
    pub labels: BTreeMap<String, String>,
    pub value: f64,
}

/// One query in one round.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryRecord {
    pub query_id: String,
    pub status: QueryStatus,
    /// From starting its run to having its (filtered) answer; `None` when
    /// it did not run.
    pub latency_ms: Option<f64>,
    /// The bindings issued to it (empty ones included).
    pub bindings: Bindings,
    pub answer: Vec<AnswerRow>,
    pub error: Option<String>,
    /// The query's `WHEN cond`, as written (never evaluated).
    pub when_condition: Option<String>,
}

/// One latency group in one round.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GroupRecord {
    pub query_ids: Vec<String>,
    pub max_latency_ms: f64,
    /// From the round's start to the last member that ran ending; `None`
    /// when none ran.
    pub latency_ms: Option<f64>,
    /// The members that ran this round.
    pub ran_query_ids: Vec<String>,
    /// Whether every member ran.
    pub complete: bool,
    /// Every member ran and `latency_ms <= max_latency_ms`.
    pub met: bool,
}

/// Whether a round ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoundStatus {
    Ran,
    /// Its start passed while an earlier round still ran: not run.
    Missed,
}

/// One round: its queries and groups.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RoundRecord {
    pub round: u64,
    pub evaluation_ms: i64,
    pub status: RoundStatus,
    /// How long after its scheduled start it started.
    pub start_lag_ms: f64,
    pub duration_ms: f64,
    /// It ended after the next round's scheduled start.
    pub overrun: bool,
    pub queries: Vec<QueryRecord>,
    pub groups: Vec<GroupRecord>,
}

/// The planner's output for planned intents (the SIL contract's final
/// schema, v1): the fields the round loop reads; the others are ignored.
#[derive(Debug, Clone, Deserialize)]
pub struct IntentPlan {
    /// The plan to install (`--plan`); every intent query is one of its
    /// queries.
    pub plan: asap_planner::InstallablePlan,
    /// Plan queries the planner added (lightcone queries): never issued.
    #[serde(default)]
    pub lightcone_query_indices: Vec<usize>,
    pub intent_rounds: Vec<PlannedIntent>,
}

/// One planned intent's rounds, as the planner writes them.
#[derive(Debug, Clone, Deserialize)]
pub struct PlannedIntent {
    pub intent_name: String,
    pub round_interval_ms: u64,
    /// In round order (topological).
    pub queries: Vec<PlannedIntentQuery>,
    #[serde(default)]
    pub group_latency_ms: Vec<GroupLatency>,
}

/// One planned intent query, as the planner writes it.
#[derive(Debug, Clone, Deserialize)]
pub struct PlannedIntentQuery {
    pub query_id: String,
    /// Its query in the plan: `plan.query_texts[query_index]`, root
    /// `plan.dag.roots[query_index]`.
    pub query_index: usize,
    #[serde(default)]
    pub depends_on: Vec<PlannedDependency>,
    /// One per hole occurrence; the placeholders and nodes they name are
    /// for [`BindMode::ParameterSlot`].
    #[serde(default)]
    pub bind_slots: Vec<PlannedBindSlot>,
    pub rate: f64,
    pub planned_rate: f64,
    #[serde(default)]
    pub when_condition: Option<String>,
    pub skip_if_empty: bool,
}

/// A variable bound to the upstream result's column at `output_position`.
#[derive(Debug, Clone, Deserialize)]
pub struct PlannedDependency {
    pub variable: String,
    pub upstream_query_id: String,
    pub output_position: usize,
}

/// A hole of the planned query that `variable` fills.
#[derive(Debug, Clone, Deserialize)]
pub struct PlannedBindSlot {
    pub variable: String,
    pub position: SlotPosition,
    /// The literals that stand for the hole in the plan.
    pub placeholder_values: Vec<ScalarValue>,
}

impl IntentSchedule {
    /// The rounds of the intent `intent_name` of `intent_plan`: each query's
    /// text from the plan, and each `output_position` resolved to the
    /// column of the upstream root's output schema (its value column:
    /// [`VALUE_COLUMN`]). [`BindMode::FilterGroupedResult`] filters on the
    /// bound upstream column's name.
    pub fn from_intent_plan(intent_plan: &IntentPlan, intent_name: &str) -> anyhow::Result<Self> {
        let intent = intent_plan
            .intent_rounds
            .iter()
            .find(|intent| intent.intent_name == intent_name)
            .ok_or_else(|| anyhow::anyhow!("the plan has no intent {intent_name:?}"))?;
        let plan = &intent_plan.plan;
        let query_text = |index: usize| {
            plan.query_texts
                .get(index)
                .map(|text| text.trim().to_string())
                .ok_or_else(|| anyhow::anyhow!("query index {index} is not in the plan"))
        };
        let queries = intent
            .queries
            .iter()
            .map(|query| {
                let depends_on = query
                    .depends_on
                    .iter()
                    .map(|dependency| {
                        let upstream = intent
                            .queries
                            .iter()
                            .find(|q| q.query_id == dependency.upstream_query_id)
                            .ok_or_else(|| {
                                anyhow::anyhow!(
                                    "query {}: unknown upstream query {}",
                                    query.query_id,
                                    dependency.upstream_query_id
                                )
                            })?;
                        Ok(Dependency {
                            variable: dependency.variable.clone(),
                            upstream_query_id: dependency.upstream_query_id.clone(),
                            output_column: output_column(
                                plan,
                                upstream.query_index,
                                dependency.output_position,
                            )?,
                        })
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                let bind_slots = query
                    .bind_slots
                    .iter()
                    .map(|slot| {
                        let column = depends_on
                            .iter()
                            .find(|d| d.variable == slot.variable)
                            .map(|d| d.output_column.clone())
                            .ok_or_else(|| {
                                anyhow::anyhow!(
                                    "query {}: no dependency binds the variable ${}",
                                    query.query_id,
                                    slot.variable
                                )
                            })?;
                        Ok(BindSlot {
                            variable: slot.variable.clone(),
                            column,
                            position: slot.position,
                            placeholder_values: slot.placeholder_values.clone(),
                        })
                    })
                    .collect::<anyhow::Result<Vec<_>>>()?;
                if intent_plan
                    .lightcone_query_indices
                    .contains(&query.query_index)
                {
                    anyhow::bail!(
                        "query {} is the planner's lightcone query {}, which is never issued",
                        query.query_id,
                        query.query_index
                    );
                }
                Ok(IntentQuery {
                    query_id: query.query_id.clone(),
                    query: query_text(query.query_index)?,
                    depends_on,
                    bind_slots,
                    rate: query.rate,
                    planned_rate: 1.0,
                    when_condition: None,
                    skip_if_empty: query.skip_if_empty,
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        Ok(Self {
            round_interval_ms: intent.round_interval_ms,
            queries,
            group_latency_ms: intent.group_latency_ms.clone(),
        })
    }
}

impl IntentLoop {
    /// Checks `schedule` and orders its queries. Refused (bad input): an
    /// unknown upstream or group member, a variable bound by more than one
    /// dependency or read without one, a dependency cycle, or a rate other
    /// than 1.
    pub fn new(
        schedule: IntentSchedule,
        mode: BindMode,
        query_timeout: Duration,
    ) -> anyhow::Result<Self> {
        let queries = &schedule.queries;
        let index_of = |id: &str| queries.iter().position(|q| q.query_id == id);
        // Each variable's one binding: (upstream, output column).
        let mut bound_by: BTreeMap<&str, (&str, &str)> = BTreeMap::new();
        for query in queries {
            if query.rate != 1.0 {
                anyhow::bail!(
                    "query {}: rate {} is not supported (only 1: every round)",
                    query.query_id,
                    query.rate
                );
            }
            for dependency in &query.depends_on {
                if index_of(&dependency.upstream_query_id).is_none() {
                    anyhow::bail!(
                        "query {}: unknown upstream query {}",
                        query.query_id,
                        dependency.upstream_query_id
                    );
                }
                let binding = (
                    dependency.upstream_query_id.as_str(),
                    dependency.output_column.as_str(),
                );
                if let Some(&other) = bound_by.get(dependency.variable.as_str()) {
                    if other != binding {
                        anyhow::bail!(
                            "variable ${} is bound by more than one query output: {other:?} and {binding:?}",
                            dependency.variable
                        );
                    }
                }
                bound_by.insert(&dependency.variable, binding);
            }
            for slot in &query.bind_slots {
                if !query.depends_on.iter().any(|d| d.variable == slot.variable) {
                    anyhow::bail!(
                        "query {}: no dependency binds the variable ${} it reads",
                        query.query_id,
                        slot.variable
                    );
                }
            }
            for dependency in &query.depends_on {
                if !query
                    .bind_slots
                    .iter()
                    .any(|s| s.variable == dependency.variable)
                {
                    anyhow::bail!(
                        "query {}: the variable ${} has no bind slot",
                        query.query_id,
                        dependency.variable
                    );
                }
            }
        }
        for group in &schedule.group_latency_ms {
            if let Some(id) = group.query_ids.iter().find(|id| index_of(id).is_none()) {
                anyhow::bail!("latency group: unknown query {id}");
            }
        }
        // Kahn's algorithm; among ready queries, the schedule's order.
        let mut order = Vec::with_capacity(queries.len());
        let mut placed = vec![false; queries.len()];
        while order.len() < queries.len() {
            let ready = (0..queries.len()).find(|&i| {
                !placed[i]
                    && queries[i]
                        .depends_on
                        .iter()
                        .all(|d| placed[index_of(&d.upstream_query_id).expect("checked above")])
            });
            let Some(ready) = ready else {
                let rest: Vec<&str> = (0..queries.len())
                    .filter(|&i| !placed[i])
                    .map(|i| queries[i].query_id.as_str())
                    .collect();
                anyhow::bail!("the dependencies of {rest:?} form a cycle");
            };
            placed[ready] = true;
            order.push(ready);
        }
        Ok(Self {
            schedule,
            order,
            mode,
            query_timeout,
        })
    }

    /// The query ids in the order a round runs them.
    pub fn order(&self) -> Vec<&str> {
        self.order
            .iter()
            .map(|&i| self.schedule.queries[i].query_id.as_str())
            .collect()
    }

    /// Runs round `round` at evaluation time `time_ms`.
    pub async fn run_round<R: QueryRunner>(
        &self,
        runner: &R,
        round: u64,
        time_ms: i64,
    ) -> RoundRecord {
        let round_start = Instant::now();
        let queries = &self.schedule.queries;
        // Per query: its answer when it was answered, and when its run
        // ended (group latency runs from the round's start to it).
        let mut answers: Vec<Option<Vec<ResultSample>>> = vec![None; queries.len()];
        let mut ends: Vec<Option<Instant>> = vec![None; queries.len()];
        let mut records: Vec<Option<QueryRecord>> = vec![None; queries.len()];
        for &i in &self.order {
            let query = &queries[i];
            let mut record = QueryRecord {
                query_id: query.query_id.clone(),
                status: QueryStatus::Answered,
                latency_ms: None,
                bindings: Bindings::new(),
                answer: vec![],
                error: None,
                when_condition: None,
            };
            let mut upstream_missing = false;
            for dependency in &query.depends_on {
                let upstream = queries
                    .iter()
                    .position(|q| q.query_id == dependency.upstream_query_id)
                    .expect("checked in new");
                match &answers[upstream] {
                    Some(answer) => {
                        record.bindings.insert(
                            dependency.variable.clone(),
                            binding_values(answer, &dependency.output_column),
                        );
                    }
                    None => upstream_missing = true,
                }
            }
            if upstream_missing {
                record.status = QueryStatus::SkippedUpstream;
            } else if query.skip_if_empty && record.bindings.values().any(BTreeSet::is_empty) {
                record.status = QueryStatus::SkippedEmptyBinding;
            } else {
                let started = Instant::now();
                let result = tokio::time::timeout(
                    self.query_timeout,
                    bind_and_run(self.mode, runner, query, &record.bindings, time_ms),
                )
                .await;
                let ended = Instant::now();
                ends[i] = Some(ended);
                record.latency_ms = Some(millis(ended - started));
                match result {
                    Ok(Ok(answer)) => {
                        record.answer = answer
                            .iter()
                            .map(|sample| AnswerRow {
                                labels: (*sample.labels).clone(),
                                value: sample.value,
                            })
                            .collect();
                        answers[i] = Some(answer);
                    }
                    Ok(Err(error)) => {
                        record.status = QueryStatus::Failed;
                        record.error = Some(error);
                    }
                    Err(_) => {
                        record.status = QueryStatus::Failed;
                        record.error = Some(format!(
                            "timed out after {} ms",
                            self.query_timeout.as_millis()
                        ));
                    }
                }
            }
            records[i] = Some(record);
        }
        let groups = self
            .schedule
            .group_latency_ms
            .iter()
            .map(|group| {
                let members: Vec<Option<Instant>> = group
                    .query_ids
                    .iter()
                    .map(|id| {
                        let i = queries.iter().position(|q| &q.query_id == id);
                        ends[i.expect("checked in new")]
                    })
                    .collect();
                let ran: Vec<Instant> = members.iter().flatten().copied().collect();
                let latency_ms = ran.iter().max().map(|&last| millis(last - round_start));
                let complete = ran.len() == members.len();
                GroupRecord {
                    query_ids: group.query_ids.clone(),
                    max_latency_ms: group.max_latency_ms,
                    latency_ms,
                    ran_query_ids: vec![],
                    complete,
                    met: complete && latency_ms.is_some_and(|l| l <= group.max_latency_ms),
                }
            })
            .collect();
        RoundRecord {
            round,
            evaluation_ms: time_ms,
            status: RoundStatus::Ran,
            start_lag_ms: 0.0,
            duration_ms: millis(round_start.elapsed()),
            overrun: false,
            queries: records.into_iter().flatten().collect(),
            groups,
        }
    }

    /// Runs `rounds` rounds: round r evaluates at `first_evaluation_ms + r
    /// * interval` and starts at `start + r * interval`. Rounds never
    /// overlap: a round whose start passes while an earlier one runs is
    /// recorded as missed, not run. `emit` gets each round as it ends.
    pub async fn run_rounds<R: QueryRunner>(
        &self,
        runner: &R,
        first_evaluation_ms: i64,
        rounds: u64,
        start: Instant,
        mut emit: impl FnMut(RoundRecord),
    ) {
        let interval_ms = self.schedule.round_interval_ms;
        let scheduled = |round: u64| start + Duration::from_millis(interval_ms * round);
        let mut round = 0;
        while round < rounds {
            tokio::time::sleep_until(scheduled(round)).await;
            let start_lag_ms = millis(Instant::now() - scheduled(round));
            let evaluation_ms = first_evaluation_ms + (round * interval_ms) as i64;
            let mut record = self.run_round(runner, round, evaluation_ms).await;
            record.start_lag_ms = start_lag_ms;
            let ended = Instant::now();
            record.overrun = ended > scheduled(round + 1);
            emit(record);
            // The next round whose start is still ahead (or now).
            let mut next = round + 1;
            while next < rounds && scheduled(next) < ended {
                emit(RoundRecord {
                    round: next,
                    evaluation_ms: first_evaluation_ms + (next * interval_ms) as i64,
                    status: RoundStatus::Missed,
                    start_lag_ms: 0.0,
                    duration_ms: 0.0,
                    overrun: false,
                    queries: vec![],
                    groups: vec![],
                });
                next += 1;
            }
            round = next;
        }
    }
}

/// The binding step: `query`'s answer at `time_ms` for `bindings`, in
/// `mode`. A query that reads no variable runs as planned in either mode.
async fn bind_and_run<R: QueryRunner>(
    mode: BindMode,
    runner: &R,
    query: &IntentQuery,
    bindings: &Bindings,
    time_ms: i64,
) -> Result<Vec<ResultSample>, String> {
    if query.bind_slots.is_empty() {
        let answer = runner.answer(&query.query, time_ms).await;
        return answer.map(|a| a.to_vec()).map_err(|e| e.to_string());
    }
    match mode {
        BindMode::FilterGroupedResult => {
            let grouped = runner
                .answer(&query.query, time_ms)
                .await
                .map_err(|e| e.to_string())?;
            Ok(filter_by_bindings(&grouped, &query.bind_slots, bindings))
        }
        BindMode::ParameterSlot => {
            let slots = query
                .bind_slots
                .iter()
                .map(|slot| {
                    if slot.placeholder_values.is_empty() {
                        return Err(format!(
                            "the slot of ${} has no placeholders to bind in the plan",
                            slot.variable
                        ));
                    }
                    Ok(SlotBinding {
                        position: slot.position,
                        placeholders: slot.placeholder_values.clone(),
                        values: bindings.get(&slot.variable).cloned().unwrap_or_default(),
                    })
                })
                .collect::<Result<Vec<_>, String>>()?;
            let answer = runner.answer_bound(&query.query, time_ms, &slots).await;
            answer.map(|a| a.to_vec()).map_err(|e| e.to_string())
        }
    }
}

impl QueryRunner for crate::engine::EngineHandle {
    /// The result cache's answer, else a query run, as an HTTP instant
    /// query is answered.
    async fn answer(&self, query: &str, time_ms: i64) -> Result<Answer, Unanswered> {
        match self.cached(query, time_ms) {
            Some(answer) => Ok(answer),
            None => self.evaluate(query.to_string(), time_ms).await,
        }
    }

    /// A query run of `query` over a copy of the plan with its holes bound;
    /// never from or into the result cache.
    async fn answer_bound(
        &self,
        query: &str,
        time_ms: i64,
        slots: &[SlotBinding],
    ) -> Result<Answer, Unanswered> {
        self.evaluate_bound(query.to_string(), time_ms, slots.to_vec())
            .await
    }
}

/// The name of the column at `position` of query `query_index`'s root
/// output: a label, or [`VALUE_COLUMN`] for the value column the answer
/// rows carry.
fn output_column(
    plan: &asap_planner::InstallablePlan,
    query_index: usize,
    position: usize,
) -> anyhow::Result<String> {
    let root = *plan
        .dag
        .roots
        .get(query_index)
        .ok_or_else(|| anyhow::anyhow!("query index {query_index} has no root in the plan"))?;
    let schema = &plan
        .dag
        .nodes
        .iter()
        .find(|node| node.id == root)
        .ok_or_else(|| anyhow::anyhow!("the plan has no node {root}"))?
        .output_schema;
    let field = schema.fields.get(position).ok_or_else(|| {
        anyhow::anyhow!(
            "query index {query_index}: no output column at position {position} (it has {})",
            schema.fields.len()
        )
    })?;
    if crate::query::value_column(schema).ok() == Some(position) {
        return Ok(VALUE_COLUMN.to_string());
    }
    Ok(field.name.clone())
}

/// The distinct values of `column` in `answer`.
pub fn binding_values(answer: &[ResultSample], column: &str) -> BTreeSet<String> {
    answer
        .iter()
        .filter_map(|sample| {
            if column == VALUE_COLUMN {
                Some(sample.value.to_string())
            } else {
                sample.labels.get(column).cloned()
            }
        })
        .collect()
}

/// The rows of `answer` whose label `slot.column` holds one of
/// `bindings[slot.variable]`, for every slot. The harness filters the exact
/// reference with it too: a dependent query's accuracy is defined for the
/// binding actually issued.
pub fn filter_by_bindings(
    answer: &[ResultSample],
    slots: &[BindSlot],
    bindings: &Bindings,
) -> Vec<ResultSample> {
    answer
        .iter()
        .filter(|sample| {
            slots.iter().all(|slot| {
                let values = bindings.get(&slot.variable);
                sample
                    .labels
                    .get(&slot.column)
                    .is_some_and(|value| values.is_some_and(|v| v.contains(value)))
            })
        })
        .cloned()
        .collect()
}

fn millis(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    /// A fake installed plan: each query text's answer, latency and error.
    #[derive(Default)]
    struct FakeRunner {
        answers: BTreeMap<String, Vec<ResultSample>>,
        delays: BTreeMap<String, Duration>,
        errors: BTreeMap<String, String>,
        /// Query texts in the order they were run (` (bound)` when run
        /// with bound holes).
        calls: Mutex<Vec<String>>,
        /// The slots of every bound run.
        bound: Mutex<Vec<SlotBinding>>,
    }

    impl FakeRunner {
        fn with(mut self, query: &str, rows: &[(&[(&str, &str)], f64)]) -> Self {
            self.answers.insert(query.into(), rows_of(rows));
            self
        }
        fn delay(mut self, query: &str, ms: u64) -> Self {
            self.delays.insert(query.into(), Duration::from_millis(ms));
            self
        }
        fn error(mut self, query: &str, error: &str) -> Self {
            self.errors.insert(query.into(), error.into());
            self
        }
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
        fn bound_slots(&self) -> Vec<SlotBinding> {
            self.bound.lock().unwrap().clone()
        }
    }

    impl QueryRunner for FakeRunner {
        async fn answer(&self, query: &str, _time_ms: i64) -> Result<Answer, Unanswered> {
            self.calls.lock().unwrap().push(query.to_string());
            if let Some(delay) = self.delays.get(query) {
                tokio::time::sleep(*delay).await;
            }
            if let Some(error) = self.errors.get(query) {
                return Err(Unanswered::Execution(error.clone()));
            }
            Ok(Arc::new(
                self.answers.get(query).cloned().unwrap_or_default(),
            ))
        }

        /// The fake plan's answer as if its holes were bound (the test
        /// sets the bound plan's answer).
        async fn answer_bound(
            &self,
            query: &str,
            _time_ms: i64,
            slots: &[SlotBinding],
        ) -> Result<Answer, Unanswered> {
            self.calls.lock().unwrap().push(format!("{query} (bound)"));
            self.bound.lock().unwrap().extend(slots.iter().cloned());
            Ok(Arc::new(
                self.answers.get(query).cloned().unwrap_or_default(),
            ))
        }
    }

    fn rows_of(rows: &[(&[(&str, &str)], f64)]) -> Vec<ResultSample> {
        rows.iter()
            .map(|(labels, value)| ResultSample {
                labels: Arc::new(
                    labels
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect(),
                ),
                value: *value,
            })
            .collect()
    }

    /// A query whose text is its id, reading `deps` (variable, upstream,
    /// output column) through slots filtering on (variable, column).
    fn query(id: &str, deps: &[(&str, &str, &str)], slots: &[(&str, &str)]) -> IntentQuery {
        IntentQuery {
            query_id: id.into(),
            query: id.into(),
            depends_on: deps
                .iter()
                .map(|(variable, upstream, column)| Dependency {
                    variable: (*variable).into(),
                    upstream_query_id: (*upstream).into(),
                    output_column: (*column).into(),
                })
                .collect(),
            bind_slots: slots
                .iter()
                .map(|(variable, column)| BindSlot {
                    variable: (*variable).into(),
                    column: (*column).into(),
                    position: SlotPosition::InList,
                    placeholder_values: vec![placeholder(variable)],
                })
                .collect(),
            rate: 1.0,
            planned_rate: 1.0,
            when_condition: None,
            skip_if_empty: true,
        }
    }

    /// The placeholder the fake plan holds for `variable`.
    fn placeholder(variable: &str) -> ScalarValue {
        ScalarValue::Utf8(format!("__sil_{variable}_0"))
    }

    fn schedule(queries: Vec<IntentQuery>) -> IntentSchedule {
        IntentSchedule {
            round_interval_ms: 1_000,
            queries,
            group_latency_ms: vec![],
        }
    }

    fn intent(queries: Vec<IntentQuery>) -> IntentLoop {
        IntentLoop::new(
            schedule(queries),
            BindMode::FilterGroupedResult,
            Duration::from_secs(10),
        )
        .unwrap()
    }

    fn record<'a>(round: &'a RoundRecord, id: &str) -> &'a QueryRecord {
        round.queries.iter().find(|q| q.query_id == id).unwrap()
    }

    fn values(values: &[&str]) -> BTreeSet<String> {
        values.iter().map(|v| v.to_string()).collect()
    }

    fn label_values(record: &QueryRecord, label: &str) -> Vec<String> {
        record
            .answer
            .iter()
            .map(|row| row.labels[label].clone())
            .collect()
    }

    /// q1 -> q2 over `host`: the shape most tests use.
    fn host_pair() -> Vec<IntentQuery> {
        vec![
            query("q1", &[], &[]),
            query("q2", &[("Y", "q1", "host")], &[("Y", "host")]),
        ]
    }

    /// A downstream query whose binding is empty is skipped, not run, and
    /// the empty binding is recorded.
    #[tokio::test]
    async fn empty_binding_skips_the_downstream_query() {
        let runner = FakeRunner::default()
            .with("q1", &[])
            .with("q2", &[(&[("host", "a")], 1.0)]);
        let round = intent(host_pair()).run_round(&runner, 0, 1_000).await;
        let q2 = record(&round, "q2");
        assert_eq!(q2.status, QueryStatus::SkippedEmptyBinding);
        assert_eq!(q2.latency_ms, None);
        assert_eq!(q2.bindings["Y"], values(&[]));
        assert_eq!(runner.calls(), vec!["q1"]);
    }

    /// q1 -> q2 -> q3: each runs after its upstream, filtered by the values
    /// its upstream's (filtered) answer holds.
    #[tokio::test]
    async fn chain_of_three_binds_each_hop() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 9.0), (&[("host", "b")], 8.0)])
            .with(
                "q2",
                &[
                    (&[("host", "a"), ("user", "u1")], 1.0),
                    (&[("host", "b"), ("user", "u2")], 1.0),
                    (&[("host", "c"), ("user", "u3")], 1.0),
                ],
            )
            .with(
                "q3",
                &[
                    (&[("user", "u1")], 5.0),
                    (&[("user", "u2")], 6.0),
                    (&[("user", "u3")], 7.0),
                ],
            );
        let queries = vec![
            query("q3", &[("Z", "q2", "user")], &[("Z", "user")]),
            query("q1", &[], &[]),
            query("q2", &[("Y", "q1", "host")], &[("Y", "host")]),
        ];
        let intent = intent(queries);
        assert_eq!(intent.order(), vec!["q1", "q2", "q3"]);
        let round = intent.run_round(&runner, 0, 1_000).await;
        assert_eq!(runner.calls(), vec!["q1", "q2", "q3"]);
        assert_eq!(record(&round, "q2").bindings["Y"], values(&["a", "b"]));
        assert_eq!(label_values(record(&round, "q2"), "user"), ["u1", "u2"]);
        assert_eq!(record(&round, "q3").bindings["Z"], values(&["u1", "u2"]));
        assert_eq!(label_values(record(&round, "q3"), "user"), ["u1", "u2"]);
        assert!(round
            .queries
            .iter()
            .all(|q| q.status == QueryStatus::Answered));
    }

    /// One upstream feeding two downstream queries runs once; both get its
    /// binding.
    #[tokio::test]
    async fn fan_out_runs_the_upstream_once() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0)])
            .with("q2", &[(&[("host", "a")], 1.0), (&[("host", "b")], 2.0)])
            .with("q3", &[(&[("host", "a")], 3.0), (&[("host", "b")], 4.0)]);
        let queries = vec![
            query("q1", &[], &[]),
            query("q2", &[("Y", "q1", "host")], &[("Y", "host")]),
            query("q3", &[("Y", "q1", "host")], &[("Y", "host")]),
        ];
        let round = intent(queries).run_round(&runner, 0, 1_000).await;
        assert_eq!(runner.calls(), vec!["q1", "q2", "q3"]);
        assert_eq!(label_values(record(&round, "q2"), "host"), ["a"]);
        assert_eq!(label_values(record(&round, "q3"), "host"), ["a"]);
    }

    /// Diamond q1 -> (q2, q3) -> q4: q4 runs last and keeps only rows
    /// matching both bindings.
    #[tokio::test]
    async fn diamond_applies_every_binding() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0), (&[("host", "b")], 1.0)])
            .with(
                "q2",
                &[
                    (&[("host", "a"), ("user", "u1")], 1.0),
                    (&[("host", "x"), ("user", "u9")], 1.0),
                ],
            )
            .with("q3", &[(&[("host", "b"), ("region", "r1")], 1.0)])
            .with(
                "q4",
                &[
                    (&[("user", "u1"), ("region", "r1")], 1.0),
                    (&[("user", "u1"), ("region", "r2")], 2.0),
                    (&[("user", "u2"), ("region", "r1")], 3.0),
                ],
            );
        let queries = vec![
            query(
                "q4",
                &[("U", "q2", "user"), ("R", "q3", "region")],
                &[("U", "user"), ("R", "region")],
            ),
            query("q3", &[("Y3", "q1", "host")], &[("Y3", "host")]),
            query("q2", &[("Y2", "q1", "host")], &[("Y2", "host")]),
            query("q1", &[], &[]),
        ];
        let intent = intent(queries);
        assert_eq!(intent.order().first(), Some(&"q1"));
        assert_eq!(intent.order().last(), Some(&"q4"));
        let round = intent.run_round(&runner, 0, 1_000).await;
        let q4 = record(&round, "q4");
        assert_eq!(q4.bindings["U"], values(&["u1"]));
        assert_eq!(q4.bindings["R"], values(&["r1"]));
        assert_eq!(q4.answer.len(), 1);
        assert_eq!(q4.answer[0].value, 1.0);
    }

    /// Repeated upstream values bind once and duplicate no downstream row.
    #[tokio::test]
    async fn duplicate_values_bind_once() {
        let runner = FakeRunner::default()
            .with(
                "q1",
                &[
                    (&[("host", "a"), ("dst", "d1")], 1.0),
                    (&[("host", "a"), ("dst", "d2")], 2.0),
                ],
            )
            .with("q2", &[(&[("host", "a")], 7.0), (&[("host", "b")], 8.0)]);
        let round = intent(host_pair()).run_round(&runner, 0, 1_000).await;
        let q2 = record(&round, "q2");
        assert_eq!(q2.bindings["Y"], values(&["a"]));
        assert_eq!(q2.answer.len(), 1);
    }

    /// An upstream that fails is recorded with its error; its downstream
    /// query is skipped, not run.
    #[tokio::test]
    async fn upstream_error_skips_downstream() {
        let runner = FakeRunner::default()
            .error("q1", "pane missing")
            .with("q2", &[(&[("host", "a")], 1.0)]);
        let round = intent(host_pair()).run_round(&runner, 0, 1_000).await;
        let q1 = record(&round, "q1");
        assert_eq!(q1.status, QueryStatus::Failed);
        assert!(q1.error.as_deref().unwrap().contains("pane missing"));
        assert_eq!(record(&round, "q2").status, QueryStatus::SkippedUpstream);
        assert_eq!(runner.calls(), vec!["q1"]);
    }

    /// An upstream slower than the query timeout fails as timed out; its
    /// downstream query is skipped.
    #[tokio::test(start_paused = true)]
    async fn upstream_timeout_skips_downstream() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0)])
            .delay("q1", 5_000);
        let intent = IntentLoop::new(
            schedule(host_pair()),
            BindMode::FilterGroupedResult,
            Duration::from_secs(1),
        )
        .unwrap();
        let round = intent.run_round(&runner, 0, 1_000).await;
        let q1 = record(&round, "q1");
        assert_eq!(q1.status, QueryStatus::Failed);
        assert!(q1.error.as_deref().unwrap().contains("timed out"));
        assert_eq!(record(&round, "q2").status, QueryStatus::SkippedUpstream);
    }

    /// A round longer than the interval is marked overrun; the rounds whose
    /// start passed meanwhile are recorded as missed, and the next round
    /// runs at its own start and evaluation time.
    #[tokio::test(start_paused = true)]
    async fn overrun_misses_the_passed_rounds() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0)])
            .delay("q1", 2_500);
        let intent = intent(vec![query("q1", &[], &[])]);
        let mut rounds = Vec::new();
        let start = Instant::now();
        intent
            .run_rounds(&runner, 10_000, 4, start, |r| rounds.push(r))
            .await;
        let status: Vec<_> = rounds.iter().map(|r| (r.round, r.status)).collect();
        assert_eq!(
            status,
            vec![
                (0, RoundStatus::Ran),
                (1, RoundStatus::Missed),
                (2, RoundStatus::Missed),
                (3, RoundStatus::Ran),
            ]
        );
        assert!(rounds[0].overrun);
        assert_eq!(rounds[3].evaluation_ms, 13_000);
        assert_eq!(rounds[3].start_lag_ms, 0.0);
        assert_eq!(runner.calls().len(), 2);
    }

    /// Group latency runs from the round's start to the last member's end
    /// (the contract's L_G, measured from the round time): a group of q2
    /// alone also counts q1, which ran before it. Each query's latency is
    /// its own run.
    #[tokio::test(start_paused = true)]
    async fn group_latency_runs_from_the_round_start() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0)])
            .delay("q1", 300)
            .with("q2", &[(&[("host", "a")], 1.0)])
            .delay("q2", 200);
        let mut schedule = schedule(host_pair());
        schedule.group_latency_ms = vec![
            GroupLatency {
                query_ids: vec!["q1".into(), "q2".into()],
                max_latency_ms: 400.0,
            },
            GroupLatency {
                query_ids: vec!["q1".into()],
                max_latency_ms: 400.0,
            },
            GroupLatency {
                query_ids: vec!["q2".into()],
                max_latency_ms: 600.0,
            },
        ];
        let intent = IntentLoop::new(
            schedule,
            BindMode::FilterGroupedResult,
            Duration::from_secs(10),
        )
        .unwrap();
        let round = intent.run_round(&runner, 0, 1_000).await;
        assert_eq!(record(&round, "q1").latency_ms, Some(300.0));
        assert_eq!(record(&round, "q2").latency_ms, Some(200.0));
        let latency: Vec<_> = round
            .groups
            .iter()
            .map(|g| (g.latency_ms, g.complete, g.met))
            .collect();
        assert_eq!(
            latency,
            vec![
                (Some(500.0), true, false),
                (Some(300.0), true, true),
                (Some(500.0), true, true),
            ]
        );
    }

    /// The dependent query answers for the binding the approximate upstream
    /// issued ({a, c}), not the exact top hosts ({a, b}): it equals the
    /// exact grouped answer filtered by the issued binding.
    #[tokio::test]
    async fn dependent_answer_follows_the_issued_binding() {
        let grouped = [
            (&[("host", "a")][..], 10.0),
            (&[("host", "b")][..], 20.0),
            (&[("host", "c")][..], 30.0),
        ];
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 9.0), (&[("host", "c")], 8.0)])
            .with("q2", &grouped);
        let intent = intent(host_pair());
        let round = intent.run_round(&runner, 0, 1_000).await;
        let q2 = record(&round, "q2");
        assert_eq!(q2.bindings["Y"], values(&["a", "c"]));
        let slots = &host_pair()[1].bind_slots;
        let reference = filter_by_bindings(&rows_of(&grouped), slots, &q2.bindings);
        let reference: Vec<AnswerRow> = reference
            .iter()
            .map(|s| AnswerRow {
                labels: (*s.labels).clone(),
                value: s.value,
            })
            .collect();
        assert_eq!(q2.answer, reference);
        assert_eq!(label_values(q2, "host"), ["a", "c"]);
    }

    /// Bad schedules are refused with the reason.
    #[test]
    fn invalid_schedules_are_refused() {
        let refused = |queries: Vec<IntentQuery>, reason: &str| {
            let error = IntentLoop::new(
                schedule(queries),
                BindMode::FilterGroupedResult,
                Duration::from_secs(1),
            )
            .unwrap_err()
            .to_string();
            assert!(error.contains(reason), "{error:?} lacks {reason:?}");
        };
        refused(
            vec![
                query("q1", &[("X", "q2", "host")], &[("X", "host")]),
                query("q2", &[("Y", "q1", "host")], &[("Y", "host")]),
            ],
            "cycle",
        );
        refused(
            vec![query("q2", &[("Y", "q9", "host")], &[("Y", "host")])],
            "unknown upstream",
        );
        refused(
            vec![
                query("q1", &[], &[]),
                query("q0", &[], &[]),
                query("q2", &[("Y", "q1", "host")], &[("Y", "host")]),
                query("q3", &[("Y", "q0", "host")], &[("Y", "host")]),
            ],
            "bound by more than one",
        );
        refused(
            vec![query("q1", &[], &[]), query("q2", &[], &[("Y", "host")])],
            "no dependency binds",
        );
        let mut sampled = host_pair();
        sampled[1].rate = 0.5;
        refused(sampled, "rate");
    }

    /// Parameter-slot binding hands the runner each slot's placeholders
    /// and the values bound to them, and answers what the bound plan
    /// answers (no filter on the loop's side).
    #[tokio::test]
    async fn parameter_slot_mode_binds_the_plan() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0), (&[("host", "b")], 2.0)])
            .with("q2", &[(&[("user", "u1")], 5.0)]);
        let intent = IntentLoop::new(
            schedule(host_pair()),
            BindMode::ParameterSlot,
            Duration::from_secs(1),
        )
        .unwrap();
        let round = intent.run_round(&runner, 0, 1_000).await;
        let q2 = record(&round, "q2");
        assert_eq!(q2.status, QueryStatus::Answered, "{q2:?}");
        assert_eq!(label_values(q2, "user"), ["u1"]);
        assert_eq!(runner.calls(), vec!["q1", "q2 (bound)"]);
        assert_eq!(
            runner.bound_slots(),
            vec![SlotBinding {
                position: SlotPosition::InList,
                placeholders: vec![placeholder("Y")],
                values: values(&["a", "b"]),
            }]
        );
    }

    /// A slot without placeholders cannot be bound in the plan: the query
    /// fails with the reason rather than running with its holes unfilled.
    #[tokio::test]
    async fn parameter_slot_without_placeholders_fails() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0)])
            .with("q2", &[(&[("host", "a")], 1.0)]);
        let mut queries = host_pair();
        queries[1].bind_slots[0].placeholder_values.clear();
        let intent = IntentLoop::new(
            schedule(queries),
            BindMode::ParameterSlot,
            Duration::from_secs(1),
        )
        .unwrap();
        let round = intent.run_round(&runner, 0, 1_000).await;
        let q2 = record(&round, "q2");
        assert_eq!(q2.status, QueryStatus::Failed);
        assert!(
            q2.error.as_deref().unwrap().contains("no placeholders"),
            "{q2:?}"
        );
        assert_eq!(runner.calls(), vec!["q1"]);
    }

    // ---- Trigger rate != 1 (planned_rate = 1/k: every k-th round) ----

    /// `query` set to run every `k`-th round (rate = planned_rate = 1/k).
    fn every(mut query: IntentQuery, k: u32) -> IntentQuery {
        query.rate = 1.0 / f64::from(k);
        query.planned_rate = 1.0 / f64::from(k);
        query
    }

    fn intent_with(queries: Vec<IntentQuery>, groups: Vec<GroupLatency>) -> IntentLoop {
        let mut schedule = schedule(queries);
        schedule.group_latency_ms = groups;
        IntentLoop::new(
            schedule,
            BindMode::FilterGroupedResult,
            Duration::from_secs(10),
        )
        .unwrap()
    }

    /// Each round's status of query `id`, in round order (missed rounds
    /// have no query records and are left out).
    fn statuses(rounds: &[RoundRecord], id: &str) -> Vec<(u64, QueryStatus)> {
        rounds
            .iter()
            .filter(|r| r.status == RoundStatus::Ran)
            .map(|r| (r.round, record(r, id).status))
            .collect()
    }

    /// drill_cnt with q2 at rate 0.1 (k = 10): q2 runs in rounds 0, 10, 20
    /// (round index from the first evaluation, phase 0) and is recorded as
    /// not triggered, with no latency, binding or answer, in the others; q1
    /// runs every round.
    #[tokio::test(start_paused = true)]
    async fn sampled_query_runs_every_kth_round() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 9.0)])
            .with("q2", &[(&[("host", "a"), ("user", "u1")], 1.0)]);
        let intent = intent_with(
            vec![host_pair()[0].clone(), every(host_pair()[1].clone(), 10)],
            vec![],
        );
        let mut rounds = Vec::new();
        intent
            .run_rounds(&runner, 10_000, 21, Instant::now(), |r| rounds.push(r))
            .await;
        assert_eq!(rounds.len(), 21);
        let ran: Vec<u64> = statuses(&rounds, "q2")
            .into_iter()
            .filter(|(_, s)| *s == QueryStatus::Answered)
            .map(|(r, _)| r)
            .collect();
        assert_eq!(ran, vec![0, 10, 20]);
        for (round, status) in statuses(&rounds, "q2") {
            if round % 10 != 0 {
                assert_eq!(status, QueryStatus::NotTriggered, "round {round}");
            }
        }
        let q2 = record(&rounds[3], "q2");
        assert_eq!(q2.latency_ms, None);
        assert!(q2.bindings.is_empty(), "{q2:?}");
        assert!(q2.answer.is_empty());
        let calls = runner.calls();
        assert_eq!(calls.iter().filter(|c| *c == "q1").count(), 21);
        assert_eq!(calls.iter().filter(|c| *c == "q2").count(), 3);
    }

    /// Chain q1 (k = 2) -> q2 (k = 4) and an independent q3 (k = 1): q2
    /// runs only in rounds where q1 ran (0, 4), q1 in 0, 2, 4, 6, q3 every
    /// round. Not triggered is not "skipped upstream".
    #[tokio::test]
    async fn downstream_runs_only_in_rounds_its_upstream_ran() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 9.0)])
            .with("q2", &[(&[("host", "a")], 1.0)])
            .with("q3", &[(&[("x", "1")], 1.0)]);
        let queries = vec![
            every(query("q1", &[], &[]), 2),
            every(query("q2", &[("Y", "q1", "host")], &[("Y", "host")]), 4),
            query("q3", &[], &[]),
        ];
        let intent = intent_with(queries, vec![]);
        let mut rounds = Vec::new();
        for round in 0..8 {
            rounds.push(intent.run_round(&runner, round, 1_000 * round as i64).await);
        }
        let ran = |id: &str| -> Vec<u64> {
            statuses(&rounds, id)
                .into_iter()
                .filter(|(_, s)| *s == QueryStatus::Answered)
                .map(|(r, _)| r)
                .collect()
        };
        assert_eq!(ran("q1"), vec![0, 2, 4, 6]);
        assert_eq!(ran("q2"), vec![0, 4]);
        assert_eq!(ran("q3"), (0..8).collect::<Vec<_>>());
        assert_eq!(record(&rounds[2], "q2").status, QueryStatus::NotTriggered);
        assert_eq!(record(&rounds[1], "q2").status, QueryStatus::NotTriggered);
    }

    /// "Not triggered" (not its round) is a status of its own, distinct
    /// from "skipped: empty binding" (its round, but nothing to bind), and
    /// serializes as `not_triggered`.
    #[tokio::test]
    async fn not_triggered_is_distinct_from_empty_binding() {
        let runner = FakeRunner::default().with("q1", &[]);
        let intent = intent_with(
            vec![host_pair()[0].clone(), every(host_pair()[1].clone(), 2)],
            vec![],
        );
        let round0 = intent.run_round(&runner, 0, 1_000).await;
        let round1 = intent.run_round(&runner, 1, 2_000).await;
        assert_eq!(
            record(&round0, "q2").status,
            QueryStatus::SkippedEmptyBinding
        );
        assert_eq!(record(&round1, "q2").status, QueryStatus::NotTriggered);
        let json = serde_json::to_value(record(&round1, "q2")).unwrap();
        assert_eq!(json["status"], "not_triggered");
    }

    /// A missed round is not caught up: with q1 overrunning (rounds 0, 3,
    /// 6, 9 run), q2 (k = 2) runs in 0 and 6 only; 3 and 9 are not its
    /// rounds, and its rounds 2, 4, 8 were missed.
    #[tokio::test(start_paused = true)]
    async fn missed_rounds_are_not_caught_up() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0)])
            .delay("q1", 2_500)
            .with("q2", &[(&[("host", "a")], 1.0)]);
        let intent = intent_with(
            vec![host_pair()[0].clone(), every(host_pair()[1].clone(), 2)],
            vec![],
        );
        let mut rounds = Vec::new();
        intent
            .run_rounds(&runner, 10_000, 10, Instant::now(), |r| rounds.push(r))
            .await;
        assert_eq!(
            statuses(&rounds, "q2"),
            vec![
                (0, QueryStatus::Answered),
                (3, QueryStatus::NotTriggered),
                (6, QueryStatus::Answered),
                (9, QueryStatus::NotTriggered),
            ]
        );
    }

    /// Group latency over the members that ran: q1 (300 ms, every round),
    /// q2 (200 ms, k = 2). Round 0: both ran, 500 ms > 400 -> not met.
    /// Round 1: only q1 ran (q2 not triggered, which is not incomplete),
    /// 300 ms -> met. A group none of whose members was triggered has no
    /// record that round.
    #[tokio::test(start_paused = true)]
    async fn group_latency_counts_the_members_that_ran() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0)])
            .delay("q1", 300)
            .with("q2", &[(&[("host", "a")], 1.0)])
            .delay("q2", 200);
        let groups = vec![
            GroupLatency {
                query_ids: vec!["q1".into(), "q2".into()],
                max_latency_ms: 400.0,
            },
            GroupLatency {
                query_ids: vec!["q2".into()],
                max_latency_ms: 600.0,
            },
        ];
        let intent = intent_with(
            vec![host_pair()[0].clone(), every(host_pair()[1].clone(), 2)],
            groups,
        );
        let summary = |round: &RoundRecord| -> Vec<(Vec<String>, Option<f64>, bool, bool)> {
            round
                .groups
                .iter()
                .map(|g| (g.ran_query_ids.clone(), g.latency_ms, g.complete, g.met))
                .collect()
        };
        let round0 = intent.run_round(&runner, 0, 1_000).await;
        assert_eq!(
            summary(&round0),
            vec![
                (vec!["q1".into(), "q2".into()], Some(500.0), true, false),
                (vec!["q2".into()], Some(500.0), true, true),
            ]
        );
        let round1 = intent.run_round(&runner, 1, 2_000).await;
        assert_eq!(
            summary(&round1),
            vec![(vec!["q1".into()], Some(300.0), true, true)]
        );
    }

    /// A failed member still makes its group incomplete, as before; only
    /// "not triggered" members are left out of completeness.
    #[tokio::test]
    async fn failed_member_still_makes_the_group_incomplete() {
        let runner = FakeRunner::default().error("q1", "pane missing");
        let groups = vec![GroupLatency {
            query_ids: vec!["q1".into(), "q2".into()],
            max_latency_ms: 400.0,
        }];
        let intent = intent_with(
            vec![host_pair()[0].clone(), every(host_pair()[1].clone(), 2)],
            groups,
        );
        let round1 = intent.run_round(&runner, 1, 2_000).await;
        let group = &round1.groups[0];
        assert!(group.ran_query_ids.is_empty(), "{group:?}");
        assert!(!group.complete);
        assert!(!group.met);
    }

    /// `WHEN cond` is copied to every record of the query and never
    /// evaluated: the query runs on its rate alone.
    #[tokio::test]
    async fn when_condition_is_recorded_not_evaluated() {
        let runner = FakeRunner::default()
            .with("q1", &[(&[("host", "a")], 1.0)])
            .with("q2", &[(&[("host", "a")], 1.0)]);
        let mut queries = host_pair();
        queries[1].when_condition = Some("max(c) > 1000000".into());
        let intent = intent_with(queries, vec![]);
        let round = intent.run_round(&runner, 0, 1_000).await;
        let q2 = record(&round, "q2");
        assert_eq!(q2.status, QueryStatus::Answered);
        assert_eq!(q2.when_condition.as_deref(), Some("max(c) > 1000000"));
        assert_eq!(record(&round, "q1").when_condition, None);
    }

    /// Rates the loop can run deterministically are accepted: k = 10 alone,
    /// and a chain whose downstream k (4) is a multiple of its upstream's (2).
    #[test]
    fn compatible_rates_are_accepted() {
        let accepted = |queries: Vec<IntentQuery>| {
            IntentLoop::new(
                schedule(queries),
                BindMode::FilterGroupedResult,
                Duration::from_secs(1),
            )
            .map(|_| ())
            .map_err(|e| e.to_string())
        };
        assert_eq!(
            accepted(vec![
                host_pair()[0].clone(),
                every(host_pair()[1].clone(), 10)
            ]),
            Ok(())
        );
        assert_eq!(
            accepted(vec![
                every(host_pair()[0].clone(), 2),
                every(host_pair()[1].clone(), 4)
            ]),
            Ok(())
        );
        // rate 0.15 rounds to k = 7; planned_rate 1/7 is what the planner costed.
        let mut q2 = host_pair()[1].clone();
        q2.rate = 0.15;
        q2.planned_rate = 1.0 / 7.0;
        assert_eq!(accepted(vec![host_pair()[0].clone(), q2]), Ok(()));
    }

    /// Plans the loop cannot run as costed are refused at load with the
    /// reason.
    #[test]
    fn incompatible_rates_are_refused() {
        let refused = |queries: Vec<IntentQuery>, reason: &str| {
            let error = IntentLoop::new(
                schedule(queries),
                BindMode::FilterGroupedResult,
                Duration::from_secs(1),
            )
            .unwrap_err()
            .to_string();
            assert!(error.contains(reason), "{error:?} lacks {reason:?}");
        };
        let with_rates = |rate: f64, planned_rate: f64| {
            let mut q2 = host_pair()[1].clone();
            q2.rate = rate;
            q2.planned_rate = planned_rate;
            vec![host_pair()[0].clone(), q2]
        };
        // planned_rate is not 1/k for an integer k.
        refused(with_rates(0.3, 0.3), "planned_rate");
        // planned_rate disagrees with rate (round(1/0.1) = 10, not 2).
        refused(with_rates(0.1, 0.5), "planned_rate");
        // rate outside (0, 1].
        refused(with_rates(0.0, 1.0), "rate");
        refused(with_rates(1.5, 1.0), "rate");
        refused(with_rates(f64::NAN, 1.0), "rate");
        // Downstream k (2) is not a multiple of its upstream's (3).
        refused(
            vec![
                every(host_pair()[0].clone(), 3),
                every(host_pair()[1].clone(), 2),
            ],
            "multiple",
        );
        // Downstream more often than its upstream (k 1 vs 10).
        refused(
            vec![every(host_pair()[0].clone(), 10), host_pair()[1].clone()],
            "multiple",
        );
    }

    /// The planner's `planned_rate` and `when_condition` reach the loop's
    /// schedule.
    #[test]
    fn from_intent_plan_reads_rate_and_condition() {
        let intent_plan: IntentPlan = serde_json::from_value(serde_json::json!({
            "planning_mode": "intent_full",
            "plan": {"wire_version": 1, "dag": {"nodes": [], "edges": [], "roots": [], "scalar_roots": []},
                     "query_texts": ["SELECT 1"]},
            "lightcone_query_indices": [],
            "intent_rounds": [{
                "intent_name": "drill_cnt",
                "round_interval_ms": 10_000,
                "round_phase_ms": 0,
                "queries": [
                    {"query_id": "q2", "query_index": 0, "plan_root": 0,
                     "output_variables": [], "depends_on": [], "bind_slots": [],
                     "rate": 0.1, "planned_rate": 0.1, "when_condition": "max(c) > 100",
                     "skip_if_empty": false, "accuracy": null, "max_latency_ms": null}
                ],
                "group_latency_ms": []
            }]
        }))
        .unwrap();
        let schedule = IntentSchedule::from_intent_plan(&intent_plan, "drill_cnt").unwrap();
        assert_eq!(schedule.queries[0].rate, 0.1);
        assert_eq!(schedule.queries[0].planned_rate, 0.1);
        assert_eq!(
            schedule.queries[0].when_condition.as_deref(),
            Some("max(c) > 100")
        );
    }
}
