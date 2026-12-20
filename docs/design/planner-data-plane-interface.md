# Design: the interface between ASAPPlanner and the data plane

Status: draft for review. It describes what the code does today and
compares it with ASAPQuery's engine-boundaries design; it proposes nothing
beyond one line per open question.

## Audience and sources

For whoever decides how ASAPQuery and this backend merge into one system
(AsapDB). Read it side by side with ASAPQuery's
`.design_docs/asapplanner-engine-boundaries.md`.

Every claim cites its source. Citation forms:

| Short form | Source |
|---|---|
| `BE path:line` | this repository, `origin/main` at `591bfd3e` |
| `AP path:line` | ASAPPlanner at `a569a23a`, the revision `Cargo.toml` pins today |
| `AP' path:line` | ASAPPlanner at `0282103c`, the revision the pin moves to next |
| `AQ Lnnn` | ASAPQuery `.design_docs/asapplanner-engine-boundaries.md` at `42d4e1c` (ASAPQuery `main`; the design has no code there yet) |

Statements marked *(inferred)* come from reading code, not from a test or a
run.

Terms are ASAPPlanner's: a **plan** is an `InstallablePlan` (a
`PhysicalASAPDAG` plus one query text per root); a **view** is a
`MaterializedView` (a DAG node whose output is kept across evaluations); a
**refresh group** is an `IngestionRefreshGroup` (views refreshed together,
one ingestion run per window `(e − W, e]`); a **query run** evaluates roots
at an evaluation time `T`; an **ingestion run** refreshes one window.
ASAPQuery's doc calls a view's stored window a `ViewInstance`; this doc
says "view window".

## 1. Components: the interface as the backend uses it

Three crates of ASAPPlanner cross the boundary. `asap-planner` plans
(`plan_installable`) and owns `InstallablePlan`; `asap-types` holds the
plan and workload types; `asap-executor` compiles and runs a DAG and
defines the `DataStore` trait a run reads through. The backend pins all
three at one revision (`BE Cargo.toml:28-30`) and reaches the IR types
through `asap_executor::planner` (`BE Cargo.toml:25-27`).

```text
 PlanningWorkload ──plan_installable──▶ InstallablePlan ──plan file──▶ data plane
 (control-plane)     (asap-planner)     {dag, query_texts}              │
                                                                         ├─ precompute: compile + execute_ingestion per refresh window
                                                                         ├─ query:      compile + execute per evaluation time
                                                                         └─ storage:    RunStore implements asap_executor::DataStore
```

### 1.1 Control plane → planner

The control plane builds the planner's input from a workload file and the
backend's capabilities, calls the planner once, and writes the plan file.

```rust
// BE crates/control-plane/src/lib.rs:25 — the deployment inputs
pub struct DeploymentInputs {
    pub deployment_capabilities: DeploymentCapabilities, // asap_types
    pub cost_inputs: CostInputs,                         // asap_cost, re-exported by asap_planner
    pub ignore_accuracy_guarantees: bool,
}

// BE crates/control-plane/src/lib.rs:65 — the one planning call
pub fn plan_workload(workload: &PlanningWorkload, inputs: &DeploymentInputs)
    -> Result<(InstallablePlan, SelectedPlanReport), PlanError> {
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(&inputs.deployment_capabilities)
        .with_cost_inputs(&inputs.cost_inputs)
        .with_ignore_accuracy_guarantees(inputs.ignore_accuracy_guarantees);
    let input = UserInput::new(workload, FrontendInput::Promql, models);
    Ok(futures::executor::block_on(plan_installable(input))?)
}

// BE crates/control-plane/src/lib.rs:99 — reading a plan file back
pub fn load_plan(path: &Path) -> Result<InstallablePlan, PlanError>;
    // InstallablePlan::from_json, then validate(), then check_compiles()

// BE crates/control-plane/src/lib.rs:119 — what this data plane can run and keep
pub fn backend_capabilities() -> DeploymentCapabilities {
    DeploymentCapabilities {
        supported_summaries: None,          // the planner fills in the executor's families
        raw_data_retained: true,            // raw samples are kept for query-time Scans
        query_time_results_retained: false, // no OnFirstRead views
        final_query_results_cached: true,   // the result cache (crates/query/src/result_cache.rs)
        ..DeploymentCapabilities::default()
    }
}
```

The planner types the control plane fills in:

| Type | Where (AP) | What the backend puts in it |
|---|---|---|
| `PlanningWorkload { query_workload, data_workload }` | `crates/types/src/workload/planning.rs:13` | Read as JSON from `--workload` (`BE crates/control-plane/src/main.rs:248`); the control plane builds none itself |
| `QueryWorkload { language, query_batch, repeating_queries }` | `crates/types/src/workload/query.rs:572` | `language` must be PromQL: `plan_workload` passes `FrontendInput::Promql` |
| `RepeatingEntry { query, demand, requirements, predictability, range_evaluation }` | `query.rs:391` | `demand` is usually `FixedIntervalAt { interval, evaluation_phase }` (`query.rs:176`), which fixes the evaluation grid the plan is built for |
| `QueryRequirements { accuracy: AccuracyTarget, max_latency_ms }` | `query.rs:80` | `AccuracyTarget { accuracy_metric, max_error, failure_probability, accuracy_scope }` (`crates/types/src/accuracy/target/mod.rs:234`); a query with `max_error: 0` is planned exact |
| `RangeEvaluation { step_ms, span_ms }` | `query.rs:292` | The range request a repeating query is evaluated as; with `final_query_results_cached` Stage 3 retains inputs for one refresh interval instead of the whole span |
| `DataWorkload { arrival, sources }` | `crates/types/src/workload/data.rs:102` | Facts per metric (`series_count`, `sample_interval`, `metric_type`, `column_signs`, …); `arrival` is `Ingesting { rows_per_second, max_out_of_order_ms }` |
| `DeploymentCapabilities` | `crates/types/src/deployment_capabilities/mod.rs:87` | `backend_capabilities()`, with fields of `--deployment-capabilities` laid over it (`BE crates/control-plane/src/main.rs:250-261`) |
| `CostInputs` | `crates/cost/src/model.rs:425` | Planner default, or `--cost-inputs` / `--measured-operation-costs` |
| `UserInput`, `FrontendInput`, `PlanningModels` | `crates/planner/src/lib.rs:95,102`, `crates/planner/src/models.rs:24` | As in `plan_workload` above |

What comes back:

```rust
// AP crates/planner/src/installable/mod.rs:296
pub async fn plan_installable(input: UserInput<'_>)
    -> Result<(InstallablePlan, SelectedPlanReport), PlanError>;

// AP crates/planner/src/installable/mod.rs:56
pub struct InstallablePlan {
    pub wire_version: u32,      // INSTALLABLE_PLAN_WIRE_VERSION = 16 (mod.rs:50)
    pub dag: PhysicalASAPDAG,   // nodes carry timing, Lifetime, θ and retention_ms
    pub query_texts: Vec<String>, // query i is answered by dag.roots[i]
}

impl InstallablePlan {
    pub fn from_json(text: &str) -> Result<Self, InstallablePlanError>;                    // :369, checks wire_version first
    pub fn validate(&self) -> Result<(), InstallablePlanError>;                            // :461
    pub fn check_compiles(&self) -> Result<(), String>;                                    // :394
    pub fn materialized_views(&self) -> Result<Vec<MaterializedView>, InstallablePlanError>; // :345
    pub fn ingestion_refresh_groups(&self) -> Result<Vec<IngestionRefreshGroup>, InstallablePlanError>; // :352
    pub fn raw_data_retention(&self) -> Result<Vec<RawDataRetention>, InstallablePlanError>; // :361
}
```

`SelectedPlanReport` (Stage 3's cost and predicted usage) is written to
`--report` and printed, never read by the data plane
(`BE crates/control-plane/src/main.rs:269-276`).

The backend calls `materialized_views()` and `ingestion_refresh_groups()`
(section 1.2). It does not call `raw_data_retention()`; it derives each raw
metric's look-back from the query-time `Scan` nodes' `retention_ms` itself
(`BE crates/precompute/src/ingestion.rs:476-495`). `compile_query_run()` and
`compile_ingestion_refresh()` (`AP installable/mod.rs:407,420`) are not
called either: the engines compile their own runs (below).

### 1.2 Data plane ← plan

**Install.** The data plane reads the plan file at startup (`--plan` is
required, `BE crates/data-plane/src/main.rs:34-35`), parses it with
`InstallablePlan::from_json` (`BE crates/data-plane/src/engine.rs:231`) and
installs it:

```rust
// BE crates/data-plane/src/installer.rs:42
fn install(&self, plan: InstallablePlan) -> Result<PlanId, InstallError> {
    plan.validate()?;                                  // AP mod.rs:461
    let plan = InstalledPlan { id: PlanId(1), plan };  // v1 installs once
    self.query.install(plan.clone())?;                 // compiles every root's query run
    self.precompute.install(plan.clone())?;            // compiles every refresh group, starts ingestion
    self.dispatcher.install(&plan);                    // query text → root
    Ok(plan.id)
}
```

The boundary types are in `crates/common` (`BE crates/common/src/lib.rs:60-91`);
they re-export `InstallablePlan`, `PhysicalASAPNodeId`, `QueryLanguage` and
`SqlDialect` from ASAPPlanner. The engines use `asap-executor` directly.

**Ingest engine (`crates/precompute`).** Install calls
`plan.materialized_views()` and `plan.ingestion_refresh_groups()`
(`BE crates/precompute/src/engine.rs:433-434`) and builds `Ingestion`:

```rust
// BE crates/precompute/src/ingestion.rs:317
pub fn new(dag: &PhysicalASAPDAG, views: &[MaterializedView], groups: Vec<IngestionRefreshGroup>,
           options: IngestionOptions, limits: Limits, collector: &CollectorViewOptions)
    -> Result<(Self, Precompute), IngestionError>;
```

What it reads from the plan:

| Plan item | Planner API (AP) | Backend use |
|---|---|---|
| Views refreshed on first read | `MaterializedView::refresh()` → `MaterializedViewRefresh::OnFirstRead` (`crates/types/src/plan/materialized_view/mod.rs:113,166`) | Refused at install (`BE ingestion.rs:325-333`) |
| Refresh window | `IngestionRefreshGroup { refresh_window: Option<RefreshWindow { width_ms, phase_ms }>, views }` (`materialized_view/mod.rs:236,175`) | Window `(e − W, e]` with `e ≡ phase (mod W)`; an unbounded window is refused (`BE ingestion.rs:347-351`) |
| Which views a refresh reads | `MaterializedView.inputs.materialized_views` (`materialized_view/mod.rs:146`) | View slots of the group's compiled run; a group runs after the groups it reads (`BE ingestion.rs:356-372`) |
| View retention | `MaterializedView::retention_ms()` (`:119`) | Plus `--view-retention-margin-ms` (default 60 s); the margin is written into a JSON copy of the view, since the field is `pub(crate)` (`BE ingestion.rs:2093-2103`) |
| Raw look-back of a query-time `Scan` | `PhysicalASAPDAGNode.retention_ms` (`crates/types/src/plan/physical_asap_dag.rs:67`) | Raw samples of that metric kept that far back, plus the margin; `None` keeps every sample (`BE ingestion.rs:476-495`) |
| Scanned metrics | `NonASAPOp::Scan { source: Source::TimeSeries { metric } }` | Samples of any other metric are not stored (`BE storage/src/store.rs:2331`) |
| State type of a view | the compiled run's `output_schema(id)` | `common::holds_order_sensitive_state` (`BE crates/common/src/summary_state.rs:14`, via `SummaryTypeCapability::merges_groups`): counter and `irate` views are moved to a group of their own and recomputed from raw samples on late data (`BE ingestion.rs:2111`) |
| Plan identity | `PhysicalASAPDAG::plan_id()` (`physical_asap_dag.rs:316`) | Must equal the collector-views file's plan (`BE crates/precompute/src/engine.rs:426-432`) |

The backend regroups the planner's refresh groups (order-sensitive views
apart, each collector view apart) but keeps each view's window and inputs.
Raw panes are `gcd` of every group's width and phase, capped at 60 s
(`BE ingestion.rs:181,457-459`).

Each refresh group is compiled once and run per closed window:

```rust
// BE crates/precompute/src/ingestion.rs:396 — at install
compile(dag, &read_views, &roots)            // AP crates/executor/src/physical_planner/mod.rs:70
// BE crates/precompute/src/ingestion.rs:1539-1561 — per window (the window path)
let store = Arc::new(RunStore::for_partition(raw_data, views, partition));
let instance = group.compiled.instantiate(store)?;                         // AP compiled.rs:188
let context = RunContext::new(Scope::Ingestion { window_start_ms: end - width, window_end_ms: end }, limits)?;
block_on(instance.execute_ingestion(group.compiled.roots(), context)?)?   // AP plan/mod.rs:190
```

In push mode (the default, `BE crates/data-plane/src/main.rs:75-81`), a
group whose nodes all compute each series alone, carry no state across
windows and read no other view is instead run once per open window on each
ingest shard over a `PushStore` whose raw-data reads are streams the shard
feeds as samples arrive (`BE crates/precompute/src/push.rs:1-28,160-200`).
The same compiled run and `execute_ingestion` are used; only the
`DataStore` differs.

**Query engine (`crates/query`).** Install compiles one query run per root,
and one per query-time `OneEvaluation` node that several roots reach:

```rust
// BE crates/query/src/engine.rs:73-117 — at install
let views = plan.plan.materialized_views()?;
CompiledQueries::new(&plan.plan, &views, limits, results, share_one_evaluation, result_cache)?;
    // BE crates/query/src/lib.rs:158: compile(dag, &views_the_run_reads, &[node])
    // a shared OneEvaluation node is bound as a view slot built by serde from JSON
    // (BE crates/query/src/lib.rs:497-508): refresh on_first_read, retention 0

// BE crates/query/src/lib.rs:511-535 — per evaluation time T
let instance = compiled.instantiate(store)?;
let context = RunContext::new(Scope::Query { evaluation_time_ms: T }, limits)?;
instance.execute(compiled.roots(), context)?   // AP plan/mod.rs:177
```

A range request is evaluated as one instant run per step (`BE
crates/query/src/engine.rs:154-166`), each answer kept in the result cache
when final (`BE crates/query/src/lib.rs:277-305`). `RunContext::with_query_range`
(`AP crates/executor/src/runtime/context.rs:73`) is never called.

The root's output becomes the answer: the series identity column and every
other non-empty text column are labels; the one `Float64` column (or, with
none, the one `Int64` column) is the value (`BE crates/query/src/lib.rs:573-659`).

**Stores (`crates/storage`).** One type implements the executor's
`DataStore` for every run:

```rust
// AP crates/executor/src/sources/data_store.rs:19-88
pub trait DataStore {
    fn read_raw_data(&self, source: &Source, request: &RawDataRequest, context: RunContext)
        -> Result<OutputStream<'_, Batch>, Error>;
    fn read_materialized_view(&self, view: &MaterializedView, request: &MaterializedViewRequest,
        context: RunContext) -> Result<OutputStream<'_, Batch>, Error>;
}
pub struct RawDataRequest<'a> {
    pub time_range_ms: Option<(i64, i64)>, // a hint: the executor re-applies it
    pub schema: &'a SchemaRef,             // the Scan's columns, in order
    pub predicates: &'a [ScalarExpr<()>],  // a hint: the executor re-applies them
}
pub struct MaterializedViewRequest<'a> {
    pub time_range_ms: (i64, i64),         // exact: stored windows must tile it
    pub schema: &'a SchemaRef,
}

// BE crates/storage/src/store.rs:1006,1070
pub struct RunStore { raw_data: RawShards, views: Arc<ViewStore>, /* query-time results, … */ }
impl DataStore for RunStore { /* below */ }
```

- `read_raw_data` accepts `Source::TimeSeries` only; `Source::Table` is an
  error (`BE store.rs:1076-1080`). It returns the metric's samples in
  `(start, end]` as batches of the request's schema: column kinds are
  chosen by name and type — `ts`, `value`, `$promql_series_identity` (the
  series' labels as canonical JSON), and any other `Utf8` column as one
  label (`BE store.rs:955-997`). A range starting before evicted samples
  fails rather than returning part (`BE store.rs:786-794`). A series' rows
  come back in time order (late samples are sorted into their pane,
  `BE store.rs:497-549`), so the backend never sets
  `RunContext::with_max_out_of_order_ms`.
- `read_materialized_view` returns the view's stored windows that tile
  `request.time_range_ms` exactly, and an error if one is missing or marked
  incomplete (`BE store.rs:1950-2030`). A query-time result of a shared
  `OneEvaluation` node is returned whole for the run's `T`
  (`BE store.rs:1110-1121`).
- The first missing read of a run is recorded, so the query engine reports
  `Unanswered::MissingRows` (the boundary's `NotReady`) instead of an
  execution error (`BE store.rs:1055-1068`, `BE crates/query/src/lib.rs:349-354`).

Raw samples enter as `RawSample { labels: &'static Series, timestamp_ms,
value }` (`BE store.rs:60`): the ingest adapters decode Remote Write,
VictoriaMetrics Remote Write and OTLP straight into it, interning each
series once (`BE crates/data-plane/src/remote_write.rs:63-82`), and hand
them to `InstalledPrecompute::try_ingest` (`BE crates/precompute/src/engine.rs:825`).
A view window is stored as the executor's `Batch`es (group columns plus one
state column) and persisted with a codec per state type that names
`asap_executor::summary_kernels` and `asap_sketchlib` types
(`BE crates/storage/src/persist.rs:28-58`).

**Evaluation times.** Ingestion runs at the window ends of each refresh
group (`e ≡ phase (mod W)`), when the watermark passes `e`. Queries run at
whatever `T` the request names. The planner planned for the evaluation
grid of each query's `demand`; a request off that grid is answered only if
its reads still tile the stored windows, and is otherwise `NotReady` and
forwarded *(inferred from the tiling rule above; see gap 2)*.

### 1.3 Data plane ← collector (planner types only)

A collector can build some views in place of the data plane. Only three
points touch planner types:

```rust
// BE crates/control-plane/src/collector_views.rs:69 — which nodes the collector runs
pub fn collector_sub_dag(plan: &InstallablePlan, capabilities: &CollectorCapabilities)
    -> Result<(CollectorViewsFile, Vec<(PhysicalASAPNodeId, NotOnCollector)>), InstallablePlanError>;
    // walks PhysicalASAPDAGNode payloads (Operator, ASAPOp, NonASAPOp, SummaryUpdate, …);
    // the file carries a sub-DAG (a PhysicalASAPDAG) and the metrics the backend reads raw

// BE crates/common/src/view_states.rs:29 — what arrives
pub struct CollectorViewStates<Series> {
    pub plan_id: String,             // PhysicalASAPDAG::plan_id() the collector loaded; logs only
    pub node_id: PhysicalASAPNodeId, // logs only
    pub match_key: ViewMatchKey,     // the view's view_state_key() and coverage().selection
    pub collector_instance_id: u64,
    pub series: Vec<CollectorSeriesStates<Series>>, // per series: WindowState { (start, end], state_bytes, sequence }
}
```

The data plane finds the installed view by `ViewMatchKey`, not by node id
(`BE crates/precompute/src/collector/mod.rs:387,547`), decodes each state
with `asap_executor::summary_kernels::factory::create_planner_accumulator`
(`collector/mod.rs:54`), and commits it as the window's rows, as an
ingestion run would.

### 1.4 Example

A synthetic workload of two PromQL queries, each every 10 s at phase 0,
over 100,000 series per metric at one sample per second; the second
allows a rank error of 0.01. Planned with this repository's
`control_plane` at the pinned revision (`--workload`, default
capabilities):

```text
q0  sum by (job) (sum_over_time(requests[5m]))   exact
q1  quantile_over_time(0.99, latency[5m])        rank error ≤ 0.01, δ 0.001
```

The plan (`roots = [9, 2]`):

| Node | Operator | Timing | Lifetime | `retention_ms` |
|---|---|---|---|---|
| 3 | `Scan requests` | ingestion | None | — |
| 4 | `SummaryTumblingWindowChain` (exact Sum, per series, 10 s) | ingestion | AcrossEvaluations(Memory) | 300,000 |
| 5 | `SummaryMergeWindows` (60 s, of 4) | ingestion | AcrossEvaluations(Memory) | 300,000 |
| 6 | `TimeRangeCover` (5 m, levels [5, 4]) | query | None | — |
| 7, 8, 9 | `SummaryMerge` → `FinalizeExactAccumulator` → `Aggregate` sum by `job` | query | None | — |
| 0 | `Scan latency` | query | None | 300,000 |
| 1, 2 | `TimeRange` 5 m → `Aggregate` quantile 0.99 per series | query | None | — |

The planner chose the exact quantile here (no sketch); the sketch path is
the same calls with a sketch state column.

Calls, in order:

1. **Install.** `materialized_views()` gives views 4 and 5;
   `ingestion_refresh_groups()` gives two groups, `(10 s, 0)` = {4} and
   `(60 s, 0)` = {5}, the second reading view 4. The ingest engine compiles
   `compile(dag, [], [4])` and `compile(dag, [view 4], [5])`; the query
   engine compiles `compile(dag, [view 4, view 5], [9])` and
   `compile(dag, [], [2])`. Raw panes are 10 s wide. `requests` is scanned
   only by group `(10 s, 0)`, which is built by push, so its raw samples
   are not kept *(inferred: the group meets the push conditions)*;
   `latency` is kept 300 s + 60 s margin for node 0.
2. **Ingest.** A Remote Write request becomes `RawSample`s. A `requests`
   sample is folded into group `(10 s, 0)`'s open window on its shard; a
   `latency` sample is appended to its 10 s pane.
3. **Window close at `e` (a multiple of 10 s).** The push run's `Scan 3`
   stream ends; `execute_ingestion` returns node 4's rows for `(e − 10 s, e]`,
   appended to view 4. At a multiple of 60 s, group `(60 s, 0)` runs over
   a `RunStore`: `read_materialized_view(view 4, (e − 60 s, e])` returns six
   10 s windows; node 5's rows for `(e − 60 s, e]` are appended to view 5.
4. **Query q0 at `T`.** The dispatcher matches the trimmed text to root 9.
   `TimeRangeCover` asks for the widest whole windows in `(T − 5 m, T]`:
   at `T` a multiple of 60 s, five windows of view 5; at `T = 60 s·k + 30 s`,
   four of view 5 and three plus three 10 s windows of view 4 at the edges
   (`AP crates/types/src/ir/operator/non_asap.rs:158-168` describes the
   cover). Each is one `read_materialized_view` call. A missing window
   makes the run `NotReady` and the query is forwarded.
5. **Query q1 at `T`.** Root 2 runs over `read_raw_data(latency,
   (T − 5 m, T])`. It is answered at any `T` while the samples are kept;
   past the watermark the answer is computed from the samples present and
   not cached.

## 2. Contract

### 2.1 What ASAPPlanner guarantees

- **A valid plan.** `plan_installable` returns a plan that passes
  `validate()` (wire version, DAG validity, one text per root, no
  standalone scalar query, each retention covering how far back it is
  read) and that the planner's executor compiles: each refresh group with
  its views as roots, and the query run (`AP installable/mod.rs:285-339,394-399`).
- **Query text ↔ root.** `query_texts[i]` is the workload's text of entry
  `i` as given, answered by `dag.roots[i]` (`AP installable/mod.rs:63-65`).
- **Capabilities respected.** No candidate needs more than the
  `DeploymentCapabilities` given (`AP crates/types/src/deployment_capabilities/mod.rs:81-121`).
  With the backend's capabilities, no view is refreshed on first read.
- **View and window semantics.** Every view names its node, refresh mode,
  inputs and `retention_ms`; every view refreshed at ingestion has a
  refresh window `(width, phase)` unless its window is unbounded
  (`AP materialized_view/mod.rs:86-242`). Windows are `(start, end]`.
- **Retention.** A view's `retention_ms`, and a query-time `Scan`'s, is at
  least how far back the nodes above it read, counted from the newest
  evaluation time (`AP physical_asap_dag.rs:84-93`).
- **Executor semantics.** The executor re-applies a raw read's time range
  and predicates, and never re-filters a view read
  (`AP data_store.rs:20-45`).
- **Accuracy.** Each query's result meets its `AccuracyTarget` when every
  view window it reads holds every sample of its window and the data
  matches the declared facts *(inferred from the planner's accuracy model;
  the plan file carries no target, see gap 9)*.
- **Not guaranteed.** The plan says nothing about evaluation times outside
  each query's `demand` grid, lateness, the watermark or window close;
  those are the data plane's (`BE docs/design/repo-layout.md`,
  "Planner and backend responsibilities").

### 2.2 What the data plane provides

- **Ingest order.** A series' raw rows are read in time order, whatever
  their arrival order (`BE store.rs:497-549`).
- **Watermark.** One watermark over all shards: the newest sample capped
  at the wall clock, less `--allowed-lateness-ms` (default 15 s), or a
  producer's barrier (`POST /api/v1/precompute/watermark`), or the idle
  watermark; it never goes back (`BE docs/design/repo-layout.md`,
  "Ingestion rules"; `BE ingestion.rs:654-760`).
- **Window completeness.** A window `(e − W, e]` is refreshed once the
  watermark reaches `e`; an empty window is stored empty, not missing. A
  group's first window is skipped unless `--stream-start-ms` says where
  the stream starts (`BE ingestion.rs:1-25`).
- **Late samples.** Merged into the committed window while within its
  views' retention; order-sensitive views are recomputed from raw samples
  kept compressed (`BE ingestion.rs:28-31`). Beyond retention: dropped and
  counted.
- **Exact view reads.** A view read returns exactly the windows tiling
  the requested range, or fails; never a partial or double-counted window
  (`BE store.rs:1948-2030`), as `DataStore` requires.
- **Errors.** A missing window or evicted raw range is `NotReady`
  (forwarded, or 422 under `--no-forward`); a run that fails otherwise is
  an engine error (forwarded with a reason, or refused). A plan with a
  view refreshed on first read, an unbounded refresh window, or (under
  `--no-forward`) a root that does not compile is refused at install
  (`BE crates/query/src/engine.rs:100-110`, `BE ingestion.rs:325-351`).
- **Result cache.** Because the control plane declares
  `final_query_results_cached`, the planner retains a range query's inputs
  for one refresh interval instead of its whole span. The data plane keeps
  each final answer per `(root, T)` within the longest retention plus the
  margin and `--result-cache-max-bytes` (`BE crates/query/src/result_cache.rs:81-94`).

## 3. Side by side with ASAPQuery's engine-boundaries design

"AQ" is the ASAPQuery design (a design only; ASAPQuery `main` has no code
for it yet). "BE" is this repository's code. The last column says what a
merged system needs, in one line.

| Concept | AQ design | BE today | Same / differs / missing | Merged AsapDB needs |
|---|---|---|---|---|
| What crosses the boundary | Plan types from `asap-types` only; traits must not depend on the executor's runtime (`compile`, `RunContext`, `DataStore`) (decision 1, L267-272) | `common` names plan types only (`BE crates/common/src/lib.rs:41-50`), but the engines and `storage` depend on the executor's runtime directly: `compile`, `instantiate`, `RunContext`, `DataStore` (`BE crates/query/src/lib.rs:27-35`, `BE store.rs:41-48`) | Differs | Decide whether `DataStore` is the store boundary or an engine detail |
| `InstalledPlan` | `{ id: PlanId, plan: InstallablePlan }`, `id` a counter per install (L79-82, decision 42 L397) | Same struct; `id` is always `PlanId(1)` (`BE crates/common/src/plan.rs:11-14`, `BE installer.rs:46-49`) | Same (v1) | — |
| `PlanInstaller` | Validates, then ingest engine, then query engine, then dispatcher; any failure keeps the current plan (L232-241, decisions 26-27) | Validates, then query engine, then ingest engine, then dispatcher (`BE installer.rs:42-54`); a refused ingest install leaves the plan in the query engine, unused | Differs in order only | Pick one order; both keep the dispatcher last |
| Install callers | Plan file at startup and `QueryWorkloadTracker` (L87-88, decision 21 L326) | Plan file at startup only; `--plan` is required (`BE crates/data-plane/src/main.rs:34-35`) | Missing in BE: tracker | A no-plan start state and a tracker caller |
| Install once | v1 installs once (I14, L575) | Engines refuse a second plan (`BE crates/query/src/engine.rs:177-190`, `BE crates/precompute/src/engine.rs:471-484`) | Same | Plan swap (AQ T1, L626) is open on both |
| Before the first plan | Queries fall back (decision 39, L390); ingest is dropped (decision 41, L395) | Not reachable: the process does not serve without a plan | Differs | Needed with a tracker |
| `IngestEngine` | Trait: `install`, `ingest(RawDataBatch)`, `shutdown`; closes windows on its own timer (L90-92, I13 L568) | Concrete `PrecomputeEngine` / `InstalledPrecompute`: `install`, `try_ingest(Vec<RawSample>)`, `ingest_collector_states`, `advance_watermark` (barrier) (`BE crates/precompute/src/engine.rs:471,789,825,899`); no trait (repo-layout decision 4) | Differs | A trait only if two ingest engines remain |
| Ingest engine implementation | New push engine modeled on ASAPQuery's precompute engine; v1 operators `Scan`, `Filter`, `Project`, exact `Aggregate`, `SummaryAgg`, `SummaryTumblingWindowChain` (I7-I8, L527-545) | Executor ingestion runs per refresh window, or push runs per open window on each shard, for any operator the executor compiles (`BE ingestion.rs:1539-1561`, `BE push.rs:1-28`) | Differs | One engine; BE's runs every executor operator, AQ's needs capability exclusions |
| Back-pressure | `ingest` waits (decision 33, L367) | `try_ingest` returns `Busy` → HTTP 503, which senders retry (`BE crates/precompute/src/engine.rs:823-824,975-983`) | Differs | Pick one |
| `RawDataBatch` | `TimeSeries { series: Vec<(LabelSet, Vec<(i64, f64)>)> }`; `Table` later (L140-142, decision 13 L300) | `Vec<RawSample { labels: &'static Series, timestamp_ms, value }>`, series interned at decode (`BE store.rs:60-65`, `BE remote_write.rs:63-82`) | Differs | Interned series avoid a label copy per sample; a `Table` variant for SQL |
| `QueryEngine` | Trait: `install`, `execute`, `execute_batch` (L94-98) over ASAPPlanner's DataFusion query-time engine (I1, L522) | Concrete `ExecutorQueryEngine`: `install`, `execute` (`BE crates/query/src/engine.rs:123,177`), plus native `instant`/`range` on `query-N` workers; over `asap-executor` | Differs | Choose the engine; a trait only if both are kept |
| Concurrency | tokio, queries and batches run concurrently (I15, L579) | `query-N` threads, because runs hold `Rc` (`BE crates/query/src/workers.rs`) | Differs | Follows the engine choice |
| `QueryDispatcher` | Resolve, execute, map; returns `QueryOutcome` (L100-107, L186-201) | Same three steps (`BE crates/data-plane/src/dispatcher.rs:119-185`); returns `Result<QueryResult, NotAnswerableReason>`; adds `Fallback::Refuse` (`--no-forward`, `dispatcher.rs:55-79`); a non-PromQL request is `Unmatched` (`dispatcher.rs:169-171`) | Mostly same | Refuse mode and per-language matching |
| Planned-query match | Exact text after trim (I18, L596) | Same (`BE dispatcher.rs:103-127`) | Same | — |
| `AnswerSource` | `Planned { plan, root }` or `CapabilityMatched { plan, matched }` (L109-112) | `Planned` only (`BE crates/common/src/query_engine.rs:8-19`) | Missing in BE: capability match | Both need the planner's capability-match API (AQ T2) |
| `EngineQueryResult`, `NotReady` | `Ready { result }` or `NotReady`; whole query, no partial answers (L114-117, decision 36 L383) | Same; `NotReady` covers a missing view window, evicted raw samples, or a plan mismatch (`BE crates/query/src/lib.rs:52-73`) | Same | — |
| `NotAnswerableReason` / engine errors | `Unmatched`, `NotReady`, `EngineError`; errors fall back and are counted (I12, L562) | Same three; the reason text goes to `x-asap-forward-reason` (`BE dispatcher.rs:23-50`) | Same | — |
| `QueryRequest`, `QueryEval`, `QueryResult` | `{ language, query, eval: Instant | Range }`; `Vector`, `Matrix`, `Scalar`, `Table` (L38-46, decision 14) | Same shapes (`BE crates/common/src/query_request.rs`, `query_result.rs`), plus `Answer = Arc<Vec<ResultSample>>` for the Prometheus hot path | Same | — |
| Range queries | Engine gets the whole range and steps itself (decision 19, L319) | Same; one instant run per step, cached per `(root, T)`; no `with_query_range` (`BE crates/query/src/engine.rs:154-166`) | Same split; BE misses `@ start()`/`@ end()` bounds | See gap 1 |
| Evaluation time | Strict `T`, no rounding; "now" falls back until sealed (I11, L558; T7, L645) | Strict for view reads; a raw-`Scan` root answers at any `T` from the samples present, cached only at or before the watermark (`BE crates/query/src/lib.rs:270-305`) | Differs for raw reads | Decide whether partial raw answers are allowed |
| Batch execution | `execute_batch` / `dispatch_batch` compute `OneEvaluation` nodes once per batch (decision 47, L446) | No batch API; a query-time `OneEvaluation` node several roots reach is computed once per `T` and shared through `QueryTimeResults`, across independent requests (`BE crates/query/src/lib.rs:105-196,307-328`) | Differs | Same effect; a batch endpoint would need `dispatch_batch` |
| `ViewId` | `(PlanId, PhysicalASAPNodeId)` (L125, decision 44 L403) | Node id within the one installed plan; on disk the plan file's hash, refresh group and node (`BE crates/precompute/src/engine.rs:376-384`); collector states by `ViewMatchKey` (`view_state_key` + selection) | Differs | A plan-independent id for reuse across plans (both point to the same ASAPPlanner issue) |
| `ViewInstance` / `ViewState` | State + metadata per `(ViewId, (start, end])`; state opaque `Arc<dyn Any>` (L126-128, I6 L617) | `WindowSlot` per `(view, (start, end])` holding executor `Batch`es with a state column; hot tier plus on-disk segments (`BE store.rs:1156`, `BE persist.rs:1-35`) | Differs | Opaque vs typed state decides who owns state encoding (gap 4) |
| `ViewStore` | Trait: `put` once, `get`, `instances`, `evict_before`, `timestamp_range_per_view` (L130-136) | Concrete `ViewStore`: append in window order, exact tiling read, windows revised by late merges and marked incomplete (`BE store.rs:1413-2030`) | Differs: put-once vs revisable | Follows the late-data decision |
| `RawDataStore` | Trait: `append`, `read`, `evict` (L138) | Concrete `RawData` per ingest shard, columnar panes, read through `RunStore` (`BE store.rs:428-800`) | Differs | A trait only with a second store |
| Store access by the engine | A wrapper adapts `ViewStore`/`RawDataStore` to the engine's read interface (I1, L522-526) | `RunStore` implements the executor's `DataStore` directly | Differs | Follows decision 1's answer |
| Eviction | Only the query engine evicts, at latest served `T` − `retention_ms` (I17, L588) | Ingest side evicts views at newest refreshed window − (`retention_ms` + margin), raw samples at the `Scan` look-back (`BE ingestion.rs:2093-2103`, `BE crates/data-plane/src/main.rs:59-62`) | Differs | One clock for retention: ingest time or query time |
| Watermark and lateness | Inside the ingest engine, deployment config (decision 20, L322) | Same place: one watermark, barrier endpoint, idle watermark (repo-layout "Ingestion rules", decision 5) | Same place, more mechanisms in BE | — |
| Late data | Drop only; a sealed window never changes (I16, L583; merge tabled T8, L648) | Merged within retention; order-sensitive views recomputed from raw (`BE ingestion.rs:28-31`) | Differs | Pick one; merge needs revisable view windows |
| Durability | In-memory first; restart empties stores (decision 8, L286) | Segments on disk; restart reloads views of the same plan file (`BE persist.rs:1-35`) | Differs | Keep BE's |
| `QueryWorkloadTracker` | Emits `PlanningWorkload` with a default `AccuracyTarget`; calls `plan_installable` (decision 10, L296; I5, L612) | Missing (repo-layout says it goes in `control-plane`) | Missing in BE | The tracker, and where its accuracy default comes from |
| `DeploymentCapabilities` | One constant restricting to the push engine's subset via `excluded_candidates` and `supported_summaries` (decision 28, L353; I8, L537-545) | `backend_capabilities()`: every executor summary, raw data retained, final results cached; JSON override (`BE crates/control-plane/src/lib.rs:119-127`) | Same idea, different contents | Contents follow the engine choice |
| Capability matching | Tabled (T2, L631) | Not present | Missing on both | The planner API it names |
| Sketch kernels | Moved to a shared ASAPPlanner crate for both engines (decision 48, L453) | `asap-executor`'s kernels and `asap_sketchlib` named directly by `storage`'s codecs (`BE persist.rs:44-58`) | Missing in BE | The shared crate, or the executor as the only owner (gap 4) |
| Pre-built sketches from a collector | Tabled (T6, L641) | Implemented: `ViewStateBatch` via OTLP, matched by `ViewMatchKey` (`BE crates/common/src/view_states.rs`) | BE only | Keep BE's |
| Adapters' dependencies | `asap-adapters` depends on the whole engine crate (decision 46, L416-444) | Adapters depend on `common` only (`BE docs/design/repo-layout.md`, dependency graph) | Differs | Keep BE's |
| `FallbackClient` | Unchanged, takes `QueryRequest` (L34) | Same trait (`BE crates/common/src/fallback.rs`); the Prometheus routes forward verbatim instead | Same | — |
| Languages answered from the plan | PromQL and SQL (ClickHouse, Elastic) via `Table` results (L42-46) | PromQL only; SQL and Elasticsearch routes forward everything (`BE dispatcher.rs:160-171`) | Differs | SQL planning (`FrontendInput::Sql` with a `SqlCatalog`) and table ingest/storage |
| Runtime info | `RuntimeInfoSource`, contents tabled (T4, L638); `timestamp_range_per_view` (decision 45, L413) | `/api/v1/status/asap` (counters) and `/metrics` (`BE crates/data-plane/src/lib.rs:746-770`); no per-view time range | Differs | Decide the contents |
| Per-request requirements | Tabled (T3, L635) | Not present; accuracy is fixed by the plan | Same (absent) | — |

## 4. ASAPPlanner `a569a23a` → `0282103c`

The planned pin move is open as a synchronization pull request (branch
`automation/sync-asapplanner-main`, which changes only `Cargo.toml` and
`Cargo.lock`). Its CI fails before any interface change shows up:

- **Two `asap_sketchlib` versions.** ASAPPlanner `0282103c` pins
  `asap_sketchlib` `c5f7866`; this repository pins `d050037` directly
  (`BE Cargo.toml:38`). `storage`'s codecs build sketch objects of one
  version and hand them to executor kernels expecting the other:
  ``expected `DdSketch`, found `asap_sketchlib::DdSketch` `` at
  `crates/storage/src/persist.rs:940`, the same for KLL, Count-Min, KMV,
  Hydra and HLL (`persist.rs:800-953`, `segment.rs:819`). Crates above
  `storage` were not compiled, so further breaks are possible.

Interface changes between the two revisions, from the diff of the files
the backend uses:

| Change | AP' location | Effect on the backend |
|---|---|---|
| `InstallablePlan` gains `holes: Vec<InstalledHole>` (each hole's domain, binder and reader nodes); omitted from JSON when empty | `crates/planner/src/installable/mod.rs:62-96` | Plans without holes read as before; the backend ignores `holes` |
| Plan wire version 16 → 17; the constant moves to `asap_types::plan` (re-exported at the old path) | `crates/types/src/plan/mod.rs:22` | Plan files written at 16 are refused by `from_json`; replan |
| `validate()` also checks that hole readers run at query time and are not kept across evaluations | `installable/mod.rs:638-650` | None for PromQL workloads without holes |
| `DataStore` gains `read_hole_relation(hole, schema, context)`, default an error | `crates/executor/src/sources/data_store.rs:52-60` | `RunStore` and `PushStore` keep compiling; a run reading a hole fails with "hole … is not bound" *(inferred)* |
| New IR operators: `NonASAPOp::HoleRelation`, hole joins, `ASAPOp::SummaryJoin` reordered, `SummaryDelete`, `Extension` | `crates/types/src/ir/operator/non_asap.rs`, `asap.rs`, `hole_join.rs` | The backend's operator matches end in wildcard arms, which treat a new operator conservatively: not on the collector, may combine series or carry state (`BE collector_views.rs:560-562`, `BE ingestion.rs:1452-1495`) |
| `keeps_raw_rows_at_ingestion()` takes no argument; a `TimeShift` over a `Scan` is no longer a raw-row keeper | `crates/types/src/plan/materialized_view/raw_data.rs:121-136` | The backend does not call it |
| `installable_plan_of` and `of_dag` take the hole table | `installable/mod.rs:500,615` | The backend calls neither |
| `PlanningModels` gains `hole_serving` (default `StaticStates`) | `crates/planner/src/models.rs:47-51` | None: `builtin()` sets the default |
| `SelectedPlanReport` gains `exceeded_latency_targets` | `installable/mod.rs:200-205` | Written to `--report` only |
| `PlanningWorkload` validation: holes, group latency bounds, exclusive choices, Zipf exponents | `crates/types/src/workload/planning.rs:95-215` | Stricter checks on workload files; no change for the existing ones *(inferred)* |
| New `asap_planner::intent` module (SIL intents) | `crates/planner/src/lib.rs:52` | Not used on `main` |

## 5. Gaps and open questions

Each with an example and a one-line suggestion.

1. **Range queries never get the query's bounds.** The executor needs
   `RunContext::with_query_range(start, end)` for `@ start()`/`@ end()` in a
   range query (`AP crates/executor/src/runtime/context.rs:68-80`); the
   backend runs each step as an instant query (`BE crates/query/src/lib.rs:518-523`).
   Example: `sum_over_time(x[1m] @ end())` over `[0, 600]` step 60 is
   pinned at 600 in Prometheus; each step here would evaluate at its own
   time, and the result cache would keep it under `(root, step)` *(inferred,
   untested)*. Suggestion: pass the range's bounds into each step's context
   and key such roots' cache entries by range.
2. **The plan does not say which evaluation times it answers.** A query is
   planned for its `demand` grid, but the data plane learns only when a read
   fails. Example: with view 4 of section 1.4 (10 s windows), q0 at
   `T = 65 s` asks for `(−235 s, 65 s]`, which no stored windows tile, so it
   is forwarded every time *(inferred)*. Suggestion: export each root's
   answerable grid from `InstallablePlan`, so a dispatcher (and ASAPQuery's
   runtime info) can tell clients when to query.
3. **Holes at `0282103c`.** A plan with holes installs (`validate` passes),
   but neither `RunStore` nor the dispatcher binds a hole, so every query
   reading one fails and is forwarded *(inferred)*. Neither the backend nor
   ASAPQuery's design says where a hole's binding enters (`QueryRequest`?
   `AnswerSource`?). Example: an intent whose second query reads the top-k
   keys of the first. Suggestion: decide the binding's carrier before
   adopting intent plans.
4. **Who owns a view state's encoding.** `storage` encodes states by naming
   executor kernels and `asap_sketchlib` types, so any sketch library change
   in ASAPPlanner breaks the backend's build (section 4). ASAPQuery keeps
   states opaque and moves kernels into a shared crate (I6, decision 48).
   Example: the `0282103c` pin fails on duplicated `DdSketch`. Suggestion:
   an encode/decode pair per state type exported by ASAPPlanner, so the
   store holds bytes or opaque states.
5. **The backend forges `MaterializedView`s through JSON.** Its fields are
   `pub(crate)`, so the backend adds the retention margin and builds
   query-time result slots by `serde_json` round trips
   (`BE ingestion.rs:2093-2103`, `BE crates/query/src/lib.rs:497-508`).
   Example: a renamed field in `MaterializedView` compiles and fails at
   install. Suggestion: ASAPPlanner exposes `with_retention_ms` and a
   query-time-result slot constructor.
6. **Two derivations of raw-data retention.** `InstallablePlan::raw_data_retention()`
   exists; the backend computes the same look-back from query-time `Scan`
   nodes, and `repo-layout.md` says it reads `raw_data_retention()`.
   Example: a `Scan` kept across evaluations at ingestion is counted by one
   and not the other *(inferred)*. Suggestion: use the planner's function.
7. **View identity across plans.** Every replan changes `plan_id()` and the
   plan file's hash, so every stored window is set aside; only collector
   states survive, by `ViewMatchKey`. ASAPQuery's `(PlanId, node)` has the
   same limit. Example: adding one query to a workload of fifty discards
   every view on restart. Suggestion: key stored windows by `view_state_key`
   and selection, as collector states already are.
8. **Lateness is configured twice.** The workload declares
   `DataArrival::Ingesting { max_out_of_order_ms }`, which the planner reads;
   the data plane closes windows by `--allowed-lateness-ms`, which it does
   not take from the plan. Example: a workload declaring 30 s with the
   default 15 s closes windows before the declared lateness; late samples
   are then merged here and would be dropped under ASAPQuery's I16.
   Suggestion: carry the declared lateness in the plan, or check the flag
   against it at install.
9. **The plan file carries no accuracy targets.** The data plane cannot
   report or check the accuracy each root was planned for; ASAPQuery's gate
   (I4) needs the workload kept beside the plan (I5). Example: an answer of
   q1 in section 1.4 cannot say it is within rank error 0.01. Suggestion:
   put each root's `AccuracyTarget` (or the workload) in `InstallablePlan`.
10. **The result-cache assumption can break.** `final_query_results_cached`
    tells the planner the cache holds every step for as long as the query
    repeats; the backend's cache has a byte cap and is empty after a
    restart. Example: a range query with a 1 h span and 1 min step has its
    inputs retained for one minute; after a restart its first request needs
    an hour of inputs that were not kept and is forwarded *(inferred)*.
    Suggestion: say so in `backend_capabilities()`'s docs, or size the cache
    from the plan.
11. **No SQL path.** AsapDB must answer every SQL query ASAPQuery supports,
    but the backend plans PromQL only and `RunStore` refuses `Source::Table`.
    Example: a ClickHouse `SELECT quantile(0.99)(v) FROM t WHERE ts > now() - 300`
    is always forwarded. Suggestion: table ingest and storage plus
    `FrontendInput::Sql` with a `SqlCatalog` in the control plane.
12. **No tracker, no replan.** Both designs install once; ASAPQuery plans a
    `QueryWorkloadTracker`, the backend has none and requires `--plan`.
    Example: a dashboard adds a panel; its query is forwarded until an
    operator replans and restarts. Suggestion: build the tracker with a
    no-plan start state first; plan swap (AQ T1) after view identity (gap 7).
13. **Install order and capability matching are undecided between the two
    designs.** The installers order the engines differently, and neither has
    `CapabilityMatched`. Example: an unplanned `sum(x)` whose `sum by (job) (x)`
    view exists is forwarded by both. Suggestion: settle both in the merged
    design, with the planner's capability-match API for the second.
