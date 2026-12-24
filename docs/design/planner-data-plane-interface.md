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
| `BE path:line` | this repository, `origin/main` at `26a41746` |
| `AP path:line` | ASAPPlanner at `80c4e125`, the revision `Cargo.toml` and `Cargo.lock` pin |
| `AQ Lnnn` | ASAPQuery `.design_docs/asapplanner-engine-boundaries.md` at `42d4e1c` (ASAPQuery `main`) |
| `AQ code path:line` | ASAPQuery's code at the same revision |

Statements marked *(inferred)* come from reading code, not from a test or a
run. Items marked *(pending)* are planned or in progress and not on `main`.

Terms are ASAPPlanner's: a **plan** is an `InstallablePlan` (a
`PhysicalASAPDAG`, one query text per root, and the free variables its queries
read); a **view** is a `MaterializedView` (a DAG node whose output is kept
across evaluations); a **refresh group** is an `IngestionRefreshGroup`
(views refreshed together, one ingestion run per window `(e − W, e]`); a
**query run** evaluates roots at an evaluation time `T`; an **ingestion
run** refreshes one window. ASAPQuery's doc calls a view's stored window a
`ViewInstance`; this doc says "view window".

## 1. Components: the interface as the backend uses it

Three crates of ASAPPlanner cross the boundary. `asap-planner` plans
(`plan_installable`) and owns `InstallablePlan`; `asap-types` holds the
plan and workload types; `asap-executor` compiles and runs a DAG and
defines the `DataStore` trait a run reads through. The backend pins all
three at one revision (`BE Cargo.toml:29-31`) and reaches the IR types
through `asap_executor::planner` (`BE Cargo.toml:25-28`). Two more pins
must move with it: `asap-collector-contract`, which pins the same Planner
revision (`BE Cargo.toml:35`), and `asap_sketchlib`, kept at exactly the
Planner's revision so the build has one copy (`BE Cargo.toml:36-39`).

```text
 PlanningWorkload ──plan_installable──▶ InstallablePlan ──plan file──▶ data plane
 (control-plane)     (asap-planner)     {dag, query_texts, free_variables}       │
                                                                         ├─ precompute: compile + execute_ingestion per refresh window
                                                                         ├─ query:      compile + execute per evaluation time
                                                                         └─ storage:    RunStore implements asap_executor::DataStore
```

### 1.1 Control plane → planner

The control plane builds the planner's input from a workload file, an
optional SQL table list and the backend's capabilities, calls the planner
once, and writes the plan file.

```rust
// BE crates/planner/src/lib.rs:28 — the deployment inputs
pub struct DeploymentInputs {
    pub deployment_capabilities: DeploymentCapabilities, // asap_types
    pub cost_inputs: CostInputs,                         // asap_cost, re-exported by asap_planner
    pub ignore_accuracy_guarantees: bool,
    pub sql_tables: Vec<SqlTable>,                       // { name, time_column, label_columns }
}

// BE crates/planner/src/lib.rs:104 — the one planning call
pub fn plan_workload(workload: &PlanningWorkload, inputs: &DeploymentInputs)
    -> Result<(InstallablePlan, SelectedPlanReport), PlanError> {
    let models = PlanningModels::builtin()
        .with_deployment_capabilities(&inputs.deployment_capabilities)
        .with_cost_inputs(&inputs.cost_inputs)
        .with_ignore_accuracy_guarantees(inputs.ignore_accuracy_guarantees);
    let catalog = sql_catalog(&inputs.sql_tables);
    let frontend = match workload.query_workload.language {
        QueryLanguage::SQL(_) => FrontendInput::Sql { catalog: &catalog },
        _ => FrontendInput::Promql,
    };
    let input = UserInput::new(workload, frontend, models);
    Ok(futures::executor::block_on(plan_installable(input))?)
}

// BE crates/planner/src/lib.rs:55 — a SQL table is a stored metric of the same name:
// columns = time column (the time index), `value` (Float64), label columns (Utf8)
pub fn sql_catalog(tables: &[SqlTable]) -> SqlCatalog;

// BE crates/planner/src/lib.rs:141 — reading a plan file back
pub fn load_plan(path: &Path) -> Result<InstallablePlan, PlanError>;
    // InstallablePlan::from_json, then validate(), then check_compiles()

// BE crates/planner/src/lib.rs:161 — what this data plane can run and keep
pub fn backend_capabilities() -> DeploymentCapabilities {
    DeploymentCapabilities {
        supported_summaries: None,          // the planner fills in the executor's families
        raw_data_retained: true,            // raw samples are kept for query-time Scans
        query_time_results_retained: false, // no OnFirstRead views
        final_query_results_cached: true,   // the result cache (crates/data-plane/query-engine/src/result_cache.rs)
        ..DeploymentCapabilities::default()
    }
}
```

The planner types the control plane fills in:

| Type | Where (AP) | What the backend puts in it |
|---|---|---|
| `PlanningWorkload { query_workload, data_workload }` | `crates/types/src/workload/planning.rs:13` | Read as JSON from `--workload` (`BE crates/planner/src/main.rs:125`); the control plane builds none itself |
| `QueryWorkload { language, query_batch, repeating_queries, free_variables, … }` | `crates/types/src/workload/query.rs:634` | `language` PromQL → `FrontendInput::Promql`; SQL (`{"sql": "clickhouse_sql"}`) → `FrontendInput::Sql` over `--sql-tables` (`BE crates/planner/src/main.rs:146-148`) |
| `RepeatingEntry { query, demand, requirements, predictability, range_evaluation }` | `query.rs:450` | `demand` is usually `FixedIntervalAt { interval, evaluation_phase }` (`query.rs:181`), which fixes the evaluation grid the plan is built for |
| `QueryRequirements { accuracy: AccuracyTarget, max_latency_ms }` | `query.rs:82` | `AccuracyTarget { accuracy_metric, max_error, failure_probability, accuracy_scope }` (`crates/types/src/accuracy/target/mod.rs:234`); a query with `max_error: 0` is planned exact |
| `RangeEvaluation { step_ms, span_ms }` | `query.rs:348` | The range request a repeating query is evaluated as; with `final_query_results_cached` Stage 3 retains inputs for one refresh interval instead of the whole span |
| `DataWorkload { arrival, sources }` | `crates/types/src/workload/data.rs:102` | Per source, `SourceFacts` (`data.rs:123`), passed through as the workload file gives them (below); `arrival` is `Ingesting { rows_per_second, max_out_of_order_ms }` |
| `DeploymentCapabilities` | `crates/types/src/deployment_capabilities/mod.rs:87` | `backend_capabilities()`, with fields of `--deployment-capabilities` laid over it (`BE crates/planner/src/main.rs:127-137`) |
| `CostInputs` | `crates/cost/src/model.rs:499` | Planner default, or `--cost-inputs` / `--measured-operation-costs`; the repository has no measured-cost file of its own |
| `UserInput`, `FrontendInput`, `PlanningModels`, `SqlCatalog` | `AP crates/planner/src/lib.rs:97,104`, `AP crates/planner/src/models.rs:25` | As in `plan_workload` above |

**Source facts.** The facts a workload declares per metric or table are the
planner's only knowledge of the data, and the deployment must make them
true (`AP data.rs:117-252`). The control plane derives none: it passes the
workload file's `SourceFacts` unchanged. The facts that change a plan:
- `series_count` and `sample_interval`: the source's arrival rate, which
  prices scans and time ranges; `sample_interval` is also the lookback of
  a bare instant selector, which does not plan without it
  (`AP data.rs:168-177`).
- `metric_type`: declared, never inferred from a name (`AP data.rs:132-136`).
- `column_signs` (e.g. `{"value": "non_negative"}`): the sign a `Scan`
  gives the column, also read by DDSketch costing (one store instead of two); an undeclared
  column is `Unknown`, except a counter's value (`AP data.rs:137-148`).
- `column_magnitudes`, `stream_norms`, distinct counts and Zipf exponents:
  sketch sizing and error bounds (`AP data.rs:149-252`).

What the plan assumed because a fact was missing comes back in
`SelectedPlanReport::assumed_data_facts` (`AP crates/planner/src/installable/mod.rs:190-193,855-871`),
which the control plane prints as warnings (`BE crates/planner/src/main.rs:154-156`).
*(pending)* Sign facts derived by the control plane, from a counter's type
and, for gauges, from an operator's configuration, are in progress, as is
the planner naming the missing sign fact when it refuses a plan for want
of one.

What comes back:

```rust
// AP crates/planner/src/installable/mod.rs:424
pub async fn plan_installable(input: UserInput<'_>)
    -> Result<(InstallablePlan, SelectedPlanReport), PlanError>;

// AP crates/planner/src/installable/mod.rs:62
pub struct InstallablePlan {
    pub wire_version: u32,        // INSTALLABLE_PLAN_WIRE_VERSION = 17 (AP crates/types/src/plan/mod.rs:22)
    pub dag: PhysicalASAPDAG,     // nodes carry timing, Lifetime, θ and retention_ms
    pub query_texts: Vec<String>, // query i is answered by dag.roots[i]
    pub free_variables: Vec<InstalledFreeVariable>, // each free variable's domain, binder and reader nodes; omitted from JSON when empty
}

impl InstallablePlan {
    pub fn from_json(text: &str) -> Result<Self, InstallablePlanError>;                    // :539, checks wire_version first
    pub fn validate(&self) -> Result<(), InstallablePlanError>;                            // :638
    pub fn check_compiles(&self) -> Result<(), String>;                                    // :564
    pub fn materialized_views(&self) -> Result<Vec<MaterializedView>, InstallablePlanError>; // :515
    pub fn ingestion_refresh_groups(&self) -> Result<Vec<IngestionRefreshGroup>, InstallablePlanError>; // :522
    pub fn raw_data_retention(&self) -> Result<Vec<RawDataRetention>, InstallablePlanError>; // :531
}
```

`SelectedPlanReport` (Stage 3's cost, predicted usage and assumed facts)
is written to `--report` (its assumed facts printed), never read by the data plane
(`BE crates/planner/src/main.rs:149-156`).

The backend calls `materialized_views()` and `ingestion_refresh_groups()`
(section 1.2). It does not call `raw_data_retention()` itself (`validate()`
does, `AP installable/mod.rs:647`); it derives each raw metric's look-back
from the query-time `Scan` nodes' `retention_ms`
(`BE crates/data-plane/ingest-engine/src/ingestion.rs:479-496`). `compile_query_run()` and
`compile_ingestion_refresh()` (`AP installable/mod.rs:577,590`) are not
called either: the engines compile their own runs (below).

### 1.2 Data plane ← plan

**Install.** The data plane reads the plan file at startup (`--plan` is
required, `BE crates/data-plane/src/main.rs:36-37`), parses it with
`InstallablePlan::from_json` (`BE crates/data-plane/src/engine.rs:246`) and
installs it:

```rust
// BE crates/data-plane/src/installer.rs:42
fn install(&self, plan: InstallablePlan) -> Result<PlanId, InstallError> {
    plan.validate()?;                                  // AP mod.rs:638
    let plan = InstalledPlan { id: PlanId(1), plan };  // v1 installs once
    self.query.install(plan.clone())?;                 // compiles every root's query run
    self.precompute.install(plan.clone())?;            // compiles every refresh group, starts ingestion
    self.dispatcher.install(&plan);                    // query text → root; SQL windows; PromQL normal forms
    Ok(plan.id)
}
```

The boundary types are in `crates/common` (`BE crates/common/src/lib.rs:60-91`);
they re-export `InstallablePlan`, `PhysicalASAPNodeId`, `QueryLanguage` and
`SqlDialect` from ASAPPlanner. The engines use `asap-executor` directly.

**Ingest engine (`crates/data-plane/ingest-engine`).** Install calls
`plan.materialized_views()` and `plan.ingestion_refresh_groups()`
(`BE crates/data-plane/ingest-engine/src/engine.rs:437-438`) and builds `Ingestion`:

```rust
// BE crates/data-plane/ingest-engine/src/ingestion.rs:321
pub fn new(dag: &PhysicalASAPDAG, views: &[MaterializedView], groups: Vec<IngestionRefreshGroup>,
           options: IngestionOptions, limits: Limits, collector: &CollectorViewOptions)
    -> Result<(Self, Precompute), IngestionError>;
```

What it reads from the plan:

| Plan item | Planner API (AP) | Backend use |
|---|---|---|
| Views refreshed on first read | `MaterializedView::refresh()` → `MaterializedViewRefresh::OnFirstRead` (`crates/types/src/plan/materialized_view/mod.rs:114,167`) | Refused at install (`BE ingestion.rs:329-337`) |
| Refresh window | `IngestionRefreshGroup { refresh_window: Option<RefreshWindow { width_ms, phase_ms }>, views }` (`materialized_view/mod.rs:237,176`) | Window `(e − W, e]` with `e ≡ phase (mod W)`; an unbounded window is refused (`BE ingestion.rs:351-355`) |
| Which views a refresh reads | `MaterializedView.inputs.materialized_views` (`materialized_view/mod.rs:150`) | View slots of the group's compiled run; a group runs after the groups it reads (`BE ingestion.rs:360-376`) |
| View retention | `MaterializedView::retention_ms()` (`:120`) | Plus `--view-retention-margin-ms` (default 60 s); the margin is written into a JSON copy of the view, since the field is `pub(crate)` (`BE ingestion.rs:2111-2121`) |
| View state identity | `MaterializedView::view_state_key()` (`:132`): `ViewStateKey { definition_id, state_format_version, window, logical_properties }` (`crates/types/src/plan/materialized_view/view_state_key.rs:48-62`) | Matches collector states (section 1.3); the stored views name the state format in their segment header (below) |
| Raw look-back of a query-time `Scan` | `PhysicalASAPDAGNode.retention_ms` (`crates/types/src/plan/physical_asap_dag.rs:97`) | Raw samples of that metric kept that far back, plus the margin; `None` keeps every sample (`BE ingestion.rs:479-496`) |
| Scanned metrics and tables | `NonASAPOp::Scan { source: Source::TimeSeries { metric } \| Source::Table { table_ref } }` | Both read the stored metric of that name (`storage::store::stored_metric`, `BE crates/data-plane/storage-engine/src/store.rs:2558-2563`); samples of any other metric are not stored (`BE store.rs:2537`) |
| State type of a view | the compiled run's `output_schema(id)` | `common::holds_order_sensitive_state` (`BE crates/common/src/summary_state.rs:16-31`, by `ExactKind`): counter and `irate` views are moved to a group of their own and recomputed from raw samples on late data (`BE ingestion.rs:2129`); a `Last` view is not order-sensitive |
| Free variables | `InstallablePlan.free_variables`; `Slot<T>` operator fields (`crates/types/src/ir/free_variable.rs:35`), e.g. `Aggregate.reduction: Slot<Reduction>` (`crates/types/src/ir/operator/non_asap.rs:89`) | Nothing binds a free variable (gap 3). Collector placement treats an `Aggregate` whose grouping is a free variable as not local to a partition (`BE crates/planner/src/collector_views.rs:541-547`) |
| Plan identity | `PhysicalASAPDAG::plan_id()` (`physical_asap_dag.rs:316`) | Must equal the collector-views file's plan (`BE crates/data-plane/ingest-engine/src/engine.rs:430-436`) |

The backend regroups the planner's refresh groups (order-sensitive views
apart, each collector view apart) but keeps each view's window and inputs.
Raw panes are `gcd` of every group's width and phase, capped at 60 s
(`BE ingestion.rs:185,461-463`).

Each refresh group is compiled once and run per closed window:

```rust
// BE crates/data-plane/ingest-engine/src/ingestion.rs:400 — at install
compile(dag, &read_views, &roots)            // AP crates/executor/src/physical_planner/mod.rs:72
// BE crates/data-plane/ingest-engine/src/ingestion.rs:1557-1578 — per window (the window path)
let store = Arc::new(RunStore::for_partition(raw_data, views, partition));
let instance = group.compiled.instantiate(store)?;                         // AP compiled.rs:210
let context = RunContext::new(Scope::Ingestion { window_start_ms: end - width, window_end_ms: end }, limits)?;
block_on(instance.execute_ingestion(group.compiled.roots(), context)?)?   // AP plan/mod.rs:190
```

In push mode (the default, `BE crates/data-plane/src/main.rs:96-102`), a
group whose nodes all compute each series alone, carry no state across
windows and read no other view is instead run once per open window on each
ingest shard over a `PushStore` whose raw-data reads are streams the shard
feeds as samples arrive (`BE crates/data-plane/ingest-engine/src/push.rs:1-30,162-198`).
The same compiled run and `execute_ingestion` are used; only the
`DataStore` differs.

**Query engine (`crates/data-plane/query-engine`).** Install compiles one query run per root,
and one per query-time `OneEvaluation` node that several roots reach:

```rust
// BE crates/data-plane/query-engine/src/engine.rs:73-117 — at install
let views = plan.plan.materialized_views()?;
CompiledQueries::new(&plan.plan, &views, limits, results, share_one_evaluation, result_cache)?;
    // BE crates/data-plane/query-engine/src/lib.rs:163: compile(dag, &views_the_run_reads, &[node])
    // a shared OneEvaluation node is bound as a view slot built by serde from JSON
    // (BE crates/data-plane/query-engine/src/lib.rs:530-542): refresh on_first_read, retention 0,
    // a view state key with state_format_version = STATE_FORMAT_VERSION

// BE crates/data-plane/query-engine/src/lib.rs:545-569 — per evaluation time T
let instance = compiled.instantiate(store)?;
let context = RunContext::new(Scope::Query { evaluation_time_ms: T }, limits)?;
instance.execute(compiled.roots(), context)?   // AP plan/mod.rs:177
```

A range request is evaluated as one instant run per step (`BE
crates/data-plane/query-engine/src/engine.rs:154-166`), each answer kept in the result cache
when final (`BE crates/data-plane/query-engine/src/lib.rs:303-338`). `RunContext::with_query_range`
(`AP crates/executor/src/runtime/context.rs:73`) is never called.

The root's output becomes the answer: the series identity column and every
other non-empty text column are labels; the one `Float64` column (or, with
none, the one `Int64` column) is the value (`BE crates/data-plane/query-engine/src/lib.rs:607-693`).
A ClickHouse SQL answer is the same rows as a TabSeparated table.

**Stores (`crates/data-plane/storage-engine`).** One type implements the executor's
`DataStore` for every run:

```rust
// AP crates/executor/src/sources/data_store.rs:19-66
pub trait DataStore {
    fn read_raw_data(&self, source: &Source, request: &RawDataRequest, context: RunContext)
        -> Result<OutputStream<'_, Batch>, Error>;
    /// … Exact: the executor never re-filters them, so the store never counts an
    /// observation twice, never returns the state of another view state key,
    /// including another state format, or of another concrete selection, and never
    /// treats missing state as empty. The states and the text columns' dictionaries
    /// are the store's: a run is not charged for them. A store that decodes them
    /// per read (a window read back from a file) owns that memory and bounds it itself.
    fn read_materialized_view(&self, view: &MaterializedView, request: &MaterializedViewRequest,
        context: RunContext) -> Result<OutputStream<'_, Batch>, Error>;
    fn read_free_variable_relation(&self, free_variable: &FreeVariableId, schema: &SchemaRef, context: RunContext)
        -> Result<OutputStream<'_, Batch>, Error> { /* default: "free variable … is not bound" */ }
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

// BE crates/data-plane/storage-engine/src/store.rs:1041,1105
pub struct RunStore { raw_data: RawShards, views: Arc<ViewStore>, /* query-time results, … */ }
impl DataStore for RunStore { /* below */ }
```

The executor enforces the "not charged" half itself: every batch a view
read returns is marked `held_outside_run`, so its states and text
dictionaries are left out of the run's memory reservation
(`AP crates/executor/src/sources/mod.rs:284-287`,
`AP crates/executor/src/values/batch/mod.rs:729-748`). The store charges
them instead: a window read back from a view file is charged to the view
cache with its own dictionaries; only dictionaries a segment shares among
windows are counted once per segment, outside the cache budget
(`BE store.rs:2273-2296`).

- `read_raw_data` reads the stored metric a `Source::TimeSeries` or a
  `Source::Table` names (`BE store.rs:1106-1131`). It returns the metric's
  samples in `(start, end]` as batches of the request's schema: column
  kinds are chosen by name and type — the time column, `value`,
  `$promql_series_identity` (the series' labels as canonical JSON), and any
  other `Utf8` column as one label, empty where a series lacks it
  (`BE store.rs:990-1032`). A range starting before evicted samples fails
  rather than returning part (`BE store.rs:821-829`). A series' rows come
  back in time order (late samples are sorted into their pane,
  `BE store.rs:532-584`), and a sample repeated at one time is kept once,
  the first, so the backend never sets `RunContext::with_max_out_of_order_ms`.
- `read_materialized_view` returns the view's stored windows that tile
  `request.time_range_ms` exactly, and an error if one is missing or marked
  incomplete (`BE store.rs:2135-2238`). With `--stream-start-ms` declared,
  a range reaching back before a view's first window reads the windows that
  exist (`BE store.rs:2142-2159`). A query-time result of a shared
  `OneEvaluation` node is returned whole for the run's `T`
  (`BE store.rs:1139-1151`).
- The first missing read of a run is recorded, so the query engine reports
  `Unanswered::MissingRows` (the boundary's `NotReady`) instead of an
  execution error (`BE store.rs:1090-1103`, `BE crates/data-plane/query-engine/src/lib.rs:382-387`).

Raw samples enter as `RawSample { labels: &'static Series, timestamp_ms,
value }` (`BE store.rs:60`). Six ingest paths decode straight into it,
interning each series once (`BE crates/data-plane/src/remote_write.rs:75-94`),
and hand the samples to `InstalledPrecompute::try_ingest`
(`BE crates/data-plane/ingest-engine/src/engine.rs:837`):
- Prometheus Remote Write (`POST /api/v1/write`) and VictoriaMetrics
  Remote Write (`POST /api/v1/import`);
- OTLP over HTTP (`POST /v1/metrics`) and over gRPC (`--otlp-grpc-listen`,
  `BE crates/adapters/ingestion-adapter/otlp/src/grpc.rs:35`), the same decoder for
  both (`BE crates/data-plane/src/lib.rs:696,719`). In forward mode
  (`--raw-store-url`) only `/api/v1/write` ingests: the VictoriaMetrics
  and OTLP/HTTP paths are proxied to the raw store, and gRPC is refused at
  startup (`BE crates/data-plane/src/lib.rs:208-222`,
  `BE crates/data-plane/src/main.rs:54-58`);
- a CSV or JSON-lines file at startup (`--ingest-file`, ASAPQuery's options
  as flags, `BE crates/adapters/ingestion-adapter/file/src/lib.rs:120`,
  `BE crates/data-plane/src/lib.rs:930`), which waits while the engine is busy.

A SQL table is filled by the same paths: its rows are samples of the metric
named after it, its label columns the series' labels.

**Stored views.** A view window is stored as the executor's `Batch`es
(group columns plus one state column) and persisted in segments, one codec
per state type that names `asap_executor::summary_kernels` and
`asap_sketchlib` types (`BE crates/data-plane/storage-engine/src/persist.rs:28-58`), and a
compact column form for exact states (`BE crates/data-plane/storage-engine/src/state_codec.rs`;
`ExactKind::Last` is `CompactKind::LastSample`, code 7: tag, time delta,
value). Segment file format 7 records the executor's state format in its
header (`SegmentHeader::state_format_version`,
`BE crates/data-plane/storage-engine/src/segment.rs:54-66,123-138`). A segment of another
plan, refresh group, file format or state format is renamed `*.stale` and
not loaded, so its windows stay missing; such files are counted in
`asap_view_files_set_aside_total` (`BE persist.rs:651-662`,
`BE crates/data-plane/src/metrics_endpoint.rs:343-345`).

**Query routes.** Planned queries are found per language
(`BE crates/data-plane/src/dispatcher.rs:117-260`):

| Route | Match | Not planned |
|---|---|---|
| `GET/POST /api/v1/query`, `/api/v1/query_range` | Exact PromQL text after trim | Forwarded to Prometheus, or 422 under `--no-forward` |
| `POST /api/v1/rqe_query` | The RQE tree's PromQL query (`RqeExpr::to_promql`, `BE crates/adapters/query-adapter/prometheus-http/src/rqe.rs:414`), compared with each planned PromQL query by normal form (by-labels sorted, durations and numbers as parsed; `BE crates/adapters/query-adapter/prometheus-http/src/normal_form.rs:17`, `dispatcher.rs:157`) | 400 `bad_data` naming the PromQL text to plan; never forwarded |
| `GET/POST /clickhouse/query` | A planned ClickHouse SQL query apart from its window's absolute time; evaluated at the window's end (`WindowedSql`, `BE crates/data-plane/src/sql_window.rs:26,53,105`; `dispatcher.rs:170-182`). Instant only | Forwarded to `--clickhouse-url`, or 501 |
| Elasticsearch `/_sql`, `/_search` | None | Forwarded to `--elastic-url`, or refused |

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
// BE crates/planner/src/collector_views.rs:69 — which nodes the collector runs
pub fn collector_sub_dag(plan: &InstallablePlan, capabilities: &CollectorCapabilities)
    -> Result<(CollectorViewsFile, Vec<(PhysicalASAPNodeId, NotOnCollector)>), InstallablePlanError>;
    // walks PhysicalASAPDAGNode payloads (Operator, ASAPOp, NonASAPOp, SummaryUpdate, …);
    // the file carries a sub-DAG (a PhysicalASAPDAG) and the metrics the backend reads raw

// BE crates/common/src/view_states.rs:29 — what arrives
pub struct CollectorViewStates<Series> {
    pub plan_id: String,             // PhysicalASAPDAG::plan_id() the collector loaded; logs only
    pub node_id: PhysicalASAPNodeId, // logs only
    pub match_key: ViewMatchKey,     // asap_collector_contract: the view's view_state_key() and coverage().selection
    pub collector_instance_id: u64,
    pub series: Vec<CollectorSeriesStates<Series>>, // per series: WindowState { (start, end], state_bytes, sequence }
}
```

The data plane finds the installed view by `ViewMatchKey`, not by node id
(`BE crates/data-plane/ingest-engine/src/collector/mod.rs:268-273`); windows sent under a
key of the previous plan are marked incomplete. It decodes each state with
`asap_executor::summary_kernels::factory::create_planner_accumulator`
(`collector/mod.rs:330`) and commits it as the window's rows, as an
ingestion run would.

The key carries `state_format_version`, and ASAPPlanner refuses to
deserialize a key of another format, or one without the field (written in
format 1) (`AP view_state_key.rs:52-56,83-95`). A collector built against an
older contract sends such keys; the OTLP decoder then refuses the **whole
request** (`OtlpError::ViewIdentity`, `BE crates/adapters/ingestion-adapter/otlp/src/lib.rs:73-79`),
including the raw points in it. Collector and backend upgrade together
(gap 16).

### 1.4 Example

A synthetic workload of two PromQL queries, each every 10 s at phase 0,
over 100,000 series per metric at one sample per second; the second
allows a rank error of 0.01. Planned with this repository's
`control_plane` at `2c8e0e07` (`--workload`, default capabilities):

```text
q0  sum by (job) (sum_over_time(requests[5m]))   exact
q1  quantile_over_time(0.99, latency[5m])        rank error ≤ 0.01, δ 0.001
```

The plan (wire version 17, `roots = [9, 2]`, no free variables):

| Node | Operator | Timing | Lifetime | `retention_ms` |
|---|---|---|---|---|
| 3 | `Scan requests` | ingestion | None | — |
| 4 | `SummaryTumblingWindowChain` (exact Sum, per series, 10 s) | ingestion | AcrossEvaluations(Memory) | 300,000 |
| 5 | `SummaryMergeWindows` (60 s, of 4) | ingestion | AcrossEvaluations(Memory) | 300,000 |
| 6 | `TimeRangeCover` (5 m, levels [5, 4]) | query | None | — |
| 7, 8, 9 | `SummaryMerge` → `FinalizeExactAccumulator` → `Aggregate` sum by `job` | query | None | — |
| 0 | `Scan latency` | query | None | 300,000 |
| 1, 2 | `TimeRange` 5 m → `Aggregate` quantile 0.99 per series | query | None | — |

The plan is the same as at `a569a23a`. The planner chose the exact
quantile here (no sketch); the sketch path is the same calls with a sketch
state column. Views 4 and 5 share one coverage definition; view 4's state
key is `{ definition_id, state_format_version: 2, window: Tumbling 10 s,
logical_properties: { parameters: null } }` *(inferred from
`ViewStateKey::of_view`)*.

Calls, in order:

1. **Install.** `materialized_views()` gives views 4 and 5;
   `ingestion_refresh_groups()` gives two groups, `(10 s, 0)` = {4} and
   `(60 s, 0)` = {5}, the second reading view 4. The ingest engine compiles
   `compile(dag, [], [4])` and `compile(dag, [view 4], [5])`; the query
   engine compiles `compile(dag, [view 4, view 5], [9])` and
   `compile(dag, [], [2])`. Raw panes are 10 s wide. `requests` is scanned
   only by group `(10 s, 0)`, which is built by push, so its raw samples
   are not kept *(inferred: the group meets the push conditions)*;
   `latency` is kept 300 s + 60 s margin for node 0. The dispatcher maps
   each text to its root and keeps each one's PromQL normal form.
2. **Ingest.** A Remote Write, OTLP (HTTP or gRPC) request or file batch
   becomes `RawSample`s. A `requests` sample is folded into group
   `(10 s, 0)`'s open window on its shard; a `latency` sample is appended
   to its 10 s pane.
3. **Window close at `e` (a multiple of 10 s).** The push run's `Scan 3`
   stream ends; `execute_ingestion` returns node 4's rows for `(e − 10 s, e]`,
   appended to view 4 and written to the current segment (file format 7,
   state format 2). At a multiple of 60 s, group `(60 s, 0)` runs over a
   `RunStore`: `read_materialized_view(view 4, (e − 60 s, e])` returns six
   10 s windows, not charged to the run; node 5's rows for `(e − 60 s, e]`
   are appended to view 5.
4. **Query q0 at `T`.** The dispatcher matches the trimmed text to root 9
   (an RQE tree whose PromQL has the same normal form reaches the same
   root). `TimeRangeCover` asks for the widest whole windows in
   `(T − 5 m, T]`: at `T` a multiple of 60 s, five windows of view 5; at
   `T = 60 s·k + 30 s`, four of view 5 and three plus three 10 s windows of
   view 4 at the edges (`AP crates/types/src/ir/operator/non_asap.rs:166-176`
   describes the cover). Each is one `read_materialized_view` call. A
   missing window makes the run `NotReady` and the query is forwarded.
5. **Query q1 at `T`.** Root 2 runs over `read_raw_data(latency,
   (T − 5 m, T])`. It is answered at any `T` while the samples are kept;
   past the watermark the answer is computed from the samples present and
   not cached.

## 2. Contract

### 2.1 What ASAPPlanner guarantees

- **A valid plan.** `plan_installable` returns a plan that passes
  `validate()` (wire version, one text per root, no standalone scalar
  query, each free variable read by a query-time node not kept across evaluations,
  each retention covering how far back it is read) and that the planner's
  executor compiles: each refresh group with its views as roots, and the
  query run (`AP installable/mod.rs:424-449,564-569,631-649`).
- **Query text ↔ root.** `query_texts[i]` is the workload's text of entry
  `i` as given, answered by `dag.roots[i]` (`AP installable/mod.rs:69-71`).
- **Capabilities respected.** No candidate needs more than the
  `DeploymentCapabilities` given (`AP crates/types/src/deployment_capabilities/mod.rs:81-121`).
  With the backend's capabilities, no view is refreshed on first read.
- **View and window semantics.** Every view names its node, refresh mode,
  inputs, state key and `retention_ms`; every view refreshed at ingestion
  has a refresh window `(width, phase)` unless its window is unbounded
  (`AP materialized_view/mod.rs:86-243`). Windows are `(start, end]`.
- **State format.** A view's state is written in format
  `STATE_FORMAT_VERSION` (2), carried in its `ViewStateKey`; a key of
  another format never matches (`AP view_state_key.rs:15-28`).
- **Retention.** A view's `retention_ms`, and a query-time `Scan`'s, is at
  least how far back the nodes above it read, counted from the newest
  evaluation time (`AP physical_asap_dag.rs:87-97`).
- **Executor semantics.** The executor re-applies a raw read's time range
  and predicates, never re-filters a view read, and does not charge a run
  for the states and text dictionaries a view read returns
  (`AP data_store.rs:19-49`).
- **Equal-cost ties.** Of plans of equal cost, Stage 3 selects the more
  accurate θ, the same on every machine
  (`AP crates/stage3-plan-selection/src/milp/model/mod.rs:14-19,885-890`).
  A plan therefore does not change between hosts or solver runs when two
  sketch sizes cost the same.
- **Accuracy.** Each query's result meets its `AccuracyTarget` when every
  view window it reads holds every sample of its window and the data
  matches the declared facts *(inferred from the planner's accuracy model;
  the plan file carries no target, see gap 9)*.
- **Not guaranteed.** The plan says nothing about evaluation times outside
  each query's `demand` grid, lateness, the watermark or window close;
  those are the data plane's (`BE docs/design/repo-layout.md`,
  "Planner and backend responsibilities").

**Value semantics the data plane inherits from the executor.** The data
plane computes no value itself, so these are the executor's, at this pin:
- **NaN.** An exact state takes any sample but a stale marker: a sum that
  sees NaN is NaN, a count counts it, min and max skip NaN unless every
  value is, a counter's rate or increase is NaN when its first or last
  sample is, and a NaN between them is never a reset; a mean over a NaN
  sum answers NaN (`AP crates/executor/src/summary_kernels/factory/mod.rs:101-110`).
  Only the series holding the NaN is affected. A sketch state refuses a
  non-finite sample, because it holds no rank for NaN
  (`AP factory/mod.rs:86-99`; see gap 18).
- **`Last` (latest sample).** `ExactKind::Last` holds a series' latest
  `(time, value)`. Two windows merge by keeping the later timestamp; at
  equal timestamps, the one merged last wins
  (`BE crates/common/src/summary_state.rs:6-15`). A bare instant
  selector plans from it with no raw samples, its lookback being the
  source's declared `sample_interval`, not Prometheus' 5 minutes (known
  gap; a source without `sample_interval` does not plan, `AP data.rs:168-177`).
- **Stale markers.** The `TimeRange` a chain builds over a `Scan` drops
  stale markers before any state sees them
  (`AP factory/mod.rs:112-128`). So a `Last` state never sees one: an
  instant selector planned from it keeps answering a series that ended
  (a Remote Write stale marker, or an OTLP point with no recorded value)
  until its last sample leaves the lookback, where Prometheus drops it at
  the marker (known gap, open in ASAPPlanner).

### 2.2 What the data plane provides

- **Ingest order.** A series' raw rows are read in time order, whatever
  their arrival order, one sample per series and time (`BE store.rs:532-584`).
- **Watermark.** One watermark over all shards: the newest sample capped
  at the wall clock, less `--allowed-lateness-ms` (default 15 s), or a
  producer's barrier (`POST /api/v1/precompute/watermark`, or the end of an
  ingest file with `--ingest-file-advance-watermark`), or the idle
  watermark; it never goes back (`BE docs/design/repo-layout.md`,
  "Ingestion rules"; `BE ingestion.rs:655-761`).
- **Window completeness.** A window `(e − W, e]` is refreshed once the
  watermark reaches `e`; an empty window is stored empty, not missing. A
  group's first window is skipped unless `--stream-start-ms` says where
  the stream starts (`BE ingestion.rs:1-27`). A window whose run fails is
  counted and not stored, so its readers are `NotReady`
  (`BE crates/data-plane/ingest-engine/src/engine.rs:2419-2422`).
- **Late samples.** Merged into the committed window while within its
  views' retention; order-sensitive views (counter, `irate`) are
  recomputed from raw samples kept compressed; a `Last` view merges the
  late sample (later timestamp wins) (`BE ingestion.rs:28-31`,
  `BE crates/common/src/summary_state.rs:6-31`). Beyond retention: dropped
  and counted.
- **Exact view reads.** A view read returns exactly the windows tiling
  the requested range, or fails; never a partial or double-counted window,
  never a window of another state format (`BE store.rs:2135-2238`,
  `BE persist.rs:651-662`), as `DataStore` requires.
- **Memory of view reads.** The store owns the memory of the states and
  dictionaries it returns and bounds it with the view cache
  (`--view-cache-max-bytes`), as the `DataStore` contract says.
- **Errors.** A missing window or evicted raw range is `NotReady`
  (forwarded, or 422 under `--no-forward`; an empty 200 on
  `/api/v1/rqe_query`); a run that fails otherwise is an engine error
  (forwarded with a reason, or refused). A plan with a view refreshed on
  first read, an unbounded refresh window, or (under `--no-forward`) a
  root that does not compile is refused at install
  (`BE crates/data-plane/query-engine/src/engine.rs:100-110`, `BE ingestion.rs:329-355`).
- **Result cache.** Because the control plane declares
  `final_query_results_cached`, the planner retains a range query's inputs
  for one refresh interval instead of its whole span. The data plane keeps
  each final answer per `(root, T)` within the longest retention plus the
  margin and `--result-cache-bytes` (`BE crates/data-plane/query-engine/src/result_cache.rs:80-94`).

## 3. Side by side with ASAPQuery's engine-boundaries design

"AQ" is the ASAPQuery design (a design only; ASAPQuery `main` has no code
for it yet) or, where marked "AQ code", ASAPQuery's code today. "BE" is
this repository's code. The last column says what a merged system needs,
in one line.

| Concept | AQ design | BE today | Same / differs / missing | Merged AsapDB needs |
|---|---|---|---|---|
| What crosses the boundary | Plan types from `asap-types` only; traits must not depend on the executor's runtime (`compile`, `RunContext`, `DataStore`) (decision 1, L267-272) | `common` names plan types only (`BE crates/common/src/lib.rs:41-50`), but the engines and `storage` depend on the executor's runtime directly: `compile`, `instantiate`, `RunContext`, `DataStore` (`BE crates/data-plane/query-engine/src/lib.rs:27-35`, `BE store.rs:41-48`) | Differs | Decide whether `DataStore` is the store boundary or an engine detail |
| `InstalledPlan` | `{ id: PlanId, plan: InstallablePlan }`, `id` a counter per install (L79-82, decision 42 L397) | Same struct; `id` is always `PlanId(1)` (`BE crates/common/src/plan.rs:11-14`, `BE installer.rs:46-49`) | Same (v1) | — |
| `PlanInstaller` | Validates, then ingest engine, then query engine, then dispatcher; any failure keeps the current plan (L232-241, decisions 26-27) | Validates, then query engine, then ingest engine, then dispatcher (`BE installer.rs:42-54`); a refused ingest install leaves the plan in the query engine, unused | Differs in order only | Pick one order; both keep the dispatcher last |
| Install callers | Plan file at startup and `QueryWorkloadTracker` (L87-88, decision 21 L326) | Plan file at startup only; `--plan` is required (`BE crates/data-plane/src/main.rs:36-37`) | Missing in BE: tracker | A no-plan start state and a tracker caller |
| Install once | v1 installs once (I14, L575) | Engines refuse a second plan (`BE crates/data-plane/query-engine/src/engine.rs:177-190`, `BE crates/data-plane/ingest-engine/src/engine.rs:475-488`) | Same | Plan swap (AQ T1, L626) is open on both |
| Before the first plan | Queries fall back (decision 39, L390); ingest is dropped (decision 41, L395) | Not reachable: the process does not serve without a plan | Differs | Needed with a tracker |
| `IngestEngine` | Trait: `install`, `ingest(RawDataBatch)`, `shutdown`; closes windows on its own timer (L90-92, I13 L568) | Concrete `PrecomputeEngine` / `InstalledPrecompute`: `install`, `try_ingest(Vec<RawSample>)`, `ingest_collector_states`, `advance_watermark` (barrier) (`BE crates/data-plane/ingest-engine/src/engine.rs:475,801,837,911`); no trait (repo-layout decision 4) | Differs | A trait only if two ingest engines remain |
| Ingest engine implementation | New push engine modeled on ASAPQuery's precompute engine; v1 operators `Scan`, `Filter`, `Project`, exact `Aggregate`, `SummaryAgg`, `SummaryTumblingWindowChain` (I7-I8, L527-545) | Executor ingestion runs per refresh window, or push runs per open window on each shard, for any operator the executor compiles (`BE ingestion.rs:1557-1578`, `BE push.rs:1-30`) | Differs | One engine; BE's runs every executor operator, AQ's needs capability exclusions |
| Back-pressure | `ingest` waits (decision 33, L367) | `try_ingest` returns `Busy` → HTTP 503 / gRPC `Unavailable`, which senders retry (`BE crates/data-plane/ingest-engine/src/engine.rs:835-837,987-995`); file ingest waits and retries | Differs | Pick one |
| Ingest drivers | Decoders kept unchanged: Remote Write, VictoriaMetrics, OTLP, CSV, JSON (L35); OTLP becomes an ordinary `IngestSource` (L50-54). AQ code: both OTLP routes only log the points (`AQ code asap-query-engine/src/drivers/ingest/otel.rs:83-94,204-244`); CSV and JSON files feed the precompute engine (`AQ code asap-query-engine/src/precompute_engine/csv_ingest.rs`, `json_ingest.rs`) | Remote Write, VictoriaMetrics, OTLP/HTTP and OTLP/gRPC all store samples (OTLP not in forward mode), OTLP over both transports through one decoder with the same size limits (`BE crates/adapters/ingestion-adapter/otlp/src/grpc.rs`); CSV and JSON-lines files at startup with ASAPQuery's options and row rules (`BE crates/adapters/ingestion-adapter/file/src/lib.rs`), except: an empty label is no label, and ingest stays open at the end of the file | BE ingests OTLP; file options as flags, not YAML | Keep BE's OTLP; settle the two file-ingest differences |
| `RawDataBatch` | `TimeSeries { series: Vec<(LabelSet, Vec<(i64, f64)>)> }`; `Table` later (L140-142, decision 13 L300) | `Vec<RawSample { labels: &'static Series, timestamp_ms, value }>`, series interned at decode (`BE store.rs:60-65`, `BE remote_write.rs:75-94`); a SQL table's rows are samples of the metric of its name | Differs | Interned series avoid a label copy per sample; a `Table` variant only for tables that are not one value per row |
| `QueryEngine` | Trait: `install`, `execute`, `execute_batch` (L94-98) over ASAPPlanner's DataFusion query-time engine (I1, L522) | Concrete `ExecutorQueryEngine`: `install`, `execute` (`BE crates/data-plane/query-engine/src/engine.rs:123,177`), plus native `instant`/`range` on `query-N` workers; over `asap-executor` | Differs | Choose the engine; a trait only if both are kept |
| Concurrency | tokio, queries and batches run concurrently (I15, L579) | `query-N` threads, because runs hold `Rc` (`BE crates/data-plane/query-engine/src/workers.rs`) | Differs | Follows the engine choice |
| `QueryDispatcher` | Resolve, execute, map; returns `QueryOutcome` (L100-107, L186-201) | Same three steps (`BE crates/data-plane/src/dispatcher.rs:219-258`); returns `Result<QueryResult, NotAnswerableReason>`; adds `Fallback::Refuse` (`--no-forward`, `dispatcher.rs:63-87`); resolves PromQL by text and instant ClickHouse SQL by window; anything else is `Unmatched` | Mostly same | Refuse mode and per-language matching |
| Planned-query match | Exact text after trim (I18, L596) | PromQL: same (`BE dispatcher.rs:145-155`); ClickHouse SQL: same text apart from the window's absolute time, the shift taken as the evaluation time (`BE sql_window.rs:105`); RQE: by PromQL normal form | Differs for SQL and RQE | ASAPQuery's SQL matcher also ignores absolute times; the normal form could serve every PromQL route |
| `POST /api/v1/rqe_query` | Test-only, removed at the end of the migration; bypasses the dispatcher (decisions 15 and 32, L312, L363). AQ code: each leaf reads the aggregations its RQE id names in `inference_config.rqe_configs`, from ASAPQuery's optimizer (`AQ code asap-query-engine/src/engines/simple_engine/rqe.rs:1-60`; route `AQ code …/drivers/query/servers/http.rs:470-525`) | The tree is answered as the one PromQL query it asks (`RqeExpr::to_promql`), found among the planned queries by normal form; same JSON, validation, errors and 200-empty when not ready; a per-series top-k leaf only when its grouping names every stored series of the metric; `quantile`, `cardinality` and SQL leaves are 400 (`BE crates/data-plane/src/lib.rs:1127-1183`, `BE crates/adapters/query-adapter/prometheus-http/src/rqe.rs`) | Differs: RQE ids vs normal-form matching | Keep or drop the route; BE's copy of ASAPQuery's RQE types drifts unless one crate owns them |
| `AnswerSource` | `Planned { plan, root }` or `CapabilityMatched { plan, matched }` (L109-112) | `Planned` only (`BE crates/common/src/query_engine.rs:8-19`) | Missing in BE: capability match | Both need the planner's capability-match API (AQ T2) |
| `EngineQueryResult`, `NotReady` | `Ready { result }` or `NotReady`; whole query, no partial answers (L114-117, decision 36 L383) | Same; `NotReady` covers a missing view window, evicted raw samples, or a plan mismatch (`BE crates/data-plane/query-engine/src/lib.rs:54-75`) | Same | — |
| `NotAnswerableReason` / engine errors | `Unmatched`, `NotReady`, `EngineError`; errors fall back and are counted (I12, L562) | Same three; the reason text goes to `x-asap-forward-reason` (`BE dispatcher.rs:25-58`) | Same | — |
| `QueryRequest`, `QueryEval`, `QueryResult` | `{ language, query, eval: Instant \| Range }`; `Vector`, `Matrix`, `Scalar`, `Table` (L38-46, decision 14) | Same shapes (`BE crates/common/src/query_request.rs`, `query_result.rs`), plus `Answer = Arc<Vec<ResultSample>>` for the Prometheus hot path | Same | — |
| Range queries | Engine gets the whole range and steps itself (decision 19, L319) | Same; one instant run per step, cached per `(root, T)`; no `with_query_range` (`BE crates/data-plane/query-engine/src/engine.rs:154-166`) | Same split; BE misses `@ start()`/`@ end()` bounds | See gap 1 |
| Evaluation time | Strict `T`, no rounding; "now" falls back until sealed (I11, L558; T7, L645) | Strict for view reads; a raw-`Scan` root answers at any `T` from the samples present, cached only at or before the watermark (`BE crates/data-plane/query-engine/src/lib.rs:303-338`) | Differs for raw reads | Decide whether partial raw answers are allowed |
| Batch execution | `execute_batch` / `dispatch_batch` compute `OneEvaluation` nodes once per batch (decision 47, L446) | No batch API; a query-time `OneEvaluation` node several roots reach is computed once per `T` and shared through `QueryTimeResults`, across independent requests (`BE crates/data-plane/query-engine/src/lib.rs:110-211,340-361`) | Differs | Same effect; a batch endpoint would need `dispatch_batch` |
| `ViewId` | `(PlanId, PhysicalASAPNodeId)` (L125, decision 44 L403) | Node id within the one installed plan; on disk the plan file's hash, refresh group and node (`BE crates/data-plane/ingest-engine/src/engine.rs:380-388`); collector states by `ViewMatchKey` (`view_state_key` + selection) | Differs | A plan-independent id for reuse across plans (both point to the same ASAPPlanner issue) |
| `ViewInstance` / `ViewState` | State + metadata per `(ViewId, (start, end])`; state opaque `Arc<dyn Any>` (L126-128, I6 L617) | `WindowSlot` per `(view, (start, end])` holding executor `Batch`es with a state column; hot tier plus on-disk segments (`BE store.rs:1377`, `BE persist.rs:1-35`) | Differs | Opaque vs typed state decides who owns state encoding (gap 4) |
| State format versioning | Opaque, in-memory states; a durable store would add an engine encode method (I6, L617-622); no format version | Every view state key carries `state_format_version` (ASAPPlanner's `STATE_FORMAT_VERSION`, 2); segments record it and a segment of another format is set aside; a collector key of another format refuses the request (section 1.3) | BE only | Keep the version in the key once states are durable or come from a collector |
| `ViewStore` | Trait: `put` once, `get`, `instances`, `evict_before`, `timestamp_range_per_view` (L130-136) | Concrete `ViewStore`: append in window order, exact tiling read, windows revised by late merges and marked incomplete (`BE store.rs:1590-2238`) | Differs: put-once vs revisable | Follows the late-data decision |
| `RawDataStore` | Trait: `append`, `read`, `evict` (L138) | Concrete `RawData` per ingest shard, columnar panes, read through `RunStore` (`BE store.rs:461-835`) | Differs | A trait only with a second store |
| Store access by the engine | A wrapper adapts `ViewStore`/`RawDataStore` to the engine's read interface (I1, L522-526) | `RunStore` implements the executor's `DataStore` directly; the executor does not charge a run for the states and dictionaries it returns | Differs | Follows decision 1's answer |
| Eviction | Only the query engine evicts, at latest served `T` − `retention_ms` (I17, L588) | Ingest side evicts views at newest refreshed window − (`retention_ms` + margin), raw samples at the `Scan` look-back (`BE ingestion.rs:2111-2121`, `BE crates/data-plane/src/main.rs:80-84`) | Differs | One clock for retention: ingest time or query time |
| Watermark and lateness | Inside the ingest engine, deployment config (decision 20, L322) | Same place: one watermark, barrier endpoint, idle watermark (repo-layout "Ingestion rules", decision 5) | Same place, more mechanisms in BE | — |
| Late data | Drop only; a sealed window never changes (I16, L583; merge tabled T8, L648) | Merged within retention; order-sensitive views recomputed from raw (`BE ingestion.rs:28-31`) | Differs | Pick one; merge needs revisable view windows |
| Durability | In-memory first; restart empties stores (decision 8, L286) | Segments on disk; restart reloads views of the same plan file and state format (`BE persist.rs:1-35`) | Differs | Keep BE's |
| `QueryWorkloadTracker` | Emits `PlanningWorkload` with a default `AccuracyTarget`; calls `plan_installable` (decision 10, L296; I5, L612) | Missing (repo-layout says it goes in `crates/planner`) | Missing in BE | The tracker, and where its accuracy default comes from |
| `DeploymentCapabilities` | One constant restricting to the push engine's subset via `excluded_candidates` and `supported_summaries` (decision 28, L353; I8, L537-545) | `backend_capabilities()`: every executor summary, raw data retained, final results cached; JSON override (`BE crates/planner/src/lib.rs:161-169`) | Same idea, different contents | Contents follow the engine choice |
| Capability matching | Tabled (T2, L631) | Not present | Missing on both | The planner API it names |
| Sketch kernels | Moved to a shared ASAPPlanner crate for both engines (decision 48, L453) | `asap-executor`'s kernels and `asap_sketchlib` named directly by `storage`'s codecs (`BE persist.rs:42-58`); `asap_sketchlib` pinned at the Planner's revision | Missing in BE | The shared crate, or the executor as the only owner (gap 4) |
| Pre-built sketches from a collector | Tabled (T6, L641) | Implemented: `ViewStateBatch` via OTLP, matched by `ViewMatchKey` (`BE crates/common/src/view_states.rs`) | BE only | Keep BE's |
| Adapters' dependencies | `asap-adapters` depends on the whole engine crate (decision 46, L416-444) | Adapters depend on `common` only (`BE docs/design/repo-layout.md`, dependency graph) | Differs | Keep BE's |
| `FallbackClient` | Unchanged, takes `QueryRequest` (L34) | Same trait (`BE crates/common/src/fallback.rs`); the Prometheus and ClickHouse routes forward verbatim instead | Same | — |
| Languages answered from the plan | PromQL and SQL (ClickHouse, Elastic) via `Table` results (L42-46) | PromQL and instant ClickHouse SQL (`GET/POST /clickhouse/query`, `GET /clickhouse/ping`, TabSeparated only); Elasticsearch routes forward everything (`BE crates/data-plane/src/lib.rs:226-243`) | Differs: no Elastic, no SQL range | Elasticsearch is out of AsapDB's scope |
| Runtime info | `RuntimeInfoSource`, contents tabled (T4, L638); `timestamp_range_per_view` (decision 45, L413) | `/api/v1/status/asap` (counters) and `/metrics` (`BE crates/data-plane/src/lib.rs:204-205,1025,1043`); no per-view time range | Differs | Decide the contents |
| Per-request requirements | Tabled (T3, L635) | Not present; accuracy is fixed by the plan | Same (absent) | — |

## 4. Interface changes since the last review

The last review read ASAPPlanner `a569a23a` against backend `591bfd3e`.
The pin has since moved to `0282103c`, `a98bc5dc`, `efe05d9a` and
`80c4e125`; each move kept one `asap-types` and one `asap_sketchlib` in
`Cargo.lock`, so the two-copies build break the last review reported is
gone. What changed at the boundary, and why:

| Change | Where | Why | Effect on the backend |
|---|---|---|---|
| `InstallablePlan.free_variables` and `Slot<T>` operator fields; `DataStore::read_free_variable_relation` (default: an error); `validate()` checks free variable readers | `AP installable/mod.rs:62-120`, `AP ir/free_variable.rs`, `AP data_store.rs:52-66` | Queries with parameters bound at query time (intents) | Plans without free variables read as before; nothing binds a free variable (gap 3); collector placement treats a free variable grouping as not local |
| Plan wire version 16 → 17 (still 17) | `AP crates/types/src/plan/mod.rs:22` | Free variables in the plan file | Plan files written at 16 are refused; replan |
| Plan wire version 17 → 18: holes renamed free variables (`InstallablePlan.holes` → `free_variables`, `HoleRelation` → `FreeVariableRelation`, a slot `{"hole": id}` → `{"free_variable": id}`, the workload's `holes` → `free_variables`) | `AP crates/types/src/plan/mod.rs:22` | One name for the concept, the one SIL already used | Names only; plan files written at 17 are refused, replan; workloads using `holes` are refused by `deny_unknown_fields` |
| Plan wire version 18 → 19 (pending: ASAPPlanner#1686); views refreshed once over an absolute window: `IngestionRefreshGroup.refresh: IngestionRefresh { Periodic(RefreshWindow), Once(AbsoluteWindow { start_ms, end_ms }), Unbounded }` replaces `refresh_window`, and `MaterializedView::retention() -> ViewRetention { BackFromNewestEvaluationMs(u64), UntilPlanRemoved }` replaces `retention_ms()` | `AP materialized_view/mod.rs`, `AP plan/time_window.rs` (`AbsoluteWindow`, `absolute_window_computed_from`) | A range under `@ T` (PromQL `m[w] @ T`, SQL constant time bounds) plans without raw data as one state built once | Build a `Once` group in one ingestion run when ingestion has sealed `end_ms`; keep its state until the plan is removed; answer not-ready before; refuse at install when the window starts before the stream and raw data is not kept |
| `ViewStateKey.state_format_version`, `STATE_FORMAT_VERSION` = 2; a key of another format, or without one, is refused | `AP view_state_key.rs:15-95` | A counter state's sixth word changed meaning (format 2: the sum of values before resets, for NaN-safe rates) | Segment file format 7 records the state format; older segments are set aside, not rebuilt; collector and backend must upgrade together |
| `ExactKind::Last`, a series' latest sample | AP Pass 1 and executor | Instant selectors plan with no raw samples | Stored as `CompactKind::LastSample`; not order-sensitive, so late samples merge |
| NaN samples answer as Prometheus does in exact states | `AP summary_kernels/factory/mod.rs:101-110` | A NaN sample failed every series sharing a state | None in the backend; sketches still refuse NaN (gap 18) |
| `read_materialized_view`: states and text dictionaries are the store's, not charged to the run (`held_outside_run`) | `AP data_store.rs:31-49`, `AP values/batch/mod.rs:729-748` | A long window over many small windows was charged one shared dictionary per window and failed its memory limit | The store charges cold windows to the view cache with their own dictionaries |
| Equal-cost ties go to the more accurate θ on every machine | `AP stage3-plan-selection/src/milp/model/mod.rs:14-19` | Plans differed between hosts at equal cost | Plans are reproducible |
| A time range or cover pays a charge per stored window it reads | `AP crates/cost/src/node/operations_per_unit.rs:188`, `AP cost/src/node/usage/mod.rs:512` | A 90-day window over 10-minute windows was under-priced | Plans prefer wider levels; the cost now assumes how the store serves windows (gap 15) |
| SQL frontend fixes (`quantile(φ)(v)`, `DATEADD`, half-open trailing windows), quantile over Int64, count casts, `LIMIT` keeping its input's error | AP frontend and executor | ASAPQuery's ClickHouse SQL shapes | The backend plans SQL (`FrontendInput::Sql`, `--sql-tables`) and answers instant ClickHouse SQL from the plan |
| `topk`/`bottomk without (l)` rank within the groups of the other labels | AP frontend and executor | Prometheus semantics | None |

Backend-side additions at the same boundary: `POST /api/v1/rqe_query`,
OTLP over gRPC, CSV and JSON-lines file ingest, and the ClickHouse routes
(sections 1.2 and 3).

## 5. Gaps and open questions

Each with an example, a one-line suggestion and its status on `2c8e0e07`.

1. **Range queries never get the query's bounds.** The executor needs
   `RunContext::with_query_range(start, end)` for `@ start()`/`@ end()` in a
   range query (`AP crates/executor/src/runtime/context.rs:68-80`); the
   backend runs each step as an instant query (`BE crates/data-plane/query-engine/src/lib.rs:552-557`).
   Example: `sum_over_time(x[1m] @ end())` over `[0, 600]` step 60 is
   pinned at 600 in Prometheus; each step here would evaluate at its own
   time, and the result cache would keep it under `(root, step)` *(inferred,
   untested)*. Suggestion: pass the range's bounds into each step's context
   and key such roots' cache entries by range.
   **Status: open.** No call to `with_query_range` in the backend.
2. **The plan does not say which evaluation times it answers.** A query is
   planned for its `demand` grid, but the data plane learns only when a read
   fails. Example: with 10 s windows, `sum_over_time(m[5m])` at `T = 65 s`
   asks for `(−235 s, 65 s]`, which no stored windows tile, so it is
   forwarded every time *(inferred)*. Suggestion: export each root's
   answerable grid from `InstallablePlan`, so a dispatcher (and ASAPQuery's
   runtime info) can tell clients when to query.
   **Status: open.**
3. **Free variables.** A plan with free variables installs (`validate` passes), but neither
   `RunStore` nor the dispatcher binds a free variable, so every query reading one
   fails and is forwarded *(inferred)*. The executor now offers a binding
   wrapper over another store (`BoundFreeVariableRelations`,
   `AP data_store.rs:52-56`), and a `Slot` free variable on an operator field panics
   if read as a value (`AP ir/free_variable.rs:49-55`). Neither the backend nor
   ASAPQuery's design says where a binding enters (`QueryRequest`?
   `AnswerSource`?). Example: an intent whose second query reads the top-k
   keys of the first. Suggestion: decide the binding's carrier before
   adopting intent plans.
   **Status: open.** On `main` only collector placement reads a free variable
   (`Slot<Reduction>`); a round loop that binds parameter slots exists in
   draft, not on `main`.
4. **Who owns a view state's encoding.** `storage` encodes states by naming
   executor kernels and `asap_sketchlib` types, and adds its own compact
   codes for exact states. ASAPQuery keeps states opaque and moves kernels
   into a shared crate (I6, decision 48). Example: the `Last` state needed
   a new backend code (`LastSample`, 7), and state format 2 changed the
   counter's compact form, both in the same pin move as ASAPPlanner's
   change. Suggestion: an encode/decode pair per state type exported by
   ASAPPlanner, so the store holds bytes or opaque states.
   **Status: changed.** The build break is gone (one `asap_sketchlib`,
   pinned at the Planner's revision), and `STATE_FORMAT_VERSION` now tells
   a store when its bytes are stale; the encoding is still the backend's.
5. **The backend forges `MaterializedView`s through JSON.** Its fields are
   `pub(crate)`, so the backend adds the retention margin and builds
   query-time result slots by `serde_json` round trips
   (`BE ingestion.rs:2111-2121`, `BE crates/data-plane/query-engine/src/lib.rs:530-542`).
   Example: when `ViewStateKey` gained `state_format_version`, the
   query-time slot had to write the field by hand, or every shared-node
   run would have failed to deserialize. Suggestion: ASAPPlanner exposes
   `with_retention_ms` and a query-time-result slot constructor.
   **Status: open;** the predicted failure mode occurred once.
6. **Two derivations of raw-data retention.** `InstallablePlan::raw_data_retention()`
   exists, and `validate()` already computes it; the backend computes the
   same look-back from query-time `Scan` nodes, and `repo-layout.md` says it
   reads `raw_data_retention()`. Example: a `Scan` kept across evaluations
   at ingestion is counted by one and not the other *(inferred)*.
   Suggestion: use the planner's function.
   **Status: open.**
7. **View identity across plans.** Every replan changes `plan_id()` and the
   plan file's hash, so every stored window is set aside; only collector
   states survive, by `ViewMatchKey`. ASAPQuery's `(PlanId, node)` has the
   same limit. Example: adding one query to a workload of fifty discards
   every view on restart. Suggestion: key stored windows by `view_state_key`
   and selection, as collector states already are.
   **Status: open.** The key now also carries the state format, so keying
   by it would set aside stale formats for free.
8. **Lateness is configured twice.** The workload declares
   `DataArrival::Ingesting { max_out_of_order_ms }`, which the planner reads;
   the data plane closes windows by `--allowed-lateness-ms`, which it does
   not take from the plan. Example: a workload declaring 30 s with the
   default 15 s closes windows before the declared lateness; late samples
   are then merged here and would be dropped under ASAPQuery's I16.
   Suggestion: carry the declared lateness in the plan, or check the flag
   against it at install.
   **Status: open.** The report's `assumed_data_facts` now says when a plan
   assumed in-order arrival, but the data plane does not read it.
9. **The plan file carries no accuracy targets.** The data plane cannot
   report or check the accuracy each root was planned for; ASAPQuery's gate
   (I4) needs the workload kept beside the plan (I5). Example: an answer of
   q1 in section 1.4 cannot say it is within rank error 0.01. Suggestion:
   put each root's `AccuracyTarget` (or the workload) in `InstallablePlan`.
   **Status: open.**
10. **The result-cache assumption can break.** `final_query_results_cached`
    tells the planner the cache holds every step for as long as the query
    repeats; the backend's cache has a byte cap and is empty after a
    restart. Example: a range query with a 1 h span and 1 min step has its
    inputs retained for one minute; after a restart its first request needs
    an hour of inputs that were not kept and is forwarded *(inferred)*.
    Suggestion: say so in `backend_capabilities()`'s docs, or size the cache
    from the plan.
    **Status: open.**
11. **No SQL path.** AsapDB must answer every SQL query ASAPQuery supports.
    **Status: resolved** for ClickHouse SQL: the control plane plans SQL
    workloads over `--sql-tables` (`FrontendInput::Sql` with a
    `SqlCatalog`), a `Source::Table` scan reads the stored metric of the
    table's name, and `/clickhouse/query` answers a planned query at its
    window's end; ASAPQuery's nine ClickHouse SQL shapes answer from the
    plan. What remains is gap 19 (window bounds), instant queries only,
    TabSeparated only, and Elasticsearch (out of scope).
12. **No tracker, no replan.** Both designs install once; ASAPQuery plans a
    `QueryWorkloadTracker`, the backend has none and requires `--plan`.
    Example: a dashboard adds a panel; its query is forwarded until an
    operator replans and restarts. Suggestion: build the tracker with a
    no-plan start state first; plan swap (AQ T1) after view identity (gap 7).
    **Status: open.**
13. **Install order and capability matching are undecided between the two
    designs.** The installers order the engines differently, and neither has
    `CapabilityMatched`. Example: an unplanned `sum(x)` whose `sum by (job) (x)`
    view exists is forwarded by both. Suggestion: settle both in the merged
    design, with the planner's capability-match API for the second.
    **Status: open.** Matching by PromQL normal form (the RQE route) is a
    step beyond exact text, not a capability match.
14. **Fixed time ranges have no plan without raw data.** A SQL window with
    literal bounds, or PromQL `[w] @ T`, reads a fixed `(T − w, T]`, and the
    deployment contract has no refresh for it: `RefreshWindow` is periodic
    and relative to the evaluation time. Example: `SELECT L1, SUM(value)
    FROM t WHERE time BETWEEN DATEADD(s, -10, '2025-10-01 00:00:10') AND
    '2025-10-01 00:00:10' GROUP BY L1` plans only with raw data retained.
    Suggestion: one state built once by an ingestion run over exactly that
    range and kept for the life of the plan.
    **Status: pending: one-shot absolute window for fixed time ranges.**
    A planned addition to the contract, in progress in ASAPPlanner: a new
    field on `RefreshWindow` or the view, name not settled, which the data
    plane must refresh once and keep until the plan is removed.
15. **The cost model assumes how the store serves windows.** A time range
    or cover now pays a fixed charge per stored window it reads
    (`TIME_RANGE_OPERATIONS_PER_WINDOW`, 2,400 operations), calibrated on
    the executor's in-memory views. This backend reads cold windows back
    from view files, decoding each, which the charge does not model.
    Example: `increase(m[90d])` over one series read every 10 minutes is
    planned as a cover of 1 d, 6 h, 1 h and 10 min levels on the strength of
    in-memory timings of about 2.4 µs a window. Here, a first read of one
    day of one-minute windows of one series, read back from view files
    beside 10,000 other series, took 0.30 s, about 200 µs a window (the
    ignored measurement `time_a_cold_read_of_one_day`, `BE crates/data-plane/storage-engine/tests/view_cold_range_read.rs:249`).
    Suggestion: let the deployment supply the per-window read
    charge (measured on its own store, hot and cold) in `CostInputs`.
    **Status: new, open.**
16. **Collector and backend must upgrade together.** A view state key
    without `state_format_version` does not deserialize, and the OTLP
    decoder refuses the whole request on a bad view identity, so a
    collector at an older contract loses its raw points too, not only its
    states. Example: after a backend upgrade, a collector at the old
    contract sends one request with view states and 10,000 raw samples;
    all of it gets 400. Suggestion: refuse only the view-state metrics of an
    old key and keep the raw points, or announce the contract version in a
    handshake.
    **Status: new, open** (pre-release: no migration).
17. **A `Last` state and a raw scan pick different samples at one time.**
    The raw store keeps the first sample of a series at a time, as
    Prometheus does; a `Last` merge keeps the one merged last
    (`BE crates/common/src/summary_state.rs:9-12`). Example: a series sends
    `(10 s, 1)` and then a retry `(10 s, 2)`; `m` answers 1 from a raw scan
    and 2 from a `Last` state *(inferred)*. Suggestion: make the executor's
    `Last` keep the earlier-merged sample at equal times.
    **Status: new, open.**
18. **A NaN sample fails a sketch view's whole window.** Sketch kernels
    refuse non-finite input (`AP factory/mod.rs:86-99`), and a failed
    ingestion run stores nothing for that window
    (`BE crates/data-plane/ingest-engine/src/engine.rs:2419-2422`). Example: one of
    100,000 series exports NaN (a summary quantile with no observations);
    `quantile_over_time(0.99, latency[5m])` planned with a sketch loses that
    window for every series and is `NotReady` for five minutes *(inferred;
    not run on the backend)*. Suggestion: the executor drops non-finite
    samples from a sketch's input per series and marks that series' answer
    NaN, rather than failing the run.
    **Status: new, open.**
19. **SQL window bounds differ from SQL's.** The planner plans every window
    as `(T − w, T]`, whether the query writes `BETWEEN` (`[T − w, T]`) or a
    half-open `time >= … AND time < …` (`[T − w, T)`). Example: with a
    sample on every whole second, a 10 s `COUNT` over 10 series answers 100
    from the plan where ClickHouse answers 110
    (`BE crates/data-plane/tests/planner_executor_parity.rs:1457`).
    Suggestion: the SQL frontend keeps the written bounds' closedness, and
    the store reads windows by it.
    **Status: new, open.**
