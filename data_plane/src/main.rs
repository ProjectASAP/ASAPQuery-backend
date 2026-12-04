use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;

/// jemalloc: Remote Write decoding and query runs allocate many small,
/// short-lived objects across threads.
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// jemalloc's options, read when it starts (`_RJEM_MALLOC_CONF` in the
/// environment still overrides them): background threads return freed
/// pages within about a second (`dirty_decay_ms`) and skip the muzzy
/// stage, and at most 8 arenas hold them. With the defaults (4 arenas per
/// core, 10 s decay) a data plane answering a dashboard kept 300–450 MiB
/// of freed pages resident at 10k series per metric.
#[allow(non_upper_case_globals)]
#[export_name = "_rjem_malloc_conf"]
static malloc_conf: &[u8] =
    b"background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0,narenas:8\0";
use data_plane::engine::{EngineOptions, PrecomputeMode};
use data_plane::ingestion::IngestionOptions;
use data_plane::intent::{run_clocks, BindMode, IntentLoop, IntentPlan, IntentSchedule};
use data_plane::persist::ViewRead;
use data_plane::{router, DataPlane, DEFAULT_FORWARD_TIMEOUT};

/// Serve Remote Write ingestion and the Prometheus query API for a plan.
#[derive(Parser)]
struct Args {
    /// Plan written by the control plane.
    #[arg(long)]
    plan: PathBuf,
    /// Prometheus base URL that answers forwarded queries.
    #[arg(long, default_value = "http://localhost:9090")]
    prometheus_url: String,
    /// Seconds a forwarded query may take before it fails with 502.
    #[arg(long, default_value_t = DEFAULT_FORWARD_TIMEOUT.as_secs())]
    forward_timeout_seconds: u64,
    #[arg(long, default_value = "0.0.0.0:8088")]
    listen: String,
    /// How long after the newest sample passes a window's end it is refreshed.
    #[arg(long, default_value_t = IngestionOptions::default().allowed_lateness_ms)]
    allowed_lateness_ms: u64,
    /// Samples further ahead of the wall clock than this are dropped.
    #[arg(long, default_value_t = IngestionOptions::default().max_future_ms)]
    max_future_ms: u64,
    /// Where the producers' stream starts (ms since the epoch): every raw
    /// sample at or after it is written to the data plane, so a first window
    /// that starts at or after it is complete and is refreshed. By default
    /// the first window each refresh group sees is skipped.
    #[arg(long)]
    stream_start_ms: Option<i64>,
    /// How much longer than the plan's retention views and raw samples are
    /// kept, so a query this far behind the newest refreshed window is still
    /// answered.
    #[arg(long, default_value_t = IngestionOptions::default().view_retention_margin_ms)]
    view_retention_margin_ms: u64,
    /// Samples queued for the engine beyond which Remote Write gets 503.
    #[arg(long, default_value_t = EngineOptions::default().max_queued_samples)]
    max_queued_samples: u64,
    /// Refresh windows closed and not yet refreshed beyond which ingestion
    /// waits (and Remote Write then gets 503).
    #[arg(long, default_value_t = EngineOptions::default().max_precompute_backlog)]
    max_precompute_backlog: usize,
    /// Ingest shard threads: each routes and appends the samples of the
    /// series hashed to it. Default: a quarter of the cores, at least 1.
    #[arg(long, default_value_t = EngineOptions::default().ingest_threads)]
    ingest_threads: usize,
    /// How the views of a closed window are built: `push` (each ingest
    /// shard folds its samples into the open windows' pipelines as they
    /// arrive; groups that cannot be pushed, such as wider levels of a
    /// window chain, keep the window path) or `window` (one ingestion run
    /// per closed window over buffered raw samples).
    #[arg(long, value_enum, default_value_t = PrecomputeMode::Push)]
    precompute_mode: PrecomputeMode,
    /// Push mode: bytes of open-window state all shards may hold together.
    #[arg(long)]
    precompute_memory_budget_bytes: Option<u64>,
    /// Push mode: a shard folds its pending samples once this many are
    /// pending (0: fold every request's samples at once).
    #[arg(long, default_value_t = data_plane::push::MorselBatching::default().max_samples)]
    push_batch_samples: usize,
    /// Push mode: ... or once the oldest pending sample is this old.
    #[arg(long, default_value_t = data_plane::push::MorselBatching::default().max_age_ms)]
    push_batch_max_ms: u64,
    /// Threads computing closed refresh windows at once: windows of
    /// different refresh groups, and of one group, run in parallel and are
    /// stored in window order. 1 computes one window at a time. Default: a
    /// quarter of the cores, from 1 to 4.
    #[arg(long, default_value_t = EngineOptions::default().precompute_threads)]
    precompute_threads: usize,
    /// Threads that write the view files (each the files of every n-th
    /// refresh group). Default: a quarter of the cores, from 1 to 4.
    #[arg(long, default_value_t = EngineOptions::default().persist_threads)]
    persist_threads: usize,
    /// Bytes of refreshed windows queued for the persist threads beyond
    /// which further windows are counted; refreshes never wait for the disk.
    #[arg(long, default_value_t = EngineOptions::default().max_persist_backlog_bytes)]
    max_persist_backlog_bytes: u64,
    /// Never forward a query to Prometheus: refuse a plan with a query the
    /// data plane cannot run, and answer any query the plan does not answer
    /// with an error giving the reason.
    #[arg(long)]
    no_forward: bool,
    /// Forward mode (off by default): deliver every accepted Remote Write
    /// request to this raw store (a VictoriaMetrics single-node base URL),
    /// which also answers every query the plan does not answer and every
    /// other API path, in place of `--prometheus-url`. Cannot be used with
    /// `--no-forward`.
    #[arg(long, conflicts_with = "no_forward")]
    raw_store_url: Option<String>,
    /// Forward mode: bytes of Remote Write bodies queued or in flight to the
    /// raw store beyond which writes are refused with 503.
    #[arg(long, default_value_t = data_plane::raw_forward::RawForwardOptions::new("").max_queued_bytes)]
    raw_forward_queue_bytes: u64,
    /// Forward mode: Remote Write requests delivered to the raw store at once.
    #[arg(long, default_value_t = data_plane::raw_forward::RawForwardOptions::new("").concurrency)]
    raw_forward_concurrency: usize,
    /// The most bytes one ingestion or query run may hold.
    #[arg(long, default_value_t = EngineOptions::default().run_memory_limit_bytes)]
    run_memory_limit_bytes: usize,
    /// Query worker threads, the most queries run at once (default: one per
    /// core). Queries may hold up to this many times the run memory limit.
    #[arg(long, default_value_t = EngineOptions::default().query_threads)]
    query_threads: usize,
    /// Parts one query run splits its grouped builds and merges into (by
    /// group key; also turns on parallel raw shard reads); 1: one thread
    /// per run. Answers are the same for any value. Default: the cores.
    #[arg(long, default_value_t = EngineOptions::default().query_parallelism)]
    query_parallelism: usize,
    /// Parts each precompute window run's grouped summary builds split
    /// into on the query worker pool (the stored states are the same for
    /// any value): above 1, windows commit sooner for more CPU. Default 1.
    #[arg(long, default_value_t = EngineOptions::default().precompute_parallelism)]
    precompute_parallelism: usize,
    /// Whether a refresh group's views that share no node below them run
    /// as separate runs of a window at once, each on its own thread (the
    /// stored rows are the same either way). Default true.
    #[arg(long, action = clap::ArgAction::Set, default_value_t = EngineOptions::default().precompute_split_views)]
    precompute_split_views: bool,
    /// Threads of the query worker pool those parts run on. Ingest,
    /// precompute and persist threads share the cores. Default: the cores.
    #[arg(long, default_value_t = EngineOptions::default().query_pool_threads)]
    query_pool_threads: usize,
    /// Compute a query-time OneEvaluation node in every query's run instead
    /// of once per evaluation time (for comparison).
    #[arg(long)]
    no_shared_results: bool,
    /// Read every series of a raw read's time range (query and ingestion
    /// runs), whatever the `Scan`'s label predicates (for comparison; the
    /// answers are the same).
    #[arg(long)]
    no_label_pushdown: bool,
    /// A JSON file naming each SQL table's series key columns
    /// (`{"packets": {"series_key": ["src_p16"]}}`): a table's other columns
    /// are stored as columns of its series' rows, not as labels.
    #[arg(long)]
    table_layouts: Option<std::path::PathBuf>,
    /// How long a query-time result is kept behind the watermark.
    #[arg(long, default_value_t = EngineOptions::default().query_time_results_retention_ms)]
    query_time_results_retention_ms: u64,
    /// The most bytes of query-time results kept.
    #[arg(long, default_value_t = EngineOptions::default().query_time_results_max_bytes)]
    query_time_results_max_bytes: usize,
    /// Do not keep final query answers: every request computes every step.
    #[arg(long)]
    no_result_cache: bool,
    /// The most bytes of final query answers the result cache keeps.
    #[arg(long, default_value_t = EngineOptions::default().result_cache_max_bytes)]
    result_cache_bytes: usize,
    /// Where the materialized views are persisted (time segments per
    /// refresh group and retention) and read back from: at startup, and for
    /// windows evicted from memory.
    #[arg(long, default_value = "asap-views")]
    view_dir: PathBuf,
    /// Keep the materialized views in memory only.
    #[arg(long)]
    no_view_persistence: bool,
    /// How often the view files are synced to disk: a refreshed window is
    /// durable within this long (0: after every window). The default is
    /// VictoriaMetrics' default -inmemoryDataFlushInterval.
    #[arg(long, default_value_t = EngineOptions::default().view_sync_interval_ms)]
    view_sync_interval_ms: u64,
    /// Bytes of decoded view windows kept in memory; the other windows are
    /// read from the view files (mapped segments, states read in place).
    /// 0: every read is served from the files. Default: from the cgroup's
    /// memory.max, or no limit. Needs view persistence.
    #[arg(long)]
    view_cache_max_bytes: Option<u64>,
    /// A decoded window not read for this long leaves memory (0: never).
    /// Default: 60 s.
    #[arg(long)]
    view_cache_idle_ms: Option<u64>,
    /// Milliseconds of windows per view file segment; segments past every
    /// view's retention are deleted.
    #[arg(long, default_value_t = EngineOptions::default().view_segment_ms)]
    view_segment_ms: i64,
    /// How cold view windows are read: `mmap` (sealed segments mapped) or
    /// `pread`.
    #[arg(long, value_enum, default_value_t = ViewRead::Mmap)]
    view_read: ViewRead,
    /// The planner's intent output (`IntentPlan` JSON): its intent
    /// `--intent-name` is run round by round against the installed plan,
    /// one round loop per clock (interval) of the intent, beside serving as
    /// usual. `--plan` must install its `plan`.
    #[arg(long, requires_all = ["intent_first_evaluation_ms", "intent_name"])]
    intent: Option<PathBuf>,
    /// Which of the output's intents to run.
    #[arg(long)]
    intent_name: Option<String>,
    /// Where each intent round is written, one JSON line per round of each
    /// clock (`round_interval_ms` names it): per
    /// query its status, latency, bindings and answer; per latency group
    /// its span.
    #[arg(long, default_value = "intent_rounds.jsonl")]
    intent_out: PathBuf,
    /// The first round's evaluation time of every clock (ms since the
    /// epoch); round r evaluates at this + r x the clock's interval.
    #[arg(long)]
    intent_first_evaluation_ms: Option<i64>,
    /// How many rounds the fastest clock runs; every clock covers the
    /// same span.
    #[arg(long, default_value_t = 10)]
    intent_rounds: u64,
    /// How long after its evaluation time (wall clock) a round starts, so
    /// its windows are closed by then (the harness' query delay).
    #[arg(long, default_value_t = 6000)]
    intent_delay_ms: u64,
    /// The longest one intent query may run before it fails as timed out.
    #[arg(long, default_value_t = 30_000)]
    intent_query_timeout_ms: u64,
    /// The longest a round waits, before its queries run, for every sample
    /// at or before its evaluation time to arrive (the watermark to pass
    /// it) and the windows ending by then to be refreshed; 0: no wait.
    #[arg(long, default_value_t = 30_000)]
    intent_data_wait_ms: u64,
    /// How bound values reach a downstream query: `parameter-slot` (the
    /// planner's placeholders replaced in the plan) or the fallback
    /// `filter-grouped-result` (a grouped answer filtered by the values).
    #[arg(long, value_enum, default_value_t = BindMode::ParameterSlot)]
    intent_bind_mode: BindMode,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let plan = std::fs::read_to_string(&args.plan)?;
    let state = Arc::new(
        DataPlane::with_options(
            plan,
            args.prometheus_url,
            EngineOptions {
                ingestion: IngestionOptions {
                    allowed_lateness_ms: args.allowed_lateness_ms,
                    max_future_ms: args.max_future_ms,
                    stream_start_ms: args.stream_start_ms,
                    view_retention_margin_ms: args.view_retention_margin_ms,
                },
                max_queued_samples: args.max_queued_samples,
                max_precompute_backlog: args.max_precompute_backlog,
                ingest_threads: args.ingest_threads,
                precompute_threads: args.precompute_threads,
                persist_threads: args.persist_threads,
                max_persist_backlog_bytes: args.max_persist_backlog_bytes,
                no_forward: args.no_forward,
                run_memory_limit_bytes: args.run_memory_limit_bytes,
                query_threads: args.query_threads,
                query_parallelism: args.query_parallelism,
                precompute_parallelism: args.precompute_parallelism,
                precompute_split_views: args.precompute_split_views,
                query_pool_threads: args.query_pool_threads,
                share_one_evaluation_results: !args.no_shared_results,
                label_pushdown: !args.no_label_pushdown,
                table_layouts: match &args.table_layouts {
                    Some(path) => data_plane::table_layout::TableLayouts::from_json(
                        &std::fs::read_to_string(path)?,
                    )?,
                    None => Default::default(),
                },
                query_time_results_retention_ms: args.query_time_results_retention_ms,
                query_time_results_max_bytes: args.query_time_results_max_bytes,
                result_cache: !args.no_result_cache,
                result_cache_max_bytes: args.result_cache_bytes,
                view_dir: (!args.no_view_persistence).then_some(args.view_dir),
                view_sync_interval_ms: args.view_sync_interval_ms,
                view_cache_max_bytes: args.view_cache_max_bytes,
                view_cache_idle_ms: args.view_cache_idle_ms,
                view_segment_ms: args.view_segment_ms,
                view_read: args.view_read,
                precompute_mode: args.precompute_mode,
                precompute_memory_budget_bytes: args.precompute_memory_budget_bytes,
                push_batching: data_plane::push::MorselBatching {
                    max_samples: args.push_batch_samples,
                    max_age_ms: args.push_batch_max_ms,
                },
                ..EngineOptions::default()
            },
        )?
        .with_forward_timeout(Duration::from_secs(args.forward_timeout_seconds)),
    );
    let state = match &args.raw_store_url {
        Some(url) => {
            let mut options = data_plane::raw_forward::RawForwardOptions::new(url.clone());
            options.max_queued_bytes = args.raw_forward_queue_bytes;
            options.concurrency = args.raw_forward_concurrency;
            let state = Arc::try_unwrap(state)
                .map_err(|_| anyhow::anyhow!("the data plane is already shared"))?
                .with_raw_forward(options)?;
            tracing::info!(raw_store = %url, "forward mode: raw samples and unplanned queries go to the raw store");
            Arc::new(state)
        }
        None => state,
    };
    tracing::info!(queries = state.queries.len(), "installed plan");
    if let Some(path) = &args.intent {
        let intent_plan: IntentPlan = serde_json::from_str(&std::fs::read_to_string(path)?)?;
        let name = args
            .intent_name
            .as_deref()
            .expect("clap requires it with --intent");
        // One round loop per clock of the intent.
        let clocks = IntentSchedule::per_clock_from_intent_plan(&intent_plan, name)?
            .into_iter()
            .map(|schedule| {
                IntentLoop::new(
                    schedule,
                    args.intent_bind_mode,
                    Duration::from_millis(args.intent_query_timeout_ms),
                )
                .map(|intent| {
                    intent.with_data_wait(Duration::from_millis(args.intent_data_wait_ms))
                })
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let first_evaluation_ms = args
            .intent_first_evaluation_ms
            .expect("clap requires it with --intent");
        // Round 0 starts `intent_delay_ms` after its evaluation time.
        let wait_ms = first_evaluation_ms + args.intent_delay_ms as i64
            - data_plane::ingestion::wall_clock_ms();
        let start = tokio::time::Instant::now() + Duration::from_millis(wait_ms.max(0) as u64);
        let mut out = std::io::BufWriter::new(std::fs::File::create(&args.intent_out)?);
        let (state, rounds) = (state.clone(), args.intent_rounds);
        tokio::spawn(async move {
            run_clocks(
                &clocks,
                &state.engine,
                first_evaluation_ms,
                rounds,
                start,
                |round| {
                    use std::io::Write;
                    let written = serde_json::to_writer(&mut out, &round)
                        .map_err(std::io::Error::from)
                        .and_then(|()| writeln!(out))
                        .and_then(|()| out.flush());
                    if let Err(error) = written {
                        tracing::error!(%error, "writing an intent round");
                    }
                },
            )
            .await;
            tracing::info!(rounds, "intent rounds done");
        });
    }
    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!(address = %listener.local_addr()?, "listening");
    axum::serve(listener, router(state)).await?;
    Ok(())
}
