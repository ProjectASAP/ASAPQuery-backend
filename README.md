[![MVP CI](https://github.com/ProjectASAP/ASAPQuery-backend/actions/workflows/mvp-ci.yml/badge.svg)](https://github.com/ProjectASAP/ASAPQuery-backend/actions/workflows/mvp-ci.yml)

# ASAPQuery-backend

ASAPQuery-backend is the data plane that executes
[ASAPPlanner](https://github.com/ProjectASAP/ASAPPlanner)'s plans for PromQL
and SQL workloads. The Planner decides which summaries to build, how to
share them and what to materialize; the backend supplies its deployment
inputs, then runs the selected `PhysicalASAPDAG` as given, with an ingest
engine (Remote Write, OTLP, files in), a query engine (Prometheus and
ClickHouse query APIs out) and a storage engine for raw data and
materialized views.

```text
PlanningWorkload (JSON) ──planner──> plan.json (InstallablePlan) + report.json
                                          │
             samples in ──> data_plane ──> query answers out
```

## Quick start

```sh
# Plan the planner-layering Example 1 with this backend's capabilities.
cargo run -p asapdb-cli -- \
  --workload docs/examples/planner-layering-example1.json \
  --out plan.json --report report.json

# Serve Remote Write on /api/v1/write and the query API on
# /api/v1/query[_range]; queries the plan does not answer go to Prometheus.
cargo run -p asapdb-server -- --plan plan.json \
  --workload docs/examples/planner-layering-example1.json \
  --prometheus-url http://localhost:9090

# In another shell: send 35 s of samples for 20 series of http_requests_total
# (ADDR METRICS FROM TO HZ DURATION_S START_MS THREADS), close the windows
# up to now, and ask one of the plan's queries.
cargo run -p examples --example remote_write_load -- \
  127.0.0.1:8088 http_requests_total 0 20 1 35 $(($(date +%s) * 1000)) 1
NOW=$(date +%s)
curl -s -X POST "127.0.0.1:8088/api/v1/precompute/watermark?time_ms=$((NOW * 1000))"
curl -s -i 127.0.0.1:8088/api/v1/query --data-urlencode "time=$((NOW - 5))" \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))'
```

A query the plan answers carries `x-asap-execution: plan`; any other query
is forwarded to `--prometheus-url` (`x-asap-execution: forwarded`).

`cargo run -p asapdb-cli -- --help` and `cargo run -p asapdb-server --
--help` list every flag. `deployment/Dockerfile` builds both executables
into one image, and `deployment/docker-compose.yml` plans a workload and
serves it on port 8088.

## Architecture

The package `asapdb-cli` builds the executable `planner`, and
`asapdb-server` builds `data_plane`.

| Crate | Role |
|---|---|
| `bins/asapdb-cli` | `planner` executable: workload → plan file and collector views file |
| `bins/asapdb-server` | `data_plane` executable: flags, wiring, plan install, status, barrier and `/metrics` routes |
| `crates/core/planner` | calls `asap-planner` on a workload and decides how the engines parallelize a plan |
| `crates/core/data-plane/ingest-engine` | ingest shards, precompute of views refreshed at ingestion, back-pressure |
| `crates/core/data-plane/query-engine` | matches queries to the plan, answers them, result cache, fallback |
| `crates/core/data-plane/storage-engine` | raw samples and views: memory tier, segments, persistence |
| `crates/common` | types no single crate owns, such as the installed plan |
| `crates/adapters/ingest-*` | Prometheus and VictoriaMetrics Remote Write, OTLP (HTTP and gRPC), CSV/JSON files |
| `crates/adapters/query-*` | Prometheus HTTP API and ClickHouse HTTP routes, with their fallback clients |
| `crates/self-instrumentation` | the backend's measurements of itself and their `/metrics` text |
| `integration-tests` | end-to-end tests and the crate-graph check |
| `examples` | runnable examples, such as the `remote_write_load` generator |
| `crates/benchmarks` | micro benchmarks and profiling scripts (not a crate) |
| `eval` | comparisons with other systems and the live demo ([eval/README.md](eval/README.md)) |

## Documentation

- [docs/running.md](docs/running.md): running both executables, ingest
  protocols, source facts, collector views, SQL workloads, forwarding.
- [docs/execution.md](docs/execution.md): how the data plane stores data,
  ingests, answers queries, measures itself and persists views.
- [docs/design/repo-layout.md](docs/design/repo-layout.md): the layout,
  what each folder holds, and the boundaries between crates.
- Design documents in [docs/design/](docs/design/):
  [data plane](docs/design/data-plane-demo.md),
  [parallel precompute](docs/design/parallel-precompute.md),
  [tiered view storage](docs/design/tiered-view-storage.md),
  [collector sketch ingest](docs/design/collector-sketch-ingest.md),
  [demo plan](docs/design/demo-plan.md).

## Development

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
scripts/public-api.sh            # check each library crate's public API snapshot
scripts/public-api.sh --update   # rewrite the snapshots after an API change
```

`scripts/public-api.sh --install` installs the pinned nightly toolchain
and `cargo-public-api` it needs. The Planner revision is pinned in
`Cargo.toml`, with `asap_sketchlib` and the collector contract at the same
Planner revision; see [scripts/ci/README.md](scripts/ci/README.md).
