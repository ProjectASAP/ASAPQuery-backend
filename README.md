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
PlanningWorkload (JSON) ──asapdb-cli──> plan.json (InstallablePlan) + report.json
                                            │
             samples in ──> asapdb-server ──> query answers out
```

## Quick start

### 1. Install

Build from source; the executables are `target/release/asapdb-cli` (plans a
workload) and `target/release/asapdb-server` (serves the plan):

```sh
cargo build --release -p asapdb-server -p asapdb-cli
```

Or with Docker, which plans Example 1 and serves it on port 8088:

```sh
docker compose -f deployment/docker-compose.yml up --build
```

### 2. Connect it to your data

The steps below run the bundled Example 1 workload
([docs/examples/planner-layering-example1.json](docs/examples/planner-layering-example1.json):
two PromQL queries over `http_requests_total`, evaluated every 10 s).
Writing your own workload will be covered in a forthcoming guide.

```sh
# (a) Plan the workload once.
target/release/asapdb-cli \
  --workload docs/examples/planner-layering-example1.json --out plan.json

# (b) Serve the plan on 0.0.0.0:8088. Queries the plan does not cover are
# forwarded to --prometheus-url.
target/release/asapdb-server --plan plan.json \
  --workload docs/examples/planner-layering-example1.json \
  --prometheus-url http://localhost:9090
```

(c) Send data in any of these ways:

- Prometheus Remote Write: add `remote_write: [{url: http://localhost:8088/api/v1/write}]` to `prometheus.yml`.
- OTLP/HTTP metrics to `/v1/metrics`; OTLP/gRPC with `--otlp-grpc-listen 0.0.0.0:4317`.
- VictoriaMetrics Remote Write to `/api/v1/import`.
- A CSV or JSON-lines file at startup with `--ingest-file data.csv`.

To try it without a data source, `cargo run --release -p examples --example
remote_write_load -- 127.0.0.1:8088 http_requests_total 0 20 1 35
$(($(date +%s) * 1000)) 1` sends 35 s of samples for 20 series.

### 3. Run your first query

```sh
# An instant query from Example 1.
curl -sG http://localhost:8088/api/v1/query \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))'

# A range query over the last minute, one step every 10 s (Example 1's plan
# keeps about a minute of history; plan longer ranges with the workload's
# range_evaluation, see docs/execution.md).
curl -sG http://localhost:8088/api/v1/query_range \
  --data-urlencode 'query=sum by (job) (rate(http_requests_total[1m]))' \
  --data-urlencode "start=$(($(date +%s) - 60))" \
  --data-urlencode "end=$(date +%s)" --data-urlencode 'step=10'

# The backend's own measurements, in the Prometheus text format.
curl -s http://localhost:8088/metrics
```

A query the plan answers carries the header `x-asap-execution: plan`; a
forwarded one carries `x-asap-execution: forwarded`. To use it from
Grafana, add `http://localhost:8088` as a Prometheus data source.

Every flag of both executables is described in
[docs/running.md](docs/running.md) and in their `--help`.

## Architecture

| Crate | Role |
|---|---|
| `bins/asapdb-cli` | `asapdb-cli` executable: workload → plan file and collector views file |
| `bins/asapdb-server` | `asapdb-server` executable: flags, wiring, plan install, status, barrier and `/metrics` routes |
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

- [docs/running.md](docs/running.md): every flag, ingest protocols, source facts, collector views, SQL workloads, forwarding.
- [docs/execution.md](docs/execution.md): how the data plane stores data, ingests, answers queries, measures itself and persists views.
- [docs/design/repo-layout.md](docs/design/repo-layout.md): what each folder holds and the boundaries between crates.
- [docs/design/](docs/design/): design documents for the data plane, parallel precompute, tiered view storage and collector sketch ingest.

## Development

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
ulimit -n 65536   # the end-to-end tests open more files than the common default of 1024
cargo test --workspace --locked
scripts/public-api.sh            # check each library crate's public API snapshot
scripts/public-api.sh --update   # rewrite the snapshots after an API change
```

`scripts/public-api.sh --install` installs the pinned nightly toolchain
and `cargo-public-api` it needs. The Planner revision is pinned in
`Cargo.toml`, with `asap_sketchlib` and the collector contract at the same
Planner revision; see [scripts/ci/README.md](scripts/ci/README.md).
