# Running the backend

This document is for operators. It covers planning a workload with the
`planner` executable (package `asapdb-cli`), serving the plan with the
`data_plane` executable (package `asapdb-server`), and their flags for
ingest, queries, forwarding and planning inputs. How the data plane
executes a plan is in [execution.md](execution.md).

```sh
# Plan the planner-layering Example 1 with this backend's capabilities.
cargo run -p asapdb-cli -- \
  --workload docs/examples/planner-layering-example1.json --out plan.json --report report.json

# Serve Remote Write on /api/v1/write and the query API on /api/v1/query[_range].
cargo run -p asapdb-server -- --plan plan.json \
  --workload docs/examples/planner-layering-example1.json --prometheus-url http://localhost:9090
```

`--workload` gives the data plane the workload the plan was planned from
(refused unless its queries are the plan's). A sample of a metric (or SQL
table) the plan reads whose value breaks the sign the workload declares for
it (`column_signs`, e.g. `{"value": "non_negative"}` for a latency, or the
metric typed `counter`) is refused, since the plan's accuracy guarantees
rely on that sign (a DDSketch's relative error holds for values of one
sign). Remote Write and `/api/v1/import` answer 400 naming the first such
sample, having ingested the request's other samples: a partial write, as
Remote Write 2.0 allows (a Remote Write 1.0 receiver such as Prometheus
rolls the whole request back on a 400); senders do not retry it. In
forward mode the raw store still receives the whole body, refused samples
included. OTLP counts them in the reply's `partial_success` (per sample: a
histogram point gives several); file ingest skips and logs them. All are
counted in `asap_samples_total{outcome="rejected_sign"}`. A histogram or
summary `_sum` or `_count` is non-negative only by the Planner's default
for a family that declares no sign, and observations may be negative: such
samples are ingested, counted in `outcome="sign_unverified"`, and the first
is logged. A counter reset, zero and NaN break no sign (a zero of the other
sign is stored as the declared sign's zero). Without `--workload`, no sign
is checked.

`deployment/Dockerfile` builds both binaries into one image
(`docker build -f deployment/Dockerfile -t asap-backend .` from the
repository root), and `deployment/docker-compose.yml` plans a workload
(`WORKLOAD`, Example 1 by default) and serves the plan on port 8088.

Besides Prometheus Remote Write, the data plane ingests VictoriaMetrics
Remote Write (the same protobuf, zstd-compressed) on `/api/v1/import` and
OTLP/HTTP metrics (protobuf, optionally gzip) on `/v1/metrics`, the routes
ASAPQuery serves them on. An OTLP data point becomes a sample of the series
named by its metric (`<name>_sum` and `<name>_count` for histograms and
summaries), labeled as Prometheus' OTLP receiver labels it by default: the
point's attributes, their names escaped (`http.method` is `http_method`),
plus `job` from the resource's `service.namespace`/`service.name` and
`instance` from its `service.instance.id`. Other resource attributes are
labels only when named by `--otlp-promote-resource-attributes a,b` (as
Prometheus' `promote_resource_attributes`); with `--collector-views`, the
file's `promote_resource_attributes` (written by `planner
--otlp-promote-resource-attributes a,b`) is used, and a data-plane flag
naming other attributes refuses to start. Scope attributes are not labels.
Sums with DELTA temporality are rejected, counted on `/metrics`
(`asap_otlp_rejected_points_total`); a point flagged "no recorded value"
gives Prometheus' stale marker, as Prometheus writes it and as Remote Write
stale markers are kept. The `ingest_otlp` crate's docs list the rules and where
they differ from Prometheus. `/api/v1/import` answers as
Remote Write does (400, 503, 500); `/v1/metrics` answers as OTLP/HTTP asks:
200 with a protobuf `ExportMetricsServiceResponse` (its `partial_success`
counting rejected points), or a `google.rpc.Status` body with 400, 415
(OTLP/JSON, not decoded), 503 or 500. `--otlp-grpc-listen 0.0.0.0:4317`
also serves OTLP over gRPC (`MetricsService/Export`, gzip accepted), each
request ingested and answered as a `/v1/metrics` body; a refusal is
`InvalidArgument`, `Unavailable` (retried by senders) or `Internal`, and a
message over the body size limit as sent `ResourceExhausted` (one that
gunzips past the decompressed limit is `InvalidArgument`, as
`/v1/metrics` answers 400). Neither
route nor the gRPC service is served in forward mode, which delivers only
Remote Write bodies to the raw store.

`--ingest-file data.csv` ingests a CSV or JSON-lines file at startup, with
the options of ASAPQuery's file ingest sources (`ingest: {type: csv}` and
`{type: json}`): `--ingest-format csv|json`, `--ingest-metric-name`,
`--ingest-value-col`, `--ingest-label-cols a,b`, `--ingest-timestamp-col`
(CSV: integer milliseconds; JSON: an integer or a `YYYY-MM-DD HH:MM:SS` UTC
time, in `--ingest-timestamp-unit seconds|millis`), and for a CSV without a
timestamp column `--ingest-start-ts-ms` and `--ingest-ts-step-ms` (row `i`
at `start + i * step`). Each row is one sample, its labels the label
columns; rows go to the engine in batches of `--ingest-batch-size`, as
Remote Write samples do. With `--ingest-file-advance-watermark` the
event-time barrier is then raised to the file's newest sample, refreshing
every window ending by then at once; use it only when the file is the
only producer, since the barrier makes later Remote Write or OTLP samples
at or before it late. A row that does not parse stops the data plane.
Not with `--raw-store-url`.

`--deployment-capabilities caps.json` replaces the default
`DeploymentCapabilities`: every summary the Planner's executor builds, raw
data kept by the data plane, and no query-time result kept across
evaluations. For example `{"raw_data_retained": false}` makes the Planner
build every input at ingestion time.

Source facts: the workload's `data_workload.sources` says what is known
about each metric, and the control plane gives it to the Planner as
written. Planning runs before ingestion, so the metric types Remote Write
metadata or OTLP points carry are not read: declare each metric's
`metric_type` (`counter`, `gauge`, `histogram`, `native_histogram`,
`summary`) as its exporter's `# TYPE` says; the Planner never infers it
from a name. A counter's samples are non-negative by definition, so its
`value` is taken as non-negative without a declaration. A gauge's sign is
unknown unless declared, per metric, in `column_signs`:

```json
"sources": {"request_latency_seconds": {
  "series_count": 3, "sample_interval": 1000,
  "metric_type": "gauge", "column_signs": {"value": "non_negative"}}}
```

Without raw data, a quantile's relative error bound holds only over values
of one sign. Declared non-negative, a ratio of quantiles such as
`quantile_over_time(0.9, m[5m]) / quantile_over_time(0.5, m[5m])` is
planned over one DDSketch both quantiles read, within the workload's
relative error; over a gauge of unknown sign it is refused, and the
refusal names `column_signs`, the declaration that would give a plan. The data
plane does not check the declaration: a negative sample of a metric
declared non-negative voids the error bound of the answers that read it.
ASAPQuery's configs (the controller's and streaming config's `metrics`)
list each metric's labels only, with no type or sign, so a workload moved
from ASAPQuery declares both here.

Collector views: the control plane's `--collector-capabilities caps.json`
(the collector's `asap-collector --print-capabilities`) with
`--emit-collector-views cv.json` writes the views the collector builds
(`--plan plan.json` reads a plan written before instead of planning
`--workload`). The data plane started with `--collector-views cv.json` does
not build those views: their states arrive on `/v1/metrics` in metrics named
`<metric>.asap_view.<node id>`, counted in `asap_collector_states_*` and
`asap_collector_view_windows_total` on `/metrics`. The data plane saves
the file in `--view-dir` once started; after a restart with another plan, states that
collectors which have not reloaded send under a changed view's old key
mark that view's windows incomplete. See docs/design/collector-sketch-ingest.md §6 and §8.

`--cost-inputs costs.json` replaces the Planner's default `CostInputs`
(Stage 3's cost model, resource speed and measured operation costs); an
omitted field keeps its default, cost model 1 with illustrative unit costs.
`--measured-operation-costs table.json` gives Stage 3 the deployment's
measured operation costs (`MeasuredOperationCosts`).
`--ignore-accuracy-guarantees` accepts every query output whatever its
accuracy guarantee, so candidates are compared on cost alone.
`--report report.json` writes Stage 3's `SelectedPlanReport`: the plan's
cost and predicted usage per node and per query. The data facts the plan
assumed are printed. The Planner returns a plan only when its executor
compiles it; otherwise the control plane fails.

SQL workloads: the control plane plans a workload whose language is
`{"sql": "clickhouse_sql"}` over the tables `--sql-tables tables.json`
names, each a stored metric's samples (`[{"name": "cpu_usage",
"time_column": "time", "label_columns": ["L1", "L2"]}]`: columns time,
`value` and the labels). The data plane serves ClickHouse's routes on
ASAPQuery's paths, `GET` and `POST /clickhouse/query` (`query` in the URL,
a form or the body; TabSeparated answers) and `GET /clickhouse/ping`. A
request is the plan's when it is a planned SQL query but for its window's
absolute time, as ASAPQuery matches SQL: the planned `... WHERE time
BETWEEN DATEADD(s, -10, NOW()) AND NOW()` answers `... BETWEEN DATEADD(s,
-10, '2025-10-01 00:00:10') AND '2025-10-01 00:00:10'` evaluated at
00:00:10. Datetime strings are read as UTC (ClickHouse and ASAPQuery read
them in the server's time zone). The plan answers in TabSeparated, label
columns by name, then the value, as ASAPQuery's ClickHouse adapter writes
them; a request for another format (`default_format`,
`X-ClickHouse-Format`) is forwarded. A planned window is the Planner's
`(T - w, T]` whether the query writes `BETWEEN` (SQL's `[T - w, T]`) or
`time >= … AND time < …` (`[T - w, T)`): a sample stamped exactly at a
window's start, or for the half-open form at its end, is counted
differently from ClickHouse.

`--clickhouse-url URL` (with `--clickhouse-database`, default `default`)
forwards every ClickHouse query the plan does not answer to that server (a
query received by `GET` is sent by `GET`, which ClickHouse runs
read-only); without it they are refused (501 with the reason, as ASAPQuery
answers a query it does not support), in forward mode too.
Elasticsearch's query routes are not served: Elasticsearch DSL is outside
v1.
Forwarded queries carry the client's credentials (`Authorization`; for
ClickHouse also `X-ClickHouse-User` and `X-ClickHouse-Key`, or `user` and
`password` in the URL), and the server's answer is returned as is
(`x-asap-execution: forwarded`). Neither flag can be used with
`--no-forward`.

`--forward-timeout-seconds` bounds each forwarded query (default 120, matching
Prometheus's default query timeout); a query that runs longer gets 502.

`--no-forward` makes every answer ASAP's: the data plane never sends a query
to Prometheus. It refuses to start with a plan that has a query it cannot
run, and answers any query the plan does not answer (not planned, a window
not stored) with a Prometheus `execution` error (422,
`x-asap-execution: refused`) whose `error` is the reason a forwarded query's
`x-asap-forward-reason` would give.
