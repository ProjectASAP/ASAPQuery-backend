# Run the ASAP vs VictoriaMetrics demo

The demo runs ASAP and VictoriaMetrics side by side on one machine, with
the same samples, the same queries and the same CPU, memory and disk
limits, and shows on a Grafana dashboard what each system costs and how
fast and how accurately it answers. ASAP answers from views that a plan
from ASAPPlanner builds at ingestion; VictoriaMetrics computes each query
from its stored samples. A third system, VictoriaMetrics (memory disk),
keeps its data in memory, so the dashboard also shows whether
VictoriaMetrics is slow because of its disk.

The small-scale run of section 4 takes about 30 minutes, most of it
building, and needs 2 cores per system. After 10 minutes of data it gave:

| System | CPU, core-s | Memory | Disk written | Latency p50, all queries | Largest error against the reference |
| --- | --- | --- | --- | --- | --- |
| ASAP | 38 | 66 MiB | 6.2 MiB | 31 ms | 0.25% |
| VictoriaMetrics | 163 | 261 MiB | 99 MiB | 217 ms | 2.8% |
| VictoriaMetrics (memory disk) | 162 | 168 MiB, of it 30 MiB data in memory | 0 | 209 ms | 2.8% |

The guide has two parts. Part 1 (section 3) teaches ASAPPlanner on a small
example of four queries: how to write its input files, how to run it, and
how to read the plan it picks. Part 2 (sections 4 to 6) runs the demo.

1. [What the demo compares, and how it works](#1-what-the-demo-compares-and-how-it-works)
2. [Set up](#2-set-up)
3. [Part 1: plan four queries with ASAPPlanner](#3-part-1-plan-four-queries-with-asapplanner)
4. [Part 2: run the demo at small scale](#4-part-2-run-the-demo-at-small-scale)
5. [Run the demo at full scale](#5-run-the-demo-at-full-scale)
6. [Read the results](#6-read-the-results)
7. [Reference](#7-reference): settings, files, ports, troubleshooting, versions

## 1. What the demo compares, and how it works

Every system gets the same samples from a separate feeder and the same
queries from the same simulated users. Every figure, table and panel lists
the systems in the order below, ASAP first.

| System | What runs |
| --- | --- |
| ASAP | the data plane of ASAPQuery-backend (`data_plane --no-forward`), executing a plan that ASAPPlanner computed once, offline |
| VictoriaMetrics | VictoriaMetrics single-node v1.156.0, default settings, no stream aggregation, data on disk |
| VictoriaMetrics (memory disk) | the same binary, flags and limits, with its data directory on a tmpfs: a file system held in memory, whose pages count in the memory of VictoriaMetrics |

Two more processes check the answers. The *reference VictoriaMetrics* gets
the same samples and no query load, so it keeps up; its answers are the
truth for the accuracy panels. With `EXACT=1`, Prometheus 3.5 also runs, as
the exact reference of the `compare` command (6.2). The demo reports the
planning time and memory once, apart from the cost of the systems, because
planning runs once, offline.

The demo with recording rules (ASAP and VictoriaMetrics each evaluating the
queries as vmalert recording rules) is not in ASAPQuery-backend yet, and
the guide does not cover it.

### 1.1 ASAPPlanner and the data plane

ASAPPlanner turns four inputs into a plan; the data plane runs the plan on
the incoming samples and answers the queries:

```mermaid
flowchart TB
  subgraph input["ASAPPlanner input"]
    qw["Query workload<br/>query, demand, range_evaluation,<br/>requirements: accuracy, max_latency_ms;<br/>predictability"]
    dw["Data workload<br/>arrival: rows_per_second;<br/>per source: series_count,<br/>sample_interval, metric_type,<br/>column_signs, column_magnitudes"]
    dc["Deployment capabilities<br/>supported_summaries,<br/>raw_data_retained,<br/>query_time_results_retained,<br/>final_query_results_cached"]
    ci["Cost inputs<br/>cost model 1: weighted resource cost<br/>cost model 3: limits + objective"]
  end

  subgraph planner["ASAPPlanner"]
    s0["Query pattern analysis<br/>Stage 0: frontends parse the queries<br/>into one logical DAG"]
    s1["Plan candidate generation<br/>Stage 1: memo groups, Pass 1 candidates,<br/>Pass 2 sharing and pruning"]
    s2["Stage 2: timing and lifetime<br/>(ingestion or query time, kept or not)"]
    s3["Optimal plan selection<br/>Stage 3: one candidate per group,<br/>lowest cost (MILP)"]
    s0 --> s1 --> s2 --> s3
  end

  plan["plan.json: InstallablePlan<br/>report.json: SelectedPlanReport"]

  subgraph dp["ASAP data plane"]
    pre["Precompute engine<br/>views at ingestion"]
    store["Materialized view storage"]
    qe["Query engine"]
    pre --> store --> qe
  end

  input --> planner --> plan --> dp
  data["Remote Write samples"] --> pre
  qe -- "queries answered: the query workload" --> qw
```

A *view* (materialized view) is a result the plan builds at ingestion, for
example a sketch per series and per 1 min window, and keeps for later
queries. A query then merges views instead of reading raw samples.

### 1.2 The demo's processes

`eval/demo/run_live_demo.sh start` runs every process below on one machine:

```mermaid
flowchart LR
  subgraph offline["Offline, once"]
    wl["workload manifest<br/>eval/workloads/demo48"] --> planner["ASAPPlanner<br/>(prepare.py)"]
    planner --> plan["plan.json"]
  end

  subgraph feed["Feeders (AUX_CPUS)"]
    fa["paced_feeder × FEEDER_SHARDS"]
    fv["paced_feeder × FEEDER_SHARDS"]
    ft["paced_feeder × FEEDER_SHARDS"]
    fr["paced_feeder"]
  end

  subgraph systems["Systems under test (one cgroup each with LIMITS=1)"]
    asap["ASAP data plane<br/>data_plane --no-forward"]
    vm["VictoriaMetrics<br/>data on disk"]
    vmt["VictoriaMetrics (memory disk)<br/>data on tmpfs, VM_TMPFS=1"]
  end

  ref["reference VictoriaMetrics<br/>no query load"]
  prom["Prometheus 3.5<br/>exact, EXACT=1"]

  plan -- "installed at start" --> asap
  fa -- "Remote Write" --> asap
  fv -- "Remote Write" --> vm
  ft -- "Remote Write" --> vmt
  fr -- "Remote Write" --> ref

  load["query_load.py<br/>simulated users"] -- "PromQL" --> asap & vm & vmt
  acc["accuracy.py"] -- "same queries" --> asap & vm & vmt & ref

  subgraph mon["Monitoring"]
    proxy["proxy.py<br/>one per system, logs requests"]
    mp["Prometheus :19090"]
    exp["ingest / limits / node /<br/>process exporters"]
    graf["Grafana :13000<br/>dashboard asap-demo"]
  end

  graf --> proxy --> asap & vm & vmt
  acc -- "error per query (textfile)" --> exp
  mp -- "scrape" --> exp & load & asap & vm & vmt
  graf -- "cost, latency, error panels" --> mp
```

Every feeder of every system uses the same seed and start time, so all
systems receive identical samples.

### 1.3 Inside the ASAP data plane

The ASAP data plane runs four stages, each on a separate thread pool, and
turns the stream into the views the plan asks for. A *refresh group* is the
set of views with one window width and phase; the precompute stage refreshes
a group when its window closes. Queries read only the views, never the raw
samples:

```mermaid
flowchart LR
  rw["Remote Write"] --> ingest["1 Ingest<br/>shards by series hash,<br/>watermark"]
  ingest -- "window closes" --> pre["2 Precompute<br/>per refresh group:<br/>sketches, exact aggregates;<br/>wider windows merged from narrower"]
  pre --> store["3 View store<br/>new windows in memory,<br/>older ones in files read by mmap"]
  store --> q["4 Queries<br/>plan's query-time part,<br/>result cache"]
  q --> api["HTTP query API"]
  plan["plan.json"] -. "install: ingestion-time views<br/>and query-time roots" .-> pre & q
```

## 2. Set up

### 2.1 Prerequisites

| Need | Version or size |
| --- | --- |
| Linux | x86-64; the pinned VictoriaMetrics, Prometheus and Grafana downloads are `linux-amd64` |
| Rust | stable; neither repository pins a toolchain (no `rust-toolchain` file). The steps were checked with rustc 1.98.1 |
| C toolchain | `build-essential`, `cmake` and `libclang-dev`: ASAPPlanner builds the HiGHS solver |
| Python | Python 3; the scripts use the standard library only |
| `sudo -n` | for the enforced limits (`LIMITS=1`: cgroups and fixed-size file systems) and for the tmpfs of VictoriaMetrics (memory disk) |
| Docker and Docker Compose | optional: `deployment/monitoring/docker-compose.yml` runs the monitoring stack; `deployment/monitoring/run_binaries.sh` runs the same stack without Docker |
| Disk | about 15 GB for the checkouts and builds; at full scale up to 200 GB of data per system (`LIMIT_DISK_BYTES`) |
| CPU and memory | small scale: 2 cores and a few GiB per system; full scale: one machine with 56 hardware threads and 251 GB of memory |

On Ubuntu or Debian:

```sh
sudo apt-get install build-essential cmake libclang-dev python3 git curl
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable
```

### 2.2 Find the pinned revisions

The backend pins three ASAPPlanner crates (`asap-planner`, `asap-executor`
and `asap-types`) at one git revision, and `asap_sketchlib` at the revision
that ASAPPlanner's executor uses. Read the pins from the backend's
`Cargo.toml`:

```sh
git clone https://github.com/ProjectASAP/ASAPQuery-backend
cd ASAPQuery-backend
grep -E '^(asap-planner|asap-executor|asap-types|asap_sketchlib) ' Cargo.toml
```

```text
asap-planner = { git = "https://github.com/ProjectASAP/ASAPPlanner", rev = "566b35ca771e2283b1e93385105cd0401a9a67e6" }
asap-executor = { git = "https://github.com/ProjectASAP/ASAPPlanner", rev = "566b35ca771e2283b1e93385105cd0401a9a67e6" }
asap-types = { git = "https://github.com/ProjectASAP/ASAPPlanner", rev = "566b35ca771e2283b1e93385105cd0401a9a67e6" }
asap_sketchlib = { git = "https://github.com/ProjectASAP/asap_sketchlib", rev = "d050037bb127d425cb4160ea9b5960856ef3188c" }
```

Check two things before you build:

- The three ASAPPlanner lines name the same revision, and `Cargo.lock`
  resolves to the same revision:
  `grep -A2 'name = "asap-planner"' Cargo.lock`.
- The `asap_sketchlib` revision equals the one in ASAPPlanner's `Cargo.toml`
  at the pinned revision (the executor uses the workspace pin):
  `git -C ASAPPlanner show 566b35ca7:Cargo.toml | grep asap_sketchlib`,
  once you have cloned ASAPPlanner in 2.3.

The commands of the guide use the revisions above. If the pins in your
checkout differ, use yours.

### 2.3 Build the ASAPPlanner command line tool

`asap_planner` runs ASAPPlanner's planning stages on a workload, prints what
each stage produced, and writes the selected plan. Clone ASAPPlanner next to
ASAPQuery-backend:

```sh
git clone https://github.com/ProjectASAP/ASAPPlanner
git -C ASAPPlanner checkout 566b35ca771e2283b1e93385105cd0401a9a67e6
(cd ASAPPlanner && cargo build --release -p asap-planner-cli --bin asap_planner)
export ASAP_PLANNER_DIR=$PWD/ASAPPlanner ASAP_PLANNER=$PWD/ASAPPlanner/target/release/asap_planner
```

The build takes a few minutes. ASAPPlanner's
[user guide](https://github.com/ProjectASAP/ASAPPlanner/blob/main/docs/user_guide_docs/asap-planner.md)
describes every option.

### 2.4 Build the data plane, the feeder and the third-party binaries

The demo scripts run from the backend's `eval/` directory, called
`$ASAPQ_BENCH`. `$BIN_DIR` holds every binary the demo starts.

```sh
cd ASAPQuery-backend
export ASAPQ_BENCH=$PWD/eval BIN_DIR=$HOME/asap-demo-bin
ln -sfn .. "$ASAPQ_BENCH/backend"
git clone https://github.com/ProjectASAP/ASAPQuery "$ASAPQ_BENCH/ASAPQuery"
git -C "$ASAPQ_BENCH/ASAPQuery" checkout 5f0f00abf31e40a21ebc87a40ba0449796c63b06
cd "$ASAPQ_BENCH"
scripts/fetch_binaries.sh   # VictoriaMetrics, Prometheus, exporters, Grafana, each checked by sha256
scripts/build.sh            # paced_feeder, data_plane and control_plane into $BIN_DIR
```

- `paced_feeder`, ASAPQuery's load generator, sends the samples in real time
  by Prometheus Remote Write. `scripts/build.sh` first applies
  `campaign/paced-feeder-realistic.diff` (explicit label values, Zipf
  values, counters with resets, cumulative histograms), which applies to
  ASAPQuery commit `5f0f00ab` only; the script stops on any other commit.
- `control_plane` plans a workload with the pinned ASAPPlanner and the
  backend's deployment capabilities; `data_plane` installs a plan and serves
  Remote Write and the Prometheus query API.
## 3. Part 1: plan four queries with ASAPPlanner

Part 1 plans a small example with `asap_planner`, so that every output fits
on a page. The demo's plan (section 4) comes from the same planner and reads
the same way.

### 3.1 The example

`request_latency_seconds` is a gauge with 40,000 series: 4 regions × 20
services × 500 endpoints, and 2,000 instances, each sampled every 15 s. Four
dashboard queries run every minute and accept a 5% relative error:

```text
q1: max by (region, service) (quantile_over_time(0.99, request_latency_seconds[1h]))
q2: quantile by (region, service) (0.99, request_latency_seconds)
q3: max by (region) (quantile_over_time(0.99, request_latency_seconds[1h]))
q4: topk(5, sum by (endpoint) (sum_over_time(request_latency_seconds[1h])))
```

`q1` aggregates over time per series (the p99 of the last hour), then over
labels. `q2` aggregates over labels only, at one instant. `q3` is `q1` with
coarser labels. `q4` sums each series over the hour, sums the series per
endpoint, and keeps the top 5.

### 3.2 Write the three input files

The example's input files are in
[`docs/guides/planner-example/`](planner-example/). The planner reads JSON
and refuses an unknown field, so a typo fails instead of being ignored:
`unknown field `requirment`, expected one of `query`, `demand`,
`requirements`, `predictability`, `range_evaluation``.

**`workload.json`** is a `PlanningWorkload`: the queries and the data.
`query_workload` has `language` (`promql`) and one entry per query in
`repeating_queries`:

```json
{
  "query": "max by (region, service) (quantile_over_time(0.99, request_latency_seconds[1h]))",
  "demand": {"fixed_interval_at": {"interval": 60000, "evaluation_phase": 0}},
  "requirements": {
    "accuracy": {"accuracy_metric": "relative", "max_error": 0.05,
                 "failure_probability": 0.01, "accuracy_scope": "whole_result"},
    "max_latency_ms": 5000.0},
  "predictability": {"predictable": {"known_at": null}}
}
```

| Field | Meaning | Example value |
| --- | --- | --- |
| `query` | the query text, in the workload's `language` | `q1` above |
| `demand` | how often the query runs: `fixed_interval_at` (an interval and a phase, in ms), `scheduled` (a list of times) or `estimated_rate` | every 60 s |
| `range_evaluation` | a range query's `step_ms` and `span_ms`; left out for an instant query | left out |
| `requirements.accuracy` | the error the answer may have: `max_error` (ε), `failure_probability` (δ), `accuracy_metric` (`relative`, `rank` or `absolute`; left out, any metric) and `accuracy_scope` (`whole_result`, the default, or `per_value`). Left out entirely, the query must be exact. | relative, ε = 5%, δ = 1% |
| `requirements.max_latency_ms` | a bound on one evaluation's latency; only cost model 3 with `lowest_mean_latency` enforces it (3.3) | 5,000 ms for `q1`, `null` for the others |
| `predictability` | whether the query is known ahead of time: `{"predictable": {...}}`, `"ad_hoc"` or `"unknown"`; only a predictable query gets views built at ingestion | predictable |

`data_workload` says how data arrives and states facts about each source:

```json
"data_workload": {
  "arrival": {"ingesting": {"rows_per_second": 2666.7}},
  "sources": {"request_latency_seconds": {
    "series_count": 40000, "metric_type": "gauge", "sample_interval": 15000,
    "column_signs": {"value": "non_negative"},
    "column_magnitudes": {"value": {"min_abs": 0.0001, "max_abs": 60.0}},
    "distinct_values_per_label": {"region": 4, "service": 20, "endpoint": 500, "instance": 2000}}}}
```

| Field | Meaning |
| --- | --- |
| `arrival` | `{"ingesting": {"rows_per_second": ...}}` (data keeps arriving; 40,000 series every 15 s is 2,667 rows/s), `"at_rest"` (already stored, so nothing is built at ingestion) or `{"mixed": ...}` |
| `series_count` | number of series |
| `metric_type` | `gauge`, `counter`, `histogram` or `summary` |
| `sample_interval` | time between two samples of a series, in milliseconds |
| `column_signs` | the sign of the values; DDSketch needs `non_negative` on a gauge |
| `column_magnitudes` | the smallest and largest absolute value, which size a DDSketch |
| `distinct_values_per_label` | distinct values of each label, which size groups and states |

Other facts (`distinct_values_per_label_set`, `max_distinct_per_evaluation`,
`stream_norms`, `rows_held`) are optional.

**`deployment-capabilities.json`** says what the runtime can build and keep:

```json
{
  "supported_summaries": [
    {"summary_type": "DDSketch", "readouts": ["Quantile"]},
    {"summary_type": "KLL", "readouts": ["Quantile"]},
    {"summary_type": "CountMinSketch", "readouts": ["ItemFrequency", "Total"]},
    {"summary_type": "HLL", "readouts": ["Distinct"]}
  ],
  "raw_data_retained": true,
  "query_time_results_retained": false,
  "counter_semantics": {"reset_handling": true, "extrapolation": true},
  "excluded_candidates": []
}
```

| Field | Meaning |
| --- | --- |
| `supported_summaries` | the sketch types the runtime builds, with the statistics it reads from them; left out, every type ASAPPlanner's executor builds |
| `raw_data_retained` | whether queries may read raw samples at query time |
| `query_time_results_retained` | whether a query-time result may be kept for later evaluations |
| `final_query_results_cached` | whether the runtime caches each query's answer per evaluation time (default `false`) |
| `counter_semantics` | whether counter resets and extrapolation (`rate`, `increase`) are supported |
| `state_not_mergeable_across_windows`, `excluded_candidates` | summaries or candidates the deployment rules out |

**`cost-inputs.json`** chooses the cost model and its unit costs (3.3). The
example uses cost model 1 with prices per resource, plus the measured cost
of 43 operators:

```json
{
  "cost_model": {
    "usage_over_time": {
      "cost_per_cpu_op": 1.1243999999999999e-14,
      "cost_per_disk_byte_second": 2.8684735298156736e-17,
      "cost_per_memory_byte_second": 1.150183379650116e-15,
      "cost_per_provisioned_cpu_core_second": 0.0,
      "cost_per_provisioned_memory_byte_second": 0.0,
      "cost_per_scanned_byte": 1.1243999999999999e-15
    }
  },
  "measured_operation_costs": {
    "ns_per_evaluation": 0.0,
    "operators": [
      {"operator": "Aggregate", "phase": "query_time", "measure": "avg", "ns_per_unit": 2378.6391, ...},
      ... 43 entries ...
    ]
  }
}
```

The prices are the dollar prices of a cloud container service, from
ASAPPlanner's ready-made cost inputs in `tools/dag-viewer/cost-inputs/`; the
measured operators come from the measured cost inputs in the same
directory. Without `--cost-inputs`, the planner uses cost model 1 with
illustrative unit costs.

### 3.3 Cost models

The cost model decides which plan is best. Every model first keeps only the
plans that meet every query's accuracy target and that the deployment can
run.

- **Cost model 1** (`usage_over_time`) adds up what each plan node uses,
  priced by the unit costs, and picks the cheapest plan:

  ```text
  cost per second of node v = (cpu_ops(v) × cost_per_cpu_op
                               + scanned_bytes(v) × cost_per_scanned_byte) × executions_per_second(v)
                              + average_memory_bytes(v) × cost_per_memory_byte_second
                              + disk_bytes(v) × cost_per_disk_byte_second

  minimize   the sum over the plan's nodes; a node that several queries read is paid once
  ```

  A node with an entry in `measured_operation_costs` gets its CPU cost from
  the measurement instead of the formula. A higher memory price makes the
  planner prefer smaller sketches or query-time work; a higher CPU price
  makes it precompute more at ingestion.
- **Cost model 3** (`cluster_capacity`) has no prices: `memory_bytes`,
  `disk_bytes` and `cpu_cores` are hard limits, and `objective` picks among
  the plans that fit. With `"objective": "lowest_mean_latency"`, the planner
  picks the plan with the lowest frequency-weighted mean query latency, and
  each query's `max_latency_ms` is a limit too:

  ```json
  {"cost_model": {"cluster_capacity": {"memory_bytes": 68719476736, "disk_bytes": 214748364800,
                                       "cpu_cores": null, "objective": "lowest_mean_latency"}}}
  ```

At the pinned revision, Stage 3 selects plans for cost model 1 and for cost
model 3 with `lowest_mean_latency` only. Cost model 2
(`provisioned_capacity`, prices on peak usage) and the objectives
`lowest_latency` and `least_memory` stop with `the selection MILP does not
support cost model 2 and cost model 3's lowest_latency and least_memory`.

### 3.4 Run ASAPPlanner

From the root of ASAPQuery-backend:

```sh
E=docs/guides/planner-example
mkdir -p ~/planner-out
"$ASAP_PLANNER" --workload $E/workload.json --deployment-capabilities $E/deployment-capabilities.json \
  --cost-inputs $E/cost-inputs.json --run-until stage3 \
  --out ~/planner-out/stages.txt --plan-file ~/planner-out/plan.json --report-file ~/planner-out/report.json
```

The run takes less than a second and writes three files:

| File | Holds |
| --- | --- |
| `stages.txt` | what each planning stage produced, as text (`--format text`, the default) |
| `plan.json` | the selected plan, an `InstallablePlan`: what a runtime installs |
| `report.json` | the plan's predicted cost and resource use (`SelectedPlanReport`) |

### 3.5 How the planner searches: memo groups

ASAPPlanner finds the plan in four stages, and `stages.txt` has one section
per stage:

1. **Stage 0** parses the queries into one logical DAG.
2. **Stage 1** turns the DAG into a *memo*. A *memo group* is one logical
   result, for example "the p99 of each series over the last hour". Equal
   subexpressions of different queries map to one group, so queries share
   work. The group holds *candidates*: the alternative ways to compute its
   result. Pass 1 adds candidates per group (exact, and each sketch with
   each parameter θ). Pass 2 adds windowed and rolled-up candidates, shares
   groups across queries, and prunes candidates that cannot meet a query's
   requirement.
3. **Stage 2** sets each candidate's timing (at ingestion or at query time)
   and lifetime (kept across evaluations as a view, kept within one
   evaluation, or not kept).
4. **Stage 3** picks one candidate per needed group, with the lowest cost,
   by solving a mixed-integer linear program (MILP).

The Pass 2 section shows the groups of `q1` and `q3` (trimmed):

```text
G2:   Aggregate quantile(q=0.99)          <- G1     used by G3, G19 · reached by q1, q3 · every 60000 ms
    [0]  Pass1      Aggregate quantile(q=0.99) <- G1  exact
    [1]  Pass1    pruned  Project <- G16  exact
    [2]  Pass1      Project <- G18  exact
G16:  SummaryEstimate Quantile(q=0.99)    <- G15    used by G2 · reached by q1, q3
    [0]  Pass1    pruned  SummaryEstimate Quantile(q=0.99) <- G15  exact
G17:  SummaryAgg DDSketch                 <- G1     used by G18 · reached by q1, q3
        θ: alpha ∈ {0.001..0.1} (7 values)
        7 candidates: 6 pruned (AboveReaderThreshold 5, BelowRequiredAccuracy 1), 1 kept
    [1]  Pass1      SummaryAgg DDSketch <- G1  θ=DDSketch(alpha=0.05)
    [7]  MultiLevelWindows  new    SummaryMerge <- G35  θ=DDSketch(alpha=0.05)
    [8]  MultiLevelWindows  new    SummaryMerge <- G37  θ=DDSketch(alpha=0.05)
    [9]  TumblingWindows  new    SummaryMerge <- G38  θ=DDSketch(alpha=0.05)
G19:  SummaryAgg ExactAggregate(Max)      <- G2     used by G3, G28 · reached by q1, q3
    [0]  Pass1      SummaryAgg ExactAggregate(Max) <- G2  exact
G28:  SummaryAgg ExactAggregate(Max)      <- G8     used by G9 · reached by q3
    [0]  Pass1      SummaryAgg ExactAggregate(Max) <- G8  exact
    [1]  Rollup  new    SummaryMerge <- G19  exact
```

- `G2`, the per-series p99 over 1 h, is one group for both `q1` and `q3`.
  It has three candidates: the exact quantile over raw samples (`[0]`), a
  KLL sketch read through `G16` (`[1]`), and a DDSketch read through `G18`
  (`[2]`). Pass 2 pruned the KLL path (`MetricRule`): KLL bounds the rank
  of the answer, and the queries ask for a relative error.
- `G17`, the DDSketch, kept α = 0.05 only: a larger α misses the 5% target
  (`BelowRequiredAccuracy`), and a smaller α costs more than any reader
  needs (`AboveReaderThreshold`). Its candidates build one sketch over the
  hour (`[1]`) or merge 1 min, 5 min and 15 min windows (`[7]`, `[8]`,
  `[9]`).
- `G28`, the max per region of `q3`, can be computed from scratch (`[0]`) or
  rolled up from `G19`, the max per (region, service) of `q1` (`[1]`,
  added by Pass 2).

### 3.6 The chosen plan, and why

The Stage 3 section is the selected plan, one line per plan node:

```text
selection MILP: 416 variables, 615 constraints, 1 ms building, 277 ms solving (1 solve), objective 4.272936e-6/s
n0:    C0 = G0[0] (QueryTime, None)                               Scan
n1:    C14 = G4[0] (QueryTime, None)                              TimeRange 15s  <- n0
n2:    C65 = G22[1] (QueryTime, OneEvaluation(Memory))            SummaryAgg DDSketch  θ=DDSketch(alpha=0.05)  <- n1
n3:    C66 = G23[0] (QueryTime, None)                             SummaryEstimate Quantile(q=0.99)  <- n2
n4:    C18 = G5[2] (QueryTime, None)                              Project  <- n3
n5:    C2 = G0[0] (IngestionTime, None)                           Scan
n6:    C96 = G31[0] (IngestionTime, AcrossEvaluations(Memory))    SummaryTumblingWindowChain DDSketch tumbling_window_width_ms=60000  θ=DDSketch(alpha=0.05)  <- n5
n7:    C103 = G34[0] (IngestionTime, AcrossEvaluations(Memory))   SummaryMergeWindows tumbling_window_width_ms=300000  θ=DDSketch(alpha=0.05)  <- n6
n8:    C106 = G36[0] (IngestionTime, AcrossEvaluations(Memory))   SummaryMergeWindows tumbling_window_width_ms=900000  θ=DDSketch(alpha=0.05)  <- n7
n9:    C107 = G37[0] (QueryTime, None)                            TimeRangeCover 3600s  θ=DDSketch(alpha=0.05)  <- n8, n7, n6
n10:   C57 = G17[8] (QueryTime, OneEvaluation(Memory))            SummaryMerge  θ=DDSketch(alpha=0.05)  <- n9
n11:   C60 = G18[0] (QueryTime, None)                             SummaryEstimate Quantile(q=0.99)  <- n10
n12:   C8 = G2[2] (QueryTime, None)                               Project  <- n11
n13:   C63 = G19[0] (QueryTime, OneEvaluation(Memory))            SummaryAgg ExactAggregate(Max)  <- n12
n14:   C81 = G28[1] (QueryTime, OneEvaluation(Memory))            SummaryMerge  <- n13
n15:   C32 = G9[1] (QueryTime, None)                              FinalizeExactAccumulator  <- n14
n16:   C12 = G3[1] (QueryTime, None)                              FinalizeExactAccumulator  <- n13
n17:   C38 = G10[0] (IngestionTime, None)                         Scan
n18:   C102 = G33[0] (IngestionTime, AcrossEvaluations(Memory))   SummaryTumblingWindowChain ExactAggregate(Sum) tumbling_window_width_ms=60000  <- n17
n19:   C119 = G44[0] (IngestionTime, AcrossEvaluations(Memory))   SummaryMergeWindows tumbling_window_width_ms=300000  <- n18
n20:   C122 = G46[0] (IngestionTime, AcrossEvaluations(Memory))   SummaryMergeWindows tumbling_window_width_ms=900000  <- n19
n21:   C123 = G47[0] (QueryTime, None)                            TimeRangeCover 3600s  <- n20, n19, n18
n22:   C87 = G29[2] (QueryTime, OneEvaluation(Memory))            SummaryMerge  <- n21
n23:   C44 = G12[1] (QueryTime, None)                             FinalizeExactAccumulator  <- n22
n24:   C91 = G30[0] (QueryTime, OneEvaluation(Memory))            SummaryAgg ExactAggregate(Sum)  <- n23
n25:   C48 = G13[1] (QueryTime, None)                             FinalizeExactAccumulator  <- n24
n26:   C51 = G14[0] (QueryTime, OneEvaluation(Memory))            Aggregate top_k(k=5)  <- n25
roots: [n16, n4, n15, n26]
cost_per_second: 9.672377e-7
materialized views (6):
accepted accuracy:
    q1: accepted relative (DDSketch)
    q2: accepted relative (DDSketch)
    q3: accepted relative (DDSketch)
    q4: accepted exact
```

Each line `n<k>` is one plan node: the candidate it runs
(`C<n> = G<group>[<candidate>]`), *when* it runs (`IngestionTime`: as
samples arrive; `QueryTime`: when a query runs), *how long* its result is
kept (`AcrossEvaluations`: a view; `OneEvaluation`: shared within one
evaluation; `None`: not kept), the operator, the sketch parameter `θ`, and
after `<-` the nodes it reads. `roots` gives the node that answers each
query. `accepted accuracy` gives the kind of error each answer may have.

The plan, query by query:

- **`q1`: a sketch at ingestion.** `q1` needs the p99 of each series over the
  last hour: 240 samples × 40,000 series per evaluation. The plan builds a
  DDSketch per series (α = 0.05, the largest α within 5% relative error) in
  1 min windows at ingestion (`n6`), merges them into 5 min and 15 min
  windows (`n7`, `n8`), and at query time covers the hour with the fewest
  windows of the three widths (`n9`) and merges them (`n10`). The max by
  (region, service) then runs exactly at query time (`n13`).
- **`q2`: a sketch at query time.** `q2` reads only the latest 15 s of each
  series, so nothing is worth precomputing. The plan builds a DDSketch per
  (region, service) at query time (`n0` to `n4`).
- **`q3`: shares `q1`.** `q3` gets no separate views or query path. It
  reads `q1`'s max per (region, service) (`n13`, kept within the evaluation)
  and rolls the 80 groups up to 4 regions (`n14`).
- **`q4`: exact running sums.** Sums merge exactly, so no sketch is needed:
  the plan keeps a per-series sum in 1 min windows at ingestion, merged into
  5 min and 15 min windows (`n18` to `n20`). At query time it covers the
  hour, sums the series per endpoint and keeps the top 5. The answer is
  exact.

The cost inputs drive the choice. With the same prices but without the
measured operator costs, the planner keeps `q1`, `q3` and `q4` exact,
scanning 1 h of raw samples at query time, and only `q2` uses a DDSketch.
At the pinned revision, the `objective` that the `selection MILP` line
prints differs from the plan's `cost_per_second` when measured operator
costs are given (4.27e-6 against 9.67e-7 here); the report's
`cost_per_second` is the plan's cost.

### 3.7 plan.json and report.json

`plan.json` is what the runtime installs:

| Field | Meaning | Example |
| --- | --- | --- |
| `wire_version` | the plan format version | `16` |
| `query_texts` | the query each root answers, in workload order | 4 texts |
| `dag.nodes` | each plan node: `id`, `payload` (the operator), `output_state.timing`, `lifetime`, `parameters` (θ), `output_schema`, `retention_ms` | 27 nodes |
| `dag.edges` | `producer` → `consumer`, with the data between them | 28 edges |
| `dag.roots` | the node that answers each query | `[16, 4, 15, 26]` |

Node 6, the 1 min DDSketch view that `q1` and `q3` read (trimmed):

```json
{"id": 6,
 "payload": {"ASAP": {"SummaryTumblingWindowChain": {"child": 5, "summary_type": {"Sketch": "DDSketch"},
                      "reduction": "PerEntity", "tumbling_window_width_ms": 60000}}},
 "output_state": {"timing": "ingestion_time", "primitive": "SummaryState"},
 "lifetime": {"AcrossEvaluations": "Memory"},
 "parameters": {"DDSketch": {"alpha": 0.05}},
 "retention_ms": 3600000}
```

The plan keeps 6 views (`n6`–`n8` for `q1` and `q3`, `n18`–`n20` for `q4`),
each for 1 h.

`report.json` holds the predictions the plan was chosen on:

| Field | Meaning | Example |
| --- | --- | --- |
| `cost_per_second` | the plan's cost under the cost model | 9.67 × 10⁻⁷ dollars per second |
| `predicted_usage.cpu_core_seconds_per_second` | CPU | 0.027 cores |
| `predicted_usage.average_memory_bytes`, `peak_memory_bytes` | memory | 575 MB, 664 MB |
| `predicted_usage.scanned_bytes_per_second` | raw data read | 42.7 KB/s (`q2`'s latest samples) |
| `predicted_usage.recommended_configuration` | busy time and threads per pool | 1 ingest, 1 precompute, 1 query thread |
| `predicted_usage.per_node[]` | cost, CPU, memory and bytes per window of each node | node 6 keeps 321 MB of sketches |
| `predicted_usage.per_query[]` | each query's latency: precompute queueing and execution, query execution | `q1` 1,681 ms, `q2` 78 ms, `q3` 1,681 ms, `q4` 1,250 ms |

### 3.8 Explore the plan in the Plan Viewer

ASAPPlanner's Plan Viewer, a web page in `tools/dag-viewer/`, draws every
stage of one *stage document*. `asap_planner` writes the stage document with
`--format json`:

```sh
"$ASAP_PLANNER" --workload $E/workload.json --deployment-capabilities $E/deployment-capabilities.json \
  --cost-inputs $E/cost-inputs.json --run-until stage3 --format json --out ~/planner-out/stage-document.json
mkdir -p "$ASAP_PLANNER_DIR/tools/dag-viewer/out"   # out/ is git-ignored
cp ~/planner-out/stage-document.json "$ASAP_PLANNER_DIR/tools/dag-viewer/out/example.json"
cd "$ASAP_PLANNER_DIR/tools/dag-viewer" && python3 -m http.server 8000 --bind 127.0.0.1
```

Open `http://127.0.0.1:8000/?doc=out/example.json`. In the page:

1. **Planner inputs** lists the queries, the source and the deployment
   capabilities of 3.2.
2. **highlight query** dims everything one query does not read; pick `q1`
   and then `q3` to see what they share.
3. Click the `SummaryTumblingWindowChain` node for its details: summary
   type, window, the queries that read it, its cost.
4. **Materialized views** lists the 6 views with their refresh, retention
   and readers.
5. **Memo** shows the groups of 3.5; on its last tab the selected candidates
   are green.

`python3 tools/dag-viewer/server.py` in the ASAPPlanner checkout serves the
same page with ASAPPlanner's examples; it builds a debug `asap_planner`
first.
## 4. Part 2: run the demo at small scale

Section 4 runs the whole demo with `SERIES=200`: 200 series in the largest
metrics, 2 cores per system. Every step gives its goal, its command, and
what to check. Run the steps in one shell, from `$ASAPQ_BENCH`, with the
variables of 2.3, 2.4 and 4.1 exported.

### 4.1 Plan the demo workload

**Goal:** the plan of the demo workload, *demo48*, for `SERIES=200`.

demo48 is `eval/workloads/demo48.json`: 21 PromQL queries over 14 metrics,
every series sampled at 10 Hz. `campaign/gen_demo48.py` generated it
(`python3 campaign/gen_demo48.py` writes it again). The file is a
*manifest*: it describes the data and the queries for the feeders and every
system, not for ASAPPlanner. `harness/prepare.py` turns the manifest into
the planner's input files at one scale, and plans them with `control_plane`:

```sh
export WORKLOAD=demo48 SERIES=200 PREP=$ASAPQ_BENCH/demo/live/prep-demo48-s200
cd "$ASAPQ_BENCH/harness"
FEEDER_VALUES=zipf FEEDER_SHARDS=2 python3 prepare.py --set demo --workload demo48 \
  --label0 $((SERIES / 200)) --range "" --out "$PREP"
cd "$ASAPQ_BENCH"
```

**Check:** the output ends with `"error": null` under `"joint"`, and
`$PREP/backend/plan.json` exists. The files `prepare.py` writes are listed
in 7.2. Planning takes about 2 seconds.

The demo's input files read like the example of Part 1. Three things
differ:

- `backend/workloads/joint.json` holds 19 queries; L1 and L5 run on
  VictoriaMetrics only (`stddev_over_time` and a MetricsQL-only subquery).
  Each query asks for `{"max_error": 0.05, "failure_probability": 0.3}` and
  no metric; `q05` is a range query
  (`"range_evaluation": {"step_ms": 15000, "span_ms": 3600000}`).
- The data plane builds every input at ingestion and keeps no raw samples
  for queries, and it caches each query's answer. `control_plane` adds
  `final_query_results_cached: true` to `prepare.py`'s capabilities file.
- The demo passes no cost inputs: cost model 1 with the illustrative unit
  costs, where one unit is one millisecond of one CPU core.

To read the demo's plan, run `asap_planner` on the same inputs (3.4):

```sh
cd "$PREP/backend"
echo '{"raw_data_retained": false, "query_time_results_retained": false, "final_query_results_cached": true}' \
  > capabilities.json
"$ASAP_PLANNER" --workload workloads/joint.json --deployment-capabilities capabilities.json \
  --run-until stage3 --format text --out stages.txt \
  --plan-file plan.cli.json --report-file report.cli.json
python3 -c 'import json; print(json.load(open("plan.cli.json")) == json.load(open("plan.json")))'   # True
cd "$ASAPQ_BENCH"
```

`plan.cli.json` equals `control_plane`'s `plan.json`. The plan has 189 nodes
and 62 views, and `cost_per_second` is 92.2. It follows the same rules as
Part 1:

- The quantiles (`q01`, `q05`, `E`, `L2`, `L3`) get DDSketches at
  ingestion: without raw data an exact quantile has no plan. `q01` (every
  10 s) and `q05` (a 1 h range panel with 15 s steps) have the same text, so
  they reach the same memo groups and share four views: 5 s windows (the
  finest grid that holds both 10 s and 15 s steps), merged into 1 min,
  5 min and 15 min windows.
- `rate`, `increase`, `max` and `sum` stay exact: their states merge across
  windows. One counter view of `http_requests_total` in 15 s windows serves
  `A`, `B`, `G1` and `K`, and `G1` and `K` also share the query-time
  `increase(http_requests_total[1h])`.

### 4.2 Start the monitoring stack

**Goal:** a Prometheus on port 19090 that scrapes every system and exporter,
and Grafana on port 13000.

```sh
../deployment/monitoring/run_binaries.sh start
```

`run_binaries.sh` runs the stack from the binaries in `$BIN_DIR`. With
Docker, run instead, from the repository root:
`ASAPQ_BENCH=$ASAPQ_BENCH sudo -n -E docker compose -f deployment/monitoring/docker-compose.yml up -d`.

**Check:** `curl -s http://127.0.0.1:19090/-/ready` answers. Grafana's first
start takes a few minutes while it sets up its database.

### 4.3 Start the systems

**Goal:** the three systems, the reference VictoriaMetrics and Prometheus,
fed and queried by one simulated user.

```sh
export WORKLOAD=demo48 SERIES=200 RANGE= FEEDER_VALUES=zipf FEEDER_SHARDS=2 \
  LIMITS=1 LIMIT_CORES=2 LIMIT_MEMORY_BYTES=$((8 << 30)) LIMIT_DISK_BYTES=$((2 << 30)) \
  VM_TMPFS=1 VM_TMPFS_BYTES=$((1 << 30)) EXACT=1 START_LOAD_USERS=1 \
  ASAP_CPUS=40-41 VM_CPUS=42-43 VMT_CPUS=44-45 REF_CPUS=46-47 PROM_CPUS=38-39 AUX_CPUS=48-55 \
  INGEST_GAUGE=data INGEST_SERIES_QUERY='max_over_time(data[30m])' INGEST_COUNT_QUERY=
demo/run_live_demo.sh start
```

`start` keeps the plan of 4.1 (`REPLAN=1` plans again), generates the
dashboards, starts every process of 1.2, and starts a watchdog that
restarts any process that dies. The feed starts at a whole minute 60 to
120 s ahead, so every system is up before the first sample. To run the
plan from `asap_planner` instead, copy `plan.cli.json` over
`$PREP/backend/plan.json` first. 7.1 explains every variable; pick cpusets
that exist on your machine.

Keep the variables exported for every later `run_live_demo.sh` command
(`status`, `load`, `compare`, `stop`): `WORKLOAD` and `SERIES` name the
run's directory, `$ASAPQ_BENCH/demo/live/prep-$WORKLOAD-s$SERIES`.

**Check:** the last lines print the feed's start time and Grafana's
address, `http://127.0.0.1:13000/d/asap-demo`. From another computer,
forward the port first: `ssh -N -L 13000:127.0.0.1:13000 <machine>`.

### 4.4 Check that everything runs

```sh
demo/run_live_demo.sh status
```

After 10 minutes the small-scale run printed:

```text
watchdog up (pid 1596433)
data_plane 1595319 up (cpus 40,41)
victoria-metrics 1595267 up (cpus 42,43)
victoria-metrics-tmpfs 1595293 up (cpus 44,45)
...
asap_samples_total{outcome="accepted"} 24936800
asap_samples_total{outcome="unrouted"} 4880000
asap_precompute_backlog_windows 0
asap_watermark_lag_seconds 2.345
vm_rows_inserted_total{type="promremotewrite"} 29816800
memory disk: vm_rows_inserted_total{type="promremotewrite"} 29816800
  31M  1.0G .../eval/demo/live/mnt/victoriametrics-tmpfs
```

**Check:**

- Every process is `up`.
- `unrouted` counts the samples of metrics that no planned query reads (the
  metrics of L1 and L5); ASAP drops them.
- `asap_watermark_lag_seconds` stays near the allowed lateness, 2 s. The
  *watermark* is the time up to which ASAP has all samples: the newest
  sample minus the *allowed lateness*, the time ASAP waits for late
  samples. ASAP answers a query once the windows it reads end at or before
  the watermark.
- Both VictoriaMetrics systems inserted the same number of rows, and the
  last line shows the data of VictoriaMetrics (memory disk) in its tmpfs.

7.4 lists what to do when a check fails.

### 4.5 Turn the query load on and off

**Goal:** see how each system behaves with and without queries.

```sh
demo/run_live_demo.sh load on 8    # 8 simulated users
demo/run_live_demo.sh load off     # ingestion only
```

Every *simulated user* sends every query at the query's interval to every
system that runs it, without waiting for earlier answers. Each command puts
an annotation on the dashboards.

### 4.6 Compare against exact answers

**Goal:** every system's answers against Prometheus, which computes them
exactly from all samples.

```sh
demo/run_live_demo.sh compare
```

6.2 explains the output.

### 4.7 Stop and clean up

```sh
demo/run_live_demo.sh stop    # stop the processes; data, views and the tmpfs stay
demo/run_live_demo.sh reset   # stop, delete the data, unmount the file systems and the tmpfs, remove the cgroups
../deployment/monitoring/run_binaries.sh stop
```

## 5. Run the demo at full scale

The full-scale demo runs demo48 at `SERIES=2800` on one machine with 56
hardware threads and 251 GB of memory. Each system gets 12 cores, 64 GiB of
memory and a 200 GiB file system by default: the cpusets 24-35 for ASAP,
36-47 for VictoriaMetrics and 4-15 for VictoriaMetrics (memory disk), with
the reference VictoriaMetrics on 16-23 and the feeders and helpers on
48-55.

Plan for the new scale (4.1 with `SERIES=2800`, `FEEDER_SHARDS=4` and
`PREP=$ASAPQ_BENCH/demo/live/prep-demo48-s2800`), then start:

```sh
export WORKLOAD=demo48 SERIES=2800 RANGE= FEEDER_VALUES=zipf FEEDER_SHARDS=4 \
  LIMITS=1 VM_TMPFS=1 START_LOAD_USERS=4 \
  INGEST_GAUGE=data INGEST_SERIES_QUERY='max_over_time(data[30m])' INGEST_COUNT_QUERY=
demo/run_live_demo.sh start
```

**Size the memory disk.** Set `VM_TMPFS_BYTES` to the disk use of
VictoriaMetrics on disk, at the run length you want, plus a margin: run
without `VM_TMPFS` first and read `live_disk_used_bytes`, or
`du -sb eval/demo/live/mnt/victoriametrics`. The tmpfs pages count in the
memory of VictoriaMetrics (memory disk), so its memory limit bounds its data
too.

**The sequence.** With `START_LOAD_USERS`, the query load runs from the
start and the demo runs until you stop it. To show ingestion with and
without query load, start without `START_LOAD_USERS` and step through three
states:

1. Ingestion only, for 10 minutes.
2. Query load, for 25 minutes: `demo/run_live_demo.sh load on 8`.
3. Ingestion only again, for 15 minutes: `demo/run_live_demo.sh load off`.

Windows of up to 3 h fill as the run goes on. Before a query's window is
full, every system answers from the samples it has, as PromQL does. The
accuracy check of a query starts once the reference VictoriaMetrics holds
the whole window of the query. `demo/live/demo_sequence.sh` is the record of
a past run of the sequence: it names the builds of the past run and is not
an entry point.

**What to expect:**

- ASAP answers every planned query within 5% of the reference
  VictoriaMetrics, in milliseconds, with less CPU, memory and disk than
  either VictoriaMetrics system.
- VictoriaMetrics takes seconds on the queries with long windows (quantiles
  over 1 to 3 h, regex matchers over many series); under query load its
  ingestion can fall behind, so its answers miss samples.
- VictoriaMetrics (memory disk) has about the latency and CPU of
  VictoriaMetrics, more memory and no disk: the memory disk does not remove
  the cost of computing the queries.
  [The measured comparison](../design/demo-plan.md#102-victoriametrics-with-its-data-on-a-memory-disk)
  shows the numbers.

## 6. Read the results

### 6.1 The dashboard

The dashboard `asap-demo` counts everything from the run's start, by
system:

| Row | Panels | How to read them |
| --- | --- | --- |
| 1 Cost from the start | CPU core-seconds, cores now, memory (total, working set, anon), disk bytes written, disk in use, data on tmpfs, requests by outcome, goodput | Lower is better. CPU and memory come from each system's *cgroup*, the kernel group that holds its processes and enforces its limits. VictoriaMetrics (memory disk) has disk 0: its data is in its memory total, and the panel "data on tmpfs, counted in memory" shows how much. *Goodput* is the number of answers per second that came on time and within 5% of the reference VictoriaMetrics. |
| 2 Per query | latency p50 and p99, and the largest relative error against the reference VictoriaMetrics, per query | Latency is per request from the simulated users. ASAP's error stays at or under the 5% target. |
| 3 Ingestion | feeder lag, answer freshness | A system whose feeder falls behind, or whose newest visible sample is older than the 6 s query delay, answers from incomplete data. |
| 4 Fairness | requests by class, VictoriaMetrics self-protection counters, OOM kills, full disks | Rejections and timeouts count against goodput. |

### 6.2 Compare against exact answers

`demo/run_live_demo.sh compare` (with `EXACT=1`) asks every system and
Prometheus each query on the plan's grid. The small-scale run printed:

```text
query                                                      system                 latency  points max rel diff within 5% recall
quantile_over_time(0.99, data[1h])                         prometheus               0.41s     200
                                                           asap                     0.00s     200      4.9626%    100.0% 100.0%
                                                           victoriametrics          0.21s     200      0.0000%    100.0% 100.0%
                                                           victoriametrics-tmpfs    0.19s     200      0.0000%    100.0% 100.0%
topk(10, sum by (region, service, job) (rate(data_total[1h prometheus               0.11s      10
                                                           asap                     0.00s      10      0.0000%    100.0% 100.0%
                                                           victoriametrics          0.05s      10    548.7655%      0.0% 100.0%
                                                           victoriametrics-tmpfs    0.04s      10    548.7655%      0.0% 100.0%
```

| Column | Meaning |
| --- | --- |
| `points` | the (series, time) points of the answer |
| `max rel diff` | the largest relative difference from Prometheus |
| `within 5%` | the share of Prometheus' points within the 5% target |
| `recall` | the share of Prometheus' points the system returned |

ASAP's DDSketch answers differ from Prometheus by at most the planned error,
5% for demo48; in the run above the largest was 4.98%. ASAP's exact answers
equal Prometheus'. VictoriaMetrics answers `rate` and `increase` with
MetricsQL's semantics, so on the `rate` query above it differs from
Prometheus by 549% while its first hour of data fills. Prometheus cannot
parse L5 (`rate(label_replace(...)[1m])` is MetricsQL only), so `compare`
reports `failed` for L5.

### 6.3 The accuracy checker

`demo/live/accuracy.py` runs all the time: every 15 s it asks every system
and the reference VictoriaMetrics each query and exports
`asap_demo_accuracy_max_rel_error{engine,query}` and
`asap_demo_accuracy_within_target_ratio{engine,query}`, which the
dashboard's error panels show.
## 7. Reference

### 7.1 Settings

`demo/run_live_demo.sh` and `harness/prepare.py` read the environment
variables below:

| Variable | Default | Meaning |
| --- | --- | --- |
| `ASAPQ_BENCH` | required | the backend's `eval/` directory |
| `BIN_DIR` | required | the binaries of 2.4 |
| `WORKLOAD` | `dashboard-live` | the manifest under `eval/workloads/`; `demo48` for the demo |
| `SERIES` | `10000` | series of the largest metrics, a multiple of 200; `200` small scale, `2800` full scale |
| `RANGE` | `15:3600:15` | `STEP_S:SPAN_S:REFRESH_S`: plan and send every query as a range panel; empty (`RANGE=`) keeps each query as the workload states it (demo48: instant queries, and `q05` as a 1 h range panel) |
| `REPLAN` | `0` | `1` plans again although `$PREP/backend/plan.json` exists |
| `FEEDER_VALUES` | original values | `zipf` for demo48: Zipf-distributed integers, counters with resets |
| `FEEDER_SHARDS` | `1` | feeder processes per system |
| `ZIPF_S`, `ZIPF_N` | `1.1`, `1e6` | the Zipf skew and value range of `FEEDER_VALUES=zipf` |
| `PLANNER_COST_INPUTS` | none | a `CostInputs` file passed to `control_plane` |
| `IGNORE_ACCURACY_GUARANTEES` | `0` | `1` compares candidates on cost alone |
| `LIMITS` | `0` | `1` puts each system in a separate cgroup with the same limits; the dashboard's CPU, memory and disk panels need it |
| `LIMIT_CORES` | `12` | CPU cores per system (`cpu.max`) |
| `LIMIT_MEMORY_BYTES` | 64 GiB | memory per system, page cache included (`memory.max`) |
| `LIMIT_DISK_BYTES` | 200 GiB | the size of each system's data file system |
| `VM_TMPFS` | `0` | `1` adds VictoriaMetrics (memory disk) |
| `VM_TMPFS_BYTES` | 64 GiB | the largest size of its tmpfs (5) |
| `ASAP_CPUS`, `VM_CPUS`, `VMT_CPUS` | `24-35`, `36-47`, `4-15` | cpusets of ASAP, VictoriaMetrics and VictoriaMetrics (memory disk) |
| `REF_CPUS`, `PROM_CPUS`, `AUX_CPUS` | `16-23`, `48-51`, `48-55` | cpusets of the reference VictoriaMetrics, Prometheus, and the feeders and helpers |
| `EXACT` | `0` | `1` also runs Prometheus, for `compare` |
| `EXACT_STEP_S` | `300` from 10,000 series up | the step of the Prometheus panels of the `asap-vs-vm-live` dashboard |
| `START_LOAD_USERS` | none | simulated users of a query load that runs from the start |
| `LOAD_USERS` | `8` | simulated users of `load on` without a number |
| `QUERY_DELAY_S` | `6` | how far behind now each query's evaluation time is |
| `VM_VERSION` | `1.156.0` | the VictoriaMetrics release in `$BIN_DIR` |
| `INGEST_GAUGE`, `INGEST_SERIES_QUERY`, `INGEST_COUNT_QUERY` | `lat`, `max_over_time(lat[30m])`, `sum(count_over_time(lat[5m]))` | the ingestion probes; demo48 needs `data`, `max_over_time(data[30m])` and empty |
| `DATA_PLANE_ARGS` | none | extra `data_plane` flags, e.g. `--precompute-threads 12` |
| `GRAFANA_PORT`, `GRAFANA_AUTH` | `13000`, `admin:admin` | Grafana's port, and the login for annotations |

### 7.2 Files

`harness/prepare.py` writes, under `$PREP`:

| File | Holds |
| --- | --- |
| `manifest.json` | the manifest at the chosen scale |
| `feeder_table.<i>.json` | one feeder table per feeder process |
| `queries.json` | each query's text, interval, window, and the systems that run it |
| `backend/workloads/joint.json` | the planner's `PlanningWorkload` for the queries ASAP runs |
| `backend/workloads/<query>.json`, `backend/plans/<query>.json` | each query planned alone |
| `backend/deployment_capabilities.json` | the deployment capabilities passed to `control_plane` |
| `backend/plan.json` | the plan the data plane installs |
| `backend/plan_joint.report.json` | the plan's report |
| `backend/plan_joint_summary.json` | the one-time planning cost: seconds, core-seconds, peak memory |

`run_live_demo.sh` writes the logs to `eval/demo/live/logs/`, the data to
`eval/demo/live/data/` and, with `LIMITS=1` or `VM_TMPFS=1`, mounts each
system's file system under `eval/demo/live/mnt/`.

### 7.3 Ports

| Port | Process |
| --- | --- |
| 19711 | ASAP data plane |
| 19712 | VictoriaMetrics |
| 19713 | Prometheus (`EXACT=1`) |
| 19714 | the reference VictoriaMetrics |
| 19715 | VictoriaMetrics (memory disk) |
| 19721, 19722, 19723, 19727 | the logging proxies (Grafana's data sources) of 19711, 19712, 19713, 19715 |
| 19724, 19725, 19726 | ingestion exporter, query load, limits exporter |
| 19090, 19091, 19092 | the monitoring Prometheus, node-exporter, process-exporter |
| 13000 | Grafana |

### 7.4 Troubleshooting

Planner inputs. Each row was checked with `asap_planner` at the pinned
revision, on demo48's `q01` alone:

| Mistake | What happens | Fix |
| --- | --- | --- |
| No `requirements.accuracy` on a query | The query must be exact: the planner selects no sketch. Without raw data (`raw_data_retained: false`), `q01` then has no plan at all: `query 0 has no candidate left to answer it; excluded by the deployment: raw_data_not_retained`. With raw data, the plan scans 1 h of raw samples at every evaluation. | Give every query that may be approximate `{"max_error": 0.05, "failure_probability": 0.3}` or the bounds you accept. |
| `sample_interval` in seconds | `sample_interval` is in milliseconds. `0.1` (meaning 100 ms) is refused (`expected u64`); `10` (meaning 10 s) declares a sample every 10 ms, and the modeled cost of `q01` doubles (7.19 instead of 3.79 per second). | Write 100 for 10 Hz, 1000 for 1 Hz. |
| `raw_data_retained` not matching the data plane | `control_plane` without `--deployment-capabilities` declares `raw_data_retained: true`, and the planner may then read raw samples at query time; `asap_planner` without the file uses ASAPPlanner's defaults. The demo keeps no raw data for queries. | Pass the same capabilities to both tools, as in 4.1. |
| No `column_signs` on a gauge | DDSketch needs values of one sign, so the planner leaves it out. `q01` gets a KLL sketch instead, with a rank error (`accepted rank (KLL)`) and a 3.4 times higher modeled cost (12.7 instead of 3.79 per second). | Declare `"column_signs": {"value": "non_negative"}` for a gauge whose values are never negative. |
| `--cost-inputs eval/demo/live/planner/cost_inputs.json` | At the pinned revision, ASAPPlanner writes no plan file for demo48 with it: `materialized view ... reads a source outside a raw-data window`. | Plan with the default cost inputs, as the demo does; the file only sets the demo's memory and disk limits. |

Running the demo:

| Symptom | Where to look | What to do |
| --- | --- | --- |
| A feeder is `down` in `status` | `eval/demo/live/logs/feeder-<port>-<i>.log` | `unknown field values`: the feeder was built without `campaign/paced-feeder-realistic.diff`; rebuild with `scripts/build.sh` on ASAPQuery `5f0f00ab`. A feeder that stopped while its system restarted: `demo/run_live_demo.sh resume-feeders`. |
| ASAP refuses queries (422) | `logs/requests-asap.jsonl`, `asap_watermark_lag_seconds` | Answers come once the windows a query reads are closed: wait one window. A watermark lag far above the allowed lateness means the feed is behind the wall clock: `reset` and `start` again. |
| `data_plane` exits at start | `logs/data_plane.log` | With `--no-forward`, the data plane refuses a plan with a query it cannot run. Plan again with the same ASAPPlanner revision as the backend (step 4 of 7.5). |
| Ingestion falls behind | dashboard row 3, `asap_precompute_backlog_windows` | The system lacks CPU at this scale: lower `SERIES` or raise `LIMIT_CORES`. Ingestion of VictoriaMetrics falling behind under query load is a result of the demo. |
| OOM kill or full disk | dashboard row 4; `live_enospc_total` | A system hit `LIMIT_MEMORY_BYTES`, `LIMIT_DISK_BYTES` or `VM_TMPFS_BYTES`. The limits are part of the comparison: report the event, or raise the limit for every system alike. |
| Grafana shows no data | `curl http://127.0.0.1:19090/api/v1/targets` | Start the monitoring stack before `start` (4.2), and set `LIMITS=1` for the resource panels. |

### 7.5 Change versions

The backend builds against one ASAPPlanner revision. To move to another
revision `<rev>`:

1. Set the same `rev` on the three ASAPPlanner lines of `Cargo.toml`
   (`asap-planner`, `asap-executor`, `asap-types`) and update the lock
   file; `scripts/sync-asapplanner-main.sh` does both for ASAPPlanner main:

   ```sh
   cargo update -p asap-planner -p asap-executor -p asap-types --precise <rev>
   ```

2. Set `asap_sketchlib` to the revision that ASAPPlanner's `Cargo.toml`
   pins at `<rev>`, so that the data plane stores sketches in the format the
   executor reads:

   ```sh
   git -C ASAPPlanner show <rev>:Cargo.toml | grep asap_sketchlib
   cargo update -p asap_sketchlib --precise <sketchlib rev>
   ```

3. Build and test: `cargo build --release --locked -p control_plane -p data_plane`
   and `cargo test --workspace --locked`.
4. Build `asap_planner` at the same `<rev>` (2.3) and plan again
   (`REPLAN=1 demo/run_live_demo.sh start`, or 4.1): a plan from one
   revision is not guaranteed to install on another.

Other versions:

- VictoriaMetrics: `scripts/fetch_binaries.sh` pins the release and its
  checksum; `VM_VERSION` selects an installed release, and
  `demo/run_live_demo.sh restart-vm` restarts VictoriaMetrics on it.
- The feeder: `campaign/paced-feeder-realistic.diff` applies to ASAPQuery
  `5f0f00ab` only.
