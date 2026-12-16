# Run the ASAP vs VictoriaMetrics demo

You have the public ProjectASAP repositories and want to see the demo run.
The guide takes you from an empty Linux machine to a Grafana dashboard that
compares the systems below on the same data and queries, in six steps:

1. [Install the prerequisites](#1-prerequisites).
2. [Build the tools](#2-build-the-tools): the ASAPPlanner command line tool
   at the revision the backend pins, the data plane, and the data feeder.
3. [Plan the demo workload](#3-plan-the-demo-workload) with ASAPPlanner and
   read the plan.
4. [Start the demo](#4-start-the-demo).
5. [Run the demo sequence and read the results](#5-run-the-demo-sequence-and-read-the-results).
6. [Change versions](#6-change-versions).

Every system gets the same samples from a separate feeder and the same
queries from the same simulated users. The dashboard lists the systems in the order
below, ASAP first.

| System | What runs |
| --- | --- |
| ASAP | the data plane of ASAPQuery-backend (`data_plane --no-forward`), executing a plan that ASAPPlanner computed once, offline |
| VictoriaMetrics | VictoriaMetrics single-node v1.156.0, default settings, no stream aggregation, data on disk |
| VictoriaMetrics (memory disk) | the same binary, flags and limits, with its data directory on a tmpfs: a file system in memory, whose pages count in the memory of VictoriaMetrics |

Two more processes check the answers. A *reference VictoriaMetrics* gets
the same samples and no query load; its answers are the truth for the
accuracy panels. With `EXACT=1`, Prometheus 3.5 also runs, as the exact
reference of the `compare` command.

The demo with recording rules (ASAP and VictoriaMetrics each evaluating
the queries as vmalert recording rules) is not in ASAPQuery-backend yet, and
the guide does not cover it.

Planning is offline: the demo reports the planning time and memory once,
apart from the cost of the systems.

## Architecture

The figure below shows every process `eval/demo/run_live_demo.sh start`
runs, on one machine, and how data flows between them.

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
systems receive identical samples. The reference VictoriaMetrics gets its
own feeder and no query load; its answers are the truth for the accuracy
panels.

Inside the ASAP data plane, four stages, each with its own thread pool,
turn the stream into the views the plan asks for. Queries read only those
views, never the raw samples:

```mermaid
flowchart LR
  rw["Remote Write"] --> ingest["1 Ingest<br/>shards by series hash,<br/>watermark"]
  ingest -- "window closes" --> pre["2 Precompute<br/>per refresh group:<br/>sketches, exact aggregates;<br/>wider windows merged from narrower"]
  pre --> store["3 View store<br/>new windows in memory,<br/>older ones in files read by mmap"]
  store --> q["4 Queries<br/>plan's query-time part,<br/>result cache"]
  q --> api["HTTP query API"]
  plan["plan.json"] -. "install: ingestion-time views<br/>and query-time roots" .-> pre & q
```

## 1. Prerequisites

| Need | Version or size |
| --- | --- |
| Linux | x86-64; the pinned VictoriaMetrics, Prometheus and Grafana downloads are `linux-amd64` |
| Rust | stable; neither repository pins a toolchain (no `rust-toolchain` file). The steps below were checked with rustc 1.98.1 |
| C toolchain | `build-essential`, `cmake` and `libclang-dev`: ASAPPlanner builds the HiGHS solver |
| Python | Python 3; the scripts use the standard library only |
| `sudo -n` | needed for the enforced limits (`LIMITS=1`: cgroups and fixed-size file systems) and for the tmpfs of the memory-disk variant |
| Docker and Docker Compose | optional: `deployment/monitoring/docker-compose.yml` runs the monitoring stack; `deployment/monitoring/run_binaries.sh` runs the same stack without Docker |
| Disk | about 15 GB for the checkouts and builds; at full scale up to 200 GB of data per system (`LIMIT_DISK_BYTES`) |
| CPU and memory | full scale: one machine with 56 hardware threads and 251 GB of memory (12 cores and 64 GiB per system by default); small scale (`SERIES=200`): 2 cores and a few GiB per system |

On Ubuntu or Debian:

```sh
sudo apt-get install build-essential cmake libclang-dev python3 git curl
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain stable
```

## 2. Build the tools

### 2.1 Find the pinned revisions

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
  `git -C ASAPPlanner show 566b35ca7:Cargo.toml | grep asap_sketchlib`
  once you have cloned ASAPPlanner below.

The commands in the rest of the guide use the revisions above. If the pins
in your checkout differ, use yours.

### 2.2 Build the ASAPPlanner command line tool

`asap_planner` runs ASAPPlanner's planning stages on a workload, prints what
each stage produced, and writes the selected plan.

```sh
git clone https://github.com/ProjectASAP/ASAPPlanner
git -C ASAPPlanner checkout 566b35ca771e2283b1e93385105cd0401a9a67e6
(cd ASAPPlanner && cargo build --release -p asap-planner-cli --bin asap_planner)
export ASAP_PLANNER=$PWD/ASAPPlanner/target/release/asap_planner
```

The build takes a few minutes. ASAPPlanner's
[user guide](https://github.com/ProjectASAP/ASAPPlanner/blob/main/docs/user_guide_docs/asap-planner.md)
describes every option.

### 2.3 Build the data plane, the feeder and the third-party binaries

The demo scripts run from the backend's `eval/` directory, called
`$ASAPQ_BENCH` below. `$BIN_DIR` holds every binary the demo starts.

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

- `paced_feeder`, ASAPQuery's load generator, sends the demo's samples in
  real time by Prometheus Remote Write. `scripts/build.sh` first applies
  `campaign/paced-feeder-realistic.diff` (explicit label values, Zipf
  values, counters with resets, cumulative histograms), which applies to
  ASAPQuery commit `5f0f00ab` only; the script stops on any other commit.
- `control_plane` plans a workload with the pinned ASAPPlanner and the
  backend's deployment inputs; `data_plane` installs a plan and serves
  Remote Write and the Prometheus query API.

## 3. Plan the demo workload

### 3.1 Write the planner inputs

The demo workload, *demo48*, is `eval/workloads/demo48.json`:
21 PromQL queries over 14 metrics, every series sampled at 10 Hz.
`campaign/gen_demo48.py` generated it; run
`python3 campaign/gen_demo48.py` to write it again. The file is a manifest:
it describes the data and the queries for the feeders and every system,
not for ASAPPlanner.

`harness/prepare.py` turns the manifest into the planner inputs at one
scale. `SERIES` is the number of series of the largest metrics, a multiple
of 200; the demo runs at `SERIES=2800`, and `SERIES=200` runs on a laptop.

```sh
export SERIES=200 PREP=$ASAPQ_BENCH/demo/live/prep-demo48-s200
cd "$ASAPQ_BENCH/harness"
FEEDER_VALUES=zipf FEEDER_SHARDS=2 python3 prepare.py --set demo --workload demo48 \
  --label0 $((SERIES / 200)) --range "" --out "$PREP"
```

`prepare.py` writes, under `$PREP`:

| File | Holds |
| --- | --- |
| `manifest.json` | the manifest at the chosen scale |
| `feeder_table.<i>.json` | one feeder table per feeder process (`FEEDER_SHARDS`) |
| `queries.json` | each query's text, interval, window, and the systems that run it |
| `backend/workloads/joint.json` | the planner's `PlanningWorkload` for the 19 queries ASAP runs (L1 and L5 run on VictoriaMetrics only) |
| `backend/deployment_capabilities.json` | what the data plane can execute and keep |
| `backend/plan.json` | the plan `control_plane` selected for `joint.json` |
| `backend/plan_joint_summary.json` | the one-time planning cost: seconds, core-seconds, peak memory |

A `PlanningWorkload` has two parts. Each query of `query_workload` says how
often it runs and how accurate its answer must be:

```json
{
  "query": "quantile_over_time(0.99, data[1h])",
  "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
  "requirements": {"accuracy": {"max_error": 0.05, "failure_probability": 0.3}, "max_latency_ms": null},
  "predictability": {"predictable": {"known_at": null}}
}
```

Each source of `data_workload` states facts about one metric:

```json
"data": {
  "metric_type": "gauge",
  "series_count": 200,
  "sample_interval": 100,
  "column_signs": {"value": "non_negative"},
  "column_magnitudes": {"value": {"min_abs": 1.0, "max_abs": 43000000.0}}
}
```

### 3.2 Run ASAPPlanner

The deployment capabilities tell the planner what the data plane can do.
The demo builds every input at ingestion, so it keeps no raw samples for
queries; the data plane keeps each answer in its result cache:

```sh
cd "$PREP/backend"
echo '{"raw_data_retained": false, "query_time_results_retained": false, "final_query_results_cached": true}' \
  > capabilities.json
"$ASAP_PLANNER" --workload workloads/joint.json --deployment-capabilities capabilities.json \
  --run-until stage3 --format text --out stages.txt \
  --plan-file plan.cli.json --report-file report.cli.json
```

The run takes about 2 seconds at `SERIES=200`. It writes:

- `plan.cli.json`, the `InstallablePlan` that the data plane installs:
  `wire_version`, the selected `dag` (its `nodes`, `edges` and one root per
  query) and the `query_texts` each root answers.
- `report.cli.json`, the plan's predicted cost and resource use, per node
  and per query.
- `stages.txt`, what each planning stage produced.

`plan.cli.json` is the same plan as `plan.json` from `control_plane`, which
calls the same planner with the same inputs:

```sh
python3 -c 'import json; print(json.load(open("plan.cli.json")) == json.load(open("plan.json")))'   # True
```

The demo uses the planner's default cost inputs (cost model 1). Pass
`--cost-inputs <file>` to change them; `eval/demo/live/planner/cost_inputs.json`
only sets the demo's memory and disk limits, and at the pinned revision
ASAPPlanner writes no plan file for demo48 with it (`materialized view ...
reads a source outside a raw-data window`).

### 3.3 Read the plan

`stages.txt` has one section per stage. The last section,
`Stage 3 output: PhysicalASAPDAG and Selection`, is the selected plan:

```text
n8:    C420 = G154[0] (IngestionTime, AcrossEvaluations(Memory))  SummaryTumblingWindowChain DDSketch tumbling_window_width_ms=5000  θ=DDSketch(alpha=0.05)  <- n0
n9:    C470 = G185[0] (IngestionTime, AcrossEvaluations(Memory))  SummaryMergeWindows tumbling_window_width_ms=60000                  θ=DDSketch(alpha=0.05)  <- n8
n12:   C475 = G189[0] (QueryTime, None)                           TimeRangeCover 3600s                                                θ=DDSketch(alpha=0.05)  <- n11, n10, n9, n8
n14:   C195 = G95[0] (QueryTime, None)                            SummaryEstimate Quantile(q=0.99)                                                            <- n13
...
cost_per_second: 9.224653e1
accepted accuracy:
    q1: accepted relative (DDSketch)
    q2: accepted exact
```

- Each line `n<k>` is one plan node: the candidate it runs (`C`), its memo
  group, *when* it runs (`IngestionTime`: as samples arrive;
  `QueryTime`: when a query runs), *how long* its result is kept
  (`AcrossEvaluations`: a materialized view; `OneEvaluation`: shared within
  one evaluation; `None`: not kept), the operator, the sketch parameters
  `θ`, and after `<-` the nodes it reads.
- The example above is the plan of `q01`
  (`quantile_over_time(0.99, data[1h])`): DDSketches of 5 s windows,
  merged into 1 min, 5 min and 15 min windows at ingestion, and a query that
  covers its 1 h window with the fewest windows and merges them.
- `cost_per_second` is the modeled cost of the whole plan; the table after
  it gives each node's share.
- `accepted accuracy` says, per query, which kind of error the answer may
  have: `exact`, `relative` (a value within `max_error` of the truth, e.g.
  DDSketch) or `rank` (a quantile whose rank is within `max_error`, e.g.
  KLL).
- `warning: assumed data fact` lines list facts the workload does not state
  and the planner assumed.

`--verbose` prints every candidate; `--format json` writes a document for
ASAPPlanner's Plan Viewer.

### 3.4 Avoid the common mistakes

Each mistake below was checked with `asap_planner` at the pinned revision,
on `q01` alone.

| Mistake | What happens | Fix |
| --- | --- | --- |
| No `requirements.accuracy` on a query | The query must be exact: the planner selects no sketch. Without raw data (`raw_data_retained: false`), `q01` then has no plan at all: `query 0 has no candidate left to answer it; excluded by the deployment: raw_data_not_retained`. With raw data, the plan scans 1 h of raw samples at every evaluation. | Give every query that may be approximate `{"max_error": 0.05, "failure_probability": 0.3}` or the bounds you accept. |
| `sample_interval` in seconds | `sample_interval` is in milliseconds. `0.1` (meaning 100 ms) is refused (`expected u64`); `10` (meaning 10 s) declares a sample every 10 ms, and the modeled cost of `q01` doubles (7.19 instead of 3.79 per second). | Write 100 for 10 Hz, 1000 for 1 Hz. |
| `raw_data_retained` not matching the data plane | `control_plane` without `--deployment-capabilities` declares `raw_data_retained: true`, and the planner may then read raw samples at query time; `asap_planner` without the file uses ASAPPlanner's defaults. The demo keeps no raw data for queries. | Pass the same capabilities to both tools, as in 3.2. |
| No `column_signs` on a gauge | DDSketch needs values of one sign, so the planner leaves it out. `q01` gets a KLL sketch instead, with a rank error (`accepted rank (KLL)`) and a 3.4 times higher modeled cost (12.7 instead of 3.79 per second). | Declare `"column_signs": {"value": "non_negative"}` for a gauge whose values are never negative. |

## 4. Start the demo

### 4.1 Start the monitoring stack

The monitoring stack is a Prometheus on port 19090 that scrapes every
system and exporter, node-exporter, process-exporter and Grafana on port
13000 (`GRAFANA_PORT`). Start it with Docker:

```sh
cd ASAPQuery-backend
ASAPQ_BENCH=$ASAPQ_BENCH sudo -n -E docker compose -f deployment/monitoring/docker-compose.yml up -d
```

or without Docker, from the binaries in `$BIN_DIR`:

```sh
deployment/monitoring/run_binaries.sh start
```

### 4.2 Start the systems

`eval/demo/run_live_demo.sh start` keeps the plan in `$PREP/backend/plan.json`
(set `REPLAN=1` to plan again), generates the dashboards, starts the
reference VictoriaMetrics, the systems, a logging proxy in front of each
system (Grafana's data source), one feeder set per system, the accuracy
checker and the exporters, and a watchdog that restarts any process that
dies. To run the plan from `asap_planner` instead, copy `plan.cli.json`
over `$PREP/backend/plan.json` first.

Full scale, on a machine with 56 hardware threads and 251 GB of memory:

```sh
cd "$ASAPQ_BENCH"
export WORKLOAD=demo48 SERIES=2800 RANGE= FEEDER_VALUES=zipf FEEDER_SHARDS=4 \
  LIMITS=1 VM_TMPFS=1 START_LOAD_USERS=4 \
  INGEST_GAUGE=data INGEST_SERIES_QUERY='max_over_time(data[30m])' INGEST_COUNT_QUERY=
demo/run_live_demo.sh start
```

Small scale, to try the steps (the planning step of 3.1 already wrote the
plan for `SERIES=200`):

```sh
export WORKLOAD=demo48 SERIES=200 RANGE= FEEDER_VALUES=zipf FEEDER_SHARDS=2 \
  LIMITS=1 LIMIT_CORES=2 LIMIT_MEMORY_BYTES=$((8 << 30)) LIMIT_DISK_BYTES=$((2 << 30)) \
  VM_TMPFS=1 VM_TMPFS_BYTES=$((1 << 30)) EXACT=1 START_LOAD_USERS=1 \
  ASAP_CPUS=40-41 VM_CPUS=42-43 VMT_CPUS=44-45 REF_CPUS=46-47 PROM_CPUS=38-39 AUX_CPUS=48-55 \
  INGEST_GAUGE=data INGEST_SERIES_QUERY='max_over_time(data[30m])' INGEST_COUNT_QUERY=
demo/run_live_demo.sh start
```

The settings that matter:

| Variable | Meaning |
| --- | --- |
| `WORKLOAD`, `SERIES` | the manifest under `eval/workloads/` and the scale |
| `RANGE=` | empty: each query as the workload states it (demo48: instant queries, and `q05` as a 1 h range panel). The default, `15:3600:15`, turns every query into a range panel. |
| `FEEDER_VALUES=zipf`, `FEEDER_SHARDS` | the feeders' values and the number of feeder processes per system (used only when the plan is made) |
| `LIMITS=1` | each system in a separate cgroup with the same limits: `LIMIT_CORES` cores (default 12), `LIMIT_MEMORY_BYTES` of memory with the page cache (default 64 GiB) and a `LIMIT_DISK_BYTES` file system (default 200 GiB). The dashboard's CPU, memory and disk panels need it. |
| `VM_TMPFS=1` | adds VictoriaMetrics (memory disk): its data directory is a tmpfs of at most `VM_TMPFS_BYTES` (default 64 GiB) |
| `ASAP_CPUS`, `VM_CPUS`, `VMT_CPUS`, `REF_CPUS`, `PROM_CPUS`, `AUX_CPUS` | the cpusets of ASAP, VictoriaMetrics, VictoriaMetrics (memory disk), the reference, Prometheus, and the feeders and helpers; defaults 24-35, 36-47, 4-15, 16-23, 48-51, 48-55 |
| `START_LOAD_USERS` | the number of simulated users of a query load that runs from the start; leave it unset to run the sequence of 5.1 |
| `EXACT=1` | also runs Prometheus, for `compare` |
| `DATA_PLANE_ARGS` | extra `data_plane` flags, e.g. `--precompute-threads 12` |

Size `VM_TMPFS_BYTES` as the disk use of VictoriaMetrics on disk plus a
margin: run without `VM_TMPFS` first and read `live_disk_used_bytes`, or
`du -sb eval/demo/live/mnt/victoriametrics`, at the run length you want.
The tmpfs pages count in the memory cgroup of VictoriaMetrics (memory
disk), so its `memory.max` limits its data too.

Keep the same variables exported for every later `run_live_demo.sh`
command (`status`, `load`, `compare`, `stop`): `WORKLOAD` and `SERIES` name
the run's directory, `$ASAPQ_BENCH/demo/live/prep-$WORKLOAD-s$SERIES`.

Open Grafana at `http://127.0.0.1:13000/d/asap-demo` (forward the port with
`ssh -N -L 13000:127.0.0.1:13000 <machine>` from another computer).

### 4.3 Check that everything runs

```sh
demo/run_live_demo.sh status
```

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

The output above is from the small-scale run after 10 minutes.
Every process is `up`. `unrouted` counts the samples of metrics that no
planned query reads (the metrics of L1 and L5); ASAP drops them.
`asap_watermark_lag_seconds` stays near the allowed lateness (2 s); ASAP
answers a query once the windows it reads are closed. The last line is the
data of VictoriaMetrics (memory disk) on its tmpfs. A feeder
that is `down` writes its error to `eval/demo/live/logs/feeder-<port>-<i>.log`.

## 5. Run the demo sequence and read the results

### 5.1 The sequence

The live demo runs until you stop it. With `START_LOAD_USERS`, the query
load runs from the start. To show ingestion with and without query load,
start without `START_LOAD_USERS` and step through three states:

1. Ingestion only, for 10 minutes.
2. Query load, for 25 minutes: `demo/run_live_demo.sh load on 8` (8
   simulated users; every user sends every query at its interval to every
   system that runs it, without waiting for earlier answers).
3. Ingestion only again, for 15 minutes: `demo/run_live_demo.sh load off`.

Each command puts an annotation on the dashboards. Windows of up to 3 h
fill as the run goes on. Before a query's window is full, every system
answers from the samples it has, as PromQL does. The accuracy check of a
query starts once the reference holds the whole window of the query.
`demo/live/demo_sequence.sh` is the record of a past run of the sequence:
it names the builds of the past run and is not an entry point.

### 5.2 The dashboard

The dashboard `asap-demo` counts everything from the run's start:

| Row | Panels | How to read them |
| --- | --- | --- |
| 1 Cost from the start | CPU core-seconds, cores now, memory (total, working set, anon), disk bytes written, disk in use, data on tmpfs, requests by outcome, goodput | Lower CPU, memory and disk is better. VictoriaMetrics (memory disk) has disk 0: its data is in the memory total, and the "data on tmpfs, counted in memory" panel shows how much. Goodput is the number of answers per second that were on time and within 5% of the reference. |
| 2 Per query | latency p50 and p99, and the largest relative error against the reference, per query | Latency is per request from the simulated users. The error stays at or under the 5% target for ASAP. |
| 3 Ingestion | feeder lag, answer freshness | A system whose feeder falls behind, or whose newest visible sample is older than the 6 s query delay, answers from incomplete data. |
| 4 Fairness | requests by class, VictoriaMetrics self-protection counters, OOM kills, full disks | Rejections and timeouts count against goodput. |

### 5.3 Compare against the exact answers

With `EXACT=1`, `compare` asks every system and Prometheus the same
queries on the plan's grid:

```sh
demo/run_live_demo.sh compare
```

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

- `points`: the (series, time) points of the answer.
- `max rel diff`: the largest relative difference from Prometheus.
- `within 5%`: the share of Prometheus' points within the 5% target.
- `recall`: the share of Prometheus' points the system returned.

ASAP's sketch answers (DDSketch for the quantiles) differ from Prometheus
by at most the planned error, 5% for demo48; in the run above the largest
was 4.98%. ASAP's exact answers equal Prometheus'. VictoriaMetrics answers
`rate` and `increase` with MetricsQL's semantics, so on the `rate` query
above it differs from Prometheus by 549% while its first hour of data
fills. Prometheus cannot parse L5 (`rate(label_replace(...)[1m])` is
MetricsQL only), so `compare` reports `failed` for L5.

`demo/live/accuracy.py` runs all the time: every 15 s it grades every
system against the reference VictoriaMetrics and exports
`asap_demo_accuracy_max_rel_error{engine,query}` and
`asap_demo_accuracy_within_target_ratio{engine,query}`, which the
dashboard's error panels show.

### 5.4 What to expect

The small-scale run of 4.2 (`SERIES=200`, 2 cores per system, 1 user)
gave, 10 minutes after the feed started:

| System | CPU, core-s | Memory (`memory.current`) | Disk written | Latency p50, all queries | Largest error against the reference |
| --- | --- | --- | --- | --- | --- |
| ASAP | 38 | 66 MiB | 6.2 MiB | 31 ms | 0.25% |
| VictoriaMetrics | 163 | 261 MiB | 99 MiB | 217 ms | 2.8% |
| VictoriaMetrics (memory disk) | 162 | 168 MiB, of it 30 MiB data on tmpfs | 0 | 209 ms | 2.8% |

At full scale:

- ASAP: every planned query answered, within 5% of the reference;
  latencies in milliseconds; CPU, memory and disk well under the
  VictoriaMetrics systems'.
- VictoriaMetrics: latencies of seconds on the queries with long windows
  (quantiles over 1–3 h, high-cardinality regex matchers); under query
  load its ingestion can fall behind, so its answers miss samples.
- VictoriaMetrics (memory disk): about the latency and CPU of
  VictoriaMetrics, more memory and no disk. The memory disk does not remove
  the cost of computing the queries; see
  [the measured comparison](../design/demo-plan.md#102-victoriametrics-with-its-data-on-a-memory-disk).

### 5.5 Stop and clean up

```sh
demo/run_live_demo.sh stop    # stop the processes; data, views and the tmpfs stay
demo/run_live_demo.sh reset   # stop, delete the data, unmount the file systems and the tmpfs, remove the cgroups
deployment/monitoring/run_binaries.sh stop   # from the repository root, if you started it
```

## 6. Change versions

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
4. Build `asap_planner` at the same `<rev>` (2.2) and plan again
   (`REPLAN=1 demo/run_live_demo.sh start`, or 3.2): a plan from one
   revision is not guaranteed to install on another.

Other versions:

- VictoriaMetrics: `scripts/fetch_binaries.sh` pins the release and its
  checksum; `VM_VERSION` selects an installed release, and
  `demo/run_live_demo.sh restart-vm` restarts VictoriaMetrics on it.
- The feeder: `campaign/paced-feeder-realistic.diff` applies to ASAPQuery
  `5f0f00ab` only.
