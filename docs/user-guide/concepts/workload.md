# Workload

The queries you tell AsapDB about up front, each fully written out.

## What a workload is

A workload lists the queries you will ask, written out in full, how often
each is asked, how accurate each answer must be, and what is known about
the data (how many series each metric has, how often it is sampled, its
type). AsapDB needs it up front because it decides, before any data
arrives, which summaries to keep so that exactly these queries are fast.

## Example workload

The bundled [Example 1](https://github.com/ProjectASAP/ASAPQuery-backend/blob/main/docs/examples/planner-layering-example1.json) (a `PlanningWorkload` in JSON), trimmed:

```json
{
  "query_workload": {
    "language": "promql",
    "repeating_queries": [
      {
        "query": "sum by (job) (rate(http_requests_total[1m]))",
        "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.0, "failure_probability": 0.0,
                                      "accuracy_scope": "whole_result"}}
      },
      {
        "query": "topk by (job) (10, sum_over_time(http_requests_total[1m]))",
        "demand": {"fixed_interval_at": {"interval": 10000, "evaluation_phase": 0}},
        "requirements": {"accuracy": {"max_error": 0.01, "failure_probability": 0.001,
                                      "accuracy_scope": "whole_result"},
                         "max_latency_ms": 100.0}
      }
    ]
  },
  "data_workload": {
    "sources": {
      "http_requests_total": {"series_count": 1000000, "metric_type": "counter",
                               "sample_interval": 15000}
    }
  }
}
```

The first query must be exact; the second may be off by 1 % with
probability at most 0.1 %. Both are asked every 10 s.

## How the workload changes over time

In v1 the workload is a fixed batch: it is planned once with `asapdb-cli`,
and the server installs that one plan at startup. To change the workload,
plan it again and restart the server with the new plan.
