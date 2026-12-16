#!/usr/bin/env python3
"""ASAP and VictoriaMetrics answers (and, with --vm-tmpfs, those of
VictoriaMetrics with its data on a memory disk) against Prometheus (exact), on
the plan's grid: for each query, one request sent to every engine that runs
it (a query with `engines` skips the others): a range query (queries.json
`range`) as a range request [end - span, end] at its step, with end on the
step grid `--behind-s` behind now; any other query as an instant request at
the newest time on its interval grid `--behind-s` behind now. Per query:
points compared, the largest relative difference from Prometheus, the share
of (series, step) points within the 5% target, and the share of Prometheus'
points the engine returned (recall)."""
import argparse
import json
import time
import urllib.parse
import urllib.request


def matrix(base, query, start, end, step):
    url = f"{base}/api/v1/query_range?" + urllib.parse.urlencode(
        {"query": query, "start": start, "end": end, "step": step})
    started = time.time()
    try:
        body = json.load(urllib.request.urlopen(url, timeout=600))
    except urllib.error.HTTPError as e:
        return None, time.time() - started, e.read()[:200].decode(errors="replace")
    out = {}
    for s in body["data"]["result"]:
        labels = tuple(sorted((k, v) for k, v in s["metric"].items() if k != "__name__"))
        for ts, v in s["values"]:
            out[(labels, float(ts))] = float(v)
    return out, time.time() - started, None


def instant(base, query, t):
    """An instant request at `t`, keyed as `matrix` keys a range request."""
    url = f"{base}/api/v1/query?" + urllib.parse.urlencode({"query": query, "time": t})
    started = time.time()
    try:
        body = json.load(urllib.request.urlopen(url, timeout=600))
    except urllib.error.HTTPError as e:
        return None, time.time() - started, e.read()[:200].decode(errors="replace")
    out = {}
    for s in body["data"]["result"]:
        labels = tuple(sorted((k, v) for k, v in s["metric"].items() if k != "__name__"))
        out[(labels, float(s["value"][0]))] = float(s["value"][1])
    return out, time.time() - started, None


def diff(actual, exact):
    common = actual.keys() & exact.keys()
    rels = [abs(actual[k] - exact[k]) / max(abs(exact[k]), 1e-12) for k in common]
    within = sum(1 for r in rels if r <= 0.05)
    return (max(rels, default=0.0), within / len(exact) if exact else 1.0,
            len(common) / len(exact) if exact else 1.0)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--asap", required=True)
    ap.add_argument("--vm", required=True)
    ap.add_argument("--vm-tmpfs", help="VictoriaMetrics with its data on a memory disk")
    ap.add_argument("--exact", required=True)
    ap.add_argument("--queries", required=True, help="the live prep's queries.json")
    ap.add_argument("--behind-s", type=float, default=60)
    args = ap.parse_args()
    queries = json.load(open(args.queries))["queries"]
    print(f"{'query':58} {'system':21} {'latency':>8} {'points':>7} {'max rel diff':>12} {'within 5%':>9} {'recall':>6}")
    engines = [("asap", args.asap), ("victoriametrics", args.vm)] + (
        [("victoriametrics-tmpfs", args.vm_tmpfs)] if args.vm_tmpfs else [])
    for q in queries:
        if q.get("range"):
            step = q["range"]["step_ms"] / 1000
            end = (time.time() - args.behind_s) // step * step
            ask = lambda base, end=end, step=step, span=q["range"]["span_ms"] / 1000: matrix(  # noqa: E731
                base, q["promql"], end - span, end, step)
        else:
            every = q["interval_ms"] / 1000
            ask = lambda base, t=(time.time() - args.behind_s) // every * every: instant(base, q["promql"], t)  # noqa: E731
        exact, t_exact, err = ask(args.exact)
        if exact is None:
            print(f"{q['promql'][:58]:58} prometheus      failed: {err}")
            continue
        print(f"{q['promql'][:58]:58} {'prometheus':21} {t_exact:7.2f}s {len(exact):7}")
        runs = q.get("engines")
        for name, base in engines:
            if runs is not None and name.split("-", 1)[0] not in runs:
                continue
            got, t, err = ask(base)
            if got is None:
                print(f"{'':58} {name:21} {t:7.2f}s refused/failed: {err}")
                continue
            worst, within, recall = diff(got, exact)
            print(f"{'':58} {name:21} {t:7.2f}s {len(got):7} {worst:12.4%} {within:9.1%} {recall:6.1%}")


if __name__ == "__main__":
    main()
