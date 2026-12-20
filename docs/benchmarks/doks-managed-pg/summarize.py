#!/usr/bin/env python3
"""Derives the figures of the DOKS re-run on managed PostgreSQL from its files.

usage: python3 summarize.py [DIR]   (DIR defaults to this file's directory)

Reads only the files that run.sh wrote, for each run K that has a done-K:
e2e-runK.json (the suite's log), replicas-runK.txt (the watch of the worker),
events-watch-runK.txt, keda-operator-runK.txt, broker-logs-runK.txt,
broker-metrics-runK.txt, database-runK.txt and final-counts-runK.txt. Prints
one report per run. summary.txt next to this file is its output as committed.
Standard library only.
"""

import json
import math
import re
import statistics
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

WORKER = "jobqueue-example-worker"


def ts(s):
    """Parses an RFC 3339 time with Z or an offset, and any fraction."""
    s = s.strip().replace("Z", "+00:00")
    m = re.match(r"^(.*T\d\d:\d\d:\d\d)(\.\d+)?([+-]\d\d:\d\d)$", s)
    base, frac, off = m.group(1), m.group(2) or "", m.group(3)
    frac = (frac + "000000")[:7] if frac else ""
    return datetime.fromisoformat(base + frac + off).astimezone(timezone.utc)


def go_duration(s):
    """Parses a Go duration such as 1m25.9s, 635ms or 2h0m3s into seconds."""
    total, rest = 0.0, s
    for value, unit in re.findall(r"([0-9.]+)(h|ms|m|s|µs|us)", s):
        rest = rest.replace(value + unit, "", 1)
        total += float(value) * {"h": 3600, "m": 60, "s": 1, "ms": 1e-3, "µs": 1e-6, "us": 1e-6}[unit]
    if rest:
        raise ValueError(f"not a Go duration: {s!r}")
    return total


def fmt(t):
    return t.strftime("%H:%M:%S.%f")[:-3] + "Z"


def secs(d):
    return f"{d.total_seconds():.1f} s"


def suite(path):
    """Returns the subtests (name, start, end, result) and the log lines
    (time, test, text) of one run of the suite."""
    subtests, lines = {}, []
    for raw in path.read_text().splitlines():
        ev = json.loads(raw)
        test, action = ev.get("Test", ""), ev.get("Action")
        if not test.startswith("TestE2E/"):
            if test == "TestE2E" and action in ("pass", "fail"):
                subtests["TestE2E"] = (None, ts(ev["Time"]), action)
            continue
        name = test.split("/", 1)[1]
        if action == "run":
            subtests[name] = (ts(ev["Time"]), None, None)
        elif action in ("pass", "fail"):
            start = subtests.get(name, (None,))[0]
            subtests[name] = (start, ts(ev["Time"]), action)
        elif action == "output":
            text = ev["Output"].strip()
            if re.match(r"^\w+_test\.go:\d+:", text):
                lines.append((ts(ev["Time"]), name, text))
    return subtests, lines


def find(lines, test, pattern):
    for t, name, text in lines:
        if name == test:
            m = re.search(pattern, text)
            if m:
                return t, m
    return None, None


def replicas(path):
    """The watch of the worker: (time seen, asked for, ready), in order."""
    out = []
    for raw in path.read_text().splitlines():
        parts = raw.split()
        if len(parts) < 3:
            continue
        out.append((ts(parts[0]), int(parts[2]), int(parts[3]) if len(parts) > 3 else 0))
    return out


def window(watch, start, end):
    """What the watch saw between start and end: when the worker was first
    asked for a replica, first had one ready, was first asked for its peak and
    first had the peak ready, how often it was asked for zero after it had been
    asked for some, and the fewest asked for after the first look at the
    peak."""
    before = [w for w in watch if w[0] <= start]
    state = before[-1] if before else None
    seen = [w for w in watch if start < w[0] <= end]
    r = {"at_start": (state[1], state[2]) if state else None, "first_asked": None, "first_ready": None,
         "peak": 0, "peak_ready": 0, "first_peak_asked": None, "first_peak_ready": None, "drops": [], "lowest_after_peak": None}
    asked_before = state is not None and state[1] > 0
    prev_asked = state[1] if state else 0
    for t, asked, ready in seen:
        if asked > 0 and r["first_asked"] is None:
            r["first_asked"] = t
        if ready > 0 and r["first_ready"] is None:
            r["first_ready"] = t
        if asked > r["peak"]:
            r["peak"], r["first_peak_asked"] = asked, t
            r["lowest_after_peak"] = asked
        if r["lowest_after_peak"] is not None:
            r["lowest_after_peak"] = min(r["lowest_after_peak"], asked)
        if ready > r["peak_ready"]:
            r["peak_ready"], r["first_peak_ready"] = ready, t
        if asked == 0 and prev_asked > 0 and (asked_before or r["first_asked"] is not None):
            r["drops"].append(t)
        asked_before = asked_before or asked > 0
        prev_asked = asked
    return r


def events(path):
    """Distinct events of the watch: (reason, object, message) -> first time
    seen and the largest count."""
    out = {}
    for raw in path.read_text().splitlines():
        m = re.match(r"^(\S+) (\S*) (\S*) (\S+) (\S+) (\S+): (.*)$", raw)
        if not m:
            continue
        seen, _, count, _, reason, obj, msg = m.groups()
        key = (reason, obj, msg)
        n = int(count) if count.isdigit() else 1
        first, most = out.get(key, (ts(seen), 0))
        out[key] = (min(first, ts(seen)), max(most, n))
    return out


def keda_errors(path):
    """The KEDA operator's ERROR lines: (time, message, error text)."""
    out = []
    for raw in path.read_text().splitlines():
        parts = raw.split("\t")
        if len(parts) < 3 or parts[1] != "ERROR":
            continue
        # time, level, [logger,] message, [fields as JSON]
        rest = parts[2:]
        fields = rest.pop() if rest[-1].startswith("{") else "{}"
        msg = rest[-1]
        try:
            err = json.loads(fields).get("error", "")
        except json.JSONDecodeError:
            err = fields
        out.append((ts(parts[0]), msg, err))
    return out


def histogram(path, op):
    """jobqueue_store_call_seconds for op, summed over the brokers scraped:
    the cumulative buckets, the count and the sum."""
    buckets, count, total, brokers = {}, 0, 0.0, 0
    for raw in path.read_text().splitlines():
        if raw.startswith("## "):
            brokers += 1
        m = re.match(r'^jobqueue_store_call_seconds_bucket\{op="%s",le="([^"]+)"\} (\S+)$' % op, raw)
        if m:
            le = math.inf if m.group(1) == "+Inf" else float(m.group(1))
            buckets[le] = buckets.get(le, 0) + int(float(m.group(2)))
        m = re.match(r'^jobqueue_store_call_seconds_(count|sum)\{op="%s"\} (\S+)$' % op, raw)
        if m and m.group(1) == "count":
            count += int(float(m.group(2)))
        elif m:
            total += float(m.group(2))
    return dict(sorted(buckets.items())), count, total, brokers


def quantile_bound(buckets, count, q):
    """The upper bound of the bucket that holds quantile q."""
    for le, n in buckets.items():
        if n >= q * count:
            return le
    return math.inf


def db_samples(path):
    """The sampler's rounds: time, backlog, execution time of the capped count
    (ms), top-level shared buffers hit, and the sessions as (state, wait event
    type, wait event) -> count."""
    out, cur = [], None
    for raw in path.read_text().splitlines():
        if raw.startswith("# "):
            cur = {"t": ts(raw[2:]), "backlog": None, "exec_ms": None, "buffers": None, "sessions": {}}
            out.append(cur)
        elif cur is None:
            continue
        elif raw.startswith("sessions "):
            # The state can have spaces ("idle in transaction"); the wait
            # event's type and name and the count cannot.
            words = raw.split(" ")
            state, wtype, wevent, n = " ".join(words[1:-3]), words[-3], words[-2], words[-1]
            cur["sessions"][(state, wtype, wevent)] = int(n)
        elif raw.startswith("backlog "):
            cur["backlog"] = int(raw.split()[1])
        elif raw.startswith("Execution Time:"):
            cur["exec_ms"] = float(raw.split()[2])
        elif raw.startswith("  Buffers:") and cur["buffers"] is None:
            cur["buffers"] = raw.strip()
    return out


def report(d, k):
    p = lambda *a: print(*a)
    subtests, lines = suite(d / f"e2e-run{k}.json")
    p(f"== run {k} (done-{k} = {(d / f'done-{k}').read_text().strip()})")
    p("subtests:")
    for name, (start, end, result) in subtests.items():
        span = f"{fmt(start)} to {fmt(end)}, {secs(end - start)}" if start else f"ended {fmt(end)}"
        p(f"  {name}: {result}, {span}")
    p("the suite's log:")
    for t, name, text in lines:
        p(f"  {fmt(t)} [{name}] {text}")

    watch = replicas(d / f"replicas-run{k}.txt")
    t_enq, m = find(lines, "LargeBacklogDrains", r"enqueued (\d+) jobs in (\S+) \((\d+) jobs/s\)")
    enq_start = t_enq - timedelta(seconds=go_duration(m.group(2)))
    t_drained, m2 = find(lines, "LargeBacklogDrains", r"all (\d+) jobs succeeded (\S+) after the enqueue began")
    drained = enq_start + timedelta(seconds=go_duration(m2.group(2)))
    p("LargeBacklogDrains, from the watch of the worker:")
    p(f"  enqueue {fmt(enq_start)} to {fmt(t_enq)} ({m.group(1)} jobs in {m.group(2)}, {m.group(3)} jobs/s, as the suite logs)")
    p(f"  last job succeeded at about {fmt(drained)} (enqueue start + {m2.group(2)}); the suite logged it at {fmt(t_drained)}")
    w = window(watch, enq_start, t_drained)
    rel = lambda t: "never" if t is None else f"+{(t - enq_start).total_seconds():.1f} s"
    p(f"  state at the start of the enqueue (asked for, ready): {w['at_start']}")
    p(f"  first asked for a replica {rel(w['first_asked'])}, first ready {rel(w['first_ready'])}")
    p(f"  peak asked for {w['peak']} first at {rel(w['first_peak_asked'])}; peak ready {w['peak_ready']} first at {rel(w['first_peak_ready'])}")
    p(f"  fewest asked for after the first look at the peak: {w['lowest_after_peak']}")
    p(f"  drops to zero asked for, after the first scale-up and before {fmt(t_drained)}: {len(w['drops'])} {[fmt(t) for t in w['drops']]}")

    t_k, mk = find(lines, "KEDAScalesToZeroAndBack", r"all (\d+) jobs succeeded (\S+) after they were enqueued")
    k_start = t_k - timedelta(seconds=go_duration(mk.group(2)))
    wk = window(watch, k_start, t_k)
    relk = lambda t: "never" if t is None else f"+{(t - k_start).total_seconds():.1f} s"
    p("KEDAScalesToZeroAndBack, from the watch of the worker:")
    p(f"  enqueue at about {fmt(k_start)} (the suite's log time {fmt(t_k)} less {mk.group(2)}); state then {wk['at_start']}")
    p(f"  first asked for {relk(wk['first_asked'])}, peak asked for {wk['peak']} at {relk(wk['first_peak_asked'])}, peak ready {wk['peak_ready']} at {relk(wk['first_peak_ready'])}")
    p(f"  drops to zero asked for, after the first scale-up and before {fmt(t_k)}: {len(wk['drops'])} {[fmt(t) for t in wk['drops']]}")

    windows = [(name, s, e) for name, (s, e, _) in subtests.items() if s]
    where = lambda t: next((name for name, s, e in windows if s <= t <= e), "between subtests")
    p("events of the namespace about the worker's scaling (reason, object: message; first seen, largest count, subtest):")
    for (reason, obj, msg), (first, n) in sorted(events(d / f"events-watch-run{k}.txt").items(), key=lambda x: x[1][0]):
        if WORKER in obj and reason not in ("SuccessfulCreate", "SuccessfulDelete", "Scheduled", "Pulled", "Created", "Started", "Killing"):
            p(f"  {reason}, {obj}: {msg[:160]}; {fmt(first)}, count {n}, {where(first)}")
    errs = keda_errors(d / f"keda-operator-run{k}.txt")
    by = {}
    for t, msg, err in errs:
        key = (where(t), msg, re.sub(r"[0-9.]+:\d+", "ADDR", err)[:140])
        first, n = by.get(key, (t, 0))
        by[key] = (min(first, t), n + 1)
    p(f"KEDA operator ERROR lines: {len(errs)} in all")
    for (sub, msg, err), (first, n) in sorted(by.items(), key=lambda x: x[1][0]):
        p(f"  {n} x [{sub}] {msg}: {err} (first {fmt(first)})")
    broker_log = (d / f"broker-logs-run{k}.txt").read_text()
    p(f"broker log lines 'scaler backlog read failed': {broker_log.count('scaler backlog read failed')}")
    levels = {}
    for raw in broker_log.splitlines():
        m = re.search(r'"level":"(\w+)"', raw)
        if m:
            levels[m.group(1)] = levels.get(m.group(1), 0) + 1
    p(f"broker log lines by level: {levels}")

    buckets, count, total, brokers = histogram(d / f"broker-metrics-run{k}.txt", "backlog")
    p(f"jobqueue_store_call_seconds{{op=\"backlog\"}} over {brokers} brokers: {count} calls, mean {1000 * total / count:.3f} ms" if count else "no backlog calls")
    if count:
        for q in (0.5, 0.9, 0.99, 1.0):
            p(f"  p{q * 100:g} at most {1000 * quantile_bound(buckets, count, q):.3f} ms")
        p("  cumulative buckets (le ms: calls): " + ", ".join(f"{1000 * le:.3g}: {n}" for le, n in buckets.items() if n))

    samples = db_samples(d / f"database-run{k}.txt")
    drain = [s for s in samples if enq_start <= s["t"] <= t_drained and s["exec_ms"] is not None]
    p(f"database sampler: {len(samples)} rounds in all, {len(drain)} from the start of the enqueue to the last success")
    if drain:
        top = max(drain, key=lambda s: s["backlog"] or 0)
        ex = [s["exec_ms"] for s in drain]
        p(f"  largest backlog sampled: {top['backlog']} at {fmt(top['t'])} (+{(top['t'] - enq_start).total_seconds():.1f} s); the capped count took {top['exec_ms']} ms, {top['buffers']}")
        p(f"  the capped count over the drain: median {statistics.median(ex):.3f} ms, max {max(ex):.3f} ms, min {min(ex):.3f} ms")
        p("  per round (time, backlog, ms): " + "; ".join(f"+{(s['t'] - enq_start).total_seconds():.0f} {s['backlog']} {s['exec_ms']}" for s in drain))
        totals = [sum(s["sessions"].values()) for s in drain]
        active = [sum(n for (st, _, _), n in s["sessions"].items() if st == "active") for s in drain]
        p(f"  sessions of the run's database (the sampler's own left out): max {max(totals)}, median {statistics.median(totals)}")
        p(f"  active sessions: median {statistics.median(active)}, max {max(active)}")
        waits = {}
        for s in drain:
            for (st, wt, we), n in s["sessions"].items():
                if st == "active":
                    waits[(wt, we)] = waits.get((wt, we), 0) + n
        p("  active sessions summed over the rounds, by wait event: " + ", ".join(f"{wt}/{we} {n}" for (wt, we), n in sorted(waits.items(), key=lambda x: -x[1])))
    p("final counts:")
    for raw in (d / f"final-counts-run{k}.txt").read_text().splitlines():
        if raw.strip() and not raw.startswith(("SELECT", "(", "-")):
            p("  " + raw.strip())
    p("")


def main():
    d = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent
    for k in (1, 2, 3):
        if (d / f"done-{k}").exists():
            report(d, k)


if __name__ == "__main__":
    main()
