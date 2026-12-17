# The chart and KEDA on a managed Kubernetes cluster, at scale

Issue #100.

## Why

The README lists three things as not measured:
- hardware other than one laptop;
- more than 3 brokers or 4 workers;
- a backlog of a million jobs.

The Helm chart and the KEDA scaler have run only on kind, in CI. This run moves the end-to-end suite to a managed cluster: DigitalOcean Kubernetes, two `c-4` nodes in `sfo2` (three were planned; the account's limit on machines at a time left two). It uses the released image and adds a scale that kind in CI cannot take. Each of those claims then becomes a measurement on a real cluster.

## Goals

- A broker pod deleted under load, and a rolling restart of every broker: no job is lost or dead, and each fault really happens.
- KEDA takes the example worker from zero to many replicas and back to zero.
- 5 brokers, a worker cap of 8, and a backlog of 1,000,000 jobs that drains with none lost or dead and every result in the sink.

## Non-goals

- No throughput figure that competes with the M2's or the three machines'. The backlog's drain rate is reported, not judged.
- No change to the broker, the SDK or the chart.

## Anti-goals

- A test that can reach any cluster by accident. The kind-only pin stays the default, and only an explicit opt-in that names one context lifts it.
- A CI run that gets slower or less strict.

## Approaches

1. **Run `test/e2e` itself on the cluster, extended (chosen).** The suite already checks what the goals need: job counts by state, the sink, that a fault happened, and the replicas KEDA asked for and got. The run adds an opt-in for one named context, settings for scale, and one subtest for a large backlog.
2. **A separate driver script.** It would repeat the suite's checks without the suite's tests behind them.
3. **Run the suite inside the cluster.** It needs an image with the test binary in it, so a registry and a Docker build, and gains nothing for these questions.

## Design

- **The opt-in.** If `JOBQUEUE_E2E_CONTEXT` is set, the run accepts that context, and only when it is the current context. It is still named in every kubectl and helm command. Without the variable, the kind and loopback rule applies as now.
- **Settings**, read from the environment, with defaults that leave the kind run as it is:
  - `JOBQUEUE_E2E_BROKERS`, default 2: the chart's `replicas`, and the count that the fault subtest expects;
  - `JOBQUEUE_E2E_MAX_WORKERS`, default 5, the chart's own: `example.keda.maxReplicas`;
  - `JOBQUEUE_E2E_BACKLOG`, default 3,000: the size of the new subtest.
- **`LargeBacklogDrains`**, after `KEDAScalesToZeroAndBack`:
  - set the worker's concurrency back to the chart's 4 and wait for zero replicas;
  - enqueue the backlog with 16 concurrent callers in batches of 64, at the minimum edge of 64 px;
  - sample the replicas;
  - wait until every job has succeeded and check the sink and that no job is dead;
  - wait for zero replicas again.

  It logs the enqueue rate, the time to the first ready replica, the drain time and rate, and the replica peaks. How many replicas KEDA asked for and how many were ready are logged, not asserted, and the protocol judges them. With the small default backlog the jobs can all be done before the HPA's first sync, so an assertion would make the kind run depend on the runner's speed. The drain may take 3 minutes plus one second for every 250 jobs.

## The run

The run is a protocol in `docs/benchmarks.md`, committed before it starts:
- **Image:** `ghcr.io/jason-te-sde/distributed-job-queue:v0.1.1`. The chart has not changed since that tag, and the broker has had one error-classification change.
- **Database:** the suite's own PostgreSQL pod, on an `emptyDir`, fresh in each run.
- **KEDA:** 2.21.0, the version CI installs.
- **Repetitions:** three runs of `TestE2E`, each in a new namespace, with 5 brokers, a cap of 8 and a backlog of 1,000,000.

A managed PostgreSQL was approved but is not used. It would add TLS, connection limits and a client pod for the suite's queries, and none of the goals depends on where the database runs.

## Left to the builder

- Names of helpers.
- Whether the concurrent enqueue reuses the producer of `connect`.
- The exact log lines.
