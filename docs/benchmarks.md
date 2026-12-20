# Benchmarks

What was measured, how, and what it means. Every performance figure that the README or any other document quotes comes from this file, with the command that produced it and the raw output under `docs/benchmarks/`.

The measurements were taken on 2026-10-31 and 2026-11-01, and not all on one tree. E1 to E4, E6 and the first run of E5 ran on the code of commit `8f72a3c`. The follow-up of E5, which diagnosed the table's size and tested the fix, ran on main at `b747f93` (the repeat with the sampler), at `89f6323` (the run with the cost delay set by hand) and at `89f6323` with migration 0002 added (the 60-minute validation). The commits after `8f72a3c` are not documentation commits, and nothing that they changed was measured again: #65 (in `89f6323`) changed the wait that a Lease answer reports and the timeout of a heartbeat call, and #67 added migration 0002 and raised the schema version to 2. E1 to E4 and E6 were not re-run on any of them, so those figures describe `8f72a3c`. The real-network section near the end ran on 2026-12-12, on three cloud machines and a later tree, which it names. The Kubernetes section after it ran on 2026-12-17, on a managed cluster and the tree of `526c5c5`, and the section after that ran it again on 2026-12-20, against a managed PostgreSQL and the tree of `2a08453`. The harness is `jobqueue-bench`, in the `bench` directory, which is a Go module of its own; `jobqueue-bench <experiment> -h` lists the flags of each experiment.

## Method

- **Machine.** One Apple M2 laptop (8 cores, 16 GB of memory) running macOS 26.6.2, Go 1.27.3, and PostgreSQL 17.10 (Homebrew) on the same machine. The run recorded `sysctl -n machdep.cpu.brand_string hw.memsize` and `pg_config --version`, and dumped the non-default settings of the server (`SELECT name, setting FROM pg_settings WHERE source <> 'default'`) into [`docs/benchmarks/postgresql-settings.txt`](benchmarks/postgresql-settings.txt). `synchronous_commit` is `on`: a job is durable when the enqueue returns. `wal_sync_method` is `open_datasync`, the default on macOS, which leaves the drive's own write cache alone (`fsync_writethrough` is the setting that flushes it), so a commit here is cheaper than on a server disk that flushes on every commit.
- **A quiet machine, as far as one laptop can be.** Experiments ran one at a time. Before each run the harness script waited until the 1-minute load average was 4 or lower (`docs/benchmarks/run-log.txt` has the load before and after every run). Of the 34 runs that are used, 14 started without waiting and the others waited 15 s to 105 s, because a run of four minutes or more ends with a 1-minute load average of 6.3 to 19.8 (the first series of E1, which is not used, reached 29). A browser and the usual macOS background services were still running. The latency figures are only as good as that: under CPU contention the round trips to the database grow from about 1 ms to hundreds of milliseconds.
- **Every run starts on a database that was just created and migrated.** The harness migrates the schema itself. (The first series of E1, described under E1, reused one database across runs and is not used. Four early attempts at E2, three `notify` runs and one `batch` run, also began on a reused database; they were discarded and run again, and the run log lists them as not used.)
- **Open-loop load.** The intended send time of job `k` is `start + k / rate`, and the latency of a job is measured **from its intended time**, never from the actual send. A system that stalls then shows the stall in every job that was due during it. A closed loop, which waits for each answer before sending the next, would hide it (this is coordinated omission).
- **HDR histograms.** Latencies are recorded in an HDR histogram, in microseconds, from 1 µs to 1 h with three significant digits, and reported as p50, p90, p99, p99.9 and max.
- **Sustained, and the maximum.** A rate is sustained if no send failed, every job started, the p99 enqueue-to-start latency stays under 1 s and the backlog is finished within 2 s of the end of the load. `--find-max` probes the low end of a range, then bisects between the highest rate that was sustained and the lowest that was not, and reports the highest rate that passed a probe. It then measures at 50% and 80% of that rate. A probe is one run of the load for `--duration`, so the maximum is the highest rate that passed once: near the limit, the same rate passes in one run and fails in the next, and the maximum is an optimistic figure, not a rate that holds every time. The tables below show each run for that reason.
- **Repetition.** Each command runs three times, one after the other. The tables show the three runs ordered by their maximum and labelled min, median and max, so that every figure in a row comes from one run; the raw JSON of all three is committed. **E5 ran once per configuration:** a soak is a time series, and three 30-minute runs would add an hour without adding a new kind of evidence, so the drift and the table size are judged from each series. It ran four times in all, each on a fresh database: the first run, a repeat with a sampler, the same with one table setting changed, and a 60-minute validation of the fix.
- **Brokers and workers** run in the benchmark process (`internal/broker` in-process) over a real network connection to a real PostgreSQL, with empty handlers unless an experiment says otherwise. One benchmark process holds the brokers, the workers and the load generator, and PostgreSQL runs beside it on the same eight cores.
- **CI numbers are smoke only.** CI runs a short benchmark to catch a harness that no longer works. Its figures are never quoted.

## Experiments

In the commands, `jobqueue-bench` stands for `go run ./cmd/jobqueue-bench`, run in the `bench` directory with `JOBQUEUE_DATABASE_URL` set to the database of the run (`--database-url` does the same); every command was also given `--out <file>`, which appends the JSON to a file. The parameters that the commands leave open in the design are fixed as follows: `<D>` = `30s`, `<B>` = `64` bytes, `<C>` = `64` handlers per worker (with the default of 4 workers, 256 handler slots in all). `--payload-bytes` has a floor of 16: the first 16 bytes of every payload carry the stamp that the harness reads the latency from.

| | Question | Command |
| --- | --- | --- |
| E1 | What is the highest sustained throughput with 1 and with 3 brokers, and what is the enqueue-to-start latency at 50% and 80% of it? | `jobqueue-bench throughput --brokers 1 --find-max --lo 500 --hi 8000 --steps 5 --duration 30s --payload-bytes 64 --concurrency 64`, which searches for the highest rate that holds and then measures at 50% and 80% of it; the same with `--brokers 3`. `--rate <R>` offers one fixed load instead |
| E2 | What does each optimisation buy? Batched leases (1 vs 64 jobs per call), coalesced acknowledgements (off vs the 2 ms or 128 window), `NOTIFY` against polling alone (the latency of an enqueue on an idle queue) | `jobqueue-bench ablate --what batch --find-max --lo 500 --hi 8000 --steps 5 --duration 30s --payload-bytes 64 --concurrency 64`, the same with `--what coalesce`; `jobqueue-bench ablate --what notify --rate 20 --duration 60s --payload-bytes 64 --concurrency 64` (the brokers of the second variant start with `--disable-listen`) |
| E3 | How long does a small tenant wait while another floods the queue, under first-come-first-served and under deficit round robin? Tenant A enqueues 100,000 jobs, tenant B 10 per second; each handler takes `--service-time` (2 ms by default), which sets the capacity that the flood exceeds | `jobqueue-bench noisy --scheduler fifo`, `jobqueue-bench noisy --scheduler drr` (defaults: 100,000 flood jobs, 10 jobs per second for B for 30 s, 2 ms per job, 2 workers with 4 handlers each, 64-byte payloads), then `jobqueue-bench plot --in noisy-fifo.json --in noisy-drr.json --out docs/benchmarks/noisy-neighbor.svg` on the median runs |
| E4 | How long until the jobs of a killed worker run again, against the bound TTL + reap interval + first backoff (up to 1 s) + dispatch latency? How long is the error window that workers see when a broker dies? | `jobqueue-bench recovery --kill worker` (the worker holds 100 leases, TTL 30 s, margin 3 s), `jobqueue-bench recovery --kill broker` (3 brokers, 200 jobs per second for 20 s, one broker cut off at 10 s) |
| E5 | Does throughput drift, and does the size of `jobqueue.jobs` plateau, over a long run at half the maximum rate, with pruning on? | `jobqueue-bench soak --duration 30m --rate 1890 --payload-bytes 64 --concurrency 64` (the first run and its diagnosis); with migration 0002, `jobqueue-bench soak --duration 60m --rate 1890 --payload-bytes 64 --concurrency 64` (the validation). 1890 is half of E1's median maximum for one broker. Finished jobs are kept for 5 minutes instead of the production 24 hours and pruned every minute, so that the pruner reaches its steady state inside the run |
| E6 | How does it compare with River on the same machine and PostgreSQL? River runs as a library with no network hop, so this is a reference point and not a comparison of like with like | `jobqueue-bench river --find-max --lo 500 --hi 20000 --steps 6 --duration 30s --payload-bytes 64` (River v0.50.0, `MaxWorkers` 256, `FetchCooldown` 1 ms; River's own default is 100 ms) |

E3 is the experiment behind the noisy-neighbour graph: the empirical distribution of tenant B's wait under the two schedulers.

E5 also tests a design choice. The table's `fillfactor` and autovacuum settings in `internal/store/pgstore/migrate/sql/0001_init.sql` are meant to keep its size level under churn. If the table keeps growing, the settings change in a new migration, with the reason, and the soak is run again. It did keep growing, and the settings changed: see E5.

## Results

In the tables, a rate marked with `*` is a phase that did not meet the sustained criterion (p99 under 1 s and the backlog finished within 2 s). The raw JSON of every run is in `docs/benchmarks/`; each result carries the machine, the PostgreSQL settings and the storage options of the jobs table.

| Experiment | Result |
| --- | --- |
| E1 | One broker: the highest sustained rate was 3,781 jobs per second (median of three runs; 2,844 to 4,250), and at half of it the enqueue-to-start latency was 0.97 ms at p50 and 19 ms at p99. Three brokers: 4,250 jobs per second (4,250 to 6,125) |
| E2 | Batched leases: 1.6 times the rate (4,250 against 2,609 jobs per second with one job per call). Coalesced acknowledgements: 1.4 times (3,312 against 2,375). `NOTIFY`: a job on an idle queue starts after 5.4 ms at p50, against 498 ms with polling alone |
| E3 | Tenant B's wait behind a flood of 100,000 jobs: p99 28.5 s under FIFO, 18 ms under deficit round robin (p50 15.4 s against 2.6 ms) |
| E4 | A killed worker's 100 jobs all started again about 32 s after the kill (31.96 to 31.97 s; bound 33 s, TTL 30 s). A broker cut off under load: 1 to 3 failed `Lease` calls within under a millisecond, and 4,000 of 4,000 jobs started |
| E5 | First run, 30 minutes at 1,890 jobs per second: throughput did not drift (+0.17%), but the table did not plateau. That run kept no vacuum log. A repeat that did measured the cause: autovacuum's cost throttle made each vacuum of the jobs table take 47 s at the median of the 60 s it has, which fits the first run's break-away (the repeat did not break away inside 30 minutes). Migration 0002 removes the table's cost delay: a vacuum then takes 0.69 s at the median, and a 60-minute validation held the table at 367.6 MiB at minute 30 and 376.6 MiB at minute 60 (+2.45%), which meets the criterion fixed before it |
| E6 | River in library mode: 10,250 jobs per second (10,250 to 11,469), 2.7 times one broker |

### E1: throughput and latency

One broker. The first column after the file name is the highest sustained rate that run found; the next two groups are the latencies measured at 50% and at 80% of it.

| Run | File | Maximum (jobs/s) | 50%: jobs/s | p50 | p99 | p99.9 | 80%: jobs/s | p50 | p99 | p99.9 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| min | `e1-1broker-run2.json` | 2,844 | 1,422 | 0.71 ms | 2.6 ms | 22 ms | 2,275 | 1.4 ms | 46 ms | 89 ms |
| median | `e1-1broker-run1.json` | 3,781 | 1,891 | 0.97 ms | 19 ms | 42 ms | 3,025 | 1.4 ms | 66 ms | 81 ms |
| max | `e1-1broker-run3.json` | 4,250 | 2,125 | 1.3 ms | 12 ms | 19 ms | 3,400 \* | 3.28 s | 4.51 s | 4.55 s |

Three brokers.

| Run | File | Maximum (jobs/s) | 50%: jobs/s | p50 | p99 | p99.9 | 80%: jobs/s | p50 | p99 | p99.9 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| min | `e1-3brokers-run2.json` | 4,250 | 2,125 | 25 ms | 381 ms | 403 ms | 3,400 \* | 109 ms | 1.92 s | 2.09 s |
| median | `e1-3brokers-run3.json` | 4,250 | 2,125 | 2.8 ms | 128 ms | 162 ms | 3,400 \* | 3.68 s | 6.64 s | 6.67 s |
| max | `e1-3brokers-run1.json` | 6,125 | 3,062 \* | 1.23 s | 4.35 s | 4.50 s | 4,900 \* | 12.33 s | 26.94 s | 27.05 s |

One broker sustained a median maximum of 3,781 jobs per second (2,844 to 4,250 over the three runs). At half of that rate the median run's enqueue-to-start latency was 0.97 ms at p50, 19 ms at p99 and 42 ms at p99.9. The 50% phase met the sustained criterion in all three runs, and the 80% phase in two of three: it did not in the run with the highest maximum, whose 80% phase offered 3,400 jobs per second and saw a p99 of 4.51 s.

Three brokers did not sustain three times the rate: the median maximum was 4,250 jobs per second (4,250 to 6,125), and the 80% phase met the criterion in none of the three runs, nor did the 50% phase of the run that found 6,125. The brokers, the workers, the load generator and PostgreSQL share the same eight cores, so a second and third broker add ways in for the load but no capacity behind them. The profile below says what does and does not limit the rate.

A first series, run before the search range was narrowed, used the default range of 100 to 20,000 jobs per second in eight steps on one database that was reused from run to run. Its maxima were 5,075, 3,598 and 2,510 jobs per second for one broker and 2,588, 2,743 and 2,743 for three. Its first real probe offers 10,050 jobs per second, two to three times what the brokers sustain, which leaves 300,000 jobs of backlog and the deletion of them in front of the probes that follow; its spread was wider, and the only run that began on a fresh database found the highest maximum. I could not tell which of the two caused that: one fixed rate, 5,075 jobs per second, passed on both of two fresh databases and on one of two reused ones (`profile/reused-vs-fresh-*.json`), which is too few runs to say. So the range was narrowed and every run was made to start on a new database. The first series is kept in `docs/benchmarks/exploratory/` and is used in no figure.

### E2: what each optimisation buys

Batched leases and coalesced acknowledgements: the highest sustained rate with the feature on and off, in the same run, on the same database. The variant with the feature on always ran first and the one with it off second, and each probe deletes its rows when it ends, so the second variant began on a table that held the dead tuples of the first one's probes; whether that moved the ratios was not measured. The search has five steps over 500 to 8,000 jobs per second, so a maximum is one of a grid of values 234 jobs per second apart. That all three runs of `max_jobs_1` report 2,609 means that each passed 2,609 and failed the next value it probed above, 2,844.

| Variant | Maximum (jobs/s): median (min to max) | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: | ---: |
| `max_jobs_64` | 4,250 (4,250 to 5,422) | 5,422 | 4,250 | 4,250 |
| `max_jobs_1` | 2,609 (2,609 to 2,609) | 2,609 | 2,609 | 2,609 |

| Variant | Maximum (jobs/s): median (min to max) | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: | ---: |
| `ack_batch_128` | 3,312 (3,312 to 4,250) | 3,312 | 4,250 | 3,312 |
| `ack_batch_1` | 2,375 (2,375 to 2,844) | 2,844 | 2,375 | 2,375 |

`NOTIFY` against polling alone, on an idle queue (20 jobs per second for 60 s: with the listener each job starts long before the next one arrives, and with polling alone about 20 jobs wait for each poll). Each cell is the median of the three runs, with the minimum and the maximum in brackets.

| Variant | p50 | p90 | p99 | p99.9 | max |
| --- | ---: | ---: | ---: | ---: | ---: |
| `listen_on` | 5.4 ms (5.4 ms to 5.6 ms) | 6.3 ms (6.3 ms to 7.0 ms) | 8.2 ms (8.0 ms to 8.7 ms) | 16 ms (10 ms to 52 ms) | 55 ms (14 ms to 66 ms) |
| `listen_off` | 498 ms (497 ms to 498 ms) | 898 ms (898 ms to 898 ms) | 995 ms (994 ms to 996 ms) | 997 ms (997 ms to 998 ms) | 1.00 s (998 ms to 1.04 s) |

Batched leases bought a factor of 1.6 in the median: with one job per `Lease` call the highest sustained rate was 2,609 jobs per second in all three runs, against 4,250 (4,250 to 5,422) with up to 64 jobs per call. Coalesced acknowledgements bought a factor of 1.4: 2,375 (2,375 to 2,844) with one acknowledgement per call, against 3,312 (3,312 to 4,250) with the 2 ms or 128-item window. The two "on" rows are the same configuration, and they differ by the spread that E1 shows, so compare the on and the off of one ablation, which ran in the same process one after the other, and not the rows of the two.

`NOTIFY` is what makes an idle queue fast: a job arriving on an idle queue started after 5.4 ms at p50 and 8.2 ms at p99 with the listener, and after 498 ms and 995 ms with polling alone, where a job waits for the next of the 1-second fallback polls. The scratch copy of the profile below, which sends no notification on enqueue, shows the same effect at 3,000 jobs per second: p50 343 ms against 1.2 ms for the tree as it is.

### E3: a small tenant behind a flood

Tenant B's wait, in each run, over its 300 jobs (so p99.9 and max are one and the same job). Each cell is the median of three runs, with the minimum and the maximum in brackets.

| Scheduler | B p50 | B p90 | B p99 | B p99.9 and max | A's last job started (s after the start) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `fifo` | 15.36 s (15.12 s to 15.65 s) | 26.13 s (25.79 s to 26.53 s) | 28.52 s (28.10 s to 28.92 s) | 28.82 s (28.38 s to 29.21 s) | 32.0 (32.0 to 32.4) |
| `drr` | 2.6 ms (2.5 ms to 2.6 ms) | 3.7 ms (3.6 ms to 4.4 ms) | 18 ms (17 ms to 25 ms) | 25 ms (21 ms to 26 ms) | 32.8 (32.6 to 33.0) |

Under FIFO tenant B waited behind tenant A's backlog: p50 15.4 s and p99 28.5 s, while the 100,000 flood jobs took about 32 s to be started (a rate of about 3,100 jobs per second, against a nominal capacity of 4,000: 8 handler slots of 2 ms). Under deficit round robin B's p50 was 2.6 ms and its p99 18 ms (25 ms in the worst run), and A's flood finished about 0.8 s later than under FIFO (32.8 s against 32.0 s): the scheduler put B's jobs ahead and cost A under a second.

![Empirical distribution of tenant B's wait under FIFO and under deficit round robin](benchmarks/noisy-neighbor.svg)

The graph is drawn by `jobqueue-bench plot` from the median run of each scheduler by p99 (`e3-fifo-run1.json` and `e3-drr-run3.json`). The x axis is logarithmic.

### E4: killing a worker and a broker

Killing a worker with `SIGKILL` while it holds 100 leases (TTL 30 s, margin 3 s, one broker):

| Measure | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: |
| Jobs held by the killed worker | 100 | 100 | 100 |
| First job started again, after the kill | 31.02 s | 31.02 s | 31.02 s |
| All jobs started again, after the kill | 31.96 s | 31.96 s | 31.97 s |
| Bound: TTL + reap interval + first backoff + dispatch | 33.00 s | 33.00 s | 33.00 s |
| Within the bound | yes | yes | yes |

All 100 jobs started again 31.96 to 31.97 s after the kill, inside the bound of 33 s: the 30 s TTL, the 1 s reap interval, up to 1 s of the first backoff, and 1 s for the dispatch fallback poll. The first job restarted 31.02 s after the kill, and the 0.94 s between the first and the last is the jitter of the backoff. The worker was killed within a second of taking its leases, before its first heartbeat, so the leases ran their whole TTL after the kill. That is the slowest case: a worker that dies after a heartbeat leaves less than a TTL, so about 32 s is the upper end of the recovery time for a TTL of 30 s.

Cutting a broker off, one of three, while 200 jobs per second flow. The harness resets every client connection of that broker and makes its port refuse new ones, while the broker process itself keeps running, so this is a failed network path, not a crashed process.

| Measure | Run 1 | Run 2 | Run 3 |
| --- | ---: | ---: | ---: |
| Client connections reset | 5 | 5 | 5 |
| Worker errors before the cut | 0 | 0 | 0 |
| Worker errors after the cut (all `Lease` calls) | 3 | 1 | 2 |
| First error after the cut | 0.64 ms | 0.53 ms | 0.79 ms |
| Error window, first to last error | 0.77 ms | 0.00 ms | 0.26 ms |
| Jobs started of jobs sent | 4000 of 4000 | 4000 of 4000 | 4000 of 4000 |
| Duplicate starts | 0 | 0 | 0 |
| Enqueue-to-start p99 over the run | 4.7 ms | 9.7 ms | 4.4 ms |

Between 1 and 3 `Lease` calls failed, all within a window of under a millisecond that began 0.5 to 0.8 ms after the cut, and none failed before it. No acknowledgement or heartbeat failed, the load went on through the other two brokers, and every job of the load (4,000 of 4,000) started, none of them twice. Because the harness cuts connections instead of crashing the process, this measures how fast clients move to another broker; what a broker that dies in the middle of a transaction leaves behind is not measured here.

### E5: a soak, the size of the jobs table, and the setting that fixed it

The soak offered 1,890 jobs per second for 30 minutes, keeping finished jobs for 5 minutes and pruning every minute. This is the first run (`e5-soak.json`), with the settings of `0001_init.sql`. All 3,402,000 jobs that were sent started, none of them twice.

**Throughput did not drift.** The mean of the first five one-minute samples was 1,886.8 jobs per second and of the last five 1,890.0, which is +0.17%.

**The table did not plateau.** The number of rows settled at 610,000 to 680,000 from minute 6 and the heap at 254.6 to 255.7 MiB from minute 7 to minute 28, while the indexes grew from 126 MiB at minute 7 to 186 MiB at minute 27, in uneven steps and by about 0.7 MiB a minute from minute 15 on. Table plus indexes was 381 MiB at minute 7, 433 MiB at minute 15 and 442 MiB at minute 27. Then it broke away: in minutes 28 to 30 it grew by 127 MiB (the heap from 255.7 to 343.8 MiB, the indexes from 186 to 225 MiB), 75 MiB and 43 MiB in the last two minutes, and the run ended at its largest size, 569 MiB. Thirty minutes is too short to say whether it would have settled at a higher level. Autovacuum ran throughout (29 runs on the table by the end, read from `pg_stat_user_tables`; no committed file of this run holds the count, and the repeat below also had 29), but the dead tuples swing between about 17,000 and 950,000, and they stood at 570,000 to 950,000 in the last four minutes: vacuum keeps up in cycles, not steadily. The interval p99 followed: 10 to 41 ms in the first six minutes, mostly under 200 ms in the middle (with spikes of 0.45 s, 1.5 s and 2.5 s), and 0.6 to 0.9 s in the last four, when the p50 rose from about 2 ms to between 18 and 97 ms. The profile runs show the autovacuum worker waiting in its cost-based throttle (`Timeout/VacuumDelay`, 0.3 backends on average at 6,000 jobs per second in `profile/wait-events.txt`).

**The server checkpointed on WAL volume throughout.** With the default `max_wal_size` of 1 GB, every checkpoint of the three later runs, whose server logs are committed (`profile/e5-*-autovacuum.log`), was `checkpoint starting: wal`, at a median of 82, 86 and 87 seconds apart (75 to 124 s). The server log of the first run was not kept; for that run, this is what the same load and settings gave in the others. That is a candidate for the intervals whose p99 is a second or more (minutes 16 and 21); it was not shown to be the cause.

**Verdict of the first run: the size of `jobqueue.jobs` did not plateau**, so this run does not validate the `fillfactor` and autovacuum settings of `0001_init.sql`. What follows is the diagnosis of why, the setting that fixed it, and a 60-minute run that tests the fix.

| Minute | Jobs/s | p50 | p99 | Table + indexes (MiB) | Rows | Dead tuples |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,874 | 0.93 ms | 10.0 ms | 78.4 | 112,462 | 194,390 |
| 2 | 1,890 | 1.0 ms | 15 ms | 122.2 | 225,857 | 191,183 |
| 3 | 1,890 | 1.0 ms | 20 ms | 171.7 | 339,258 | 191,752 |
| 4 | 1,890 | 1.0 ms | 20 ms | 224.7 | 452,655 | 189,668 |
| 5 | 1,890 | 1.1 ms | 30 ms | 274.6 | 566,055 | 187,497 |
| 6 | 1,890 | 1.1 ms | 41 ms | 321.9 | 679,451 | 186,747 |
| 7 | 1,890 | 1.2 ms | 86 ms | 380.8 | 673,947 | 182,504 |
| 8 | 1,890 | 1.4 ms | 76 ms | 384.3 | 674,575 | 172,193 |
| 9 | 1,890 | 1.1 ms | 50 ms | 386.0 | 674,477 | 154,245 |
| 10 | 1,890 | 2.9 ms | 42 ms | 402.2 | 614,540 | 301,733 |
| 11 | 1,890 | 1.7 ms | 92 ms | 415.1 | 652,523 | 203,216 |
| 12 | 1,890 | 2.3 ms | 74 ms | 416.0 | 630,082 | 268,875 |
| 13 | 1,889 | 1.9 ms | 67 ms | 421.3 | 644,576 | 224,670 |
| 14 | 1,890 | 28 ms | 454 ms | 425.1 | 621,638 | 589,200 |
| 15 | 1,891 | 1.9 ms | 188 ms | 433.4 | 645,397 | 19,985 |
| 16 | 1,890 | 2.5 ms | 1.46 s | 433.8 | 629,295 | 274,831 |
| 17 | 1,890 | 1.8 ms | 73 ms | 435.9 | 646,872 | 17,127 |
| 18 | 1,890 | 2.1 ms | 99 ms | 436.4 | 634,906 | 35,403 |
| 19 | 1,890 | 2.0 ms | 165 ms | 437.3 | 641,319 | 240,099 |
| 20 | 1,890 | 2.1 ms | 76 ms | 438.0 | 631,048 | 48,678 |
| 21 | 1,890 | 2.2 ms | 2.46 s | 438.7 | 633,975 | 22,147 |
| 22 | 1,890 | 1.9 ms | 146 ms | 439.4 | 639,496 | 586,280 |
| 23 | 1,884 | 2.1 ms | 202 ms | 439.9 | 635,903 | 36,880 |
| 24 | 1,896 | 2.2 ms | 312 ms | 440.6 | 633,857 | 591,959 |
| 25 | 1,890 | 2.0 ms | 98 ms | 441.1 | 639,732 | 587,187 |
| 26 | 1,890 | 1.9 ms | 67 ms | 441.4 | 637,257 | 321,115 |
| 27 | 1,889 | 18 ms | 881 ms | 442.0 | 630,161 | 589,056 |
| 28 | 1,883 | 97 ms | 635 ms | 451.0 | 632,369 | 586,177 |
| 29 | 1,897 | 75 ms | 691 ms | 525.8 | 614,249 | 945,895 |
| 30 | 1,891 | 28 ms | 581 ms | 569.3 | 628,950 | 571,943 |

**Diagnosis.** The same command was run again on a fresh database with a sampler (`profile/e5-sampler.sql`: every 5 s the progress of the vacuum of `jobqueue.jobs`, `pg_stat_user_tables`, the size of each index and the wait event of the autovacuum worker) and with `log_autovacuum_min_duration = 0` set on the table with `ALTER TABLE`, so that the server log has every vacuum of it (`profile/e5-repeat-*`). The break-away of the first run did not repeat inside 30 minutes: table plus indexes was 423 to 439 MiB from minute 15 to 30, with the heap at 253 MiB at minute 15 and 241 MiB at minute 30. What the run showed, for the three questions that were asked:

- **Does a vacuum take longer than the time it has?** It comes close. The table had 29 vacuums. The first took 0.1 s, one at about minute 4 took 20.6 s, the median was 47 s, and the last 18 took 42 to 60 s, the last of them 60.4 s. A worker can start in a database about once per `autovacuum_naptime`, which is 60 s on this server, and consecutive vacuums ended a median of 62 s apart (75 s at most): a vacuum as long as the naptime has no time to spare, and the worker was busy in 63% of the 5-second samples (226 of 361). When a vacuum takes longer than the time between starts, dead tuples pile up faster than it removes them, the next vacuum is longer still, and the heap grows. The repeat grew by 10.7 MiB in its last minute, when its vacuum took 60.4 s, and the first run grew by 127 MiB in minutes 28 to 30. The first run had no sampler and no vacuum log, so the second is what fits it and not something that was seen.
- **Is it bound by the cost throttle?** Yes. In 219 of the 226 samples in which a vacuum of the table was running (97%) the worker was waiting in `Timeout/VacuumDelay`, and a vacuum used about 1 s of CPU (0.4 s user, 0.6 s system) in its 50 s. The cost count of a vacuum (1.0 to 1.2 million units, with a 2 ms sleep for every 200) allows 10 to 12 s of sleeping, so most of the time went into waiting to be scheduled again after the sleeps on a machine with 14 to 16 busy backends, which I did not measure directly. The server settings are in `profile/e5-vacuum-settings.txt`.
- **Is one index growing for a reason no setting fixes?** One is, but it is not what broke away. `jobs_idempotency` is the largest index, 107.5 MiB at minute 15 and 122.9 MiB at minute 30 (28% of the total), and it grew about 1 MiB a minute at the end; every vacuum reports it with no deleted and no reusable pages. The keys that the SDK makes for enqueues are random, so deleting finished rows leaves its pages part empty and nothing frees one. The other indexes were level, and so was the heap apart from its truncations. That growth belongs to the index and not to the pace of the vacuum: in the 60-minute run below it was 95.0 MiB at minute 30 and 98.9 MiB at minute 60.

**The setting.** `ALTER TABLE jobqueue.jobs SET (autovacuum_vacuum_cost_delay = 0)` on a fresh database, with nothing else changed, and the same soak (`profile/e5-cost-delay-0-*`). It had 31 vacuums, with a median of 0.69 s and a longest of 6.0 s; the worker was busy in 4 of 361 samples; the dead tuples had a median of 184,000 against 374,500; and table plus indexes was 367 MiB at minute 30 against 438 MiB, and 383 MiB at its largest against 438 MiB. The delay rather than a higher `autovacuum_vacuum_cost_limit`, because the time was spent sleeping (97% of the samples): a higher limit makes the worker sleep less often, but each sleep still waits for the scheduler, and the limit that is high enough depends on the machine, while without the delay a vacuum takes what its reads and writes take. A higher limit was not run. **What it costs:** an unthrottled vacuum dirties up to about 50,000 pages and writes up to about 180 MB of WAL in about a second, and in this 30-minute run the p99 of the load was 1.8 to 6.3 s in six of the eight minutes from minute 13 to 20 (the p99 of the whole run 2.3 s against 0.5 s for the repeat, and 6 minutes with a p99 above 1 s against 1). The cause of those minutes was not found. Migration `0002_jobs_autovacuum_cost_delay.sql` sets this one parameter on the jobs table, and the schema version is now 2.

**Validation: 60 minutes, with migration 0002.** The same command with `--duration 60m`, run from the tree that has the migration, on a fresh database that `jobqueuectl migrate` brought to version 2 (the only setting added by hand was `log_autovacuum_min_duration = 0`, for the log; the table's options in the result show both). The criterion was fixed before the run: after minute 10, the table-plus-indexes size at the end within 5% of its size at minute 30, and no sample after minute 30 more than 10% above the size at minute 30.

**It passed.** Table plus indexes was 367.6 MiB at minute 30 and 376.6 MiB at minute 60, which is +2.45% (the limit is 5%), and the largest size after minute 30 was the last one, +2.45% (the limit is 10%); the 5-second sampler gives the same, +2.46%. The heap was 207.0 MiB at minute 30 and 211.9 MiB at minute 60, `jobs_idempotency` 95.0 and 98.9 MiB, and the other indexes were level (`jobs_pkey` 24.0 and 24.1 MiB). There were 61 vacuums, with a median of 0.69 s and a longest of 5.9 s; the worker was busy in 2 of 721 samples. Throughput did not drift (+0.17%), and all 6,804,000 jobs that were sent started, none of them twice. The tail over the whole run was p50 1.2 ms, p99 367 ms, p99.9 1.9 s and max 3.5 s, and 3 of the 60 minutes had a p99 above 1 s (minutes 29, 57 and 59: 1.07 s, 1.97 s and 3.23 s). The minutes of seconds-long p99 that the 30-minute run with the setting had in the middle did not come back. The index `jobs_idempotency` is still growing slowly, and 60 minutes is too short to say where it settles; the criterion was about the size at the end, and it was met.

| Minute | Jobs/s | p50 | p99 | Table + indexes (MiB) | Rows | Dead tuples |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,874 | 0.94 ms | 12 ms | 72.8 | 112,457 | 193,422 |
| 2 | 1,890 | 0.98 ms | 8.3 ms | 117.9 | 225,856 | 191,978 |
| 3 | 1,890 | 0.96 ms | 21 ms | 166.8 | 339,258 | 191,274 |
| 4 | 1,890 | 0.96 ms | 44 ms | 214.5 | 452,657 | 192,934 |
| 5 | 1,890 | 1.00 ms | 22 ms | 263.2 | 566,056 | 192,536 |
| 6 | 1,890 | 1.0 ms | 25 ms | 311.5 | 679,455 | 188,335 |
| 7 | 1,890 | 1.0 ms | 88 ms | 325.6 | 674,245 | 190,374 |
| 8 | 1,890 | 1.1 ms | 793 ms | 328.0 | 672,702 | 189,492 |
| 9 | 1,890 | 1.0 ms | 117 ms | 330.0 | 673,806 | 189,904 |
| 10 | 1,890 | 1.1 ms | 197 ms | 336.3 | 673,368 | 190,118 |
| 11 | 1,890 | 1.0 ms | 27 ms | 338.4 | 673,714 | 191,011 |
| 12 | 1,890 | 1.0 ms | 33 ms | 339.1 | 673,833 | 190,217 |
| 13 | 1,890 | 1.0 ms | 60 ms | 339.9 | 671,098 | 188,582 |
| 14 | 1,890 | 1.1 ms | 85 ms | 340.7 | 672,069 | 190,513 |
| 15 | 1,890 | 1.1 ms | 56 ms | 341.5 | 671,031 | 189,422 |
| 16 | 1,890 | 1.1 ms | 354 ms | 342.2 | 671,083 | 188,547 |
| 17 | 1,890 | 1.1 ms | 38 ms | 343.4 | 672,304 | 189,282 |
| 18 | 1,890 | 1.1 ms | 57 ms | 338.5 | 672,272 | 193,107 |
| 19 | 1,890 | 1.5 ms | 881 ms | 343.0 | 651,191 | 272,990 |
| 20 | 1,890 | 1.6 ms | 129 ms | 362.1 | 644,906 | 263,376 |
| 21 | 1,890 | 1.2 ms | 88 ms | 371.2 | 658,841 | 241,159 |
| 22 | 1,890 | 1.1 ms | 23 ms | 372.3 | 672,514 | 189,105 |
| 23 | 1,890 | 1.1 ms | 49 ms | 372.4 | 670,886 | 190,362 |
| 24 | 1,890 | 1.2 ms | 34 ms | 372.5 | 670,485 | 190,560 |
| 25 | 1,890 | 1.2 ms | 108 ms | 372.7 | 666,169 | 190,643 |
| 26 | 1,890 | 1.2 ms | 62 ms | 372.9 | 668,493 | 192,503 |
| 27 | 1,890 | 1.2 ms | 40 ms | 373.1 | 664,795 | 189,551 |
| 28 | 1,886 | 3.0 ms | 589 ms | 374.9 | 671,518 | 187,487 |
| 29 | 1,894 | 1.2 ms | 1.07 s | 367.4 | 664,126 | 192,881 |
| 30 | 1,890 | 1.2 ms | 91 ms | 367.6 | 672,381 | 188,784 |
| 31 | 1,890 | 1.3 ms | 213 ms | 367.7 | 663,209 | 188,823 |
| 32 | 1,890 | 1.2 ms | 148 ms | 367.8 | 669,559 | 194,293 |
| 33 | 1,890 | 1.4 ms | 296 ms | 368.1 | 653,550 | 240,372 |
| 34 | 1,890 | 1.3 ms | 226 ms | 369.1 | 658,369 | 249,420 |
| 35 | 1,890 | 1.2 ms | 61 ms | 370.0 | 671,900 | 187,418 |
| 36 | 1,890 | 1.3 ms | 579 ms | 370.1 | 667,652 | 192,154 |
| 37 | 1,890 | 1.3 ms | 82 ms | 370.2 | 668,850 | 188,095 |
| 38 | 1,890 | 1.3 ms | 248 ms | 370.4 | 664,801 | 187,115 |
| 39 | 1,890 | 1.2 ms | 436 ms | 370.5 | 667,821 | 188,984 |
| 40 | 1,890 | 1.3 ms | 238 ms | 370.6 | 664,505 | 190,082 |
| 41 | 1,890 | 1.2 ms | 83 ms | 370.7 | 669,801 | 187,619 |
| 42 | 1,890 | 1.2 ms | 85 ms | 370.8 | 665,228 | 188,598 |
| 43 | 1,890 | 1.2 ms | 105 ms | 370.8 | 665,144 | 188,008 |
| 44 | 1,890 | 1.2 ms | 95 ms | 371.0 | 669,148 | 187,281 |
| 45 | 1,890 | 1.2 ms | 148 ms | 371.0 | 663,755 | 188,099 |
| 46 | 1,890 | 1.2 ms | 42 ms | 371.1 | 663,539 | 189,189 |
| 47 | 1,890 | 1.3 ms | 46 ms | 371.2 | 662,440 | 187,982 |
| 48 | 1,890 | 1.2 ms | 99 ms | 371.2 | 663,704 | 186,633 |
| 49 | 1,890 | 1.2 ms | 201 ms | 371.3 | 667,646 | 187,038 |
| 50 | 1,890 | 1.3 ms | 92 ms | 371.4 | 665,304 | 185,385 |
| 51 | 1,890 | 1.2 ms | 147 ms | 371.4 | 666,223 | 187,211 |
| 52 | 1,890 | 1.2 ms | 64 ms | 371.5 | 661,983 | 186,922 |
| 53 | 1,890 | 1.2 ms | 73 ms | 371.6 | 665,826 | 187,492 |
| 54 | 1,890 | 1.2 ms | 34 ms | 371.6 | 662,951 | 186,695 |
| 55 | 1,890 | 1.2 ms | 108 ms | 371.6 | 666,629 | 188,538 |
| 56 | 1,890 | 1.2 ms | 48 ms | 371.7 | 664,299 | 190,935 |
| 57 | 1,890 | 1.3 ms | 1.97 s | 371.7 | 664,962 | 186,086 |
| 58 | 1,890 | 1.3 ms | 277 ms | 371.9 | 658,862 | 243,562 |
| 59 | 1,890 | 1.4 ms | 3.23 s | 372.4 | 655,178 | 272,113 |
| 60 | 1,890 | 1.3 ms | 125 ms | 376.6 | 668,398 | 188,892 |

### E6: River as a reference

| Run | File | Maximum (jobs/s) | 50%: jobs/s | p50 | p99 | p99.9 | 80%: jobs/s | p50 | p99 | p99.9 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| min | `e6-river-run2.json` | 10,250 | 5,125 | 3.3 ms | 88 ms | 146 ms | 8,200 | 35 ms | 527 ms | 604 ms |
| median | `e6-river-run3.json` | 10,250 | 5,125 | 1.4 ms | 928 ms | 1.13 s | 8,200 \* | 17 ms | 1.53 s | 1.60 s |
| max | `e6-river-run1.json` | 11,469 | 5,734 | 6.8 ms | 693 ms | 850 ms | 9,175 \* | 5.71 s | 11.32 s | 11.44 s |

River's median maximum was 10,250 jobs per second (10,250 to 11,469), 2.7 times the 3,781 of one broker. The difference includes the network hop from the producer to the broker and from the worker to the broker, which River in library mode does not have, the lease with a fencing token that every job here gets, and fair scheduling across tenants; this experiment did not separate them. It is a reference point, not a comparison of like with like. River's 80% phase met the criterion in one of three runs, and the brokers' in two of three.

### What did not match the design: the notify lock

**What was expected.** PostgreSQL commits the transactions that run `pg_notify` one at a time: each takes a database-wide lock at its commit (locktype `object`, classid 1262) and keeps it across the flush of the WAL, which is why `internal/store/pgstore/gate.go` bounds the connections that such transactions hold. Enqueue is such a transaction, so E1's maximum was expected to sit near the ceiling that this lock sets. It does not. The profile is below; the files are in `docs/benchmarks/profile/`.

**Step 1, the ceiling.** The Enqueue statement of the store, as it is and with its `pg_notify` replaced by `SELECT 1`, run by `pgbench` against the migrated schema with no broker running (`pgbench -n -c <clients> -j 4 -T 10 -f <script>`, with `profile/enq-notify.sql` and `profile/enq-nonotify.sql`):

| Clients | Enqueues per second, with `pg_notify` | Without |
| ---: | ---: | ---: |
| 1 | 4,647 | 4,911 |
| 4 | 14,925 | 16,430 |
| 8 | 14,787 | 22,780 |
| 16 | 16,393 | 22,580 |
| 45 | 16,194 | 30,034 |

With the notification the rate stops growing at four clients, at about 15,000 commits per second; without it, it keeps growing to between 22,000 and 30,000. The lock does set a ceiling, and on this machine it is about 15,000 enqueues per second.

**Step 2, E1 is far below it.** E1's maxima for one broker, 2,844 to 4,250 jobs per second, are about a quarter of that. During 30-second fixed-rate runs at 1,500, 3,000 and 6,000 jobs per second (`throughput --brokers 1 --rate <R> --duration 30s`), `pg_stat_activity` was sampled every 0.25 s (`profile/wait-events.txt`). Averaged over every sample of a run, drain included, the number of backends waiting for the notify lock (wait event `Lock`/`object`) was 0 at 1,500 jobs per second, 0.45 at 3,000 and 2.6 at 6,000, while the number of active backends running on a CPU, with no wait event, went from 1.4 to 6.8 to 14.7, on 8 cores. In a separate 20-second run at 6,000 jobs per second, `pg_locks` sampled every 0.25 s showed exactly one granted `AccessExclusiveLock` on locktype `object`, classid 1262, objid 0, and on average 11.5 waiting for it (up to 13) in each of the 68 samples, every one of which found the lock in use (`profile/pg-locks-6000.txt`): there the queue behind the lock is close to the 15 connections that the gate lets notifying calls hold. At 3,000 jobs per second, below E1's median maximum, the queue was short (0.45 on average) and the lock passed 3,000 commits per second, a fifth of its ceiling.

**Step 3, removing the lock from Enqueue does not move the knee.** A scratch copy of the tree in which the `pg_notify` of Enqueue is replaced by `SELECT 1` (`profile/no-enqueue-notify.patch`; it was never part of the code), with one broker and 30-second fixed rates. At 6,000 jobs per second offered it delivered 4,129 jobs per second, against 3,514 for the tree as it is; at 10,050 it delivered 3,147, against 3,139 to 4,546 in five runs of the tree as it is and 3,657 to 5,362 in the six probes of the first series of E1 at that rate. Its wait events show no wait on the lock and, in its place, waits for the WAL write lock; the mean number of backends running on a CPU was 7.1, 13.9 and 15.9 at 3,000, 6,000 and 10,050 jobs per second.

**What follows, and what was not shown.** On this machine the enqueue-side notify lock is not what limits the system at the rates it reaches: taking it out did not raise the delivered rate beyond the spread of the tree as it is. What the profile does show is a machine that is out of CPU at and past the knee: at 6,000 jobs per second and above, 14 to 16 backends run on 8 cores, `top` puts the PostgreSQL processes at about 0.9, 2.1 and 3.9 cores and the benchmark process at about 0.7, 0.9 and 1.0 cores at 1,500, 3,000 and 6,000 jobs per second (readings of `top` that I took by hand and no file holds), and beyond the knee the delivered rate falls below what a probe just under it sustained (2,633 to 3,907 jobs per second delivered at offers of 5,153 to 7,562 in the first series, against 4,999 sustained at 5,075). I did not isolate the CPU as the cause, which would take a CPU profile of PostgreSQL that this run did not make, and I do not explain the factor of 1.5 between runs of the same command.

### Duplicate starts

Every result carries `duplicate_starts`, the number of times a job that had already started was started again. Across the 422 results of the M2 runs (everything in `docs/benchmarks/` outside `real-network/`) it is 0 in 416 and non-zero in six. All six are probes that did not meet the sustained criterion, at rates above the maximum found for that configuration, and each was far behind: it delivered 904 to 3,147 jobs per second against 4,250 to 10,050 offered, and its longest wait was 38 to 111 s. None is a sustained probe, a 50% or 80% phase, an E3, E4 or E2 notify run, or any of the four soaks (3,402,000 jobs sent and started in each 30-minute run, 6,804,000 in the 60-minute run, none twice). Below saturation it was 0 everywhere.

The six are `e1-3brokers-run1.json` (6,359 jobs per second offered, 1,483 duplicates), `e1-3brokers-run3.json` (4,484, 22,975), `e2-coalesce-run2.json` (`ack_batch_1` at 4,250, 58,978), `exploratory/e1-wide-range-reused-db-1broker-run1.json` (7,562, 28,784), and two fixed-rate profile runs at 10,050 (`profile/fixed-rate-no-enqueue-notify-10050.json`, 67,103; `profile/reused-vs-fresh-overload-between.json`, 46,314).

The cause is not established. A producer call that times out and is retried can create a second job if the first one was pruned in between, but these probes keep finished jobs for 24 hours, so nothing was pruned. The other candidate is that a lease ran out and the job was started again. Every one of the six had a longest wait above the 30 s lease TTL, which fits, but other overloaded probes with waits as long had no duplicate, and four further probes at 10,050 jobs per second on fresh databases, with the table sampled every 3 to 4 s (`profile/duplicate-diagnostic-run*.json` and `-rows.txt`), had none. There is therefore no row-level evidence of whether those jobs were started again after their lease ran out or were created twice.

## Real network: three machines

Everything above ran on one laptop, with no network between the load, the brokers and PostgreSQL. This section runs E1 and E3 again with every hop on a real network, so that the throughput and the noisy-neighbour figures no longer come from one machine only. The figures above are left as they were.

### Protocol

This protocol was committed before any of its runs; the results were added below it afterwards, and nothing in it was changed after the first run.

- **Machines.** Three DigitalOcean dedicated-CPU Droplets of size `c-4` (4 dedicated vCPUs, 8 GB of memory) in region `sfo2`, running Ubuntu 24.04, on the region's default private network:
  - `db` runs PostgreSQL 17 from the PostgreSQL project's apt repository, with the packaged configuration, except that it also listens on its private address and admits the other two machines. `wal_sync_method` is the Linux default, `fdatasync`, which asks the disk to flush on every commit, where the M2's `open_datasync` left the drive's write cache alone. The results name every other setting, of those that the M2 file lists for durability and memory, whose value differs from the M2 server's.
  - `broker` runs `jobqueue-server`: one process, or three for the three-broker runs.
  - `client` runs `jobqueue-bench`, which holds the producers, the workers and the meter, so that every latency is still read on one clock.
- **Why three.** A broker is a stateless tier in front of PostgreSQL, and in the deployment that the Helm chart describes the workers, the brokers and the database are on different machines. With two machines one of the two hops, client to broker or broker to database, would stay on loopback. Every connection here crosses the private network: gRPC from the client to the brokers, the brokers' pools to PostgreSQL, and the harness's own pool (migration, clean-up, the environment record) to PostgreSQL.
- **Software.** The tree of the commit that adds this protocol: main at `cb13f2e` plus the `--broker-addrs` option of the harness, which starts no broker and dials the given ones. The broker, the SDK and the schema are those of `cb13f2e`. It is not the tree of the M2 runs, `8f72a3c`: the changes since (#65, migration 0002 from #67, #78, #90) are in it. A difference from the figures above is therefore the network, the hardware and those commits together, and this section does not separate them. The binaries are built for linux/amd64 with Go 1.27.3 and `CGO_ENABLED=0`; `real-network/build.txt` has the commit, `go version -m` and the SHA-256 of each.
- **Brokers.** `jobqueue-server --insecure` (plaintext and no tokens, as the harness's own brokers run), gRPC on the private address on ports 7070, 7072 and 7074, `--log-level error` (the harness's own brokers log errors only), `--scheduler` as the experiment says and every other flag at its default (a pool of 20 connections). They are started for each run and stopped after it with `SIGTERM`.
- **Every run starts on a database that was just created** (`dropdb`, `createdb`) and migrated with `jobqueuectl migrate`, before its brokers start.
- **Quiet machines.** Nothing else runs on the three machines, and the apt timers and unattended upgrades are stopped (`real-network/provision.sh`). Before each run the script waits until the 1-minute load average of every machine is 1.00 or lower, for at most 300 s, and the run log states the wait and the loads before and after. It also states, for every machine, the share of its CPU time over the run that was busy and the share that was stolen (from `/proc/stat`), so that a run on a machine that was not quiet can be seen.
- **Commands.** Those of E1 and E3, with `--broker-addrs` added:
  - R1, E1 with one broker: `jobqueue-bench throughput --broker-addrs <broker>:7070 --find-max --lo 500 --hi 8000 --steps 5 --duration 30s --payload-bytes 64 --concurrency 64`.
  - R2, E1 with three brokers: the same with three addresses. The three processes share the 4 vCPUs of the broker machine, but not with PostgreSQL or the load.
  - R3, E3: `jobqueue-bench noisy --scheduler fifo --broker-addrs <broker>:7070` with the broker started with `--scheduler fifo`, and the same with `drr`. The harness cannot check the scheduler of a broker it did not start; the run log has the command line of every broker process.
  - Each command runs three times, one after the other, in the order R1, R2, R3 FIFO, R3 DRR. `real-network/run.sh` is the script as run.
- **A maximum that is only a lower bound.** If any run of R1 or R2 reports `max_is_lower_bound` (no probe failed, so the search never found the top), that configuration runs three more times with `--hi 16000 --steps 6`, and those three are the figures that count. Both series are committed.
- **The network and the disk, measured on their own,** before the runs: the round trip between each pair of machines (`ping -c 100 -i 0.2`), `pg_test_fsync -s 2` on the database's disk, and the Enqueue statement of the notify-lock profile (`profile/enq-notify.sql`) under `pgbench` with 1, 4 and 16 clients for 10 s each, once on `db` itself and once from `broker` over the network. That last pair is what the network costs the database hop with no broker in the way. The machine records (`lscpu`, memory, disk, kernel) and the PostgreSQL settings, in the format of the M2 file, go next to them.
- **What "it holds" means, fixed before the runs.**
  - The throughput holds if R1's median maximum is at least 2,844 jobs per second, the lowest of the three M2 runs, and its 50% phase meets the sustained criterion in all three runs.
  - The isolation holds if, in every DRR run of R3, tenant B's p99 wait is under 1 s and at least 100 times lower than the median p99 of the FIFO runs.
  - Neither compares like with like, for the reasons under Software. They say whether the behaviour that the README describes survives a real network, not by how much a figure moved.
- **What is reported.** Tables in the form of those of E1 and E3, with every run; the measurements of the network and the disk; and under `docs/benchmarks/real-network/` the raw JSON, the run log, the machine records and the settings.

### Results

The runs that count ran on 2026-12-12 from 10:48:55Z to 12:03:10Z, and the network and disk measurements before them, which ended at 10:34:18Z and 10:35:24Z (`real-network/progress.txt`), all in `sfo2`. The machines were Intel Xeon Platinum 8168 at 2.70 GHz with 4 vCPUs, 8 GB of memory and a 50 GB disk, on Linux 6.8.0 (`real-network/machine-*.txt`), with PostgreSQL 17.12 from the PostgreSQL project's repository. The binaries were built at `4acdd3a`, whose Go sources, `go.mod` and `go.sum` are those of `30f62d2`, the commit that adds the protocol (`real-network/build.txt`). The script was `real-network/run.sh` as of `4f2f56f`, for the reason in the next paragraph.

**What went wrong first, and is not used.**
- A first attempt on 2026-12-09 was cut off during its first run when the cloud account was locked. Its machines were deleted before anything was copied off them, so nothing from it is kept.
- On 2026-12-12 the first pass of R1 started under a quiet-machine check that did not read the loads of the broker and database machines: `run.sh` ran `cut -d' '` over ssh, which drops the quotes, so the remote `cut` failed and printed nothing, and the empty readings passed the comparison with 1.00. The run log shows it as `broker , db `. Run 1 of that pass finished, with a maximum of 500 jobs per second, and run 2 was stopped part way. Both are in `real-network/discarded-quiet-check/` and in no figure. `4f2f56f` fixed the check, and R1 started again from run 1. The network and disk measurements come from that first pass, because they do not use the check.

**Quiet machines.** Every run started with the 1-minute load of every machine at 1.00 or lower, after a wait of 0 to 70 s (`real-network/run-log.txt`). Stolen CPU time was at most 0.36% of any machine's in any run. Over the runs the client was 12% to 15% busy, the broker 21% with one broker, 28% to 29% with three and 12% to 15% in E3, and the database 50% to 58% in E1 and 39% to 58% in E3.

**The network and the disk.** Round trips over the private network, average (minimum to maximum) of 100 pings with none lost (`real-network/round-trips.txt`): client to broker 0.70 ms (0.48 to 1.61 ms), client to database 0.62 ms (0.39 to 1.46 ms), broker to database 0.57 ms (0.43 to 1.84 ms). `pg_test_fsync` on the database's disk: 1,788 `fdatasync` calls per second for one 8 kB write (559 µs each), and 1,855 for `open_datasync` (`real-network/pg-test-fsync.txt`). The Enqueue statement of the notify-lock profile under `pgbench`, in commits per second (`real-network/pgbench-enqueue.txt`), beside the M2's figures from that profile:

| Clients | On the database machine | From the broker machine | M2 |
| ---: | ---: | ---: | ---: |
| 1 | 968 | 691 | 4,647 |
| 4 | 1,560 | 1,543 | 14,925 |
| 16 | 1,484 | 1,424 | 16,393 |

With one client the network costs the database hop 29% of the rate; with 4 and 16 clients, 1% to 4%. On this disk the statement alone stops at about 1,500 commits per second, about a tenth of what it reached on the M2.

**Settings.** Of the settings that decide durability and memory, which the M2 file lists, only `wal_sync_method` differs from the M2 server: `fdatasync` here, `open_datasync` there. `synchronous_commit`, `fsync`, `full_page_writes`, `wal_level`, `shared_buffers`, `effective_cache_size`, `work_mem`, `max_wal_size`, `checkpoint_timeout`, `max_connections`, `autovacuum` and `autovacuum_naptime` have the same values (`real-network/postgresql-settings.txt`).

**R1 and R2: throughput and latency.** All three runs of each configuration found the same maximum, so the rows are in run order and not labelled min, median and max.

One broker.

| Run | File | Maximum (jobs/s) | 50%: jobs/s | p50 | p99 | p99.9 | 80%: jobs/s | p50 | p99 | p99.9 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| run 1 | `e1-1broker-run1.json` | 500 | 250 | 3.8 ms | 5.7 ms | 9.9 ms | 400 | 4.5 ms | 7.6 ms | 22 ms |
| run 2 | `e1-1broker-run2.json` | 500 | 250 | 3.9 ms | 6.1 ms | 11 ms | 400 | 4.4 ms | 7.4 ms | 10 ms |
| run 3 | `e1-1broker-run3.json` | 500 | 250 | 3.9 ms | 6.2 ms | 8.7 ms | 400 | 4.3 ms | 7.3 ms | 9.8 ms |

Three brokers.

| Run | File | Maximum (jobs/s) | 50%: jobs/s | p50 | p99 | p99.9 | 80%: jobs/s | p50 | p99 | p99.9 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| run 1 | `e1-3brokers-run1.json` | 500 | 250 | 4.5 ms | 7.1 ms | 9.1 ms | 400 | 5.1 ms | 16 ms | 94 ms |
| run 2 | `e1-3brokers-run2.json` | 500 | 250 | 4.3 ms | 6.9 ms | 10 ms | 400 | 4.8 ms | 9.2 ms | 21 ms |
| run 3 | `e1-3brokers-run3.json` | 500 | 250 | 4.5 ms | 7.3 ms | 11 ms | 400 | 5.1 ms | 247 ms | 309 ms |

500 jobs per second is the bottom of the search range and the only rate that passed. In every run the probes that followed failed at 4,250, 2,375, 1,438, 969 and 734 jobs per second, so the highest sustained rate lies between 500 and 734, and the grid of the protocol cannot place it closer. Those failed probes delivered 631 to 672 jobs per second with one broker and 586 to 630 with three, whatever the rate offered. No run reported `max_is_lower_bound`, so the wide range did not run. The 50% and 80% phases met the sustained criterion in all six runs. At those rates the enqueue-to-start latency was 3.8 to 5.1 ms at p50, against 0.97 ms at p50 on the M2 at 1,891 jobs per second. The p99 was 5.7 to 16 ms, except in the 80% phase of the third three-broker run: 247 ms at p99 and 309 ms at p99.9.

**R3: a small tenant behind a flood.** Tenant B's wait over its 300 jobs. Each cell is the median of three runs, with the minimum and the maximum in brackets.

| Scheduler | B p50 | B p90 | B p99 | B p99.9 and max | A's last job started (s after the start) |
| --- | ---: | ---: | ---: | ---: | ---: |
| `fifo` | 49.02 s (48.82 s to 49.38 s) | 59.51 s (59.31 s to 60.06 s) | 61.83 s (61.64 s to 62.46 s) | 62.13 s (61.93 s to 62.65 s) | 70.0 (69.8 to 70.3) |
| `drr` | 9.0 ms (8.8 ms to 9.7 ms) | 43 ms (42 ms to 67 ms) | 107 ms (91 ms to 188 ms) | 160 ms (144 ms to 255 ms) | 74.9 (74.5 to 76.9) |

Tenant A's 100,000 jobs were enqueued in batches of up to 64 jobs per call (`EnqueueBatch`), in 7.6 to 8.8 s, and the last of them started 70 s after the start under FIFO and 75 s under DRR. On the M2 that took 32 s, against a nominal capacity of 4,000 jobs per second in both places. Under FIFO B's p99 was 61.8 s, against 28.5 s on the M2. Under DRR it was 107 ms (91 to 188 ms), against 18 ms on the M2, and A finished about 5 s later than under FIFO, against 0.8 s on the M2.

**Against the criteria fixed before the runs.**
- **The throughput does not hold.** R1's median maximum is 500 jobs per second, below the 2,844 the criterion asks for. Its 50% phase met the sustained criterion in all three runs, which is the criterion's other half.
- **The isolation holds.** In every DRR run tenant B's p99 was under 1 s (107, 91 and 188 ms), and 579, 676 and 329 times lower than the median FIFO p99 of 61.83 s, where the criterion asks for 100.

**What limits the rate here, and what was not shown.**
- Three brokers sustained what one did, and delivered slightly less in the failed probes.
- Neither the broker machine nor the client was near its CPU: 21% to 29% busy and 12% to 15% busy.
- The database machine was 50% to 58% busy.
- The Enqueue statement on its own stops at about 1,500 commits per second on this disk.
- A job of E1 costs one Enqueue transaction of its own, which sends a `NOTIFY`.
- E1's failed probes delivered less than half of that statement's `pgbench` rate. Their leases and acknowledgements commit on the same disk, and what each costs was not measured, so the per-job count of commits does not close the gap on its own.
- E3's flood, which spends one transaction on a batch of up to 64 jobs, was run through at about 1,300 to 1,430 jobs per second (100,000 jobs over the time until A's last job started, which includes the 8 s of enqueueing). That is about twice what E1's failed probes delivered, on the same disk.

That fits a system whose rate is set by how many commits the database's disk can flush, with a single-job enqueue spending a flushed commit on every job. On the M2 those commits did not wait for the drive's cache. It was not shown: no wait events or locks were sampled on these machines, and no setting that flushes less (`synchronous_commit = off`, a faster disk) was tried to see the rate move. The figures say that the fair scheduling carries over to a real network, and that the highest sustained rate of single-job enqueues on these machines, between 500 and 734 jobs per second, is 5.2 to 7.6 times lower than the M2's 3,781.

**Duplicate starts.** None in the 60 results of these runs.

## Kubernetes: the chart and KEDA on DOKS

The Helm chart, the image, the example worker and the KEDA scaler have run together only on kind, in CI's k8s-e2e job, with 2 brokers, at most 5 worker replicas and backlogs of a few hundred jobs (3,000 in the subtest that this section adds). This section runs the same suite, `test/e2e`, on a managed cluster at a scale that the README lists as not measured: more than 3 brokers, more than 4 workers, and a backlog of a million jobs.

### Protocol

This protocol was committed before the cluster existed; the results go below it afterwards.

- **Cluster.** DigitalOcean Kubernetes in `sfo2`, the latest 1.x version the region offers, with a control plane that is not highly available. One node pool of two `c-4` Droplets (4 dedicated vCPUs, 8 GB of memory). The plan was three, but the account's limit of two or three benchmark machines at a time left room for two while another run held one; this was settled before the cluster existed. No load balancer: the suite reaches the brokers through `kubectl port-forward` from the workstation, as it does on kind. Everything carries the tag `credits-2026-12`, and the cluster is deleted, with its associated resources, right after the third run. Brokers, workers, PostgreSQL and KEDA share the two nodes, so a CPU-heavy pod can slow another one down; the pod list of each run shows where each pod ran.
- **Software.**
  - The image `ghcr.io/jason-te-sde/distributed-job-queue:0.1.1`, the released one, pulled from its registry. (The protocol first named the tag `v0.1.1`, which does not exist, since the release publishes the version without the `v`; the first attempt stopped at `Install` on the failed pull, and its files are in `docs/benchmarks/doks/discarded-image-tag/`.) The chart has not changed since that tag. The broker has had one change since: the classification of one more connection error as retryable. The image therefore runs v0.1.1 with the chart of this commit.
  - KEDA 2.21.0 from its Helm chart, the version CI installs, in the namespace `keda`.
  - PostgreSQL is the suite's own pod (`deploy/kind/postgres.yaml`, PostgreSQL 18 on an `emptyDir`): fresh in each run, on whichever node the scheduler picks.
- **Commands.** `docs/benchmarks/doks/run.sh env keda e2e-1 e2e-2 e2e-3`, from the workstation, which runs `go test -tags e2e -run '^TestE2E$' ./test/e2e/` three times, each in a new namespace (`jobqueue-doks-1` to `-3`), with:
  - `JOBQUEUE_E2E_CONTEXT` naming the cluster's context;
  - `JOBQUEUE_E2E_BROKERS=5`;
  - `JOBQUEUE_E2E_MAX_WORKERS=8`;
  - `JOBQUEUE_E2E_BACKLOG=1000000`.

  Every other setting is the suite's and the chart's default. The worker's concurrency is 4, except in `KEDAScalesToZeroAndBack`, which sets 1 on purpose. Each run therefore goes through `Install`, `ProcessesJobs`, `BrokerPodDeletionAndRollingRestartUnderLoad` (40 jobs a second for a minute, one broker pod deleted at 20 s, every broker restarted at 40 s), `KEDAScalesToZeroAndBack` and `LargeBacklogDrains`.
- **What "it holds" means, fixed before the runs.**
  - **Faults and autoscaling.** In each of the three runs, every subtest passes. That includes every assertion the suite makes:
    - all 2,400 jobs of the fault subtest succeeded, none is dead and none took 30 s or more;
    - every broker pod that the run started with was replaced, and 5 are ready after the restart;
    - the worker went from zero replicas to more than one and back to zero.
  - **Scale.** In `LargeBacklogDrains` of each run, all 1,000,000 jobs succeeded, none is dead, and the sink holds 1,000,000 results. The log shows that KEDA asked for the cap of 8 worker replicas, and that more than 4 were ready at once.
- **What is reported.**
  - From each run's log: the enqueue rate of the backlog, the time from the start of the enqueue to the first ready worker and to the peak that was asked for, the drain time and rate, the replica peaks, and the scale-down times.
  - The suite's JSON output, the pods and events of each namespace, the node list with its allocatable resources, and the client and server versions, under `docs/benchmarks/doks/`.
  - When the cluster was created and deleted, and what it cost.

### Results

The runs that count ran on 2026-12-17 from 05:43:57Z to 07:27:58Z (`doks/progress.txt`), on DOKS with Kubernetes 1.37.2 in `sfo2`. The version slug `1.37.2-do.3` is from the cluster's creation, not from a file here. The two `c-4` nodes each offered pods 3,890m of CPU and about 6.3 GiB of memory, on Debian 13 with containerd 2.3.6 (`doks/env.txt`). The workstation ran Go 1.27.3, Helm 4.1.3 and kubectl 1.35.3, with the suite and `run.sh` as of `526c5c5`. kubectl warned that its distance to the 1.37 server is outside the supported skew of one minor version; no command failed.

**What went wrong first, and is not used.** The protocol first named the image tag `v0.1.1`, but the release publishes `0.1.1`. The migration Job's pod could not pull its image, and run 1 failed at `Install` at 05:38:34Z. Run 2 had started when the cause was found, and it was stopped. Their files are in `doks/discarded-image-tag/`. `526c5c5` corrected the tag in the script and the protocol. The two namespaces were deleted, and the three runs started again from run 1 on the same cluster.

**Against the criteria fixed before the runs.**
- **Faults and autoscaling hold.** Every subtest passed in all three runs (`doks/e2e-run{1,2,3}.json`).
  - In the fault subtest, all 2,400 jobs succeeded within 1 s of the end of the load and none was dead. The slowest took 5.71, 5.78 and 8.42 s from enqueue to finish, against the bound of 30 s.
  - Every broker pod was replaced, and 5 were ready after the restart.
  - The worker went from zero to four replicas and back to zero in each run.
- **Scale holds.** In each run, all 1,000,000 jobs of `LargeBacklogDrains` succeeded, none was dead, and the sink held 1,000,000 results. KEDA asked for the cap of 8 worker replicas, and 8 were ready at once.

The backlog:

| Run | Enqueue of 1,000,000 jobs | First worker ready | Cap of 8 first asked for | All succeeded, from the start of the enqueue | From its end | Peak asked for / ready | Back to zero |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| run 1 | 3 min 48.9 s (4,369 jobs/s) | 6.4 s | 27 s | 29 min 8 s (572 jobs/s) | 25 min 19 s | 8 / 8 | 33 s |
| run 2 | 4 min 47.7 s (3,475 jobs/s) | 5.4 s | 24.7 s | 30 min 57 s (538 jobs/s) | 26 min 10 s | 8 / 8 | 33 s |
| run 3 | 5 min 23.5 s (3,091 jobs/s) | 6 s | 26.5 s | 33 min 35 s (496 jobs/s) | 28 min 12 s | 8 / 8 | 27 s |

- The jobs went in calls of 64 from 16 callers, through one `kubectl port-forward` from the workstation to the brokers' Service. kubectl binds a forward to a single broker pod.
- Workers started on the backlog during the enqueue, so the drain overlaps it.
- The times count from the start of the enqueue, except in two columns. "From its end" counts from the end of the enqueue. "Back to zero" counts from the start of the wait for zero ready replicas, against a bound of 2 min; that wait begins after the checks of the sink and of dead jobs, about 2 s after the drain ended.

The other subtests:

| Run | `ProcessesJobs`, 300 jobs: first ready, all done | Fault subtest: last job after the load, slowest job | `KEDAScalesToZeroAndBack`, 500 jobs at concurrency 1: first ready, all done, peak asked for / ready, back to zero |
| --- | --- | --- | --- |
| run 1 | 3 s, 7 s | 1 s, 5.71 s | 3 s, 20 s, 4 / 4, 27 s |
| run 2 | 5 s, 10 s | 0 s, 5.78 s | 6 s, 29 s, 4 / 4, 25 s |
| run 3 | 3 s, 9 s | 1 s, 8.42 s | 5 s, 23 s, 4 / 4, 25 s |

In the fault subtest, the pod was deleted at 20 to 21 s and the Deployment restarted at 40 to 41 s; the load took 59.9 s to 60 s. The kubectl of the port-forward was started 2, 3 and 3 times: a forward ends with the pod it is bound to, and the suite starts its kubectl again.

**What the suite did not check: KEDA took the workers to zero during the drain.** The events of each namespace (`doks/events-run{1,2,3}.txt`) give times to the minute.
- **The dips.** In each run, at least twice while the backlog drained, KEDA "deactivated" the worker Deployment: from 8 replicas to 0, except once from 4 to 0. Each time it activated the Deployment again in the same minute or the next; the events give minutes only. The HPA then scaled the workers up again: the next of these events, and the one when each drain ended, again starts from 8 replicas, except the one from 4.
  - In run 1 that happened about 3 and 4 minutes after the enqueue began; in run 2 about 10 and 12; in run 3 about 8 and 10. The drains took 29 to 34 minutes.
  - In each run one more such event falls in the minute in which the subtest began, and the minute does not say whether it came before the enqueue.
- **The scaler errors.** In the same stretch KEDA reported `KEDAScalerFailed` on its calls to the broker's scaler:
  - 27, 23 and 26 events with `DeadlineExceeded`, and 2, 2 and 3 with `the client connection is closing`;
  - one `FailedComputeMetricsReplicas` and one `FailedGetExternalMetric` from the HPA in each run.

  An event can stand for more than one occurrence. Their last occurrences fall from 2 to 4 minutes after the enqueue began to 9 to 12 minutes before the drain ended, in every run.
- **What is and is not known.** The broker answered those calls with a count of the queue's ready and leased jobs in PostgreSQL, then an aggregate over every ready, leased and dead row of the queue, whose cost grew with the backlog ([#58](https://github.com/jason-te-sde/distributed-job-queue/issues/58); it has since been replaced, see below). While it waited for the drain, the suite also counted the jobs above its base by state, about once a second, with a `GROUP BY` over up to a million rows of the same PostgreSQL. These runs did not time either count or record which of KEDA's calls failed, so they show the errors and the dips together, not that one caused the other.
- **Why the suite passed.** It samples the peaks of the replicas, not the dips. No job was lost: all succeeded, and none was dead. What the dips cost the drain was not measured.
- **The cause, found afterwards from the code.** The runs were not repeated for this; it follows from the broker's code, KEDA 2.21.0's source and the events above.
  - The errors were the broker's own. KEDA sets no deadline on its calls to an external scaler, and a deadline of the caller reads `context deadline exceeded`. `deadline exceeded` is what the broker answers when its own limit runs out. The scaler read the backlog under a limit of 5 s, which covered waiting for a database connection and then the count, so at that backlog the read did not finish within 5 s. Which of the two took the time, and how long, was not measured. KEDA's two calls, the one of its polling loop and the one the HPA makes, go over one connection and so usually reach the same broker, where they wait for the same count and fail together.
  - An error alone does not scale to zero in KEDA 2.21: with no fallback, the ScaledObject is marked not ready and the replicas stay. KEDA scales to zero when the scaler is inactive, without an error, and its last active answer is older than `cooldownPeriod`, 30 s here. One path turns an error into that. When the HPA's call fails, KEDA discards the scaler object of the ScaledObject. A call of the polling loop that fails on the discarded object is dropped with no error and no log line, and the loop reads the scaler as inactive. While the count kept failing, no answer was active, so the cooldown ran out, and the first dropped call took the workers to zero. [The operations guide](operations.md#keda-takes-the-workers-to-zero-while-jobs-are-waiting) has the detail.
- **What changed after these runs.** The scaler waits at most 1 s for a count, and answers with the backlog it read last if that is less than a minute old. It does the same when the count fails. The count itself may now take 30 s and still refresh that backlog. The chart gives the ScaledObject a fallback that keeps the worker's replicas, and at least one, after three failed calls in a row. `LargeBacklogDrains` and `KEDAScalesToZeroAndBack` now fail if the worker is asked for zero replicas after its first scale-up and before the last job has succeeded. The count itself no longer grows with the backlog ([#58](https://github.com/jason-te-sde/distributed-job-queue/issues/58)): it reads the due jobs and the leases through their partial indexes and stops at twice `maxReplicaCount` times `targetBacklog`, which the chart now gives the scaler, 160 with the values of these runs. On a local PostgreSQL holding a backlog of a million jobs and a million finished ones, it read 9 to 17 buffers and took under 0.1 ms, where the aggregate it replaced took 0.50 to 0.55 s ([the plans](benchmarks/scaler-backlog/explain.txt)). None of this had run on DOKS before [the re-run below](#kubernetes-again-the-keda-fixes-on-doks-with-managed-postgresql).

**The runs shared the nodes with the runs before them.** Neither the suite nor `run.sh` deletes a run's namespace. So run 2 ran beside run 1's five idle brokers and its PostgreSQL with a million finished jobs, and run 3 ran beside both. All three PostgreSQL pods ran on the node `djq-pool-3td2dd`, which also held 2 or 3 of each run's 5 brokers (`doks/pods-run{1,2,3}.txt`). Over the three runs the enqueue rate fell from 4,369 to 3,475 to 3,091 jobs per second, and the drain rate from 572 to 538 to 496. No CPU, memory or disk figures were sampled, so whether the earlier namespaces caused this was not measured.

**What it cost.** The cluster was created at 05:23:55Z and deleted at about 07:28:15Z. Its two nodes were gone by 07:29:56Z, when the Droplet, cluster and volume lists showed nothing of it. That is about 2 h 6 min of two `c-4` nodes at $0.125 an hour each: about $0.53 at list price. The control plane of a cluster that is not highly available is free.

**What the figures say.**
- The chart, the image and the scaler ran unchanged on a managed cluster, with 5 brokers, a worker cap of 8 and a backlog of a million jobs.
- No job was lost or dead under a pod deletion and a rolling restart.
- The worker scaled from zero to the cap and back.
- The whole backlog drained in under 34 minutes, on two 4-vCPU nodes that every pod shared. What limits the drain rate on those nodes was not measured.
- At that backlog KEDA's calls to the scaler timed out, and KEDA took the workers to zero in the middle of the drain. The calls ran out the scaler's own limit of 5 s on its read of the backlog, a database connection and then the count. How long the read took was not measured. The scaler and the chart have changed since (see above); [the re-run below](#kubernetes-again-the-keda-fixes-on-doks-with-managed-postgresql) measures the change at that scale.

### Afterwards: the scaler's count on a local PostgreSQL

After these runs, the aggregate that the scaler ran was replaced by a count that stops at a cap ([#58](https://github.com/jason-te-sde/distributed-job-queue/issues/58)). Neither was timed on DOKS. Both were planned and run on the M2 laptop of the Method section, with PostgreSQL 17.10 and `shared_buffers` at 128 MB, against one table built to look like the queue during a drain like these: 1,000,000 due jobs, 10,000 scheduled, 128 leases and 1,000,000 finished jobs, 250,000 of them dead, and another queue with 400 leases. On an empty database the command is `psql -X -e -v ON_ERROR_STOP=1 -d djq_explain -f docs/benchmarks/scaler-backlog/explain.sql`; the script and its output, every statement with its plan, are in `docs/benchmarks/scaler-backlog/`. Each statement was planned with its parameters, and once as the generic plan, made without them, to which PostgreSQL may switch a statement that pgx has cached.

| Statement | Plan | Rows read | Buffers | Time |
| --- | --- | ---: | ---: | ---: |
| The count, cap 100 (the chart's default, 2 × 5 × 10) | `jobs_ready_fifo`, index only; `jobs_leased_expiry` | 100 + 100 | 9 | 0.050 ms |
| The count, cap 160 (these runs, 2 × 8 × 10) | the same | 160 + 528 | 17 | 0.098 ms |
| The count, cap 100, generic plan | the same | 100 + 100 | 9 | 0.048 ms |
| The count of the queue with 400 leases and no due jobs, cap 100 | the same | 0 + 228 | 10 | 0.042 ms |
| The count without a cap (no `maxReplicaCount`), and as a generic plan | the same | 1,000,000 + 528 | 6,041 | 155 ms, 111 ms |
| The aggregate, run twice | sequential scan; `jobs_leased_expiry`; `jobs_dead` | 2,261,056 | 49,229 | 537 ms, 546 ms |
| The aggregate, generic plan | `jobs_ready_fifo`, bitmap; `jobs_leased_expiry`; `jobs_dead` | 1,260,528 | 38,640 | 501 ms |

- The leases are counted through `jobs_leased_expiry`, which has no queue column, so the count reads the leases of every queue until it has found the cap of its own, and all 528 when its queue has fewer than the cap, as at the cap of 160; in the fourth row it passed the 128 of the first queue. The leases are bounded by the work in flight, not by the backlog. An index of the leases by queue would cost a write on every lease and heartbeat.
- Each count is ordered as its index is, though a count needs no order. In a second table, with 100,000 finished jobs stored before 900,000 due ones, the count without the order was planned as a sequential scan, which read 100,000 rows to find 100 and took 27 ms; with the order it read the index, in 0.29 ms. `TestPGHotStatementsDoNotScanTheTable` fails on a count without its order, and on one without its limit.

## Kubernetes again: the KEDA fixes on DOKS, with managed PostgreSQL

The runs above left three gaps ([#104](https://github.com/jason-te-sde/distributed-job-queue/issues/104)). KEDA took the worker to zero in the middle of every drain, after its calls to the scaler failed with `DeadlineExceeded`. PostgreSQL was the suite's own pod on an `emptyDir`. And the changes made afterwards, the scaler's answer from the last backlog with the ScaledObject's fallback ([#102](https://github.com/jason-te-sde/distributed-job-queue/pull/102)) and the capped count ([#103](https://github.com/jason-te-sde/distributed-job-queue/pull/103)), were never run on DOKS. This section runs the same suite again, with those changes, against a managed PostgreSQL.

### Protocol

This protocol was committed and pushed before the cluster and the database existed; the results go below it afterwards.

- **Code.** The tree of the commit that adds this protocol: `main` at `02e76b8`, with #102 and #103, plus `JOBQUEUE_E2E_DATABASE_URL` in the suite, which lets it use a database outside the cluster (`test/e2e`, [testing](testing.md)). The broker, the worker, the scaler and the chart are those of `02e76b8`. The suite and the script record the commit they ran.
- **Cluster.** As on 2026-12-17: DigitalOcean Kubernetes in `sfo2`, the newest patch of the latest 1.x version the region offers, its slug read just before the cluster is created, a control plane that is not highly available, and one node pool of two `c-4` Droplets. No load balancer and no volume or PersistentVolumeClaim. Everything carries the tag `credits-2026-12`.
- **Database.** DigitalOcean Managed PostgreSQL 18, the major version of the suite's pod, one node of size `db-s-4vcpu-8gb` (4 shared vCPUs, 8 GB of memory) in `sfo2`, on the region's default VPC, which the cluster also uses. The brokers, the worker and the suite reach it at its private address with `sslmode=require`. Its trusted sources are the cluster, added once the nodes are Ready, and the runner below.
  - **Why this size.** It is the smallest that does not run out of connections at the chart's defaults. The run can open up to 5 brokers × (a pool of 20 and a listener's own connection) = 105 connections, and 8 worker pods × 4 = 32, pgx's default pool on a 4-vCPU node, plus the migration Job, the suite's client pod and the sampler below: about 140. DigitalOcean allows 25 connections per GB of memory, less 3 that it reserves. That is 97 at 4 GB, too few, and 197 at 8 GB. The server's `max_connections` is recorded. The size also gives PostgreSQL 4 vCPUs, about what the pod had on 2026-12-17, when it shared a 4-vCPU node with 2 or 3 brokers. In the real-network section, a dedicated 4-vCPU database machine was 50% to 58% busy at 500 to 670 jobs per second.
  - **Whether it binds anyway.** The vCPUs are shared, so the run samples the database (below), and the results say whether its sessions waited on the server or on their clients. No CPU figure of the server is part of the protocol.
  - **A fresh database for every run.** Before each run, the script creates an empty database `djq_run<K>` on the server, and the chart's migration Job creates the schema in it. After each run, once its files are written, the script deletes the run's namespace and drops its database. On 2026-12-17 the earlier namespaces stayed and their pods shared the nodes; here each run starts on nodes without the pods of the runs before it, and on a server without their data.
- **Runner.** The suite runs on a `c-2` Droplet (2 dedicated vCPUs) in `sfo2`, on Ubuntu 24.04 with Go 1.27.5, kubectl 1.37.1 and Helm 4.1.3, not on a workstation. It builds the image, reaches the brokers through `kubectl port-forward` as before, and drives the enqueue. On 2026-12-17 the port-forward went from a workstation over the internet, so the two enqueue rates are not compared as like with like.
- **Image.** No release has #102 or #103, so the image is built on the runner with Docker from the commit (`docker build`), saved, and imported into each node's containerd with the node's own `ctr`, from a privileged pod that the script deletes afterwards. No registry and no credential is involved. The tag is not `latest`, so Kubernetes does not pull it. `image.txt` records the image ID and what each node holds.
- **KEDA.** 2.21.0 from its Helm chart, in the namespace `keda`, as on 2026-12-17 and in CI.
- **Commands.** `docs/benchmarks/doks-managed-pg/run.sh env keda image e2e-1 e2e-2 e2e-3 explain`, from the runner. Each `e2e-K` runs `go test -tags e2e -run '^TestE2E$' ./test/e2e/` in a new namespace `jobqueue-doks2-K`, with `JOBQUEUE_E2E_BROKERS=5`, `JOBQUEUE_E2E_MAX_WORKERS=8`, `JOBQUEUE_E2E_BACKLOG=1000000` and `JOBQUEUE_E2E_DATABASE_URL` naming `djq_run<K>`. Every other setting is the suite's and the chart's default, so the subtests are those of 2026-12-17, with the checks that #102 added: `KEDAScalesToZeroAndBack` and `LargeBacklogDrains` fail if the worker is asked for zero replicas after its first scale-up and before the last job has succeeded. The scaler's count is capped at 160 (2 × 8 × 10).
- **What is recorded, for each run,** under `docs/benchmarks/doks-managed-pg/`:
  - the suite's JSON output, and the pods and events of the namespace at the end, as before;
  - every change of the worker Deployment's replicas, asked for and ready, from a watch on the runner, with the time the runner saw it, and every event of the namespace as it came;
  - every 10 s, against the run's database: its sessions by state and wait event, the backlog (the due jobs counted without a cap), and the scaler's count at the cap of 160 under `EXPLAIN (ANALYZE, BUFFERS)`. The uncapped count reads up to a million index entries every 10 s, a load that the runs of 2026-12-17 did not have; the suite itself counts the jobs by state every second;
  - at the end: the brokers' logs, the KEDA operator's log over the run, each broker's `jobqueue_store_call_seconds` and scaler metrics, and the jobs by state and the sink's rows in the run's database.
  - Once, after the three runs: `docs/benchmarks/scaler-backlog/explain.sql` against a new database on the same server, the table of a million due jobs and a million finished ones that was planned on the laptop, so that the two can be compared.
- **What is reported.**
  - Per run: the enqueue rate; the drain rate from the start of the enqueue and the time from its end; the time from the start of the enqueue to the first ready worker, to the cap of 8 first asked for, and to 8 ready; and the replica peaks.
  - **The drops to zero:** per run, how many times the watch saw the worker asked for zero replicas after its first scale-up in `LargeBacklogDrains` and before the last job succeeded, and the same for `KEDAScalesToZeroAndBack`. Expected: none.
  - **The scaler errors:** per run, KEDA's `KEDAScalerFailed` events and their counts, the HPA's failures to get the external metric, the KEDA operator's error lines for the ScaledObject, and the brokers' `scaler backlog read failed` lines. Expected: none.
  - **The count's latency at a backlog of a million jobs, on the managed database:** the plans and times of `explain.sql` there, beside the laptop's; the sampled times of the capped count during each drain, at the largest backlog the sampler saw; and each broker's `jobqueue_store_call_seconds{op="backlog"}`, the time of the whole call as the broker saw it, connection included, since the rolling restart of the fault subtest.
  - Jobs lost or dead: the suite's checks, and the database's counts by state at the end.
  - The database's sessions: how many were active, and on what they waited, during the drains.
  - The versions, the nodes, the database server's settings, and when each resource was created and deleted, and what it cost.
- **What "it holds" means, fixed before the runs.**
  - **Faults and autoscaling, and scale:** as on 2026-12-17. In each run every subtest passes, all 1,000,000 jobs of `LargeBacklogDrains` succeed with none dead and 1,000,000 results in the sink, KEDA asks for the cap of 8, and more than 4 workers are ready at once.
  - **The fix:** in each run, the watch shows no drop of the worker to zero between its first scale-up in `LargeBacklogDrains` and the last job's success, and none in `KEDAScalesToZeroAndBack`.
  - The latency of the count and the scaler errors have no threshold. They are reported as measured.
- **Failures.** Whatever the runs show is published here, failures included. A failure of the system under test, a subtest that fails or a drop to zero, is a result: the run is not repeated, and the next one starts. A run that stops for a cause outside the system under test (the script, the image import, the database's firewall, the cloud) is stopped, its files are kept under `doks-managed-pg/discarded-<cause>/` and named here, and the run starts again from the same step. At most two such restarts in all.
- **Time and money.** Nothing is created before 2026-12-20 10:00Z except the runner. No run starts after 14:30Z; what has not run by then is reported as not run. Everything is deleted by 16:00Z, and the Droplet, Kubernetes, database, volume, load balancer and registry lists are checked to be empty. The cap is $3 at list price. The plan is about 3.5 hours of two `c-4` nodes at $0.125 an hour each and of the database at about $0.18 an hour, and about 9 hours of the runner at $0.0625 an hour: about $2.1.

### Results

The three runs ran on 2026-12-20 from 10:09:00Z to 10:52:53Z, and `explain.sql` from 10:53:31Z to 10:54:03Z (`doks-managed-pg/progress.txt`). Every figure below comes from the files under `docs/benchmarks/doks-managed-pg/`, through `summarize.py` there, whose output is `summary.txt`.

- **The set-up.**
  - The cluster ran DOKS with Kubernetes 1.37.2 (`1.37.2-do.3`, the same slug as on 2026-12-17, read at 10:00Z) in `sfo2`. Its two `c-4` nodes each offered pods 3,890m of CPU and about 6.3 GiB of memory, on Debian 13 with containerd 2.3.6 (`env.txt`).
  - The database was Managed PostgreSQL 18.7 on `db-s-4vcpu-8gb`, with `max_connections` 200 and `shared_buffers` 1,585 MB (`database-settings.txt`, `explain.txt`).
  - The runner was a `c-2` (Intel Xeon Platinum 8168) with Go 1.27.5, kubectl 1.37.1 and Helm 4.1.3, at `2a08453`, the commit that adds the protocol.
  - The image `jq:2a08453265f4` was in both nodes' containerd before the first run (`image.txt`), so no pod pulled it.
- **Nothing went wrong.** No run was stopped or started again, and nothing is discarded.
- **A setting the protocol did not name.** The server ran with `synchronous_commit = off` for `doadmin`, the user that the brokers, the worker, the suite and the sampler all connected as (`database-settings.txt`). So a commit did not wait for its WAL to reach the disk. A crash of the server could have lost transactions that it had already acknowledged. The pod of 2026-12-17 ran PostgreSQL's default, `on`, as do the laptop and real-network sections above. The runs were not repeated with the setting changed.

**Against the criteria fixed before the runs.**
- **Faults and autoscaling, and scale, hold.** Every subtest passed in all three runs (`e2e-run{1,2,3}.json`).
  - In each run, all 1,000,000 jobs of `LargeBacklogDrains` succeeded, none was dead, and the sink held 1,000,000 results.
  - KEDA asked for the cap of 8 workers, and 8 were ready at once.
  - At the end, each run's database held 1,003,200 jobs (300 + 2,400 + 500 + 1,000,000), every one of them succeeded, and 1,003,200 rows in the sink (`final-counts-run{1,2,3}.txt`).
- **The fix holds.** In no run did the watch see the worker asked for zero replicas between its first scale-up and the last job's success, in `LargeBacklogDrains` or in `KEDAScalesToZeroAndBack`. Once KEDA had asked for 8 workers in a drain, it never asked for fewer until the last job had succeeded. On 2026-12-17 it took them to zero at least twice in each drain.

The backlog, against the runs of 2026-12-17:

| Run | Enqueue of 1,000,000 jobs | First worker ready | Cap of 8 asked for / 8 ready | All succeeded, from the start of the enqueue | From its end | Drops to zero | Back to zero |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| run 1 | 1 min 25.9 s (11,648 jobs/s) | 5.4 s | 25.0 s / 26.3 s | 10 min 1 s (1,664 jobs/s) | 8 min 35 s | 0 | 29 s |
| run 2 | 1 min 47.7 s (9,284 jobs/s) | 5.7 s | 25.2 s / 26.7 s | 10 min 3 s (1,659 jobs/s) | 8 min 15 s | 0 | 27 s |
| run 3 | 1 min 54.3 s (8,752 jobs/s) | 4.8 s | 24.3 s / 25.7 s | 10 min 7 s (1,648 jobs/s) | 8 min 12 s | 0 | 27 s |
| 2026-12-17 | 3,091 to 4,369 jobs/s | 5.4 to 6.4 s | 24.7 to 27 s asked for | 29 min 8 s to 33 min 35 s (496 to 572 jobs/s) | 25 min 19 s to 28 min 12 s | at least 2 in each | 27 to 33 s |

- The enqueue, the drain and "back to zero" are the suite's figures. "Back to zero" counts from the start of the wait for zero ready replicas, against a bound of 2 min.
- The first worker ready, the cap and the drops are the watch's (`replicas-run{1,2,3}.txt`), counted from the start of the enqueue: the time the suite logged the end of the enqueue, less the duration it logged.
- The suite's own sampler, which looks every 250 ms, gives 5.5, 6 and 5.1 s for the first worker ready, and 25.1, 25.4 and 24.3 s for the cap.
- The jobs went in as on 2026-12-17: calls of 64 from 16 callers, through one `kubectl port-forward`, here from the runner in the cluster's region.

The other subtests:

| Run | `ProcessesJobs`, 300 jobs: first ready, all done | Fault subtest: last job after the load, slowest job, port-forward starts | `KEDAScalesToZeroAndBack`, 500 jobs at concurrency 1: first ready, all done, peak asked for / ready, back to zero |
| --- | --- | --- | --- |
| run 1 | 2 s, 7 s | 0 s, 5.74 s, 2 | 5 s, 25 s, 8 / 4, 29 s |
| run 2 | 4 s, 9 s | 0 s, 5.75 s, 3 | 5 s, 25 s, 8 / 4, 29 s |
| run 3 | 5 s, 10 s | 2 s, 11.07 s, 2 | 6 s, 26 s, 8 / 8, 29 s |

In the fault subtest, a broker pod was deleted at 20 s and the Deployment restarted at 40 s. The load took 59.9 s. Every job succeeded within 2 s of its end, and the slowest took 11.07 s from enqueue to finish, against the bound of 30 s. The peaks of `KEDAScalesToZeroAndBack` are the suite's. In run 1 the watch saw the eighth worker ready at 24.9 s, just before the last job succeeded and after the suite's last look.

**The scaler errors: none during a drain.**
- **KEDA's events.** No event in any run was `KEDAScalerFailed`, `FailedGetExternalMetric` or `FailedComputeMetricsReplicas`, in the watch of the events or in the list taken at the end (`events-watch-run*.txt`, `events-run*.txt`). On 2026-12-17 each run had 23 to 27 `DeadlineExceeded` events, 2 or 3 `the client connection is closing`, and one of each HPA failure.
- **The brokers.** They logged no `scaler backlog read failed` line, and nothing but the 10 lines of their start (`broker-logs-run*.txt`, which cover the brokers after the rolling restart of the fault subtest).
- **The KEDA operator** logged 49, 47 and 4 `ERROR` lines (`keda-operator-run*.txt`).
  - In runs 1 and 2, 45 and 40 of them are its calls to the scaler, refused while the brokers of the new release were starting, and the errors that follow from those: "no metric specs returned". They fall between 10:09:17Z and 10:09:19Z, and between 10:24:04Z and 10:24:05Z, before the run's first job was enqueued.
  - The other 4, 7 and 4 are KEDA failing to record its own Kubernetes events. The API server rejected events whose action field was empty, and events that named the namespace of the run before, which had been deleted.
  - No error came from a call to the scaler after the brokers had started.
- **The other warnings.** The only `Warning` events in the namespaces are readiness probes of broker pods that were starting.

**The count's latency at a backlog of a million jobs, on the managed database.**
- **The planned table** (`explain.txt`), beside the laptop's (`scaler-backlog/explain.txt`):

  | Statement | Managed PostgreSQL 18.7: heap fetches, buffers, time | Laptop, PostgreSQL 17.10: heap fetches, buffers, time |
  | --- | ---: | ---: |
  | The count, cap 100 | 100, 10, 0.326 ms | 0, 9, 0.050 ms |
  | The count, cap 160 (these runs) | 160, 19, 0.617 ms | 0, 17, 0.098 ms |
  | The count, cap 100, generic plan | 100, 10, 0.287 ms | 0, 9, 0.048 ms |
  | The count of the queue with no due jobs, cap 100 | 0, 10, 0.196 ms | 0, 10, 0.042 ms |
  | The count without a cap, custom and generic plans | 1,000,000, 20,533, 539 ms and 474 ms | 0, 6,041, 155 ms and 111 ms |
  | The aggregate it replaced, run twice | none, 38,640, 996 ms and 1,233 ms | none, 49,229, 537 ms and 546 ms |
  | The aggregate, generic plan | none, 38,640, 1,168 ms | none, 38,640, 501 ms |

  The aggregate's plans have no index-only scan, so they report no heap fetches. The plans are the laptop's. On the managed server, autovacuum had not yet set the visibility map of the rows just inserted when the plans ran. So each index-only scan went to the heap for every row it returned, where in the laptop's recorded run it went for none; the comment in `explain.sql` allows for both. With the cap, the count still read 10 and 19 buffers and took 0.3 to 0.6 ms.
- **During the drains** (`database-run{1,2,3}.txt`), the count at the cap of 160, under `EXPLAIN ANALYZE` every 10 s:
  - It took 1.2, 1.3 and 1.5 ms at the median of the rounds from the start of each enqueue to the last success, and at most 21, 27 and 27 ms.
  - At the largest backlog the sampler saw, 893,073, 885,114 and 882,794 due jobs, 95 to 114 s after each enqueue began, it took 3.7, 18.7 and 3.1 ms and read 5,115, 4,950 and 6,395 buffers.
  - In run 1's round at the peak, the index-only scan of `jobs_ready_fifo` went to the heap 3,020 times to return its 160 rows. The index covers ready jobs only, and it keeps the entry of a job that has been leased until a vacuum removes it. So the scan passed about 2,860 entries of jobs that were no longer ready, and only the heap could tell it so.
- **At the brokers** (`broker-metrics-run{1,2,3}.txt`), `jobqueue_store_call_seconds{op="backlog"}` since the rolling restart:

  | Run | Calls | Mean | p50 | p99 | Slowest |
  | --- | ---: | ---: | ---: | ---: | ---: |
  | run 1 | 181 | 4.9 ms | ≤ 5.8 ms | ≤ 44 ms | ≤ 44 ms |
  | run 2 | 179 | 5.3 ms | ≤ 5.8 ms | ≤ 44 ms | ≤ 87 ms |
  | run 3 | 183 | 6.2 ms | ≤ 3.0 ms | ≤ 87 ms | ≤ 87 ms |

  The quantiles are bucket bounds. A call's time includes taking a connection from the broker's pool and the round trip to the server. No call came near the 1 s that the scaler waits for a read before it answers with the last backlog. On 2026-12-17 the read of the old aggregate did not finish within 5 s.

**The database's sessions** (`database-run{1,2,3}.txt`, the sampler's own left out).
- The run's database had at most 100, 101 and 102 sessions (median 96 to 99), of the 200 the server allows.
- At the median round, 3 to 3.5 of them ran a statement, and at most 28, 25 and 32.
- Summed over each drain's rounds, the active sessions were most often running with no wait event (174, 159, 202), waiting for their client (`ClientRead`: 86, 71, 85), or waiting for a buffer's content lock (`LWLock/BufferContent`: 97, 66, 69). Every other wait event was 15 or fewer.
- Most sessions waited for the brokers and the worker, not on the server, most of the time. The server's CPU was not sampled, so whether its 4 shared vCPUs were close to their limit is not known.

**What changed since 2026-12-17, and what the runs do not separate.**
- **The rates.** The drain ran at 1,648 to 1,664 jobs per second, 2.9 to 3.3 times the 496 to 572 of 2026-12-17, run for run. The enqueue ran at 8,752 to 11,648, 2.7 to 2.8 times the 3,091 to 4,369.
- **What changed at once.**
  - The count is capped and the workers stayed at the cap through the drain.
  - PostgreSQL left the nodes for a managed server, with `synchronous_commit` off.
  - The enqueue came from a machine in the region rather than over the internet.
  - No earlier namespace shared the nodes.
- The runs do not say how much of the change each of these made.
- **The enqueue still slowed run after run**, from 11,648 to 9,284 to 8,752 jobs per second, though each run started on nodes without the earlier runs' pods and on a new database. The drain did not move (1,664, 1,659, 1,648). The cause of the slowdown was not measured; on 2026-12-17 the earlier namespaces were a candidate, and here they were gone.

**What it cost.**
- **The runner.** The first runner, for the tests and the preflight, ran from 04:27:39Z to about 05:28Z. The second ran from 09:25:29Z to 10:54:47Z.
- **The cluster and the database.** Both were created at 10:00:24Z and 10:00:30Z and deleted at 10:54:47Z. The nodes were gone by about 10:57:30Z.
- **The check.** At about 10:58Z the Droplet, Kubernetes, database, volume, load balancer and registry lists were empty.
- **The money.** At list price that is about 2.5 hours of a `c-2` at $0.0625 an hour, 57 minutes of two `c-4` at $0.125 an hour each, and 54 minutes of the database at $0.1817 an hour, the price DigitalOcean lists for this size: about $0.56, or $0.62 if each resource is billed by the whole hour.

**What the figures say.**
- **The fix held at scale.** With #102 and #103, at the scale of 2026-12-17, KEDA did not take the workers to zero in any of three drains of a million jobs. No call to the scaler failed after the brokers had started.
- **The count stayed cheap.** At a backlog of a million jobs on a managed database, it took 0.6 ms on the table built for it, 1 to 27 ms in the middle of a drain, and at most 87 ms per call as the broker saw it.
- **Nothing was lost.** No job was lost or dead under a pod deletion, a rolling restart and the autoscaler, with the queue on a managed PostgreSQL.
- **The rates are not like for like.** The drain was three times as fast as on 2026-12-17, but with the server not flushing its commits and with four other changes at once; these runs do not attribute it.

## How to reproduce

1. Use a machine you can leave alone, with a local PostgreSQL 15 to 18 and `synchronous_commit = on`. Quiet other work.
2. For every run, create an empty database (`createdb jobqueue_bench`; drop and create it again for the next run). The harness migrates the schema itself, with the same migrations as `jobqueuectl migrate`. Point it at the database with `--database-url` or `$JOBQUEUE_DATABASE_URL`.
3. Record the machine and the server settings as described under Method.
4. From the `bench` directory (it is a separate Go module): `go run ./cmd/jobqueue-bench <experiment> ...`, three times each, with the commands in the table above. One JSON line per result goes to standard output and a summary to standard error; `--out <file>` appends the JSON to a file.
5. Commit the raw outputs next to this file and update the tables from the median runs.

## Caveats

- Above the real-network section: one laptop, with PostgreSQL on the same machine, no network between the broker and the database, and the benchmark process sharing the CPU with both. The real-network section shows how far its throughput moved on servers with a remote database.
- Four set-ups were measured: the M2, the three DigitalOcean machines of the real-network section, the two-node DOKS cluster of the Kubernetes section, and the same kind of cluster against a managed PostgreSQL in the re-run. Nothing here is a claim about other hardware.
- The DOKS runs ran once each, on one day, on two nodes that every pod shared, beside the namespaces of the runs before them. No CPU, memory or disk figures were sampled there.
- The DOKS re-run also ran three times on one day. Its managed PostgreSQL had `synchronous_commit` off, which the other sections did not, and its CPU was not sampled. Its rates are therefore not compared as like with like with any other section's.
- The real-network runs ran once, on one day, on cloud machines with dedicated vCPUs on shared hosts; at most 0.36% of their CPU time was stolen in any run. The disk of those machines was not measured beyond `pg_test_fsync` and `pgbench`.
- The maxima are the highest rate that passed one probe, and they move by up to a factor of 1.5 between runs of the same command (E1). The latency figures are meaningful on a quiet machine and not otherwise.
- The server flushes the WAL the way the macOS default does (see Method), which makes a commit cheaper than on a server disk that flushes on every commit, and therefore makes the notify lock cheaper than it would be there: the ceiling of about 15,000 commits per second below is not a figure for a server.
- PostgreSQL serializes every transaction that commits a `NOTIFY` (see the section above), so a workload of many small enqueues has a ceiling of its own on any hardware; on this machine it measured about 15,000 commits per second for the enqueue statement alone, which the whole system did not reach.
- CI figures are smoke only.
- E1 to E4 and E6 were measured on `8f72a3c`; later commits were not measured again (see the top of this file).
- River runs in library mode, with no network hop and no broker.
- Results are for the defaults named in the commands (lease 30 s, margin 3 s, quantum 8). Other settings were not measured.
- `--payload-bytes` has a floor of 16, because every payload starts with a 16-byte stamp. The payloads of the runs are 64 bytes; larger payloads were not measured.

## Files

Everything under `docs/benchmarks/`:

- `e1-1broker-run{1,2,3}.json`, `e1-3brokers-run{1,2,3}.json`: E1.
- `e2-batch-run*.json`, `e2-coalesce-run*.json`, `e2-notify-run*.json`: E2.
- `e3-fifo-run*.json`, `e3-drr-run*.json`, `noisy-neighbor.svg`: E3 and its graph.
- `e4-kill-worker-run*.json`, `e4-kill-broker-run*.json`: E4.
- `e5-soak.json`: the first run of E5, one line per minute and a summary. `e5-soak-0002.json`: the 60-minute validation with migration 0002.
- `e6-river-run*.json`: E6.
- `postgresql-settings.txt`: the machine and the server settings.
- `run-log.txt`: every run with its command as run, the time it started and took, and the 1-minute load average before and after it.
- `profile/`: the notify-lock profile (the statement, the scripts, the wait events, the patch of the scratch copy, and the fixed-rate runs), and for the E5 follow-up the sampler's query, the sampler's output of the three runs (`e5-*-samples.jsonl`, one line every 5 s), the autovacuum and checkpoint entries of the server log (`e5-*-autovacuum.log`), the soak results of the repeat and of the run with the setting (`e5-repeat-soak.json`, `e5-cost-delay-0-soak.json`) and the server's vacuum settings.
- `exploratory/`: the first series of E1, which is not used (see E1).
- `scaler-backlog/`: the scaler's count and the aggregate it replaced, on a local PostgreSQL. `explain.sql`, the script as run, and `explain.txt`, its output.
- `doks/`: the Kubernetes section. `e2e-run{1,2,3}.json`, the suite's `go test -json` output, with their empty `.stderr` and their exit statuses in `done-{1,2,3}`; `pods-run*.txt` and `events-run*.txt`, each namespace's pods and events right after its run; `env.txt` (the tools' versions and the nodes) and `keda-pods.txt`; `progress.txt` (one line per step); the script `run.sh`; and `discarded-image-tag/`, the first attempt that is not used.
- `doks-managed-pg/`: the Kubernetes re-run on managed PostgreSQL.
  - `e2e-run{1,2,3}.json`, the suite's `go test -json` output, with their empty `.stderr` and their exit statuses in `done-{1,2,3}`.
  - What the runner sampled during each run: `replicas-run*.txt`, the watch of the worker's replicas; `events-watch-run*.txt`, the events as they came; and `database-run*.txt`, the database sampler.
  - What was read at the end of each run: `pods-run*.txt` and `events-run*.txt`; `broker-logs-run*.txt` and `broker-metrics-run*.txt`; `keda-operator-run*.txt`; and `final-counts-run*.txt`.
  - `explain.txt`, the output of `scaler-backlog/explain.sql` on the managed server.
  - The set-up: `env.txt`, `database-settings.txt`, `image.txt` and `keda-pods.txt`.
  - The progress: `progress.txt` (one line per step), and `setup.log` and `runs.log` (the script's output).
  - The scripts: `run.sh`, and `summarize.py` with its output `summary.txt`, from which every figure of the section comes.
  - `observations.md`, the steps taken by hand, with their times and results.
- `real-network/`: the real-network section. `e1-1broker-run*.json`, `e1-3brokers-run*.json`, `e3-fifo-run*.json`, `e3-drr-run*.json` and their `.stderr` summaries; `run-log.txt` (every run with its waits, loads, broker command lines and CPU shares) and `progress.txt` (one line per step); `machine-*.txt`, `postgresql-settings.txt`, `round-trips.txt`, `pg-test-fsync.txt` and `pgbench-enqueue.txt`; `build.txt`; the scripts `provision.sh` and `run.sh`; and `discarded-quiet-check/`, the first pass of R1 that is not used, with its run log and the script's output.
