# distributed-job-queue

[![CI](https://github.com/jason-te-sde/distributed-job-queue/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/jason-te-sde/distributed-job-queue/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/jason-te-sde/distributed-job-queue.svg)](https://pkg.go.dev/github.com/jason-te-sde/distributed-job-queue)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A distributed job queue for Go services, backed by PostgreSQL. Stateless gRPC brokers hand jobs to workers as leases with fencing tokens, share each queue fairly between tenants, and scale workers on Kubernetes through KEDA.

Delivery is at-least-once: a worker can stall past its lease, so a job can run twice. Every lease carries a fencing token that grows by one, and the broker refuses any report from an older lease. A downstream store that keeps the highest token it has seen for a job, or is idempotent, applies each effect once. See [docs/guarantees.md](docs/guarantees.md) for a stalled worker being fenced, step by step, and for each guarantee with the tests that prove it.

## Features

- Leases with heartbeats, fencing tokens, and retries with exponential backoff and jitter.
- Idempotent enqueue, delayed jobs, cancellation, and a dead state with requeue.
- Weighted fair sharing between tenants (deficit round robin).
- Long-poll leasing on any broker, woken by `LISTEN/NOTIFY`, with a fallback poll.
- Go SDK, the `jobqueuectl` admin CLI, Prometheus metrics, TLS and per-role tokens.
- Helm chart, and a KEDA external scaler that scales workers from zero on the backlog.
- Decision logic written as pure state machines and checked by a deterministic simulator, 500 seeds on every CI run.

## Quick start

Requirements: Go 1.26 or newer, PostgreSQL 15 to 18, Linux or macOS.

```sh
createdb jobqueue
export JOBQUEUE_DATABASE_URL='postgres://localhost:5432/jobqueue?sslmode=disable'

go build -o bin/ ./cmd/jobqueue-server ./cmd/jobqueuectl

bin/jobqueuectl migrate        # applied=2 version=2
bin/jobqueue-server --grpc-addr 127.0.0.1:7070 --database-url "$JOBQUEUE_DATABASE_URL"
```

Enqueue a job. This and the worker below are the bodies of the examples in [example_test.go](example_test.go):

```go
ctx := context.Background()

conn, err := jobqueue.Dial("127.0.0.1:7070", jobqueue.WithInsecure())
if err != nil {
	log.Fatal(err)
}
defer func() { _ = conn.Close() }()

producer := jobqueue.NewProducer(conn, jobqueue.ProducerOptions{Tenant: "acme"})
res, err := producer.Enqueue(ctx, jobqueue.EnqueueParams{
	Queue:          "thumbnails",
	Payload:        []byte(`{"seed": 7, "size": 1024}`),
	IdempotencyKey: "thumbnail-7",
})
if err != nil {
	log.Fatal(err)
}
fmt.Printf("job %d, deduplicated: %t\n", res.ID, res.Deduplicated)

info, err := producer.Get(ctx, res.ID)
if err != nil {
	log.Fatal(err)
}
fmt.Printf("job %d is %s after %d of %d attempts\n", info.ID, info.State, info.Attempts, info.MaxAttempts)
```

Run a worker:

```go
conn, err := jobqueue.Dial("127.0.0.1:7070", jobqueue.WithInsecure())
if err != nil {
	log.Fatal(err)
}
defer func() { _ = conn.Close() }()

worker := jobqueue.NewWorker(conn, jobqueue.WorkerOptions{Queue: "thumbnails", Concurrency: 16})
err = worker.Handle(func(ctx context.Context, j *jobqueue.Job) error {
	// j.Token() is the fencing token of this lease. Send it with every
	// write to a downstream system, and have that system refuse a write
	// whose token is lower than one it has already seen for the job.
	fmt.Printf("job %d, attempt %d, token %d: %s\n", j.ID, j.Attempt, j.Token(), j.Payload)
	j.SetResult([]byte("done"))
	return nil
})
if err != nil {
	log.Fatal(err)
}

// Run returns after ctx ends and the running handlers have finished or
// been given back.
ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
if err := worker.Run(ctx); err != nil {
	log.Fatal(err)
}
```

Or use the CLI:

```sh
bin/jobqueuectl --insecure --addr 127.0.0.1:7070 enqueue --queue thumbnails --payload-string hello
bin/jobqueuectl --insecure --addr 127.0.0.1:7070 get 1
bin/jobqueuectl --insecure --addr 127.0.0.1:7070 stats --queue thumbnails
```

A broker on a non-loopback address refuses to start without TLS and a tokens file, unless it is given `--insecure`.

## Kubernetes

```sh
kubectl create secret generic jobqueue-database --from-literal=url='postgres://...'
helm install jobqueue deploy/helm/jobqueue \
  --set tokens.secretName=jobqueue-tokens \
  --set tls.secretName=jobqueue-tls
```

The chart runs the brokers with a PodDisruptionBudget and a migration hook. With `--set example.enabled=true --set example.keda.enabled=true` it also deploys an example worker and a KEDA `ScaledObject` that scales it on the backlog. [docs/operations.md](docs/operations.md) covers tokens, TLS, chart values, flags and metrics.

## Performance

| Measurement | Result | Setup |
| --- | --- | --- |
| Sustained throughput, one broker | 3,781 jobs/s (median of 3 runs) | Apple M2 laptop, PostgreSQL 17 on the same machine |
| Enqueue-to-start latency at half that rate | p50 0.97 ms, p99 19 ms | Same |
| Small tenant's p99 wait behind a 100,000-job flood | 18 ms with fair scheduling, 28.5 s with FIFO | Same |
| Drain of a 1,000,000-job backlog | 1,648 to 1,664 jobs/s in 3 runs, no job lost, workers never scaled to zero mid-drain | DigitalOcean Kubernetes, 2 nodes of 4 vCPUs, 5 brokers, up to 8 workers, managed PostgreSQL 18 |
| Scaler's backlog count at 1,000,000 due jobs | 0.05 ms, down from 537 ms | Apple M2 laptop |

[docs/benchmarks.md](docs/benchmarks.md) has the method, every run, the raw output, and the runs on three cloud machines.

## Documentation

- [Architecture](docs/architecture.md): components, the life of a job, the data model.
- [Guarantees](docs/guarantees.md): what is and is not guaranteed, and the tests behind each guarantee.
- [Design records](docs/design/0001-postgres-as-source-of-truth.md): decisions and the alternatives rejected.
- [Operations](docs/operations.md): running, configuring and troubleshooting.
- [Testing](docs/testing.md): the test layers, planted flaws, and replaying a failing seed.
- [Benchmarks](docs/benchmarks.md): measurements and how to reproduce them.
- [Comparison](docs/comparison.md): how it differs from River and Asynq.
- [Contributing](CONTRIBUTING.md), [Security](SECURITY.md), [Changelog](CHANGELOG.md), [Releasing](RELEASING.md).

## Limitations

- Delivery is at-least-once. Effectively-once needs a fenced or idempotent sink.
- Job order within a tenant is best effort, and fairness is per broker, so only approximate across brokers.
- Payloads are limited to 256 KiB and results to 64 KiB.
- A broker does not bound its memory, so many concurrent maximum-size enqueue batches can exhaust it ([#59](https://github.com/jason-te-sde/distributed-job-queue/issues/59)).
- PostgreSQL failover and multi-region deployments are not tested.

## License

Apache License 2.0. See [LICENSE](LICENSE).
