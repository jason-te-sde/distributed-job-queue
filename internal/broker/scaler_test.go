package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/jason-te-sde/distributed-job-queue/internal/core/job"
	"github.com/jason-te-sde/distributed-job-queue/internal/gen/externalscaler"
	"github.com/jason-te-sde/distributed-job-queue/internal/store"
	"github.com/jason-te-sde/distributed-job-queue/internal/store/memstore"
)

// scalerPush is the push interval of the Scaler under test, short enough for
// a test to watch a stream change its mind.
const scalerPush = 50 * time.Millisecond

// scalerEnv is a Scaler over a memstore, served over bufconn without an
// interceptor, as KEDA reaches it: it sends no token.
type scalerEnv struct {
	t      *testing.T
	clock  *fakeClock
	mem    *memstore.Store
	calls  atomic.Int64 // store calls that reached the Scaler
	scaler *Scaler
	logs   *syncBuffer // what the Scaler logged
	client externalscaler.ExternalScalerClient
}

// scalerOpts are the settings of a scalerEnv that a test may change.
type scalerOpts struct {
	// push is the push interval; zero means scalerPush.
	push time.Duration
	// cacheTTL is how long the Scaler reuses a backlog it has read. Zero turns
	// the cache off, which is what most tests want: they change the store and
	// ask again at once.
	cacheTTL time.Duration
	// maxCached is the most queues the cache holds; zero keeps the default.
	maxCached int
	// readTimeout bounds a read of the store that the cache makes; zero keeps
	// the default.
	readTimeout time.Duration
	// answerWait is how long a caller that has a recent backlog waits for a
	// read before it answers with that backlog; zero keeps the default.
	answerWait time.Duration
	// maxStale is the age past which a backlog is no longer answered in place
	// of a read; zero keeps the default.
	maxStale time.Duration
	// wrap, if set, wraps the store the Scaler uses; the test's own handle
	// stays the bare memstore.
	wrap func(store.Store) store.Store
}

// newScalerEnv starts a Scaler with the push interval scalerPush and no cache.
func newScalerEnv(t *testing.T, wrap func(store.Store) store.Store) *scalerEnv {
	t.Helper()
	return startScalerEnv(t, scalerOpts{wrap: wrap})
}

// newScalerEnvPush is newScalerEnv with a push interval of its own.
func newScalerEnvPush(t *testing.T, push time.Duration, wrap func(store.Store) store.Store) *scalerEnv {
	t.Helper()
	return startScalerEnv(t, scalerOpts{push: push, wrap: wrap})
}

// startScalerEnv starts the Scaler with the given settings.
func startScalerEnv(t *testing.T, o scalerOpts) *scalerEnv {
	t.Helper()
	if o.push == 0 {
		o.push = scalerPush
	}
	env := &scalerEnv{t: t, clock: &fakeClock{now: t0}, logs: &syncBuffer{}}
	env.mem = memstore.New(memstore.Options{Clock: env.clock.Now})
	var inner store.Store = env.mem
	if o.wrap != nil {
		inner = o.wrap(inner)
	}
	env.scaler = NewScaler(spyStore{Store: inner, n: &env.calls}, o.push)
	// The fields are set before the server starts, so no call can race them.
	env.scaler.cacheTTL = o.cacheTTL
	if o.maxCached > 0 {
		env.scaler.maxCached = o.maxCached
	}
	if o.readTimeout > 0 {
		env.scaler.readTimeout = o.readTimeout
	}
	if o.answerWait > 0 {
		env.scaler.answerWait = o.answerWait
	}
	if o.maxStale > 0 {
		env.scaler.maxStale = o.maxStale
	}
	env.scaler.log = slog.New(slog.NewTextHandler(env.logs, nil))

	gs := grpc.NewServer()
	externalscaler.RegisterExternalScalerServer(gs, env.scaler)
	lis := bufconn.Listen(1 << 20)
	go func() { _ = gs.Serve(lis) }()
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
		env.scaler.Drain()
		gs.Stop()
	})
	env.client = externalscaler.NewExternalScalerClient(conn)
	return env
}

// scaledRef builds the reference KEDA sends: a ScaledObject with the given
// scaler metadata, as key, value pairs.
func scaledRef(kv ...string) *externalscaler.ScaledObjectRef {
	md := make(map[string]string, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		md[kv[i]] = kv[i+1]
	}
	return &externalscaler.ScaledObjectRef{Name: "worker", Namespace: "jobs", ScalerMetadata: md}
}

// add stores n ready jobs of a tenant.
func (e *scalerEnv) add(queue, tenant string, n int) {
	e.t.Helper()
	specs := make([]job.Spec, n)
	for i := range specs {
		specs[i] = job.Spec{Queue: queue, Tenant: tenant, Payload: []byte("p")}
	}
	if _, err := e.mem.Enqueue(e.t.Context(), specs); err != nil {
		e.t.Fatal(err)
	}
}

// addDelayed stores one job that falls due after delay.
func (e *scalerEnv) addDelayed(queue, tenant string, delay time.Duration) {
	e.t.Helper()
	spec := job.Spec{Queue: queue, Tenant: tenant, Payload: []byte("p"), Delay: delay}
	if _, err := e.mem.Enqueue(e.t.Context(), []job.Spec{spec}); err != nil {
		e.t.Fatal(err)
	}
}

// lease leases n ready jobs of a tenant for a worker.
func (e *scalerEnv) lease(queue, tenant string, n int) []store.Grant {
	e.t.Helper()
	grants, err := e.mem.Lease(e.t.Context(), store.LeaseRequest{
		Queue: queue, Takes: []store.TenantTake{{Tenant: tenant, Limit: n}}, TTL: 30 * time.Second, Worker: "w",
	})
	if err != nil || len(grants) != n {
		e.t.Fatalf("Lease = %d grants, %v; want %d", len(grants), err, n)
	}
	return grants
}

func refOf(g store.Grant) store.Ref {
	return store.Ref{ID: g.Job.ID, Queue: g.Job.Queue, Token: g.Job.Epoch}
}

// complete finishes leased jobs.
func (e *scalerEnv) complete(grants []store.Grant) {
	e.t.Helper()
	reqs := make([]store.CompleteRequest, len(grants))
	for i, g := range grants {
		reqs[i] = store.CompleteRequest{Ref: refOf(g)}
	}
	if _, err := e.mem.Complete(e.t.Context(), reqs); err != nil {
		e.t.Fatal(err)
	}
}

// isActive asks the Scaler whether the ScaledObject is active.
func (e *scalerEnv) isActive(ref *externalscaler.ScaledObjectRef) bool {
	e.t.Helper()
	resp, err := e.client.IsActive(e.t.Context(), ref)
	if err != nil {
		e.t.Fatalf("IsActive(%v) = %v", ref.GetScalerMetadata(), err)
	}
	return resp.GetResult()
}

// wantBacklog asks for the metric of a queue and fails unless it is want.
func (e *scalerEnv) wantBacklog(queue string, want int64) {
	e.t.Helper()
	resp, err := e.client.GetMetrics(e.t.Context(), &externalscaler.GetMetricsRequest{
		ScaledObjectRef: scaledRef("queue", queue), MetricName: "jobqueue-" + queue + "-backlog",
	})
	if err != nil {
		e.t.Fatalf("GetMetrics = %v", err)
	}
	values := resp.GetMetricValues()
	if len(values) != 1 {
		e.t.Fatalf("GetMetrics returned %d values, want 1: %v", len(values), values)
	}
	v := values[0]
	if v.GetMetricName() != "jobqueue-"+queue+"-backlog" || v.GetMetricValue() != want || v.GetMetricValueFloat() != float64(want) {
		e.t.Errorf("GetMetrics = {%q %d %v}, want {%q %d %d}",
			v.GetMetricName(), v.GetMetricValue(), v.GetMetricValueFloat(), "jobqueue-"+queue+"-backlog", want, want)
	}
}

// metric asks for the metric of the ScaledObject and returns its value.
func (e *scalerEnv) metric(ref *externalscaler.ScaledObjectRef) int64 {
	e.t.Helper()
	resp, err := e.client.GetMetrics(e.t.Context(), &externalscaler.GetMetricsRequest{ScaledObjectRef: ref})
	if err != nil {
		e.t.Fatalf("GetMetrics(%v) = %v", ref.GetScalerMetadata(), err)
	}
	values := resp.GetMetricValues()
	if len(values) != 1 {
		e.t.Fatalf("GetMetrics returned %d values, want 1: %v", len(values), values)
	}
	if v := values[0]; v.GetMetricValueFloat() != float64(v.GetMetricValue()) {
		e.t.Errorf("GetMetrics = %d as an integer and %v as a float", v.GetMetricValue(), v.GetMetricValueFloat())
	}
	return values[0].GetMetricValue()
}

// rpcs lists the calls that take a ScaledObjectRef, each as a function that
// makes the call and returns its error. A stream reports the error of its
// first Recv.
func (e *scalerEnv) rpcs() map[string]func(*externalscaler.ScaledObjectRef) error {
	ctx := e.t.Context()
	return map[string]func(*externalscaler.ScaledObjectRef) error{
		"IsActive": func(ref *externalscaler.ScaledObjectRef) error {
			_, err := e.client.IsActive(ctx, ref)
			return err
		},
		"GetMetricSpec": func(ref *externalscaler.ScaledObjectRef) error {
			_, err := e.client.GetMetricSpec(ctx, ref)
			return err
		},
		"GetMetrics": func(ref *externalscaler.ScaledObjectRef) error {
			_, err := e.client.GetMetrics(ctx, &externalscaler.GetMetricsRequest{ScaledObjectRef: ref, MetricName: "jobqueue-q-backlog"})
			return err
		},
		"StreamIsActive": func(ref *externalscaler.ScaledObjectRef) error {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			stream, err := e.client.StreamIsActive(ctx, ref)
			if err != nil {
				return err
			}
			_, err = stream.Recv()
			return err
		},
	}
}

// isStream is a stream's Recv loop, run in the background: every message goes
// to msgs, and the error that ends the stream to done.
type isStream struct {
	msgs chan bool
	done chan error
}

func (e *scalerEnv) openStream(ref *externalscaler.ScaledObjectRef) *isStream {
	e.t.Helper()
	ctx, cancel := context.WithCancel(e.t.Context())
	e.t.Cleanup(cancel)
	stream, err := e.client.StreamIsActive(ctx, ref)
	if err != nil {
		e.t.Fatal(err)
	}
	s := &isStream{msgs: make(chan bool, 64), done: make(chan error, 1)}
	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				s.done <- err
				return
			}
			s.msgs <- resp.GetResult()
		}
	}()
	return s
}

// next returns the next message, and fails if none comes within d or the
// stream ends first.
func (s *isStream) next(t *testing.T, within time.Duration, what string) bool {
	t.Helper()
	select {
	case v := <-s.msgs:
		return v
	case err := <-s.done:
		t.Fatalf("the stream ended with %v while waiting for %s", err, what)
	case <-time.After(within):
		t.Fatalf("no message within %v while waiting for %s", within, what)
	}
	return false
}

// silent fails if a message arrives, or the stream ends, within d.
func (s *isStream) silent(t *testing.T, d time.Duration, what string) {
	t.Helper()
	select {
	case v := <-s.msgs:
		t.Fatalf("unexpected message %v: %s", v, what)
	case err := <-s.done:
		t.Fatalf("the stream ended with %v: %s", err, what)
	case <-time.After(d):
	}
}

func TestScalerIsActive(t *testing.T) {
	env := newScalerEnv(t, nil)

	// An empty queue is not active.
	if env.isActive(scaledRef("queue", "empty")) {
		t.Error("IsActive on an empty queue = true, want false")
	}

	// One ready job is enough with the default activation of 0.
	env.add("one", "t", 1)
	if !env.isActive(scaledRef("queue", "one")) {
		t.Error("IsActive with one ready job = false, want true")
	}

	// activationBacklog is a threshold the backlog must exceed.
	env.add("threshold", "t", 3)
	if env.isActive(scaledRef("queue", "threshold", "activationBacklog", "5")) {
		t.Error("IsActive with 3 ready jobs and activationBacklog 5 = true, want false")
	}
	if env.isActive(scaledRef("queue", "threshold", "activationBacklog", "3")) {
		t.Error("IsActive with a backlog equal to activationBacklog = true, want false: it must exceed it")
	}
	if !env.isActive(scaledRef("queue", "threshold", "activationBacklog", "2")) {
		t.Error("IsActive with 3 ready jobs and activationBacklog 2 = false, want true")
	}

	// A leased job is still backlog, so that the workers that hold leases are
	// not scaled away.
	env.add("held", "t", 1)
	grants := env.lease("held", "t", 1)
	if !env.isActive(scaledRef("queue", "held")) {
		t.Error("IsActive with only a leased job = false, want true")
	}
	env.complete(grants)
	if env.isActive(scaledRef("queue", "held")) {
		t.Error("IsActive after the last job completed = true, want false")
	}

	// KEDA sends its own keys among the metadata; they are not an error.
	if !env.isActive(scaledRef("queue", "one", "scalerAddress", "broker:7072", "somethingElse", "x")) {
		t.Error("IsActive with extra metadata keys = false, want true")
	}
}

func TestScalerMetricSpecDefaults(t *testing.T) {
	env := newScalerEnv(t, nil)
	resp, err := env.client.GetMetricSpec(t.Context(), scaledRef("queue", "emails"))
	if err != nil {
		t.Fatal(err)
	}
	specs := resp.GetMetricSpecs()
	if len(specs) != 1 {
		t.Fatalf("GetMetricSpec returned %d specs, want 1: %v", len(specs), specs)
	}
	if got := specs[0]; got.GetMetricName() != "jobqueue-emails-backlog" || got.GetTargetSize() != 10 || got.GetTargetSizeFloat() != 10 {
		t.Errorf("spec = {%q %d %v}, want {\"jobqueue-emails-backlog\" 10 10}", got.GetMetricName(), got.GetTargetSize(), got.GetTargetSizeFloat())
	}

	resp, err = env.client.GetMetricSpec(t.Context(), scaledRef("queue", "emails", "targetBacklog", "25"))
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.GetMetricSpecs()[0]; got.GetTargetSize() != 25 || got.GetTargetSizeFloat() != 25 {
		t.Errorf("spec with targetBacklog 25 = {%d %v}, want 25", got.GetTargetSize(), got.GetTargetSizeFloat())
	}
}

func TestScalerBacklogCountsReadyAndLeasedNotScheduled(t *testing.T) {
	env := newScalerEnv(t, nil)
	env.wantBacklog("q", 0)

	env.add("q", "a", 2)
	env.add("q", "b", 1)
	env.addDelayed("q", "a", time.Hour)
	env.add("other", "a", 5) // another queue does not count
	grants := env.lease("q", "a", 1)

	// Ready 2 (a, b), leased 1 (a), scheduled 1 (a): the backlog is the sum
	// over both tenants of ready and leased, and leaves the scheduled job out.
	env.wantBacklog("q", 3)

	// The scheduled job joins the backlog when it falls due.
	env.clock.Advance(time.Hour)
	env.wantBacklog("q", 4)

	// A job that finished is no longer backlog.
	env.complete(grants)
	env.wantBacklog("q", 3)

	// Nor is a dead one: workers have nothing to do for it.
	dead := env.lease("q", "b", 1)
	if _, err := env.mem.Fail(t.Context(), []store.FailRequest{{Ref: refOf(dead[0]), Permanent: true, Error: "boom"}}); err != nil {
		t.Fatal(err)
	}
	stats, err := env.mem.Stats(t.Context(), "q")
	if err != nil {
		t.Fatal(err)
	}
	var deadJobs int64
	for _, s := range stats {
		deadJobs += s.Dead
	}
	if deadJobs != 1 {
		t.Fatalf("the store has %d dead jobs, want 1: the setup of this case is wrong", deadJobs)
	}
	env.wantBacklog("q", 2)
}

func TestScalerRejectsMissingOrBadQueue(t *testing.T) {
	env := newScalerEnv(t, nil)
	bad := map[string]*externalscaler.ScaledObjectRef{
		"no reference":      nil,
		"no metadata":       {Name: "worker", Namespace: "jobs"},
		"no queue key":      scaledRef("targetBacklog", "10"),
		"empty":             scaledRef("queue", ""),
		"space":             scaledRef("queue", "a b"),
		"tab":               scaledRef("queue", "q\t1"),
		"leading dash":      scaledRef("queue", "-lead"),
		"NUL":               scaledRef("queue", "x\x00"),
		"129 bytes":         scaledRef("queue", strings.Repeat("a", 129)),
		"non-ASCII letters": scaledRef("queue", "ünï"),
	}
	for rpc, call := range env.rpcs() {
		for name, ref := range bad {
			t.Run(rpc+"/"+name, func(t *testing.T) {
				if err := call(ref); status.Code(err) != codes.InvalidArgument {
					t.Errorf("%s with %s = %v, want InvalidArgument", rpc, name, err)
				}
			})
		}
	}
	if n := env.calls.Load(); n != 0 {
		t.Errorf("%d calls reached the store, want 0: a request that is not valid must not get there", n)
	}
}

func TestScalerRejectsBadTarget(t *testing.T) {
	env := newScalerEnv(t, nil)
	bad := map[string]*externalscaler.ScaledObjectRef{
		"target 0":           scaledRef("queue", "q", "targetBacklog", "0"),
		"target negative":    scaledRef("queue", "q", "targetBacklog", "-3"),
		"target not a count": scaledRef("queue", "q", "targetBacklog", "x"),
		"target fractional":  scaledRef("queue", "q", "targetBacklog", "2.5"),
		"target empty":       scaledRef("queue", "q", "targetBacklog", ""),
		"target too large":   scaledRef("queue", "q", "targetBacklog", "9223372036854775808"),
		"activation -1":      scaledRef("queue", "q", "activationBacklog", "-1"),
		"activation x":       scaledRef("queue", "q", "activationBacklog", "x"),
		"activation empty":   scaledRef("queue", "q", "activationBacklog", ""),
		"max replicas 0":     scaledRef("queue", "q", "maxReplicaCount", "0"),
		"max replicas -1":    scaledRef("queue", "q", "maxReplicaCount", "-1"),
		"max replicas x":     scaledRef("queue", "q", "maxReplicaCount", "x"),
		"max replicas empty": scaledRef("queue", "q", "maxReplicaCount", ""),
		"max replicas 2^63":  scaledRef("queue", "q", "maxReplicaCount", "9223372036854775808"),
	}
	for rpc, call := range env.rpcs() {
		for name, ref := range bad {
			t.Run(rpc+"/"+name, func(t *testing.T) {
				if err := call(ref); status.Code(err) != codes.InvalidArgument {
					t.Errorf("%s with %s = %v, want InvalidArgument", rpc, name, err)
				}
			})
		}
	}
	if n := env.calls.Load(); n != 0 {
		t.Errorf("%d calls reached the store, want 0", n)
	}

	// The edges that are valid: a target of 1, an activation of 0 and a
	// maxReplicaCount of 1.
	for name, ref := range map[string]*externalscaler.ScaledObjectRef{
		"target 1":       scaledRef("queue", "q", "targetBacklog", "1"),
		"activation 0":   scaledRef("queue", "q", "activationBacklog", "0"),
		"max replicas 1": scaledRef("queue", "q", "maxReplicaCount", "1"),
	} {
		for rpc, call := range env.rpcs() {
			if err := call(ref); err != nil {
				t.Errorf("%s with %s = %v, want success", rpc, name, err)
			}
		}
	}
}

// lastLimit records the limit of the latest Backlog call.
type lastLimit struct {
	store.Store
	limit *atomic.Int64
}

func (l lastLimit) Backlog(ctx context.Context, queue string, limit int) (store.BacklogCount, error) {
	l.limit.Store(int64(limit))
	return l.Store.Backlog(ctx, queue, limit)
}

func TestScalerCountsUpToTwiceMaxReplicasTimesTarget(t *testing.T) {
	var limit atomic.Int64
	env := newScalerEnv(t, func(s store.Store) store.Store { return lastLimit{Store: s, limit: &limit} })
	env.add("q", "t", 50)
	env.lease("q", "t", 5) // 45 ready and 5 leased

	// With 2 replicas at most and 10 jobs each, a backlog of 40 asks KEDA for
	// every replica there is, whatever the replicas and the HPA's tolerance
	// (see countLimit), so the store counts no further, and the metric stops
	// there too: a larger one would ask for no more.
	capped := scaledRef("queue", "q", "targetBacklog", "10", "maxReplicaCount", "2")
	if got := env.metric(capped); got != 40 {
		t.Errorf("the metric with maxReplicaCount 2 and targetBacklog 10 = %d, want 40", got)
	}
	if got := limit.Load(); got != 40 {
		t.Errorf("the store was asked to count up to %d, want 40", got)
	}
	if !env.isActive(capped) {
		t.Error("IsActive with a backlog over the cap = false, want true")
	}

	// Below the cap the metric is the backlog.
	if got := env.metric(scaledRef("queue", "q", "targetBacklog", "10", "maxReplicaCount", "8")); got != 50 {
		t.Errorf("the metric with a cap of 160 = %d, want the backlog of 50", got)
	}

	// Without maxReplicaCount the count has no limit.
	if got := env.metric(scaledRef("queue", "q", "targetBacklog", "10")); got != 50 {
		t.Errorf("the metric without maxReplicaCount = %d, want 50", got)
	}
	if got := limit.Load(); got != math.MaxInt {
		t.Errorf("without maxReplicaCount the store was asked to count up to %d, want no limit (%d)", got, math.MaxInt)
	}

	// A cap of two still sees a lease, which keeps the scaler active.
	env.add("held", "t", 1)
	env.lease("held", "t", 1)
	tiny := scaledRef("queue", "held", "targetBacklog", "1", "maxReplicaCount", "1")
	if !env.isActive(tiny) || env.metric(tiny) != 1 {
		t.Error("with only a leased job and a cap of 2, the scaler is not active with a metric of 1")
	}
}

func TestScalerCountsPastActivationBacklog(t *testing.T) {
	// A cap of 20 at or below activationBacklog would keep the scaler inactive
	// whatever the backlog, so the count goes one past activationBacklog.
	var limit atomic.Int64
	env := newScalerEnv(t, func(s store.Store) store.Store { return lastLimit{Store: s, limit: &limit} })
	ref := scaledRef("queue", "q", "targetBacklog", "10", "maxReplicaCount", "1", "activationBacklog", "30")
	env.add("q", "t", 30)
	if env.isActive(ref) {
		t.Error("IsActive with a backlog equal to activationBacklog = true, want false")
	}
	env.add("q", "t", 1)
	if !env.isActive(ref) {
		t.Error("IsActive with a backlog one over activationBacklog and over the cap = false, want true")
	}
	if got := limit.Load(); got != 31 {
		t.Errorf("the store was asked to count up to %d, want 31", got)
	}
}

func TestScalerCapThatDoesNotFitIsNoCap(t *testing.T) {
	var limit atomic.Int64
	env := newScalerEnv(t, func(s store.Store) store.Store { return lastLimit{Store: s, limit: &limit} })
	env.add("q", "t", 3)
	for name, ref := range map[string]*externalscaler.ScaledObjectRef{
		"maxReplicaCount times targetBacklog":       scaledRef("queue", "q", "targetBacklog", "10", "maxReplicaCount", "9223372036854775807"),
		"twice maxReplicaCount times targetBacklog": scaledRef("queue", "q", "targetBacklog", "1", "maxReplicaCount", "4611686018427387904"),
		"activationBacklog plus one":                scaledRef("queue", "q", "maxReplicaCount", "1", "activationBacklog", "9223372036854775807"),
	} {
		limit.Store(0)
		if _, err := env.client.IsActive(t.Context(), ref); err != nil {
			t.Errorf("%s past the largest integer: IsActive = %v, want an answer", name, err)
		}
		if got := limit.Load(); got != math.MaxInt {
			t.Errorf("%s past the largest integer: the store was asked to count up to %d, want no limit", name, got)
		}
	}
}

// hpaWants is what the HPA that KEDA makes for a ScaledObject wants, given the
// value of the metric and the replicas there are, before it keeps the result
// within 1 and maxReplicaCount. It follows Kubernetes' replica calculator for
// an external metric. For the type AverageValue, KEDA's default, the replicas
// stay if the metric over what they carry at the target is within the
// tolerance of 1, and are otherwise the metric over the target, rounded up.
// For the type Value, the replicas stay if the metric over the target is
// within the tolerance, and are otherwise that ratio times the replicas,
// rounded up.
func hpaWants(valueType bool, metric, target, replicas int64, tolerance float64) int64 {
	ratio := float64(metric) / (float64(target) * float64(replicas))
	if valueType {
		ratio = float64(metric) / float64(target)
	}
	if ratio >= 1-tolerance && ratio <= 1+tolerance {
		return replicas
	}
	if valueType {
		return int64(math.Ceil(ratio * float64(replicas)))
	}
	return int64(math.Ceil(float64(metric) / float64(target)))
}

func TestScalerCapDoesNotChangeTheHPADecision(t *testing.T) {
	// The metric is the backlog up to the limit (see backlog). For every
	// replica count the HPA may be at, it must want what it wants for the whole
	// backlog, or, where the two differ, at least maxReplicaCount for both:
	// the HPA then keeps both at maxReplicaCount, and its stabilization and
	// rate limits, which compare these wants, decide the same for both. The
	// scaler must be active for the one exactly when it is for the other.
	for _, maxReplicas := range []int64{1, 2, 5, 8, 10, 11, 21, 40, 100} {
		for _, target := range []int64{1, 7, 10} {
			for _, activation := range []int64{0, 5, 1000} {
				limit := int64(countLimit(maxReplicas, target, activation))
				all := maxReplicas * target
				for _, backlog := range []int64{0, 1, target, all - 1, all, all + 1, 2*all - 1, 2 * all, 2*all + 1,
					activation, activation + 1, 10 * all, 1_000_000} {
					capped := min(backlog, limit)
					if (capped > activation) != (backlog > activation) {
						t.Fatalf("maxReplicaCount %d, targetBacklog %d, activationBacklog %d: a backlog of %d counted up to %d is %d, and activates the scaler %v, the whole backlog %v",
							maxReplicas, target, activation, backlog, limit, capped, capped > activation, backlog > activation)
					}
					for replicas := int64(1); replicas <= maxReplicas; replicas++ {
						for _, tolerance := range []float64{0, 0.1, 0.5, 0.9} {
							for _, valueType := range []bool{false, true} {
								got := hpaWants(valueType, capped, target, replicas, tolerance)
								want := hpaWants(valueType, backlog, target, replicas, tolerance)
								if got != want && min(got, want) < maxReplicas {
									t.Fatalf("maxReplicaCount %d, targetBacklog %d, activationBacklog %d, %d replicas, tolerance %v, metric type Value %v: a backlog of %d counted up to %d makes the HPA want %d replicas, the whole backlog %d",
										maxReplicas, target, activation, replicas, tolerance, valueType, backlog, limit, got, want)
								}
							}
						}
					}
				}
			}
		}
	}
}

// statsRefused is a store whose Stats fails.
type statsRefused struct{ store.Store }

func (statsRefused) Stats(context.Context, string) ([]store.TenantStats, error) {
	return nil, errors.New("the scaler called Stats")
}

func TestScalerDoesNotReadStats(t *testing.T) {
	// Stats aggregates every ready, leased and dead job of the queue, which at a
	// large backlog is too much to run every second.
	env := newScalerEnv(t, func(s store.Store) store.Store { return statsRefused{Store: s} })
	env.add("q", "t", 2)
	for rpc, call := range env.rpcs() {
		if err := call(scaledRef("queue", "q")); err != nil {
			t.Errorf("%s = %v, want an answer that does not need Stats", rpc, err)
		}
	}
}

func TestScalerCachesEachCapApart(t *testing.T) {
	// Two ScaledObjects may watch one queue with different caps. Each gets a
	// count of its own, and each count is shared like any other.
	env := startScalerEnv(t, scalerOpts{cacheTTL: time.Hour})
	env.add("q", "t", 50)
	capped := scaledRef("queue", "q", "targetBacklog", "10", "maxReplicaCount", "2")
	uncapped := scaledRef("queue", "q", "targetBacklog", "10")
	if got := env.metric(capped); got != 40 {
		t.Errorf("the capped metric = %d, want 40", got)
	}
	if got := env.metric(uncapped); got != 50 {
		t.Errorf("the metric without a cap, after a capped one = %d, want 50", got)
	}
	if got := env.metric(capped); got != 40 {
		t.Errorf("the capped metric again = %d, want 40", got)
	}
	if n := env.calls.Load(); n != 2 {
		t.Errorf("two caps asked three times made %d store calls, want 2", n)
	}
}

func TestScalerStreamIsActivePushesChanges(t *testing.T) {
	env := newScalerEnv(t, nil)
	s := env.openStream(scaledRef("queue", "q"))

	// The first message is the current state, sent without waiting for a change.
	if s.next(t, 5*time.Second, "the current state") {
		t.Fatal("the first message = true on an empty queue, want false")
	}

	// A change is pushed within a few push intervals, not at some later poll.
	within := 3 * scalerPush
	env.add("q", "t", 1)
	if !s.next(t, within, "true after an enqueue") {
		t.Fatal("after an enqueue the stream said false, want true")
	}

	// A job that is leased is still backlog; completing it ends the backlog.
	grants := env.lease("q", "t", 1)
	env.complete(grants)
	if s.next(t, within, "false after the completion") {
		t.Fatal("after the completion the stream said true, want false")
	}
}

func TestScalerStreamIsActiveSendsOnlyChanges(t *testing.T) {
	env := newScalerEnv(t, nil)
	env.add("q", "t", 1)
	s := env.openStream(scaledRef("queue", "q"))
	if !s.next(t, 5*time.Second, "the current state") {
		t.Fatal("the first message = false with a ready job, want true")
	}
	s.silent(t, 4*scalerPush, "the state did not change")

	// Backlog that moves but stays above the threshold is no change.
	env.add("q", "t", 2)
	s.silent(t, 4*scalerPush, "the backlog changed but the answer did not")

	env.complete(env.lease("q", "t", 3))
	if s.next(t, 3*scalerPush, "false after the backlog cleared") {
		t.Fatal("the stream said true after the backlog cleared, want false")
	}
	s.silent(t, 4*scalerPush, "the state did not change again")
}

func TestScalerStreamMetricSpecUnimplemented(t *testing.T) {
	// KEDA treats Unimplemented as "not offered" and keeps asking
	// GetMetricSpec, which is what the proto documents.
	env := newScalerEnv(t, nil)
	stream, err := env.client.StreamMetricSpec(t.Context(), scaledRef("queue", "q"))
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.Unimplemented {
		t.Errorf("StreamMetricSpec = %v, want Unimplemented", err)
	}
}

func TestScalerDrainEndsStreams(t *testing.T) {
	// The push interval is an hour, so that a stream that ends does so because
	// Drain woke it, not because its next look at the backlog came round.
	env := newScalerEnvPush(t, time.Hour, nil)
	s := env.openStream(scaledRef("queue", "q"))
	s.next(t, 5*time.Second, "the current state")

	env.scaler.Drain()
	select {
	case err := <-s.done:
		if !errors.Is(err, io.EOF) {
			t.Errorf("the stream ended with %v, want a clean end (io.EOF)", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stream was still open 5s after Drain: a graceful stop would wait for it")
	}

	// A stream opened afterwards ends at once, without a message; the unary
	// calls keep working, so that a graceful stop can finish the ones running.
	late := env.openStream(scaledRef("queue", "q"))
	select {
	case err := <-late.done:
		if !errors.Is(err, io.EOF) {
			t.Errorf("a stream opened after Drain ended with %v, want io.EOF", err)
		}
	case v := <-late.msgs:
		t.Errorf("a stream opened after Drain sent %v, want nothing", v)
	case <-time.After(5 * time.Second):
		t.Fatal("a stream opened after Drain stayed open")
	}
	env.scaler.Drain() // twice is fine
	env.wantBacklog("q", 0)
}

// failingBacklog is a store whose Backlog fails while fail is set.
type failingBacklog struct {
	store.Store
	fail *atomic.Bool
}

func (f failingBacklog) Backlog(ctx context.Context, queue string, limit int) (store.BacklogCount, error) {
	if f.fail.Load() {
		return store.BacklogCount{}, store.ErrUnavailable
	}
	return f.Store.Backlog(ctx, queue, limit)
}

func TestScalerReportsStoreFailures(t *testing.T) {
	var fail atomic.Bool
	env := newScalerEnv(t, func(s store.Store) store.Store { return failingBacklog{Store: s, fail: &fail} })
	s := env.openStream(scaledRef("queue", "q"))
	s.next(t, 5*time.Second, "the current state")

	// A store that cannot answer is an error, never an answer of "idle", which
	// would let KEDA scale the workers to zero.
	fail.Store(true)
	for rpc, call := range env.rpcs() {
		if rpc == "StreamIsActive" || rpc == "GetMetricSpec" {
			continue // the stream is checked below; the spec holds no backlog
		}
		if err := call(scaledRef("queue", "q")); status.Code(err) != codes.Unavailable {
			t.Errorf("%s with the store down = %v, want Unavailable", rpc, err)
		}
	}
	// An open stream ends with the error, and KEDA reconnects.
	select {
	case err := <-s.done:
		if status.Code(err) != codes.Unavailable {
			t.Errorf("the stream ended with %v, want Unavailable", err)
		}
	case v := <-s.msgs:
		t.Fatalf("the stream sent %v while the store was down", v)
	case <-time.After(5 * time.Second):
		t.Fatal("the stream stayed open with the store down")
	}
}

func TestNewScalerDefaultsThePushInterval(t *testing.T) {
	mem := memstore.New(memstore.Options{Clock: (&fakeClock{now: t0}).Now})
	for _, push := range []time.Duration{0, -time.Second} {
		if got := NewScaler(mem, push).push; got != time.Second {
			t.Errorf("NewScaler(_, %v).push = %v, want 1s", push, got)
		}
	}
	if got := NewScaler(mem, 3*time.Second).push; got != 3*time.Second {
		t.Errorf("NewScaler(_, 3s).push = %v, want 3s", got)
	}
}

func TestScalerIsActiveWhileALeaseIsHeld(t *testing.T) {
	// A held lease means workers are running: the scaler is active whatever
	// activationBacklog says, so that KEDA never scales to zero under them.
	env := newScalerEnv(t, nil)
	env.add("q", "t", 1)
	grants := env.lease("q", "t", 1) // ready 0, leased 1
	for _, activation := range []string{"0", "1", "5", "1000"} {
		if !env.isActive(scaledRef("queue", "q", "activationBacklog", activation)) {
			t.Errorf("IsActive with ready 0, leased 1 and activationBacklog %s = false, want true", activation)
		}
	}
	s := env.openStream(scaledRef("queue", "q", "activationBacklog", "5"))
	if !s.next(t, 5*time.Second, "the current state") {
		t.Error("the stream said false with a lease held and activationBacklog 5, want true")
	}

	// The backlog of the metric is still ready plus leased.
	env.wantBacklog("q", 1)

	// Ready jobs alone must exceed the threshold; with no lease held the
	// threshold applies as it always did.
	env.add("r", "t", 3)
	if env.isActive(scaledRef("queue", "r", "activationBacklog", "5")) {
		t.Error("IsActive with ready 3, leased 0 and activationBacklog 5 = true, want false")
	}
	// Ready plus leased above the threshold is active, as before.
	env.add("r", "t", 3)
	env.lease("r", "t", 3) // ready 3, leased 3
	if !env.isActive(scaledRef("queue", "r", "activationBacklog", "5")) {
		t.Error("IsActive with ready 3, leased 3 and activationBacklog 5 = false, want true")
	}

	// Once the lease is gone the threshold decides again.
	env.complete(grants)
	if env.isActive(scaledRef("queue", "q", "activationBacklog", "5")) {
		t.Error("IsActive after the lease finished = true, want false")
	}
}

func TestScalerStreamIsActiveEndsWhenTheClientGoes(t *testing.T) {
	// A stream whose client has gone must stop looking at the store: KEDA
	// opens a new one at every reconnect, and a stream that lived on would
	// cost a store call per push interval for ever.
	env := newScalerEnv(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream, err := env.client.StreamIsActive(ctx, scaledRef("queue", "q"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stream.Recv(); err != nil {
		t.Fatal(err)
	}
	// While the client is there the stream looks at the store every interval,
	// so that the probe below can tell a stream that went on from one that did
	// not.
	before := env.calls.Load()
	waitFor(t, "the stream to look at the store again", 5*time.Second, func() bool { return env.calls.Load() >= before+2 })

	cancel()
	waitFor(t, "the store calls to stop after the client went away", 5*time.Second, func() bool {
		seen := env.calls.Load()
		time.Sleep(4 * scalerPush) // a call that was under way has finished by now
		return env.calls.Load() == seen
	})
}

func TestScalerGetMetricsIgnoresTheRequestedMetricName(t *testing.T) {
	// The ScaledObject names the queue and so the one metric; the name in the
	// request is not consulted, as in KEDA's own sample scaler.
	env := newScalerEnv(t, nil)
	env.add("q", "t", 2)
	for _, name := range []string{"", "something-else", "jobqueue-other-backlog"} {
		resp, err := env.client.GetMetrics(t.Context(), &externalscaler.GetMetricsRequest{
			ScaledObjectRef: scaledRef("queue", "q"), MetricName: name,
		})
		if err != nil {
			t.Errorf("GetMetrics for the metric name %q = %v, want success", name, err)
			continue
		}
		values := resp.GetMetricValues()
		if len(values) != 1 || values[0].GetMetricName() != "jobqueue-q-backlog" || values[0].GetMetricValue() != 2 {
			t.Errorf("GetMetrics for the metric name %q = %v, want the one value {\"jobqueue-q-backlog\" 2}", name, values)
		}
	}
}

// brokenBacklog is a store whose Backlog fails with an error that is not one of
// the store's own, which the Scaler can only report as an internal error.
type brokenBacklog struct{ store.Store }

func (brokenBacklog) Backlog(context.Context, string, int) (store.BacklogCount, error) {
	return store.BacklogCount{}, errors.New("the disk is on fire")
}

func TestScalerLogsInternalStoreErrors(t *testing.T) {
	env := newScalerEnv(t, func(s store.Store) store.Store { return brokenBacklog{Store: s} })
	_, err := env.client.IsActive(t.Context(), scaledRef("queue", "q"))
	if status.Code(err) != codes.Internal {
		t.Fatalf("IsActive = %v, want Internal", err)
	}
	if strings.Contains(err.Error(), "on fire") {
		t.Errorf("IsActive = %v: the client must see \"internal error\" and nothing of the cause", err)
	}
	if logged := env.logs.String(); !strings.Contains(logged, "the disk is on fire") || !strings.Contains(logged, "scaler") {
		t.Errorf("the log = %q, want the cause of the internal error and the scaler named", logged)
	}

	// A Scaler that nobody gave a logger reports the same error and does not
	// panic on the way.
	mem := memstore.New(memstore.Options{Clock: (&fakeClock{now: t0}).Now})
	bare := NewScaler(brokenBacklog{Store: mem}, 0)
	_, err = bare.IsActive(t.Context(), scaledRef("queue", "q"))
	if status.Code(err) != codes.Internal {
		t.Errorf("IsActive on a Scaler without a logger = %v, want Internal", err)
	}
}

func TestScalerSharesTheBacklogBetweenStreamsAndCalls(t *testing.T) {
	// With a cache that outlasts the test, a queue costs one store call however
	// many streams and calls ask about it.
	env := startScalerEnv(t, scalerOpts{cacheTTL: time.Hour})
	env.add("q", "t", 1)
	env.add("other", "t", 1)
	ref := scaledRef("queue", "q")

	a, b := env.openStream(ref), env.openStream(ref)
	if !a.next(t, 5*time.Second, "the first stream's state") || !b.next(t, 5*time.Second, "the second stream's state") {
		t.Fatal("a stream said false with a job waiting, want true")
	}
	// The streams go on looking every push interval, and calls come in too.
	env.isActive(ref)
	env.wantBacklog("q", 1)
	a.silent(t, 6*scalerPush, "the backlog did not change")
	if n := env.calls.Load(); n != 1 {
		t.Errorf("two streams and two calls on one queue made %d store calls, want 1", n)
	}

	// Another queue has an entry of its own.
	if !env.isActive(scaledRef("queue", "other")) {
		t.Error("IsActive on another queue = false, want true")
	}
	if n := env.calls.Load(); n != 2 {
		t.Errorf("a second queue brought the store calls to %d, want 2", n)
	}
}

// gatedBacklog holds every Backlog call until its gate is closed.
type gatedBacklog struct {
	store.Store
	gate     chan struct{}
	entered  chan struct{}
	canceled chan struct{} // a value for each Backlog call that gave up because its context ended; may be nil
}

func (g gatedBacklog) Backlog(ctx context.Context, queue string, limit int) (store.BacklogCount, error) {
	select {
	case g.entered <- struct{}{}:
	default:
	}
	select {
	case <-g.gate:
	case <-ctx.Done():
		select {
		case g.canceled <- struct{}{}:
		default:
		}
		return store.BacklogCount{}, ctx.Err()
	}
	return g.Store.Backlog(ctx, queue, limit)
}

func TestScalerCallsThatFindTheBacklogStaleShareOneRead(t *testing.T) {
	gate := make(chan struct{})
	entered := make(chan struct{}, 8)
	env := startScalerEnv(t, scalerOpts{cacheTTL: time.Hour, wrap: func(s store.Store) store.Store {
		return gatedBacklog{Store: s, gate: gate, entered: entered}
	}})
	env.add("q", "t", 1)

	const callers = 4
	var wg sync.WaitGroup
	results := make(chan error, callers)
	for range callers {
		wg.Go(func() {
			resp, err := env.client.IsActive(t.Context(), scaledRef("queue", "q"))
			if err == nil && !resp.GetResult() {
				err = errors.New("IsActive = false, want true")
			}
			results <- err
		})
	}
	<-entered
	// The first call is inside the store. This pause gives the others time to
	// reach the cache, where they must wait for it and not read for themselves;
	// a correct Scaler passes whatever the timing.
	time.Sleep(100 * time.Millisecond)
	close(gate)
	wg.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Error(err)
		}
	}
	if n := env.calls.Load(); n != 1 {
		t.Errorf("%d concurrent calls made %d store calls, want 1", callers, n)
	}
}

func TestScalerBacklogCacheExpires(t *testing.T) {
	env := startScalerEnv(t, scalerOpts{cacheTTL: 100 * time.Millisecond})
	ref := scaledRef("queue", "q")
	if env.isActive(ref) {
		t.Fatal("IsActive on an empty queue = true, want false")
	}
	env.add("q", "t", 1)
	waitFor(t, "the cached backlog to expire and show the new job", 5*time.Second, func() bool {
		resp, err := env.client.IsActive(t.Context(), ref)
		return err == nil && resp.GetResult()
	})
}

func TestScalerCacheDoesNotGrowWithQueueNames(t *testing.T) {
	// Anyone who can reach the port can ask about any queue name, so the
	// cache must not grow with them.
	const max = 8
	env := startScalerEnv(t, scalerOpts{cacheTTL: time.Hour, maxCached: max})
	for i := range 3 * max {
		env.isActive(scaledRef("queue", fmt.Sprintf("q%d", i)))
	}
	if n := env.scaler.cachedQueues(); n > max {
		t.Errorf("the cache holds %d queues, want at most %d", n, max)
	}
	// A queue that did not fit is still answered, from the store.
	env.add("late", "t", 1)
	if !env.isActive(scaledRef("queue", "late")) {
		t.Error("IsActive on a queue that did not fit in the cache = false, want true")
	}
}

func TestScalerCacheDropsStaleEntries(t *testing.T) {
	const max = 8
	env := startScalerEnv(t, scalerOpts{cacheTTL: 50 * time.Millisecond, maxCached: max})
	for i := range max {
		env.isActive(scaledRef("queue", fmt.Sprintf("q%d", i)))
	}
	if n := env.scaler.cachedQueues(); n != max {
		t.Fatalf("the cache holds %d queues, want %d: the setup of this case is wrong", n, max)
	}
	time.Sleep(100 * time.Millisecond) // every entry is now older than the TTL
	env.isActive(scaledRef("queue", "fresh"))
	if n := env.scaler.cachedQueues(); n != 1 {
		t.Errorf("the cache holds %d queues after the stale ones should have been dropped, want 1", n)
	}
}

func TestScalerDoesNotCacheStoreErrors(t *testing.T) {
	// A store that was down must be asked again, not remembered as down or as
	// empty, even with a cache that outlasts the test.
	var fail atomic.Bool
	env := startScalerEnv(t, scalerOpts{cacheTTL: time.Hour, wrap: func(s store.Store) store.Store {
		return failingBacklog{Store: s, fail: &fail}
	}})
	env.add("q", "t", 1)
	ref := scaledRef("queue", "q")

	fail.Store(true)
	if _, err := env.client.IsActive(t.Context(), ref); status.Code(err) != codes.Unavailable {
		t.Fatalf("IsActive with the store down = %v, want Unavailable", err)
	}
	fail.Store(false)
	if !env.isActive(ref) {
		t.Error("IsActive after the store came back = false, want true")
	}
}

// backlogGate holds the Backlog calls of a scalerEnv's store until it is opened.
type backlogGate struct {
	gate     chan struct{}
	entered  chan struct{} // a value for each Backlog call that got as far as the gate
	canceled chan struct{} // a value for each Backlog call that gave up because its context ended
	once     sync.Once
}

func (g *backlogGate) open() { g.once.Do(func() { close(g.gate) }) }

// newGatedScalerEnv is a scalerEnv whose store holds every Backlog call until the
// returned gate is opened, which the test's end does at the latest.
func newGatedScalerEnv(t *testing.T, o scalerOpts) (*scalerEnv, *backlogGate) {
	t.Helper()
	g := &backlogGate{gate: make(chan struct{}), entered: make(chan struct{}, 16), canceled: make(chan struct{}, 16)}
	o.wrap = func(s store.Store) store.Store {
		return gatedBacklog{Store: s, gate: g.gate, entered: g.entered, canceled: g.canceled}
	}
	env := startScalerEnv(t, o)
	t.Cleanup(g.open)
	return env, g
}

// isActiveAsync calls IsActive on the Scaler itself, without gRPC, so that
// what is measured is the handler and not the client's own deadline. The
// result is the error, or one that says the answer was not true.
func (e *scalerEnv) isActiveAsync(ctx context.Context, ref *externalscaler.ScaledObjectRef) <-chan error {
	out := make(chan error, 1)
	go func() {
		resp, err := e.scaler.IsActive(ctx, ref)
		if err == nil && !resp.GetResult() {
			err = errors.New("IsActive = false, want true")
		}
		out <- err
	}()
	return out
}

// stillHeld fails if the call has returned.
func stillHeld(t *testing.T, call <-chan error, what string) {
	t.Helper()
	select {
	case err := <-call:
		t.Fatalf("%s returned %v while the store was still held", what, err)
	default:
	}
}

func TestScalerWaiterLeavesWhenItsOwnDeadlineEnds(t *testing.T) {
	// The holder has no deadline and is blocked in the store. A caller that
	// waits for its read is not pinned by it: its own deadline ends the wait.
	env, g := newGatedScalerEnv(t, scalerOpts{cacheTTL: time.Hour})
	env.add("q", "t", 1)
	ref := scaledRef("queue", "q")
	holder := env.isActiveAsync(t.Context(), ref)
	<-g.entered

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	waiter := env.isActiveAsync(ctx, ref)
	select {
	case err := <-waiter:
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("the waiter ended with %v, want DeadlineExceeded", err)
		}
	case <-time.After(700 * time.Millisecond):
		t.Fatal("the waiter was still blocked 700ms after its 200ms deadline: it waits for the holder's read without watching its own context")
	}
	stillHeld(t, holder, "the holder")

	g.open()
	if err := <-holder; err != nil {
		t.Errorf("the holder ended with %v, want a true answer once the store answered", err)
	}
}

func TestScalerDrainReleasesAWaiter(t *testing.T) {
	// Every caller that waits for the read is released by Drain, the one that
	// started it included. Nobody waits for the read after that, so it is
	// cancelled, and a call that would need a new one is refused.
	// The read has no limit worth the name, so that only Drain can end it.
	env, g := newGatedScalerEnv(t, scalerOpts{cacheTTL: time.Hour, readTimeout: time.Hour})
	env.add("q", "t", 1)
	ref := scaledRef("queue", "q")
	first := env.isActiveAsync(t.Context(), ref) // no deadline of its own
	<-g.entered
	second := env.isActiveAsync(t.Context(), ref)

	// Give the second caller time to reach the wait. It is released whichever
	// side of Drain it arrives on.
	time.Sleep(100 * time.Millisecond)
	env.scaler.Drain()
	for name, call := range map[string]<-chan error{"the first caller": first, "the second caller": second} {
		select {
		case err := <-call:
			if status.Code(err) != codes.Unavailable {
				t.Errorf("%s ended with %v, want Unavailable", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s was still blocked 5s after Drain", name)
		}
	}
	select {
	case <-g.canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("the read was still under way 5s after Drain: it would hold the database connection that a shutdown has to close")
	}

	// A call after Drain that finds no fresh backlog is refused without a read.
	_, err := env.scaler.IsActive(t.Context(), ref)
	if status.Code(err) != codes.Unavailable {
		t.Errorf("IsActive after Drain = %v, want Unavailable", err)
	}
	time.Sleep(100 * time.Millisecond) // a read that was going to start has started by now
	if n := env.calls.Load(); n != 1 {
		t.Errorf("the callers made %d store calls, want 1: no read starts after Drain", n)
	}
}

func TestScalerCancelledReadIsARefusalNotAStoreFailure(t *testing.T) {
	// A caller that was already on its way to the answer when Drain cancelled
	// the read must get the same Unavailable as the callers that Drain woke,
	// not a Canceled that the store never gave. The read is run directly here,
	// since no outside caller can place itself between the two events.
	env, _ := newGatedScalerEnv(t, scalerOpts{cacheTTL: time.Hour})
	env.scaler.Drain()
	flight := &backlogFlight{done: make(chan struct{})}
	env.scaler.fill(backlogKey{queue: "q", limit: math.MaxInt}, &backlogEntry{flight: flight}, flight)
	<-flight.done
	if !errors.Is(flight.err, errScalerDraining) {
		t.Errorf("a read that Drain cancelled ended with %v, want %v", flight.err, errScalerDraining)
	}
}

func TestScalerDrainStillAnswersFromTheCache(t *testing.T) {
	// What the Scaler already knows needs no read, so a call after Drain gets it.
	env := startScalerEnv(t, scalerOpts{cacheTTL: time.Hour})
	env.add("q", "t", 1)
	ref := scaledRef("queue", "q")
	if !env.isActive(ref) {
		t.Fatal("IsActive = false, want true")
	}
	env.scaler.Drain()
	if !env.isActive(ref) {
		t.Error("IsActive after Drain = false, want the cached true")
	}
}

func TestScalerDrainEndsAStreamThatWaitsOnTheStore(t *testing.T) {
	// A stream that is in the store when Drain is called ends cleanly, like
	// one that is between two looks.
	env, g := newGatedScalerEnv(t, scalerOpts{cacheTTL: time.Hour})
	s := env.openStream(scaledRef("queue", "q"))
	<-g.entered

	env.scaler.Drain()
	select {
	case err := <-s.done:
		if !errors.Is(err, io.EOF) {
			t.Errorf("the stream ended with %v, want a clean end (io.EOF)", err)
		}
	case v := <-s.msgs:
		t.Errorf("the stream sent %v, want nothing", v)
	case <-time.After(5 * time.Second):
		t.Fatal("the stream was still open 5s after Drain")
	}
}

func TestScalerReadSurvivesTheCallerThatStartedIt(t *testing.T) {
	// The caller that starts a read may go away. The read is not its own: the
	// caller that still waits gets the answer, and the store was asked once.
	env, g := newGatedScalerEnv(t, scalerOpts{cacheTTL: time.Hour})
	env.add("q", "t", 1)
	ref := scaledRef("queue", "q")

	holderCtx, cancelHolder := context.WithCancel(t.Context())
	holder := env.isActiveAsync(holderCtx, ref)
	<-g.entered
	waiter := env.isActiveAsync(t.Context(), ref)
	time.Sleep(100 * time.Millisecond) // the waiter joins the read; it would also if it came later

	cancelHolder()
	select {
	case err := <-holder:
		if status.Code(err) != codes.Canceled {
			t.Errorf("the holder ended with %v, want Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the holder was still blocked 5s after its context was cancelled")
	}
	stillHeld(t, waiter, "the waiter")

	g.open()
	if err := <-waiter; err != nil {
		t.Errorf("the waiter ended with %v, want a true answer from the read that the holder started", err)
	}
	if n := env.calls.Load(); n != 1 {
		t.Errorf("the holder and the waiter made %d store calls, want 1", n)
	}
}

func TestScalerBoundsTheStoreRead(t *testing.T) {
	// A read has a limit of its own, so that a store that never answers does
	// not hold a queue's callers for ever. The limit is not kept as an answer.
	env, g := newGatedScalerEnv(t, scalerOpts{cacheTTL: time.Hour, readTimeout: 100 * time.Millisecond})
	env.add("q", "t", 1)
	ref := scaledRef("queue", "q")

	call := env.isActiveAsync(t.Context(), ref) // no deadline of its own
	select {
	case err := <-call:
		if status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("the call ended with %v, want DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the call was still blocked 5s after the 100ms limit of the read")
	}

	g.open()
	if !env.isActive(ref) {
		t.Error("IsActive once the store answered = false, want true: the failed read must not be remembered")
	}
}

func TestScalerStampsTheBacklogWhenTheReadCompletes(t *testing.T) {
	// A read that takes longer than the TTL still serves the callers that come
	// right after it: the clock of the cache starts when the answer arrives.
	const ttl = 600 * time.Millisecond
	env, g := newGatedScalerEnv(t, scalerOpts{cacheTTL: ttl})
	env.add("q", "t", 1)
	ref := scaledRef("queue", "q")

	first := env.isActiveAsync(t.Context(), ref)
	<-g.entered
	time.Sleep(ttl + 100*time.Millisecond) // the read has now taken longer than the TTL
	g.open()
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if !env.isActive(ref) {
		t.Error("IsActive straight after the slow read = false, want true")
	}
	if n := env.calls.Load(); n != 1 {
		t.Errorf("a slow read and the call after it made %d store calls, want 1", n)
	}
}

func TestScalerKeepsTheEntriesThatAreBeingRead(t *testing.T) {
	// A full cache does not drop an entry whose read is under way: a caller
	// that comes for that queue later must still join the read, not start a
	// second one.
	env, g := newGatedScalerEnv(t, scalerOpts{cacheTTL: time.Hour, maxCached: 2})
	for _, q := range []string{"q1", "q2", "q3"} {
		env.add(q, "t", 1)
	}
	call := func(q string) <-chan error { return env.isActiveAsync(t.Context(), scaledRef("queue", q)) }

	results := []<-chan error{call("q1"), call("q2")}
	<-g.entered
	<-g.entered                           // both reads are under way, and the cache is full
	results = append(results, call("q3")) // no room: it reads for itself
	<-g.entered
	results = append(results, call("q1")) // it must join the read of q1
	time.Sleep(100 * time.Millisecond)    // and has had time to start one of its own if it were going to

	g.open()
	for i, r := range results {
		if err := <-r; err != nil {
			t.Errorf("call %d ended with %v, want a true answer", i, err)
		}
	}
	if n := env.calls.Load(); n != 3 {
		t.Errorf("four calls on three queues made %d store calls, want 3", n)
	}
}

// heldBacklog lets every Backlog call through until hold is set, and from then on
// holds each one until release is closed or its context ends.
type heldBacklog struct {
	store.Store
	hold    *atomic.Bool
	release chan struct{}
	entered chan struct{} // a value for each Backlog call that was held
}

func (h heldBacklog) Backlog(ctx context.Context, queue string, limit int) (store.BacklogCount, error) {
	if h.hold.Load() {
		select {
		case h.entered <- struct{}{}:
		default:
		}
		select {
		case <-h.release:
		case <-ctx.Done():
			return store.BacklogCount{}, ctx.Err()
		}
	}
	return h.Store.Backlog(ctx, queue, limit)
}

// storeHold switches the Backlog calls of a scalerEnv's store from answering at once
// to being held, and back.
type storeHold struct {
	hold    atomic.Bool
	release chan struct{}
	entered chan struct{}
	once    sync.Once
}

// stop holds every Backlog call from now on.
func (h *storeHold) stop() { h.hold.Store(true) }

// resume lets every Backlog call through again, those held included.
func (h *storeHold) resume() {
	h.hold.Store(false)
	h.once.Do(func() { close(h.release) })
}

// newHeldScalerEnv is a scalerEnv whose store answers until the returned
// hold is stopped; the test's end resumes it at the latest.
func newHeldScalerEnv(t *testing.T, o scalerOpts) (*scalerEnv, *storeHold) {
	t.Helper()
	h := &storeHold{release: make(chan struct{}), entered: make(chan struct{}, 16)}
	o.wrap = func(s store.Store) store.Store {
		return heldBacklog{Store: s, hold: &h.hold, release: h.release, entered: h.entered}
	}
	env := startScalerEnv(t, o)
	t.Cleanup(h.resume)
	return env, h
}

// answerWithin calls IsActive and GetMetrics on the Scaler itself, under a
// deadline of d, and fails unless both answer: IsActive with want, GetMetrics
// with the backlog n. A Scaler that waits for the store longer than d fails
// here with DeadlineExceeded, which is what KEDA saw on DOKS.
func (e *scalerEnv) answerWithin(d time.Duration, ref *externalscaler.ScaledObjectRef, want bool, n int64, what string) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(e.t.Context(), d)
	defer cancel()
	active, err := e.scaler.IsActive(ctx, ref)
	if err != nil {
		e.t.Fatalf("IsActive %s = %v, want %v", what, err, want)
	}
	if active.GetResult() != want {
		e.t.Errorf("IsActive %s = %v, want %v", what, active.GetResult(), want)
	}
	metrics, err := e.scaler.GetMetrics(ctx, &externalscaler.GetMetricsRequest{ScaledObjectRef: ref})
	if err != nil {
		e.t.Fatalf("GetMetrics %s = %v, want %d", what, err, n)
	}
	if got := metrics.GetMetricValues()[0].GetMetricValue(); got != n {
		e.t.Errorf("GetMetrics %s = %d, want %d", what, got, n)
	}
}

func TestScalerAnswersFromTheLastBacklogWhenAReadTimesOut(t *testing.T) {
	// On DOKS, at a backlog of a million jobs, the count took longer than the
	// limit of a read, and every call of KEDA failed with DeadlineExceeded for
	// minutes; KEDA then took the workers to zero in the middle of the drain.
	// A read that runs out its limit must not turn a backlog that was read a
	// moment ago into an error.
	env, h := newHeldScalerEnv(t, scalerOpts{
		cacheTTL: 50 * time.Millisecond, readTimeout: 100 * time.Millisecond,
		answerWait: time.Hour, maxStale: time.Hour, // only the failed read may end the wait
	})
	env.add("q", "t", 3)
	ref := scaledRef("queue", "q")
	env.answerWithin(5*time.Second, ref, true, 3, "with the store answering")

	h.stop()
	time.Sleep(100 * time.Millisecond) // the backlog read above is now stale
	env.answerWithin(5*time.Second, ref, true, 3, "after a read ran out its limit")
}

func TestScalerAnswersFromTheLastBacklogWhenTheStoreFails(t *testing.T) {
	// A failed read is answered from the backlog read last, as long as it is
	// recent, by a call and by a stream alike: an error is what KEDA can lose
	// on its way to a decision (see the Scaler's doc).
	var fail atomic.Bool
	env := startScalerEnv(t, scalerOpts{cacheTTL: 50 * time.Millisecond, maxStale: time.Hour, wrap: func(s store.Store) store.Store {
		return failingBacklog{Store: s, fail: &fail}
	}})
	env.add("q", "t", 3)
	ref := scaledRef("queue", "q")
	s := env.openStream(ref)
	if !s.next(t, 5*time.Second, "the current state") {
		t.Fatal("the stream said false with jobs waiting, want true")
	}

	fail.Store(true)
	time.Sleep(100 * time.Millisecond) // the backlog read so far is now stale
	env.answerWithin(5*time.Second, ref, true, 3, "with the store failing")
	s.silent(t, 10*scalerPush, "the store failed, and the backlog read last still says true")
}

func TestScalerAnswersFromTheLastBacklogWhileTheStoreIsSlow(t *testing.T) {
	// A read that is still under way after answerWait is not waited for any
	// longer: the caller gets the backlog read last. The read goes on, and its
	// count is the answer once it comes.
	env, h := newHeldScalerEnv(t, scalerOpts{
		cacheTTL: 50 * time.Millisecond, readTimeout: time.Hour,
		answerWait: 50 * time.Millisecond, maxStale: time.Hour,
	})
	env.add("q", "t", 3)
	ref := scaledRef("queue", "q")
	env.answerWithin(5*time.Second, ref, true, 3, "with the store answering")

	h.stop()
	time.Sleep(100 * time.Millisecond) // the backlog read above is now stale
	env.answerWithin(5*time.Second, ref, true, 3, "while a read is held in the store")
	select {
	case <-h.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no read reached the store within 5s: a stale backlog must still start one")
	}

	env.add("q", "t", 4)
	h.resume()
	waitFor(t, "the count of the read to replace the old backlog", 5*time.Second, func() bool {
		resp, err := env.scaler.GetMetrics(t.Context(), &externalscaler.GetMetricsRequest{ScaledObjectRef: ref})
		return err == nil && resp.GetMetricValues()[0].GetMetricValue() == 7
	})
}

func TestScalerDrainAnswersFromTheLastBacklog(t *testing.T) {
	// After Drain a call that finds the backlog stale starts no read, and is
	// answered from the backlog read last if it is recent.
	env := startScalerEnv(t, scalerOpts{cacheTTL: 50 * time.Millisecond, maxStale: time.Hour})
	env.add("q", "t", 3)
	ref := scaledRef("queue", "q")
	env.answerWithin(5*time.Second, ref, true, 3, "before Drain")
	before := env.calls.Load()

	env.scaler.Drain()
	time.Sleep(100 * time.Millisecond) // the backlog read above is now stale
	env.answerWithin(5*time.Second, ref, true, 3, "after Drain")
	if n := env.calls.Load(); n != before {
		t.Errorf("the calls after Drain made %d store calls, want none", n-before)
	}
}

func TestScalerDoesNotAnswerFromAnOldBacklog(t *testing.T) {
	// A backlog read longer than maxStale ago says nothing about the queue any
	// more: a failed read is the error of the store again.
	var fail atomic.Bool
	env := startScalerEnv(t, scalerOpts{cacheTTL: 50 * time.Millisecond, maxStale: 200 * time.Millisecond, wrap: func(s store.Store) store.Store {
		return failingBacklog{Store: s, fail: &fail}
	}})
	env.add("q", "t", 3)
	ref := scaledRef("queue", "q")
	env.answerWithin(5*time.Second, ref, true, 3, "with the store answering")

	fail.Store(true)
	time.Sleep(300 * time.Millisecond) // the backlog read above is now older than maxStale
	if _, err := env.scaler.IsActive(t.Context(), ref); status.Code(err) != codes.Unavailable {
		t.Errorf("IsActive with the store failing and an old backlog = %v, want Unavailable", err)
	}
}

func TestScalerWaitsForTheReadWithAnOldBacklog(t *testing.T) {
	// A caller whose backlog is old waits for the read as long as its own
	// deadline allows, and is not answered with the old backlog.
	env, h := newHeldScalerEnv(t, scalerOpts{
		cacheTTL: 50 * time.Millisecond, readTimeout: time.Hour,
		answerWait: 50 * time.Millisecond, maxStale: 100 * time.Millisecond,
	})
	env.add("q", "t", 3)
	ref := scaledRef("queue", "q")
	env.answerWithin(5*time.Second, ref, true, 3, "with the store answering")

	h.stop()
	time.Sleep(200 * time.Millisecond) // the backlog read above is now older than maxStale
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	if _, err := env.scaler.IsActive(ctx, ref); status.Code(err) != codes.DeadlineExceeded {
		t.Errorf("IsActive with the read held and an old backlog = %v, want DeadlineExceeded at the caller's own deadline", err)
	}
}

func TestScalerFullCacheKeepsARecentBacklog(t *testing.T) {
	// A full cache drops the entries whose backlog is no longer recent before
	// those that a failed read would still be answered with.
	var fail atomic.Bool
	env := startScalerEnv(t, scalerOpts{cacheTTL: 50 * time.Millisecond, maxCached: 2, maxStale: time.Second, wrap: func(s store.Store) store.Store {
		return failingBacklog{Store: s, fail: &fail}
	}})
	env.add("old", "t", 1)
	env.add("q", "t", 3)
	env.answerWithin(5*time.Second, scaledRef("queue", "old"), true, 1, "on the queue read first")
	time.Sleep(1100 * time.Millisecond) // the backlog of "old" is no longer recent
	ref := scaledRef("queue", "q")
	env.answerWithin(5*time.Second, ref, true, 3, "with the store answering")
	time.Sleep(100 * time.Millisecond) // the backlog of "q" is stale but recent, and the cache is full
	env.isActive(scaledRef("queue", "new"))

	fail.Store(true)
	env.answerWithin(5*time.Second, ref, true, 3, "with the store failing, after a third queue filled the cache")
}

func TestScalerLogsAFailedRead(t *testing.T) {
	// A read that fails is logged, with the queue and whether the callers were
	// answered with an older backlog, because KEDA no longer sees the error.
	var fail atomic.Bool
	env := startScalerEnv(t, scalerOpts{cacheTTL: 50 * time.Millisecond, maxStale: time.Hour, wrap: func(s store.Store) store.Store {
		return failingBacklog{Store: s, fail: &fail}
	}})
	env.add("q", "t", 3)
	ref := scaledRef("queue", "q")
	env.answerWithin(5*time.Second, ref, true, 3, "with the store answering")

	fail.Store(true)
	time.Sleep(100 * time.Millisecond) // the backlog read above is now stale
	env.answerWithin(5*time.Second, ref, true, 3, "with the store failing")
	logged := env.logs.String()
	for _, want := range []string{"scaler backlog read failed", "queue=q", "store unavailable", "answered_with_last=true"} {
		if !strings.Contains(logged, want) {
			t.Errorf("the log = %q, want it to contain %q", logged, want)
		}
	}
}

// stuckBacklog holds every Backlog call until release is closed, whatever its context
// says, as a database call that does not notice its cancellation would.
type stuckBacklog struct {
	store.Store
	release chan struct{}
	entered chan struct{}
}

func (s stuckBacklog) Backlog(ctx context.Context, queue string, limit int) (store.BacklogCount, error) {
	s.entered <- struct{}{}
	<-s.release
	return s.Store.Backlog(ctx, queue, limit)
}

func TestScalerDrainAnswersAWaiterFromTheLastBacklog(t *testing.T) {
	// A caller that waits for a read when Drain is called is answered with a
	// recent backlog. The read here does not end when Drain cancels it, so
	// only Drain can end the wait.
	release, entered := make(chan struct{}), make(chan struct{}, 16)
	t.Cleanup(func() { close(release) })
	var stuck atomic.Bool
	env := startScalerEnv(t, scalerOpts{
		cacheTTL: 50 * time.Millisecond, answerWait: time.Hour, maxStale: time.Hour,
		wrap: func(s store.Store) store.Store {
			return switchBacklog{Store: s, stuck: &stuck, alt: stuckBacklog{Store: s, release: release, entered: entered}}
		},
	})
	env.add("q", "t", 3)
	ref := scaledRef("queue", "q")
	env.answerWithin(5*time.Second, ref, true, 3, "with the store answering")

	stuck.Store(true)
	time.Sleep(100 * time.Millisecond) // the backlog read above is now stale
	call := env.isActiveAsync(t.Context(), ref)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no read reached the store within 5s")
	}
	stillHeld(t, call, "the caller")
	env.scaler.Drain()
	select {
	case err := <-call:
		if err != nil {
			t.Errorf("the caller that Drain released ended with %v, want the backlog read last", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the caller was still waiting 5s after Drain")
	}
}

// switchBacklog sends Backlog calls to alt while stuck is set, and to the store it
// wraps otherwise.
type switchBacklog struct {
	store.Store
	stuck *atomic.Bool
	alt   store.Store
}

func (s switchBacklog) Backlog(ctx context.Context, queue string, limit int) (store.BacklogCount, error) {
	if s.stuck.Load() {
		return s.alt.Backlog(ctx, queue, limit)
	}
	return s.Store.Backlog(ctx, queue, limit)
}
