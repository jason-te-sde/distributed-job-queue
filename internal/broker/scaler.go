package broker

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jason-te-sde/distributed-job-queue/internal/core/job"
	"github.com/jason-te-sde/distributed-job-queue/internal/gen/externalscaler"
	"github.com/jason-te-sde/distributed-job-queue/internal/store"
)

const (
	// defaultScalerPush is how often StreamIsActive looks at the backlog when
	// NewScaler is not given an interval.
	defaultScalerPush = time.Second
	// defaultTargetBacklog is the backlog per replica that the autoscaler aims
	// for when the ScaledObject does not say.
	defaultTargetBacklog int64 = 10
	// defaultActivationBacklog is the backlog that must be exceeded to leave
	// zero replicas when the ScaledObject does not say.
	defaultActivationBacklog int64 = 0
	// defaultBacklogTTL is how long a backlog that was read from the store is
	// reused, by every stream and call that asks about the queue meanwhile.
	defaultBacklogTTL = 500 * time.Millisecond
	// defaultReadTimeout bounds a read of the store that the cache makes. The
	// read belongs to every caller that waits for it and not to the one that
	// started it, so it has a limit of its own and not that caller's deadline.
	// It is long because a caller with a recent backlog does not wait for the
	// whole read (see defaultAnswerWait): the limit is what a slow count may
	// take and still refresh that backlog.
	defaultReadTimeout = 30 * time.Second
	// defaultAnswerWait is how long a caller that has a recent backlog waits
	// for a read before it is answered with that backlog.
	defaultAnswerWait = time.Second
	// defaultMaxStale is the age past which a backlog is no longer answered in
	// place of a read that fails or is slow. It is longer than
	// defaultReadTimeout, so that reads that take nearly their whole limit
	// still keep a backlog recent.
	defaultMaxStale = time.Minute
	// maxCachedQueues is the most queues the backlog cache holds, a queue
	// counting once for each limit it is counted up to. The port is open to
	// whoever the network policy admits, and a queue name is theirs to choose,
	// so the cache cannot be allowed to grow with them.
	maxCachedQueues = 1024
)

// The keys of the scaler metadata of a ScaledObject that the Scaler reads.
// KEDA sends the others (scalerAddress, for one) too, and they are ignored.
const (
	metaQueue             = "queue"
	metaTargetBacklog     = "targetBacklog"
	metaActivationBacklog = "activationBacklog"
	metaMaxReplicaCount   = "maxReplicaCount"
)

// Scaler answers KEDA's external scaler protocol from the backlog of a queue,
// which lets KEDA scale a worker Deployment on the number of jobs waiting,
// down to zero when there are none.
//
// The ScaledObject says which queue to watch and when to scale in its scaler
// metadata: "queue" is required and is a queue name; "targetBacklog" is the
// backlog one replica should carry, an integer of at least 1, default 10;
// "activationBacklog" is the backlog that must be exceeded for the scaler to
// be active, an integer of at least 0, default 0; "maxReplicaCount" is the
// ScaledObject's own maxReplicaCount, an integer of at least 1, with no
// default (KEDA does not send it otherwise). Every call checks all four, so
// that a ScaledObject with a typo is refused by every call. Other keys are
// ignored.
//
// The backlog of a queue is the number of its ready and leased jobs, summed
// over its tenants. With maxReplicaCount it is counted only up to twice
// maxReplicaCount times targetBacklog, and at least one past
// activationBacklog: a larger backlog would not change what KEDA decides (see
// countLimit), and the count then costs the same at any backlog. Without it
// the count has no limit, and its cost grows with the backlog. Leased jobs
// count so that KEDA does not scale the workers that hold them to zero, and
// scheduled jobs do not, because nothing can run them yet; they join the
// backlog when they fall due. For the same reason
// the Scaler is active whenever a job is leased, whatever activationBacklog
// is, and otherwise when the backlog exceeds activationBacklog. A store that
// cannot answer is never an empty backlog: it is the backlog read last, if
// that is recent, and otherwise an error.
//
// A backlog that was read from the store is reused for half a second by every
// stream and call that asks about the queue meanwhile, so that the number of
// streams does not set the number of store queries. Callers that find it stale
// share one read of the store, which runs under a limit of its own. Each of
// them stops waiting when its own context ends or when Drain is called, and
// none is held by another's.
//
// A read that fails, or is still under way after a second, does not fail the
// callers that have a recent backlog, one read less than a minute ago: they
// are answered with it. The read goes on, up to its limit of 30 seconds, and
// its count replaces the old one when it comes. Only a caller without a recent
// backlog gets the error of the store. KEDA can lose an error on its way to a
// decision: an error that lasts longer than the cooldown period may reach it
// as an inactive scaler, and KEDA 2.21 then scales the workers to zero,
// whatever the backlog. On a managed cluster with a backlog of a million jobs,
// the read, a database connection and then the count, did not finish within
// the 5 seconds it was then allowed, and KEDA took the workers to zero in the
// middle of the drain. Answering with
// an older backlog costs less: scaling follows the queue a few seconds late.
//
// The Scaler is served on a gRPC server of its own, without UnaryAuth: KEDA
// cannot send bearer tokens. What protects the port is the network policy of
// the deployment, which admits only the namespace of KEDA. It reads job
// counts only and changes nothing. StreamMetricSpec stays unimplemented, which
// KEDA takes to mean that it should keep asking GetMetricSpec.
type Scaler struct {
	externalscaler.UnimplementedExternalScalerServer

	st   store.Store
	push time.Duration
	// log receives the internal errors of the store, which the client sees only
	// as "internal error". NewScaler gives it a logger that discards; the
	// broker sets its own before it serves.
	log *slog.Logger

	// cacheTTL is how long a backlog is reused, maxCached the most queues the
	// cache holds, and readTimeout the limit of one read of the store.
	// answerWait is how long a caller with a recent backlog waits for a read,
	// and maxStale the age up to which a backlog is recent. They are fields so
	// that a test can change them before the Scaler serves.
	cacheTTL    time.Duration
	maxCached   int
	readTimeout time.Duration
	answerWait  time.Duration
	maxStale    time.Duration
	// cacheMu guards the map and every field of the entries in it.
	cacheMu sync.Mutex
	cache   map[backlogKey]*backlogEntry

	drainOnce sync.Once
	drained   chan struct{}
	// readCtx is the parent of every read of the store that the cache makes;
	// Drain cancels it.
	readCtx     context.Context
	cancelReads context.CancelFunc
}

// backlogKey names a backlog in the cache: a queue, and the limit it is counted
// up to.
type backlogKey struct {
	queue string
	limit int
}

// backlogCount is what the Scaler reads from the store about one queue.
type backlogCount struct {
	ready, leased int64
}

// total is the backlog: the ready and the leased jobs.
func (c backlogCount) total() int64 { return c.ready + c.leased }

// backlogEntry is the cached backlog of one queue. The Scaler's cacheMu
// guards all of it.
type backlogEntry struct {
	last lastRead
	// flight is the read under way, or nil.
	flight *backlogFlight
}

// lastRead is the backlog that a read of the store gave, and when that read
// completed; at is zero until one has.
type lastRead struct {
	val backlogCount
	at  time.Time
}

// backlogFlight is one read of the store that any number of callers wait for.
// Its fields are written once, before done is closed, and read after.
type backlogFlight struct {
	done chan struct{}
	val  backlogCount
	err  error
}

// NewScaler returns a Scaler over st. StreamIsActive looks at the backlog
// every push; a push of 0 or less means one second.
func NewScaler(st store.Store, push time.Duration) *Scaler {
	if push <= 0 {
		push = defaultScalerPush
	}
	readCtx, cancelReads := context.WithCancel(context.Background())
	return &Scaler{
		readCtx: readCtx, cancelReads: cancelReads,
		st: st, push: push, log: slog.New(slog.DiscardHandler),
		cacheTTL: defaultBacklogTTL, maxCached: maxCachedQueues, readTimeout: defaultReadTimeout,
		answerWait: defaultAnswerWait, maxStale: defaultMaxStale,
		cache:   make(map[backlogKey]*backlogEntry),
		drained: make(chan struct{}),
	}
}

// Drain ends every StreamIsActive call, those open and those still to come,
// with no further message. A graceful stop of the gRPC server that serves the
// Scaler waits for running calls, and a stream never ends on its own, so the
// stop would otherwise run out its whole grace period. KEDA reconnects.
//
// It also releases the calls that wait for a read of the store, with
// Unavailable, and cancels the reads under way: nobody waits for them any more,
// and a read stuck in the database would keep the connection that the shutdown
// has to close; a caller with a recent backlog is answered with it instead.
// After Drain a call is answered from the backlog the Scaler already has, if
// it is fresh or recent, or refused with Unavailable; it does not start a
// read. Drain may be called more than once.
func (s *Scaler) Drain() {
	s.drainOnce.Do(func() {
		close(s.drained)
		s.cancelReads()
	})
}

// scalerSpec is what a ScaledObject asks of the Scaler.
type scalerSpec struct {
	queue      string
	target     int64
	activation int64
	// limit is what the backlog is counted up to; see countLimit.
	limit int
}

// key is the cache entry of the backlog that the spec asks about.
func (p scalerSpec) key() backlogKey { return backlogKey{queue: p.queue, limit: p.limit} }

// metricName is the name of the one metric of the queue. KEDA prefixes it with
// the index of the trigger.
func (p scalerSpec) metricName() string { return "jobqueue-" + p.queue + "-backlog" }

// parseScalerRef reads the scaler metadata of a ScaledObject. Anything wrong
// with it is an InvalidArgument status, and nothing has touched the store.
func parseScalerRef(ref *externalscaler.ScaledObjectRef) (scalerSpec, error) {
	md := ref.GetScalerMetadata()
	queue, ok := md[metaQueue]
	if !ok {
		return scalerSpec{}, status.Errorf(codes.InvalidArgument, "scaler metadata %q is required", metaQueue)
	}
	if err := job.ValidateName(metaQueue, queue); err != nil {
		return scalerSpec{}, status.Errorf(codes.InvalidArgument, "scaler metadata %v", err)
	}
	target, err := metaCount(md, metaTargetBacklog, defaultTargetBacklog, 1)
	if err != nil {
		return scalerSpec{}, err
	}
	activation, err := metaCount(md, metaActivationBacklog, defaultActivationBacklog, 0)
	if err != nil {
		return scalerSpec{}, err
	}
	maxReplicas, err := metaCount(md, metaMaxReplicaCount, 0, 1) // 0: not given
	if err != nil {
		return scalerSpec{}, err
	}
	return scalerSpec{
		queue: queue, target: target, activation: activation,
		limit: countLimit(maxReplicas, target, activation),
	}, nil
}

// countLimit returns what the backlog of a ScaledObject is counted up to:
// twice maxReplicas times target, raised to one past activation if it is not
// already past it. A maxReplicas of 0, which means that the ScaledObject did
// not give one, and a limit that does not fit in an int are math.MaxInt, no
// limit.
//
// Counting no further changes no decision of KEDA's. The HPA that KEDA makes
// keeps the replicas it has while the metric over what they carry at target
// is within its tolerance of 1 (0.1 by default), and otherwise wants
// ceil(backlog / target) of them, or with the metric type Value
// ceil(replicas * backlog / target); it keeps them at most maxReplicas. A
// backlog of maxReplicas times target would already want maxReplicas, but
// with fewer replicas than that, though within the tolerance of it, the HPA
// would keep them. Twice that backlog is more than twice what any number of
// replicas below maxReplicas carries, outside any tolerance below 1, and
// wants at least maxReplicas, as any larger backlog does. Below the limit the
// count is exact. The scaler is active when the backlog exceeds activation,
// so the limit must exceed activation as well, or a backlog past both would
// read as inactive. A lease activates it whatever the limit, because the
// store counts leases up to the limit too, which is at least 1.
func countLimit(maxReplicas, target, activation int64) int {
	if maxReplicas == 0 || maxReplicas > math.MaxInt64/target/2 {
		return math.MaxInt
	}
	limit := 2 * maxReplicas * target
	if activation >= limit {
		if activation == math.MaxInt64 {
			return math.MaxInt
		}
		limit = activation + 1
	}
	return int(min(limit, int64(math.MaxInt)))
}

// metaCount reads the integer that md holds under key, which must be at least
// least, or returns def if there is no such key. A key that is there with a
// value that is not an integer, or is too small, is an error: it is not read as
// the default, because a ScaledObject that says something wrong should hear it.
func metaCount(md map[string]string, key string, def, least int64) (int64, error) {
	raw, ok := md[key]
	if !ok {
		return def, nil
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < least {
		return 0, status.Errorf(codes.InvalidArgument, "scaler metadata %q must be an integer of at least %d", key, least)
	}
	return n, nil
}

// read asks the store for the ready and leased jobs of the queue of k, over
// all tenants, each up to the limit of k. Its errors are statuses, and the
// internal ones are logged.
func (s *Scaler) read(ctx context.Context, k backlogKey) (backlogCount, error) {
	c, err := s.st.Backlog(ctx, k.queue, k.limit)
	if err != nil {
		return backlogCount{}, toStatusLogged(s.log, "scaler_backlog", err)
	}
	return backlogCount{ready: c.Ready, leased: c.Leased}, nil
}

// counts returns the backlog of k: what the store says, unless it said so
// less than cacheTTL ago to someone else. Only an answer is kept; an error
// is not, so a store that is down is asked again by the next caller.
//
// A caller that finds the backlog stale waits for a read of the store, which
// it starts if none is under way. The wait ends with the caller's own context
// and with Drain, whatever becomes of the read. A caller whose backlog is
// recent, read less than maxStale ago, waits for the read at most answerWait,
// and is answered with that backlog when the read is slower or fails, or when
// Drain ends the wait.
func (s *Scaler) counts(ctx context.Context, k backlogKey) (backlogCount, error) {
	if s.cacheTTL <= 0 {
		return s.read(ctx, k)
	}
	flight, last, fresh := s.join(k)
	if fresh {
		return last.val, nil
	}
	if flight == nil { // the cache is full of fresh entries
		return s.read(ctx, k)
	}
	var patience <-chan time.Time // nil, and so never ready, without a recent backlog
	if s.recent(last) {
		timer := time.NewTimer(s.answerWait)
		defer timer.Stop()
		patience = timer.C
	}
	select {
	case <-flight.done:
		if flight.err == nil {
			return flight.val, nil
		}
		return s.orLast(last, flight.err)
	case <-patience: // the read is slow; it goes on, and refreshes the backlog when it ends
		return last.val, nil
	case <-ctx.Done():
		return backlogCount{}, status.FromContextError(ctx.Err()).Err()
	case <-s.drained:
		select {
		case <-flight.done: // the read has finished too; an answer beats a refusal
			if flight.err == nil {
				return flight.val, nil
			}
		default:
		}
		return s.orLast(last, errScalerDraining)
	}
}

// recent says whether a read gave the backlog less than maxStale ago.
func (s *Scaler) recent(r lastRead) bool {
	return !r.at.IsZero() && time.Since(r.at) < s.maxStale
}

// orLast answers a read that failed with err: with the backlog of r if it is
// recent, and with err otherwise.
func (s *Scaler) orLast(r lastRead, err error) (backlogCount, error) {
	if s.recent(r) {
		return r.val, nil
	}
	return backlogCount{}, err
}

// errScalerDraining is what a call that waited for a read gets when Drain
// ended its wait. KEDA asks again, and another broker answers.
var errScalerDraining = status.Error(codes.Unavailable, "the scaler is shutting down")

// refused is the read that a call gets when the Scaler is draining and the
// backlog it has is not fresh: one that has already failed.
var refused = func() *backlogFlight {
	f := &backlogFlight{done: make(chan struct{}), err: errScalerDraining}
	close(f.done)
	return f
}()

// join returns what a caller asking about the backlog of k should do, and the
// backlog the cache holds for it. If that backlog is fresh it sets fresh.
// Otherwise it returns the read to wait for, starting one if none is under
// way, or nil if the cache has no room for k and the caller must read for
// itself.
func (s *Scaler) join(k backlogKey) (flight *backlogFlight, last lastRead, fresh bool) {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	e := s.entryLocked(k)
	if e == nil {
		return nil, lastRead{}, false
	}
	if !e.last.at.IsZero() && time.Since(e.last.at) < s.cacheTTL {
		return nil, e.last, true
	}
	if e.flight == nil {
		select {
		case <-s.drained:
			return refused, e.last, false
		default:
		}
		e.flight = &backlogFlight{done: make(chan struct{})}
		go s.fill(k, e, e.flight)
	}
	return e.flight, e.last, false
}

// fill carries out the read of a flight and publishes it. It runs under a
// limit of its own and is cancelled by Drain, but not by the context of the
// caller that started it: the other callers wait for it too, and one of them
// leaving must not fail the rest.
// The entry is stamped when the read completes, so that a slow read is still
// shared by the callers that come right after it.
//
// A read that fails is logged, unless Drain cancelled it: a caller with a
// recent backlog is answered with it, so KEDA does not see the error, and the
// log is where it shows.
func (s *Scaler) fill(k backlogKey, e *backlogEntry, f *backlogFlight) {
	start := time.Now()
	ctx, cancel := context.WithTimeout(s.readCtx, s.readTimeout)
	defer cancel()
	f.val, f.err = s.read(ctx, k)
	if f.err != nil {
		select {
		case <-s.drained:
			f.err = errScalerDraining // a read that Drain cancelled is a refusal, not a failure of the store
		default:
		}
	}

	s.cacheMu.Lock()
	if f.err == nil {
		e.last = lastRead{val: f.val, at: time.Now()}
	}
	withLast := s.recent(e.last)
	e.flight = nil
	s.cacheMu.Unlock()

	// Logged before the callers are released, so that the line comes before
	// any answer that the failure gave.
	if f.err != nil && !errors.Is(f.err, errScalerDraining) {
		s.log.Warn("scaler backlog read failed", slog.String("queue", k.queue), slog.Any("err", f.err),
			slog.Duration("took", time.Since(start)), slog.Bool("answered_with_last", withLast))
	}
	close(f.done)
}

// entryLocked returns the cache entry of k, making it if there is none. It
// returns nil if there is none and no room for one. A full cache first drops
// the entries, not being read, whose backlog is no longer recent; if that
// frees no room, those whose backlog has gone stale; and if none can go, the
// new backlog is read through without being kept. A recent backlog is kept as
// long as possible because a failed read is answered with it. The caller
// holds cacheMu.
func (s *Scaler) entryLocked(k backlogKey) *backlogEntry {
	if e, ok := s.cache[k]; ok {
		return e
	}
	if len(s.cache) >= s.maxCached {
		s.dropLocked(func(e *backlogEntry) bool { return !s.recent(e.last) })
	}
	if len(s.cache) >= s.maxCached {
		s.dropLocked(func(e *backlogEntry) bool { return e.last.at.IsZero() || time.Since(e.last.at) >= s.cacheTTL })
	}
	if len(s.cache) >= s.maxCached {
		return nil
	}
	e := &backlogEntry{}
	s.cache[k] = e
	return e
}

// dropLocked removes from the cache the entries that are not being read and
// that match. The caller holds cacheMu.
func (s *Scaler) dropLocked(match func(*backlogEntry) bool) {
	for k, e := range s.cache {
		if e.flight == nil && match(e) {
			delete(s.cache, k)
		}
	}
}

// cachedQueues returns the number of entries in the cache.
func (s *Scaler) cachedQueues() int {
	s.cacheMu.Lock()
	defer s.cacheMu.Unlock()
	return len(s.cache)
}

// backlog returns the number of ready and leased jobs of the queue, up to the
// limit of p. The store counts each of the two up to the limit, so their sum
// can pass it, and is cut back to it.
func (s *Scaler) backlog(ctx context.Context, p scalerSpec) (int64, error) {
	c, err := s.counts(ctx, p.key())
	return min(c.total(), int64(p.limit)), err
}

// active says whether a job of the queue is leased, or the backlog exceeds the
// activation backlog. The limit exceeds the activation backlog, so a backlog
// counted up to it exceeds the activation backlog exactly when the whole one
// does.
func (s *Scaler) active(ctx context.Context, p scalerSpec) (bool, error) {
	c, err := s.counts(ctx, p.key())
	if err != nil {
		return false, err
	}
	return c.leased > 0 || c.total() > p.activation, nil
}

// IsActive says whether a job of the queue is leased or its backlog exceeds
// activationBacklog.
func (s *Scaler) IsActive(ctx context.Context, ref *externalscaler.ScaledObjectRef) (*externalscaler.IsActiveResponse, error) {
	p, err := parseScalerRef(ref)
	if err != nil {
		return nil, err
	}
	active, err := s.active(ctx, p)
	if err != nil {
		return nil, err
	}
	return &externalscaler.IsActiveResponse{Result: active}, nil
}

// StreamIsActive sends whether the queue is active as soon as the stream
// opens, and then again whenever the answer differs from the one last sent,
// looking at the backlog every push interval, through the cache that every
// other stream and call shares. It ends when the client goes away, when Drain
// is called, or with the error of a store that cannot answer when there is no
// recent backlog to answer with; KEDA opens a new stream after any of them.
func (s *Scaler) StreamIsActive(ref *externalscaler.ScaledObjectRef, stream externalscaler.ExternalScaler_StreamIsActiveServer) error {
	p, err := parseScalerRef(ref)
	if err != nil {
		return err
	}
	ctx := stream.Context()
	tick := time.NewTicker(s.push)
	defer tick.Stop()

	var last, sent bool
	for {
		select {
		case <-s.drained:
			return nil
		default:
		}
		active, err := s.active(ctx, p)
		if err != nil {
			select {
			case <-s.drained:
				return nil // Drain ended the wait for the store; it is a clean end
			default:
			}
			return err
		}
		if !sent || active != last {
			if err := stream.Send(&externalscaler.IsActiveResponse{Result: active}); err != nil {
				return err
			}
			last, sent = active, true
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-s.drained:
			return nil
		case <-tick.C:
		}
	}
}

// GetMetricSpec describes the one metric of the queue, with targetBacklog as
// the target per replica.
func (s *Scaler) GetMetricSpec(_ context.Context, ref *externalscaler.ScaledObjectRef) (*externalscaler.GetMetricSpecResponse, error) {
	p, err := parseScalerRef(ref)
	if err != nil {
		return nil, err
	}
	return &externalscaler.GetMetricSpecResponse{MetricSpecs: []*externalscaler.MetricSpec{{
		MetricName:      p.metricName(),
		TargetSize:      p.target,
		TargetSizeFloat: float64(p.target),
	}}}, nil
}

// GetMetrics returns the backlog of the queue, up to the limit that
// maxReplicaCount sets, as the value of its one metric. The metric name in the
// request is not consulted: the ScaledObject names one queue, so there is only
// one metric to return.
func (s *Scaler) GetMetrics(ctx context.Context, req *externalscaler.GetMetricsRequest) (*externalscaler.GetMetricsResponse, error) {
	p, err := parseScalerRef(req.GetScaledObjectRef())
	if err != nil {
		return nil, err
	}
	n, err := s.backlog(ctx, p)
	if err != nil {
		return nil, err
	}
	return &externalscaler.GetMetricsResponse{MetricValues: []*externalscaler.MetricValue{{
		MetricName:       p.metricName(),
		MetricValue:      n,
		MetricValueFloat: float64(n),
	}}}, nil
}
