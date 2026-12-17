package e2e

import (
	"testing"
	"time"
)

// TestBatchSpansCoverEverySeedOnce checks the split of a backlog into the
// calls that enqueue it: every seed from 0 to n-1 is in exactly one span, no
// span is longer than the batch, and the spans follow each other in order.
func TestBatchSpansCoverEverySeedOnce(t *testing.T) {
	for _, n := range []int{1, 63, 64, 65, 3000, 1000001} {
		spans := batchSpans(n, 64)
		next := 0
		for _, s := range spans {
			if s.from != next || s.n < 1 || s.n > 64 {
				t.Fatalf("n=%d: span %+v after seed %d; want from=%d and 1..64 jobs", n, s, next-1, next)
			}
			next += s.n
		}
		if next != n {
			t.Fatalf("n=%d: the spans cover %d seeds", n, next)
		}
	}
}

// span is one call's share of a backlog: n jobs with the seeds from, from+1,
// and so on.
type span struct{ from, n int }

// batchSpans splits the seeds 0 to n-1 into spans of at most size jobs, in
// order. The callers of LargeBacklogDrains take spans from one list, so no
// seed is enqueued twice and none is left out.
func batchSpans(n, size int) []span {
	spans := make([]span, 0, (n+size-1)/size)
	for from := 0; from < n; from += size {
		spans = append(spans, span{from, min(size, n-from)})
	}
	return spans
}

// TestSampleReplicasRecordsWhenThePeaksCame checks that the sampler keeps, next
// to the largest counts, when it first saw a ready replica and when it first
// saw the largest number asked for. The fake cluster answers 3 asked for and 2
// ready to every look.
func TestSampleReplicasRecordsWhenThePeaksCame(t *testing.T) {
	withFakeCluster(t)
	start := time.Now()
	stop := sampleReplicas(t.Context(), "worker", time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	peaks := stop()
	if peaks.Desired != 3 || peaks.Ready != 2 {
		t.Fatalf("peaks = %+v, want 3 asked for and 2 ready", peaks)
	}
	if peaks.FirstReady.Before(start) || peaks.FirstDesiredPeak.Before(start) {
		t.Fatalf("peaks = %+v: want the times of the first ready replica and of the first look at the peak, after %s", peaks, start)
	}
}

// sampleScript runs the sampler against a fake cluster whose looks find, in
// turn, the replicas of script (desired/ready), until every one has been seen.
func sampleScript(t *testing.T, script ...string) replicaPeaks {
	t.Helper()
	r := withFakeCluster(t)
	r.replicas = script
	stop := sampleReplicas(t.Context(), "worker", time.Millisecond)
	deadline := time.Now().Add(5 * time.Second)
	for r.replicaLooks() <= len(script) {
		if time.Now().After(deadline) {
			t.Fatalf("the sampler made %d looks in 5s, want more than %d", r.replicaLooks(), len(script))
		}
		time.Sleep(time.Millisecond)
	}
	return stop()
}

// TestSampleReplicasRecordsADropToZero checks that the sampler notices when the
// worker is asked for no replica after it had been asked for some: on DOKS,
// KEDA did that in the middle of a drain, and a sampler that kept only the
// peaks passed it.
func TestSampleReplicasRecordsADropToZero(t *testing.T) {
	start := time.Now()
	peaks := sampleScript(t, "0/0", "2/1", "5/4", "0/0", "5/5", "4/4")
	if peaks.Desired != 5 || peaks.Ready != 5 {
		t.Errorf("peaks = %+v, want 5 asked for and 5 ready", peaks)
	}
	if peaks.LowestAfterPeak != 0 {
		t.Errorf("LowestAfterPeak = %d, want 0: a look after the first one at 5 found none asked for", peaks.LowestAfterPeak)
	}
	if peaks.FirstZeroAfterRise.Before(start) {
		t.Errorf("FirstZeroAfterRise = %v, want the time of the look that found none asked for after some", peaks.FirstZeroAfterRise)
	}
}

// TestSampleReplicasIgnoresZeroBeforeTheRise checks that the looks before the
// worker is first asked for a replica are not a drop, and that the lowest count
// after the peak is the fewest asked for after the first look at it.
func TestSampleReplicasIgnoresZeroBeforeTheRise(t *testing.T) {
	peaks := sampleScript(t, "0/0", "0/0", "1/0", "3/1", "3/3", "2/2")
	if peaks.Desired != 3 {
		t.Errorf("peaks = %+v, want 3 asked for", peaks)
	}
	if peaks.LowestAfterPeak != 2 {
		t.Errorf("LowestAfterPeak = %d, want 2", peaks.LowestAfterPeak)
	}
	if !peaks.FirstZeroAfterRise.IsZero() {
		t.Errorf("FirstZeroAfterRise = %v, want zero: no look found none asked for after the rise", peaks.FirstZeroAfterRise)
	}
}
