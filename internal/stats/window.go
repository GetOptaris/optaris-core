package stats

import (
	"sync"
	"time"
)

// defaultNumBuckets is the sliding window's default bucket count. Window 10m / 60 buckets = 10s per
// bucket. More buckets means finer expiry granularity, but each read aggregates O(numBuckets).
const defaultNumBuckets = 60

// defaultWindow is the fallback default for the window's total duration (aligned with
// settings.Default().StatsWindow). It backstops when the passed-in window ≤ 0, or is so small that
// "window/buckets" truncates to 0 as an integer — otherwise a bucket width of 0 makes epochOf's
// integer division panic. defaultWindow/defaultNumBuckets is a compile-time constant, always > 0 (=
// 10s).
const defaultWindow = 10 * time.Minute

// bucket is the accumulated total of a given (channel, model) within one time bucket.
//
// epoch identifies the time slice this bucket currently belongs to (= sample instant /
// bucketWidth); the same slot in the ring array is reused by different epochs, so every write first
// compares epoch: a mismatch is treated as "stale data from the previous round", and the whole
// bucket is zeroed and reset to the current epoch (lazy eviction, no background GC needed). Reads
// only aggregate buckets whose epoch falls within the window.
type bucket struct {
	epoch     int64
	attempts  int64   // success-rate denominator: all attempts within the window (including retries and pre-commit-line failures)
	successes int64   // success-rate numerator: attempts that passed the commit line and finished completely and normally
	ftSumMs   int64   // sum of first-token samples (ms)
	ftCount   int64   // count of first-token samples (streaming only and with a first token)
	spdSumTPS float64 // sum of speed samples (tokens/second)
	spdCount  int64   // count of speed samples (streaming only, with usage, denominator > 0)
}

// Window is time-bucketed sliding-window statistics maintained per (channel, model).
// Concurrency-safe.
//
// Concurrency model: each Record modifies only one bucket, and Metrics reads only one key's ring
// array, so critical sections are extremely short, and a single sync.Mutex suffices (it does not
// adopt cache's atomic.Pointer whole-snapshot swap — that suits occasional whole-snapshot reloads,
// not the high-frequency per-key single-point writes here).
//
// The timing basis uses the injected clock (func() time.Time), so tests can use a fake clock to
// precisely control time advancement and verify sample expiry; production passes time.Now.
type Window struct {
	mu          sync.Mutex
	buckets     map[key][]bucket // one ring array of length numBuckets per (channel,model)
	numBuckets  int
	bucketWidth time.Duration
	clock       func() time.Time
}

// NewWindow constructs the sliding window. window is the total window duration (e.g. 10m); when
// numBuckets ≤ 0 it uses the default 60; bucket width = window / numBuckets. When clock is nil it
// uses time.Now.
//
// When window ≤ 0, or is so small that the bucket width truncates to 0 as an integer, it falls back
// entirely to the default window (10m/60): otherwise the bucket width is 0 and epochOf's integer
// division panics. In production, window is taken from the PATCH-able settings.StatsWindow, which
// does not yet validate a lower bound, so the defense sits here to keep stats self-consistent for
// any config.
func NewWindow(window time.Duration, numBuckets int, clock func() time.Time) *Window {
	if numBuckets <= 0 {
		numBuckets = defaultNumBuckets
	}
	if clock == nil {
		clock = time.Now
	}
	bucketWidth := window / time.Duration(numBuckets)
	if bucketWidth <= 0 {
		numBuckets = defaultNumBuckets
		bucketWidth = defaultWindow / defaultNumBuckets // always > 0, and window semantics stay self-consistent
	}
	return &Window{
		buckets:     make(map[key][]bucket),
		numBuckets:  numBuckets,
		bucketWidth: bucketWidth,
		clock:       clock,
	}
}

// epochOf maps an instant to a time-slice index (= t / bucketWidth).
func (w *Window) epochOf(t time.Time) int64 {
	return t.UnixNano() / int64(w.bucketWidth)
}

// Record feeds in the sample of one attempt (called by the proxy after each attempt ends).
func (w *Window) Record(channelID, model string, s Sample) {
	ep := w.epochOf(w.clock())

	w.mu.Lock()
	defer w.mu.Unlock()

	k := key{channelID, model}
	ring := w.buckets[k]
	if ring == nil {
		ring = make([]bucket, w.numBuckets)
		w.buckets[k] = ring
	}
	idx := int(ep % int64(w.numBuckets))
	if ring[idx].epoch != ep {
		ring[idx] = bucket{epoch: ep} // the slot is reused by a new time slice; clear the previous round's stale accumulation
	}
	b := &ring[idx]

	b.attempts++
	if s.Success {
		b.successes++
	}
	// first token: streaming only and a first-token sample was obtained.
	if s.Stream && s.FirstTokenMs != nil {
		b.ftSumMs += *s.FirstTokenMs
		b.ftCount++
	}
	// speed: streaming only, with usage (OutputTokens), and denominator DurationMs > 0 (0 when first
	// and last are in the same frame, skipped).
	if s.Stream && s.OutputTokens != nil && s.DurationMs != nil && *s.DurationMs > 0 {
		b.spdSumTPS += float64(*s.OutputTokens) / (float64(*s.DurationMs) / 1000.0)
		b.spdCount++
	}
}

// Metrics aggregates the metrics of a given (channel, model) within the current window. When there
// is no sample within the window (cold start / all samples expired) it returns the zero value (all
// three HasXxx are false), handled by router as "optimal".
func (w *Window) Metrics(channelID, model string) Metrics {
	cur := w.epochOf(w.clock())
	lo := cur - int64(w.numBuckets) + 1

	w.mu.Lock()
	defer w.mu.Unlock()

	ring := w.buckets[key{channelID, model}]
	if ring == nil {
		return Metrics{}
	}

	var attempts, successes, ftSum, ftCount, spdCount int64
	var spdSum float64
	for i := range ring {
		b := &ring[i]
		if b.epoch < lo || b.epoch > cur { // outside the window (including never-written zero-value buckets with epoch=0), skip
			continue
		}
		attempts += b.attempts
		successes += b.successes
		ftSum += b.ftSumMs
		ftCount += b.ftCount
		spdSum += b.spdSumTPS
		spdCount += b.spdCount
	}

	var m Metrics
	if attempts > 0 {
		m.SuccessRate = float64(successes) / float64(attempts)
		m.HasSuccess = true
	}
	if ftCount > 0 {
		m.FirstTokenMs = float64(ftSum) / float64(ftCount)
		m.HasFirstToken = true
	}
	if spdCount > 0 {
		m.OutSpeed = spdSum / float64(spdCount)
		m.HasOutSpeed = true
	}
	return m
}
