package main

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	martinetv1 "github.com/90Ismail/martinet/gen/martinet/v1"
	"github.com/90Ismail/martinet/parquet"
)

// columns splits attempt records into one column per field: the step that
// turns a row-oriented log into a columnar file.
func columns(as []*martinetv1.DeliveryAttempt) []parquet.Column {
	ints := func(name string, f func(*martinetv1.DeliveryAttempt) int64) parquet.Column {
		c := parquet.Column{Name: name, Ints: make([]int64, len(as))}
		for i, a := range as {
			c.Ints[i] = f(a)
		}
		return c
	}
	strs := func(name string, f func(*martinetv1.DeliveryAttempt) string) parquet.Column {
		c := parquet.Column{Name: name, Strings: make([]string, len(as))}
		for i, a := range as {
			c.Strings[i] = f(a)
		}
		return c
	}
	b2i := map[bool]int64{false: 0, true: 1}
	return []parquet.Column{
		ints("attempted_at_ms", func(a *martinetv1.DeliveryAttempt) int64 { return a.AttemptedAtMs }),
		ints("latency_ms", func(a *martinetv1.DeliveryAttempt) int64 { return a.LatencyMs }),
		ints("http_status", func(a *martinetv1.DeliveryAttempt) int64 { return int64(a.HttpStatus) }),
		ints("attempt", func(a *martinetv1.DeliveryAttempt) int64 { return int64(a.Attempt) }),
		ints("outcome", func(a *martinetv1.DeliveryAttempt) int64 { return int64(a.Outcome) }),
		ints("dead_lettered", func(a *martinetv1.DeliveryAttempt) int64 { return b2i[a.DeadLettered] }),
		strs("delivery_id", func(a *martinetv1.DeliveryAttempt) string { return a.DeliveryId }),
		strs("event_id", func(a *martinetv1.DeliveryAttempt) string { return a.EventId }),
		strs("tenant_id", func(a *martinetv1.DeliveryAttempt) string { return a.TenantId }),
		strs("subscription_id", func(a *martinetv1.DeliveryAttempt) string { return a.SubscriptionId }),
		strs("endpoint", func(a *martinetv1.DeliveryAttempt) string { return a.Endpoint }),
		strs("error", func(a *martinetv1.DeliveryAttempt) string { return a.Error }),
		strs("worker", func(a *martinetv1.DeliveryAttempt) string { return a.Worker }),
	}
}

// synthetic makes attempts shaped like the real ones, for running the
// benchmark without the stack: time-ordered ids, a few hundred
// subscriptions over 40 hosts (some much busier than others), mostly 204s
// and a tail of retries.
func synthetic(n int, seed uint64) []*martinetv1.DeliveryAttempt {
	r := rand.New(rand.NewPCG(seed, 0))
	type sub struct{ id, tenant, host string }
	subs := make([]sub, 300)
	for i := range subs {
		subs[i] = sub{fmt.Sprintf("sub_%013x%016x", 1_763_600_000_000+i, r.Uint64()),
			fmt.Sprintf("tenant-%03d", r.IntN(20)), fmt.Sprintf("hooks.shop%02d.example.com", r.IntN(40))}
	}
	skewed := func(k int) int { return int(float64(k) * math.Pow(r.Float64(), 3)) } // low indexes are hot
	t := time.Date(2026, 11, 20, 9, 0, 0, 0, time.UTC).UnixMilli()
	out := make([]*martinetv1.DeliveryAttempt, n)
	for i := range out {
		t += r.Int64N(12)
		s := subs[skewed(len(subs))]
		evt := fmt.Sprintf("evt_%013x%016x", t-r.Int64N(2000), r.Uint64())
		a := &martinetv1.DeliveryAttempt{
			DeliveryId: evt + ":" + s.id, EventId: evt, TenantId: s.tenant, SubscriptionId: s.id, Endpoint: s.host,
			Attempt: 1, HttpStatus: 204, Outcome: martinetv1.AttemptOutcome_ATTEMPT_OUTCOME_SUCCESS,
			LatencyMs: int64(math.Exp(4 + 0.8*r.NormFloat64())), AttemptedAtMs: t,
			Worker: fmt.Sprintf("courier-6f9c8d-%d", r.IntN(4)),
		}
		if r.IntN(5) == 0 { // a retry of something that failed earlier
			a.Attempt = uint32(2 + skewed(7))
		}
		switch p := r.IntN(100); {
		case p < 7:
			a.HttpStatus, a.Outcome = 503, martinetv1.AttemptOutcome_ATTEMPT_OUTCOME_RETRYABLE_FAILURE
		case p < 10:
			a.HttpStatus, a.Error = 0, "context deadline exceeded"
			a.Outcome, a.LatencyMs = martinetv1.AttemptOutcome_ATTEMPT_OUTCOME_RETRYABLE_FAILURE, 10_000
		case p < 12:
			a.HttpStatus, a.Outcome = 410, martinetv1.AttemptOutcome_ATTEMPT_OUTCOME_PERMANENT_FAILURE
			a.DeadLettered = true
		}
		out[i] = a
	}
	return out
}
