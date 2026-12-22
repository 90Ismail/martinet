package oncall

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	martinetv1 "github.com/90Ismail/martinet/gen/martinet/v1"
	mqv1 "github.com/90Ismail/martinet/gen/mq/v1"
	"github.com/90Ismail/martinet/internal/mq"
	"github.com/90Ismail/martinet/internal/queue"
)

func TestSignature(t *testing.T) {
	cases := map[string]string{
		"ATTEMPT_OUTCOME_RETRYABLE_FAILURE after 6 attempts: http 503":                                                                           "RETRYABLE_FAILURE after N attempts: http 503",
		`ATTEMPT_OUTCOME_RETRYABLE_FAILURE after 4 attempts: Post "https://a.example/h?x=1": dial tcp 10.0.3.7:443: connect: connection refused`: "RETRYABLE_FAILURE after N attempts: Post <url>: dial tcp <addr>: connect: connection refused",
		"read tcp 172.18.0.5:51234->172.18.0.9:8088: i/o timeout":                                                                                "read tcp <addr>-><addr>: i/o timeout",
		"max receives exceeded":           "max receives exceeded",
		"job 9f2c4e1a7b3d5e6f0a1b failed": "job <id> failed",
	}
	for in, want := range cases {
		if got := Signature(in); got != want {
			t.Errorf("Signature(%q)\n got %q\nwant %q", in, got, want)
		}
	}
	if Signature("http 503") == Signature("http 502") {
		t.Error("different status codes are different failures")
	}
}

// deadJob builds a dead letter the way courier and mq would leave it.
func deadJob(i int, tenant, sub, url, reason string, deadAt int64) (*martinetv1.DeliveryJob, *mqv1.Message) {
	ev := &martinetv1.Event{Id: fmt.Sprintf("01JF%020d", i), TenantId: tenant, Type: "order.created",
		Payload:      fmt.Appendf(nil, `{"order":%d,"customer":"cus_%04d","total_cents":%d}`, i, i%977, 1000+i%9000),
		OccurredAtMs: deadAt - 60_000, ReceivedAtMs: deadAt - 59_990, IdempotencyKey: fmt.Sprintf("order-%d", i)}
	job := &martinetv1.DeliveryJob{DeliveryId: ev.Id + ":" + sub, Event: ev, SubscriptionId: sub, Url: url,
		Secret: "whsec_do_not_leak", Attempt: 6, FirstEnqueuedMs: deadAt - 3_600_000}
	body, _ := proto.Marshal(job)
	return job, &mqv1.Message{Id: strconv.Itoa(i), Queue: queue.DLQ, Body: body, Attributes: map[string]string{
		queue.AttrTenant: tenant, queue.AttrDeliveryID: job.DeliveryId, queue.AttrSubscriptionID: sub,
		queue.AttrReason: reason, queue.AttrDeadAt: strconv.FormatInt(deadAt, 10), queue.AttrDeadID: fmt.Sprintf("d%d", i),
	}}
}

type sliceDLQ []*mqv1.Message

func (s sliceDLQ) PeekDLQ(_ context.Context, max int) ([]*mqv1.Message, error) {
	return s[:min(max, len(s))], nil
}
func (sliceDLQ) Redrive(context.Context, int, string, string) (int, error) {
	return 0, errors.New("read only")
}

// A bad night: 10,000 dead letters from four endpoints failing five ways.
func badNight() (sliceDLQ, *martinetv1.ListDeadLettersResponse) {
	type mode struct {
		n                int
		tenant, sub, url string
		reason           func(i int) string
	}
	modes := []mode{
		{6000, "acme", "sub_acme", "https://acme.example/hooks", func(int) string {
			return "ATTEMPT_OUTCOME_RETRYABLE_FAILURE after 6 attempts: http 503"
		}},
		{1500, "acme", "sub_acme", "https://acme.example/hooks", func(i int) string {
			return fmt.Sprintf(`ATTEMPT_OUTCOME_RETRYABLE_FAILURE after 6 attempts: Post "https://acme.example/hooks": dial tcp 10.0.3.%d:443: connect: connection refused`, i%250)
		}},
		{2000, "bolt", "sub_bolt", "https://bolt.example/wh", func(int) string {
			return "ATTEMPT_OUTCOME_PERMANENT_FAILURE after 1 attempts: http 410"
		}},
		{400, "crane", "sub_crane", "https://crane.example/in", func(int) string {
			return `ATTEMPT_OUTCOME_RETRYABLE_FAILURE after 6 attempts: Post "https://crane.example/in": context deadline exceeded (Client.Timeout exceeded while awaiting headers)`
		}},
		{100, "dune", "sub_dune", "https://dune.example/h", func(int) string { return "max receives exceeded" }},
	}
	var dlq sliceDLQ
	raw := &martinetv1.ListDeadLettersResponse{}
	i, t0 := 0, int64(1_765_000_000_000)
	for _, m := range modes {
		for range m.n {
			at := t0 + int64(i)*350
			job, msg := deadJob(i, m.tenant, m.sub, m.url, m.reason(i), at)
			dlq = append(dlq, msg)
			job.Secret = "" // ListDeadLetters already strips it
			raw.Items = append(raw.Items, &martinetv1.DeadLetter{Job: job, Reason: msg.Attributes[queue.AttrReason], DeadLetteredAtMs: at})
			i++
		}
	}
	raw.QueueDepth = uint32(len(raw.Items))
	return dlq, raw
}

func TestTriageFitsInAContextWindow(t *testing.T) {
	dlq, raw := badNight()
	rep, err := Triage(context.Background(), dlq, 20)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Scanned != 10_000 || len(rep.Groups) != 5 || rep.Groups[0].Count != 6000 {
		t.Fatalf("want 5 groups, the biggest 6,000: %+v", rep)
	}
	listed, _ := protojson.Marshal(raw)
	triaged, _ := json.MarshalIndent(rep, "", "  ")
	// ~4 bytes per token is the usual rule of thumb for JSON-ish English.
	t.Logf("10,000 dead letters, 4 endpoints, 5 failure modes")
	t.Logf("  list every dead letter: %9d bytes  ~%7d tokens", len(listed), len(listed)/4)
	t.Logf("  dlq_triage:             %9d bytes  ~%7d tokens  (%dx smaller)", len(triaged), len(triaged)/4, len(listed)/len(triaged))
	if len(triaged) > 4096 {
		t.Fatalf("triage should be a few KB, got %d bytes", len(triaged))
	}
	for _, leak := range []string{"whsec_", "cus_", "total_cents"} {
		if strings.Contains(string(triaged), leak) {
			t.Fatalf("triage leaked %q: secrets and payloads must never reach the agent", leak)
		}
	}
}

// brokerDLQ runs the tools against a real in-memory mq.Broker.
type brokerDLQ struct{ b *mq.Broker }

func (d brokerDLQ) PeekDLQ(_ context.Context, max int) ([]*mqv1.Message, error) {
	var out []*mqv1.Message
	for _, m := range d.b.Peek(queue.DLQ, max) {
		out = append(out, &mqv1.Message{Id: m.ID, Body: m.Body, Attributes: m.Attributes})
	}
	return out, nil
}

func (d brokerDLQ) Redrive(_ context.Context, max int, key, value string) (int, error) {
	return d.b.Redrive(queue.MainQueue, max, func(m *mq.Message) bool { return key == "" || m.Attributes[key] == value }), nil
}

const http503 = "ATTEMPT_OUTCOME_RETRYABLE_FAILURE after 6 attempts: http 503"

// fail sends n jobs for sub and dead-letters them, as courier would.
func fail(b *mq.Broker, sub string, n int) {
	for i := range n {
		_, m := deadJob(i, "acme", sub, "https://"+sub+".example/h", http503, 0)
		b.Send(queue.MainQueue, m.Body, map[string]string{queue.AttrTenant: "acme", queue.AttrSubscriptionID: sub,
			queue.AttrDeliveryID: m.Attributes[queue.AttrDeliveryID]}, 0)
	}
	redie(b, n)
}

// redie takes n jobs off the work queue and dead-letters them again.
func redie(b *mq.Broker, n int) {
	for _, m := range b.Receive(queue.MainQueue, n, time.Minute, 0) {
		_ = b.DeadLetter(queue.MainQueue, m.Receipt, http503)
	}
}

// The agent replays a group, the call times out on its side, and it sends
// the same call again. Meanwhile 10 of the replayed deliveries failed again
// and 5 new ones died. The retry must touch none of those 15.
func TestRetriedReplayOnlyMovesWhatTheAgentSaw(t *testing.T) {
	ctx := context.Background()
	// scenario runs the story above and returns what each call replayed.
	scenario := func(replay func(d brokerDLQ, group string, asOf int64) int) (first, retry, left int) {
		b := mq.New(10)
		d := brokerDLQ{b}
		fail(b, "sub_acme", 30)
		fail(b, "sub_bolt", 10)
		rep, _ := Triage(ctx, d, 0) // what the agent saw: 30 for sub_acme
		g := rep.Groups[0]
		time.Sleep(2 * time.Millisecond) // later deaths get a later dead_at_ms
		first = replay(d, g.ID, rep.AsOfMs)
		redie(b, 10) // 10 replayed deliveries fail again
		for _, m := range b.Receive(queue.MainQueue, 100, time.Minute, 0) {
			_ = b.Ack(queue.MainQueue, m.Receipt) // the other 20 got through
		}
		fail(b, "sub_acme", 5)              // 5 new deaths
		retry = replay(d, g.ID, rep.AsOfMs) // the agent's retry
		return first, retry, len(b.Peek(queue.DLQ, 0))
	}

	bySubFirst, bySubRetry, bySubLeft := scenario(func(d brokerDLQ, _ string, _ int64) int {
		n, _ := d.Redrive(ctx, 0, queue.AttrSubscriptionID, "sub_acme") // martinetctl dlq replay -sub
		return n
	})
	var last ReplayResult
	snapFirst, snapRetry, snapLeft := scenario(func(d brokerDLQ, group string, asOf int64) int {
		last, _ = Replay(ctx, d, group, asOf, 0, false)
		return last.Replayed
	})

	t.Logf("agent saw 30 dead letters, replayed them, then retried the same call")
	t.Logf("  %-32s %6s %6s %16s", "", "first", "retry", "left in the DLQ")
	t.Logf("  %-32s %6d %6d %16d", "replay everything for the sub", bySubFirst, bySubRetry, bySubLeft)
	t.Logf("  %-32s %6d %6d %16d", "replay the group as of the triage", snapFirst, snapRetry, snapLeft)

	if bySubFirst != 30 || bySubRetry != 15 {
		t.Fatalf("by subscription: want 30 then 15 the agent never saw, got %d then %d", bySubFirst, bySubRetry)
	}
	if snapFirst != 30 || snapRetry != 0 || last.Newer != 15 || snapLeft != 25 {
		t.Fatalf("snapshot replay: want 30 then 0 (15 newer left alone), got %d then %+v, %d left", snapFirst, last, snapLeft)
	}
}

func TestReplayNeedsAsOfAndCapsTheBlastRadius(t *testing.T) {
	ctx := context.Background()
	b := mq.New(10)
	d := brokerDLQ{b}
	fail(b, "sub_acme", 30)
	rep, _ := Triage(ctx, d, 0)
	g := rep.Groups[0].ID
	if _, err := Replay(ctx, d, g, 0, 0, false); err == nil {
		t.Fatal("replay without as_of_ms must be refused")
	}
	dry, _ := Replay(ctx, d, g, rep.AsOfMs, 0, true)
	if dry.Replayed != 30 || len(b.Peek(queue.DLQ, 0)) != 30 {
		t.Fatalf("dry run must count but not move: %+v", dry)
	}
	r, _ := Replay(ctx, d, g, rep.AsOfMs, 12, false)
	if r.Replayed != 12 || r.OverMax != 18 {
		t.Fatalf("max: %+v", r)
	}
	r, _ = Replay(ctx, d, g, rep.AsOfMs, 100, false)
	if r.Replayed != 18 {
		t.Fatalf("calling again continues where it stopped: %+v", r)
	}
	if r, _ = Replay(ctx, d, g, rep.AsOfMs, 100, false); r.Replayed != 0 || r.Note == "" {
		t.Fatalf("nothing left: %+v", r)
	}
}
