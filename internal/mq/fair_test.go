package mq

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sendAs(b *Broker, tenant string, n int) {
	for i := 0; i < n; i++ {
		b.Send("q", []byte(tenant+itoa(int64(i))), map[string]string{"tenant": tenant}, 0)
	}
}

func bodies(ms []Message) string {
	var s []string
	for _, m := range ms {
		s = append(s, string(m.Body))
	}
	return strings.Join(s, " ")
}

func TestRoundRobinBetweenTenantsFIFOWithin(t *testing.T) {
	b, _ := newTest(5)
	b.ShareBy("tenant")
	sendAs(b, "a", 4)
	sendAs(b, "b", 2)
	sendAs(b, "c", 1)
	want := "a0 b0 c0 a1 b1 a2 a3"
	if got := bodies(b.Peek("q", 0)); got != want {
		t.Fatalf("peek order\n got %s\nwant %s", got, want)
	}
	if got := bodies(b.Receive("q", 10, time.Second, 0)); got != want {
		t.Fatalf("receive order\n got %s\nwant %s", got, want)
	}
}

func TestNewTenantWaitsAtMostOneRound(t *testing.T) {
	b, _ := newTest(5)
	b.ShareBy("tenant")
	sendAs(b, "a", 3)
	sendAs(b, "b", 3)
	first := bodies(b.Receive("q", 1, time.Second, 0)) // a0; b is next
	sendAs(b, "c", 1)                                  // queues behind b and a, not in front
	if got := first + " " + bodies(b.Receive("q", 4, time.Second, 0)); got != "a0 b0 a1 c0 b1" {
		t.Fatalf("got %s", got)
	}
}

// One tenant dumps a backlog, then a quiet tenant sends a handful. How many
// messages does a worker take before the quiet tenant is fully served?
func TestNoisyNeighbour(t *testing.T) {
	waitFor := func(shareBy string) int {
		b, _ := newTest(5)
		b.ShareBy(shareBy)
		sendAs(b, "noisy", 1000)
		sendAs(b, "quiet", 5)
		for served, left := 0, 5; ; {
			m := b.Receive("q", 1, time.Minute, 0)[0]
			served++
			if m.Attributes["tenant"] == "quiet" {
				if left--; left == 0 {
					return served
				}
			}
		}
	}
	fifo, fair := waitFor(""), waitFor("tenant")
	t.Logf("quiet tenant fully served after: FIFO %d messages, fair %d", fifo, fair)
	if fifo != 1005 || fair != 10 {
		t.Fatalf("FIFO %d (want 1005), fair %d (want 10)", fifo, fair)
	}
}

func TestShareByRebucketsAndKeepsOrder(t *testing.T) {
	b, _ := newTest(5)
	sendAs(b, "a", 3) // FIFO so far
	sendAs(b, "b", 1)
	b.ShareBy("tenant")
	if got := bodies(b.Peek("q", 0)); got != "a0 b0 a1 a2" {
		t.Fatalf("got %s", got)
	}
	b.ShareBy("")
	if got := bodies(b.Peek("q", 0)); got != "a0 b0 a1 a2" {
		t.Fatalf("turning sharing off should keep the order: %s", got)
	}
}

func TestRedeliveriesAndRedriveStayInTheirLane(t *testing.T) {
	b, c := newTest(5)
	b.ShareBy("tenant")
	sendAs(b, "a", 2)
	m := b.Receive("q", 1, time.Second, 0)[0]
	_ = b.DeadLetter("q", m.Receipt, "test")
	sendAs(b, "b", 1)
	b.Receive("q", 2, time.Second, 0) // a1, b0: leases expire below
	c.advance(2 * time.Second)
	b.Redrive("q", 0, nil)
	s := b.Stats()
	if s[0].Name != "q" || s[0].Ready != 3 || s[0].Lanes != 2 {
		t.Fatalf("want 3 ready in 2 lanes, got %+v", s[0])
	}
}

func TestFairOrderSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mq.journal")
	b, err := Open(path, 5, false)
	if err != nil {
		t.Fatal(err)
	}
	sendAs(b, "a", 3)
	sendAs(b, "b", 2)
	_ = b.Close()

	b, err = Open(path, 5, false)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	b.ShareBy("tenant")
	if got := bodies(b.Peek("q", 0)); got != "a0 b0 a1 b1 a2" {
		t.Fatalf("got %s", got)
	}
}
