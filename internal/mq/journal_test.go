package mq

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func openTest(t *testing.T, path string) *Broker {
	t.Helper()
	b, err := Open(path, 3, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.Close() })
	return b
}

func TestJournalSurvivesRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mq.journal")
	b := openTest(t, path)
	b.Send("q", []byte("acked"), nil, 0)
	b.Send("q", []byte("in-flight"), nil, 0)
	b.Send("q", []byte("waiting"), map[string]string{"k": "v"}, 0)
	b.Send("q", []byte("later"), nil, time.Hour)
	got := b.Receive("q", 2, time.Minute, 0)
	_ = b.Ack("q", got[0].Receipt) // "acked" is gone; "in-flight" is leased
	b.Close()

	b2 := openTest(t, path) // "restart"
	ready := b2.Peek("q", 0)
	if len(ready) != 2 || string(ready[0].Body) != "in-flight" || string(ready[1].Body) != "waiting" {
		t.Fatalf("want [in-flight waiting], got %+v", ready)
	}
	if ready[0].ReceiveCount != 1 {
		t.Fatalf("receive count lost: %d", ready[0].ReceiveCount)
	}
	if ready[1].Attributes["k"] != "v" {
		t.Fatal("attributes lost")
	}
	if s := b2.Stats()[0]; s.Delayed != 1 {
		t.Fatalf("delayed message lost: %+v", s)
	}
}

func TestJournalKeepsDLQAndCompacts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mq.journal")
	b := openTest(t, path)
	b.Send("q", []byte("bad"), nil, 0)
	m := b.Receive("q", 1, time.Minute, 0)[0]
	_ = b.DeadLetter("q", m.Receipt, "410 gone")
	for i := 0; i < 50; i++ { // churn that compaction should erase
		b.Send("q", []byte("x"), nil, 0)
		_ = b.Ack("q", b.Receive("q", 1, time.Minute, 0)[0].Receipt)
	}
	b.Close()
	before, _ := os.Stat(path)

	b2 := openTest(t, path)
	dlq := b2.Peek(DLQName("q"), 0)
	if len(dlq) != 1 || dlq[0].Attributes["dead_reason"] != "410 gone" {
		t.Fatalf("DLQ lost: %+v", dlq)
	}
	if len(b2.Peek("q", 0)) != 0 {
		t.Fatal("acked messages came back")
	}
	after, _ := os.Stat(path)
	if after.Size() >= before.Size()/10 {
		t.Fatalf("not compacted: %d -> %d bytes", before.Size(), after.Size())
	}
}

func TestJournalDropsTornTail(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mq.journal")
	b := openTest(t, path)
	b.Send("q", []byte("ok"), nil, 0)
	b.Close()
	f, _ := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	f.WriteString(`{"op":"put","id":"half`) // crash mid-write
	f.Close()

	if got := openTest(t, path).Peek("q", 0); len(got) != 1 || string(got[0].Body) != "ok" {
		t.Fatalf("want [ok], got %+v", got)
	}
}
