package mq

import (
	"bytes"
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
	f.WriteString(`1a2b3c4d {"op":"put","id":"half`) // crash mid-write
	f.Close()

	b2 := openTest(t, path)
	if got := b2.Peek("q", 0); len(got) != 1 || string(got[0].Body) != "ok" {
		t.Fatalf("want [ok], got %+v", got)
	}
	if rec := b2.Recovered(); !rec.Torn || rec.Corrupt != 0 || rec.Backup != "" {
		t.Fatalf("a torn tail is not corruption: %+v", rec)
	}
}

// flipLine rewrites line i of the journal with edit applied.
func flipLine(t *testing.T, path string, i int, edit func([]byte) []byte) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := bytes.SplitAfter(data, []byte("\n"))
	lines[i] = edit(lines[i])
	if err := os.WriteFile(path, bytes.Join(lines, nil), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestJournalSkipsOnlyTheCorruptRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mq.journal")
	b := openTest(t, path)
	for _, s := range []string{"a", "b", "c"} {
		b.Send("q", []byte(s), nil, 0)
	}
	b.Close()
	flipLine(t, path, 1, func(l []byte) []byte { l[20] ^= 0x01; return l }) // one bit, line "b"
	found, _ := os.ReadFile(path)

	b2 := openTest(t, path)
	got := b2.Peek("q", 0)
	if len(got) != 2 || string(got[0].Body) != "a" || string(got[1].Body) != "c" {
		t.Fatalf("want [a c], got %+v", got)
	}
	rec := b2.Recovered()
	if rec.Records != 2 || rec.Corrupt != 1 || rec.Torn {
		t.Fatalf("recovery: %+v", rec)
	}
	if backup, _ := os.ReadFile(rec.Backup); !bytes.Equal(backup, found) {
		t.Fatal("backup is not the journal as found")
	}
}

func TestJournalChecksumCatchesValidJSON(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mq.journal")
	b := openTest(t, path)
	b.Send("q", []byte("x"), nil, 0)
	b.Close()
	// Still perfectly good JSON, just in the wrong queue: only the CRC can tell.
	flipLine(t, path, 0, func(l []byte) []byte { return bytes.Replace(l, []byte(`"q":"q"`), []byte(`"q":"r"`), 1) })

	b2 := openTest(t, path)
	if n := len(b2.Peek("r", 0)); n != 0 {
		t.Fatalf("corrupt record was trusted: %d messages in r", n)
	}
	if rec := b2.Recovered(); rec.Corrupt != 1 {
		t.Fatalf("recovery: %+v", rec)
	}
}

func TestJournalUpgradesLegacyLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mq.journal")
	legacy := `{"op":"put","id":"m1","q":"q","b":"aGk="}` + "\n" // written before checksums
	if err := os.WriteFile(path, []byte(legacy), 0o644); err != nil {
		t.Fatal(err)
	}
	b := openTest(t, path)
	if got := b.Peek("q", 0); len(got) != 1 || string(got[0].Body) != "hi" {
		t.Fatalf("want [hi], got %+v", got)
	}
	if rec := b.Recovered(); rec.Legacy != 1 || rec.Corrupt != 0 {
		t.Fatalf("recovery: %+v", rec)
	}
	data, _ := os.ReadFile(path)
	if _, legacy, err := decode(bytes.TrimSuffix(data, []byte("\n"))); err != nil || legacy {
		t.Fatalf("compaction did not rewrite with a checksum: %q", data)
	}
}
