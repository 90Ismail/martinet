package mq

// Durability: an append-only journal of queue transitions.
//
// Every change that matters after a restart is one JSON line:
//
//	put   a message is (re)queued: Send, Nack, dead-letter, redrive
//	recv  a message was leased (its receive count went up)
//	del   a message was acked and is gone for good
//
// On startup the journal is replayed into a map of live messages, then
// compacted: rewritten with one "put" per survivor, so the file never grows
// without bound across restarts. Leases are not journaled: a message that
// was in flight when mq died comes back as ready, exactly as if its lease
// had expired. That keeps the journal small and is still at-least-once.
//
// Each record is a single write(2), so a crashed process (kill -9) loses
// nothing: the bytes are already in the OS page cache. Surviving a power
// cut would also need an fsync per record (MQ_FSYNC=1), which costs a lot
// of throughput. A torn last line (crash mid-write) is detected and dropped.

import (
	"bufio"
	"container/heap"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sort"
	"time"
)

type record struct {
	Op      string            `json:"op"`
	ID      string            `json:"id"`
	Queue   string            `json:"q,omitempty"`
	Body    []byte            `json:"b,omitempty"`
	Attrs   map[string]string `json:"a,omitempty"`
	Count   uint32            `json:"n,omitempty"`
	Enq     int64             `json:"e,omitempty"` // enqueued at, unix ms
	Visible int64             `json:"v,omitempty"` // visible at, unix ms (0 = now)
}

type journal struct {
	f     *os.File
	fsync bool
	err   error // first write error; surfaced via Broker.JournalErr
}

func (j *journal) write(r record) {
	if j == nil || j.err != nil {
		return
	}
	line, _ := json.Marshal(r)
	if _, err := j.f.Write(append(line, '\n')); err != nil {
		j.err = err
		return
	}
	if j.fsync {
		j.err = j.f.Sync()
	}
}

// Open returns a broker whose state is journaled to path. Existing state in
// the file is recovered first. fsync forces every record to disk.
func Open(path string, maxReceives uint32, fsync bool) (*Broker, error) {
	b := New(maxReceives)
	live, err := replay(path)
	if err != nil {
		return nil, err
	}
	b.restore(live)
	if err := compact(path, live); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	b.j = &journal{f: f, fsync: fsync}
	return b, nil
}

type liveMsg struct {
	record
	seq int // position of the last put: keeps FIFO order on restore
}

func replay(path string) ([]liveMsg, error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	live := map[string]*liveMsg{}
	r := bufio.NewReader(f)
	for seq := 0; ; seq++ {
		line, err := r.ReadBytes('\n')
		if err == io.EOF { // no trailing newline: a torn write, drop it
			break
		}
		if err != nil {
			return nil, err
		}
		var rec record
		if json.Unmarshal(line, &rec) != nil {
			break // corrupt tail; everything before it is good
		}
		switch rec.Op {
		case "put":
			live[rec.ID] = &liveMsg{record: rec, seq: seq}
		case "recv":
			if m, ok := live[rec.ID]; ok {
				m.Count = rec.Count
			}
		case "del":
			delete(live, rec.ID)
		}
	}
	out := make([]liveMsg, 0, len(live))
	for _, m := range live {
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].seq < out[j].seq })
	return out, nil
}

// compact atomically replaces the journal with one put per live message.
func compact(path string, live []liveMsg) error {
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	for _, m := range live {
		m.Op = "put"
		line, _ := json.Marshal(m.record)
		w.Write(append(line, '\n'))
	}
	if err := errors.Join(w.Flush(), f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (b *Broker) restore(live []liveMsg) {
	now := b.now()
	for _, r := range live {
		m := &Message{ID: r.ID, Queue: r.Queue, Body: r.Body, Attributes: r.Attrs,
			ReceiveCount: r.Count, EnqueuedAt: time.UnixMilli(r.Enq)}
		q := b.q(r.Queue)
		if vis := time.UnixMilli(r.Visible); r.Visible > 0 && vis.After(now) {
			heap.Push(&q.delayed, delayed{msg: m, visible: vis})
		} else {
			q.ready = append(q.ready, m)
		}
	}
}

func (b *Broker) logPut(queue string, m *Message, visible time.Time) {
	r := record{Op: "put", ID: m.ID, Queue: queue, Body: m.Body, Attrs: m.Attributes,
		Count: m.ReceiveCount, Enq: m.EnqueuedAt.UnixMilli()}
	if !visible.IsZero() {
		r.Visible = visible.UnixMilli()
	}
	b.j.write(r)
}

// JournalErr reports the first journal write failure, if any.
func (b *Broker) JournalErr() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.j == nil {
		return nil
	}
	return b.j.err
}

// Close flushes and closes the journal (no-op for in-memory brokers).
func (b *Broker) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.j == nil {
		return nil
	}
	return b.j.f.Close()
}
