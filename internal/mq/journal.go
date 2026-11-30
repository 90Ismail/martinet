package mq

// Durability: an append-only journal of queue transitions.
//
// Every change that matters after a restart is one line: a CRC32C of the
// JSON record, a space, then the record itself.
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
// of throughput.
//
// Replay tells two kinds of damage apart:
//
//	torn tail   the last line has no newline: mq died mid-write. Dropped.
//	corruption  a complete line whose checksum is wrong: a flipped bit on
//	            disk. Only that record is skipped, and the journal as found
//	            is kept next to it as <path>.corrupt before compaction.

import (
	"bufio"
	"container/heap"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sort"
	"strconv"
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

var castagnoli = crc32.MakeTable(crc32.Castagnoli) // same CRC as carnet's WAL

var errChecksum = errors.New("mq journal: checksum mismatch")

// encode renders one journal line: "<crc32c, 8 hex digits> <json>\n".
func encode(r record) []byte {
	js, _ := json.Marshal(r)
	line := fmt.Appendf(make([]byte, 0, len(js)+10), "%08x ", crc32.Checksum(js, castagnoli))
	return append(append(line, js...), '\n')
}

// decode parses one line without its newline. Lines from before checksums
// start with '{' and are accepted as they are (legacy); compaction then
// rewrites them in the new format.
func decode(line []byte) (r record, legacy bool, err error) {
	if len(line) > 0 && line[0] == '{' {
		return r, true, json.Unmarshal(line, &r)
	}
	if len(line) < 10 || line[8] != ' ' {
		return r, false, errChecksum
	}
	sum, err := strconv.ParseUint(string(line[:8]), 16, 32)
	if err != nil || uint32(sum) != crc32.Checksum(line[9:], castagnoli) {
		return r, false, errChecksum
	}
	return r, false, json.Unmarshal(line[9:], &r)
}

// Recovery is what replay found in the journal; mq logs it at startup.
type Recovery struct {
	Records int    // good records replayed
	Legacy  int    // of those, lines written before checksums existed
	Corrupt int    // complete lines skipped because they failed the checksum
	Torn    bool   // the last line was cut short by a crash and dropped
	Backup  string // the journal as found, kept when Corrupt > 0
}

type journal struct {
	f     *os.File
	fsync bool
	err   error // first write error; surfaced via Broker.JournalErr
	rec   Recovery
}

func (j *journal) write(r record) {
	if j == nil || j.err != nil {
		return
	}
	if _, err := j.f.Write(encode(r)); err != nil {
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
	live, rec, err := replay(path)
	if err != nil {
		return nil, err
	}
	if rec.Corrupt > 0 { // compaction would erase the evidence: keep a copy
		rec.Backup = path + ".corrupt"
		if err := copyFile(path, rec.Backup); err != nil {
			return nil, err
		}
	}
	b.restore(live)
	if err := compact(path, live); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	b.j = &journal{f: f, fsync: fsync, rec: rec}
	return b, nil
}

type liveMsg struct {
	record
	seq int // position of the last put: keeps FIFO order on restore
}

func replay(path string) ([]liveMsg, Recovery, error) {
	var rec Recovery
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, rec, nil
	}
	if err != nil {
		return nil, rec, err
	}
	defer f.Close()
	live := map[string]*liveMsg{}
	br := bufio.NewReader(f)
	for seq := 0; ; seq++ {
		line, err := br.ReadBytes('\n')
		if err == io.EOF {
			rec.Torn = len(line) > 0
			break
		}
		if err != nil {
			return nil, rec, err
		}
		r, legacy, err := decode(line[:len(line)-1])
		if err != nil {
			rec.Corrupt++ // skip just this record; later ones are still good
			continue
		}
		rec.Records++
		if legacy {
			rec.Legacy++
		}
		switch r.Op {
		case "put":
			live[r.ID] = &liveMsg{record: r, seq: seq}
		case "recv":
			if m, ok := live[r.ID]; ok {
				m.Count = r.Count
			}
		case "del":
			delete(live, r.ID)
		}
	}
	out := make([]liveMsg, 0, len(live))
	for _, m := range live {
		out = append(out, *m)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].seq < out[j].seq })
	return out, rec, nil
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
		w.Write(encode(m.record))
	}
	if err := errors.Join(w.Flush(), f.Sync(), f.Close()); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, out.Sync(), out.Close())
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

// Recovered reports what replay found when the broker was opened.
func (b *Broker) Recovered() Recovery {
	if b.j == nil {
		return Recovery{}
	}
	return b.j.rec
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
