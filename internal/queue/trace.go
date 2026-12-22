package queue

import (
	"sync"
	"time"

	"github.com/90Ismail/martinet/parquet"
)

// Ack is what happened to one published message, known only once it's acked.
type Ack struct {
	SendID    string
	SentAt    time.Time     // first time it went out
	Took      time.Duration // from then until the ack
	Tries     int           // streams it went out on
	Duplicate bool          // mq already had it, so the last try wasn't needed
}

// Trace collects acks, to be written as a column file. Pass Add to
// Publisher.OnAck.
type Trace struct {
	mu   sync.Mutex
	acks []Ack
}

func (t *Trace) Add(a Ack) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.acks = append(t.acks, a)
}

// Columns returns the trace in ack order, one column per field.
func (t *Trace) Columns() []parquet.Column {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := len(t.acks)
	ids, sent, took := make([]string, n), make([]int64, n), make([]int64, n)
	tries, dup := make([]int64, n), make([]int64, n)
	for i, a := range t.acks {
		ids[i], sent[i], took[i], tries[i] = a.SendID, a.SentAt.UnixMicro(), a.Took.Microseconds(), int64(a.Tries)
		if a.Duplicate {
			dup[i] = 1
		}
	}
	return []parquet.Column{{Name: "send_id", Strings: ids}, {Name: "sent_at_us", Ints: sent},
		{Name: "ack_us", Ints: took}, {Name: "tries", Ints: tries}, {Name: "duplicate", Ints: dup}}
}
