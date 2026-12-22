package mq

// Dropping duplicate sends.
//
// When a Send times out, the client can't tell a lost request from a lost
// response, so it has to retry, and a retry after a lost response queues the
// message twice. A client that names each send with an ID makes the retry
// safe: mq remembers the IDs it accepted and answers with the first message.
//
// The memory is bounded by time (MQ_DEDUP_WINDOW) and lost on a restart.

import "time"

type seenSend struct {
	key, msgID string
	at         time.Time
}

type dedup struct {
	window time.Duration // 0 = off
	ids    map[string]string
	order  []seenSend // oldest first
}

func (d *dedup) remember(queue, sendID, msgID string, at time.Time) {
	if d.window <= 0 || sendID == "" {
		return
	}
	k := queue + "\x00" + sendID
	d.ids[k] = msgID
	d.order = append(d.order, seenSend{k, msgID, at})
}

func (d *dedup) lookup(queue, sendID string, now time.Time) (string, bool) {
	for len(d.order) > 0 && now.Sub(d.order[0].at) > d.window {
		if old := d.order[0]; d.ids[old.key] == old.msgID {
			delete(d.ids, old.key)
		}
		d.order = d.order[1:]
	}
	id, ok := d.ids[queue+"\x00"+sendID]
	return id, ok && sendID != ""
}

// DedupFor sets how long send IDs are remembered. 0 turns deduplication off.
func (b *Broker) DedupFor(window time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.dedup.window = window
	if window <= 0 {
		b.dedup = dedup{ids: map[string]string{}}
	}
}

// SendOnce is Send, unless sendID was already accepted on this queue within
// the window: then it queues nothing and returns the first message's ID.
func (b *Broker) SendOnce(queue, sendID string, body []byte, attrs map[string]string, delay time.Duration) (id string, duplicate bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if id, ok := b.dedup.lookup(queue, sendID, b.now()); ok {
		return id, true
	}
	m := &Message{ID: newID(), Queue: queue, Body: body, Attributes: attrs, EnqueuedAt: b.now()}
	b.dedup.remember(queue, sendID, m.ID, m.EnqueuedAt)
	q := b.q(queue)
	q.stats.Sent++
	b.enqueue(q, m, delay)
	return m.ID, false
}
