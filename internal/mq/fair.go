package mq

// Fair sharing: one noisy tenant shouldn't make everyone else wait.
//
// A plain FIFO serves messages in arrival order, so if tenant A publishes
// 10,000 events and then tenant B publishes one, B's message sits behind all
// 10,000 of A's. That's head-of-line blocking between tenants.
//
// ready keeps one FIFO lane per key (the value of one message attribute,
// usually "tenant") and serves the lanes round robin: one message from A,
// one from B, one from A, ... Inside a lane order is still FIFO. A tenant
// with nothing ready has no lane, so it costs nothing and an idle tenant
// can't bank turns for later. With no key every message shares one lane,
// which is exactly the old FIFO.
//
//	lanes:  A [a1 a2 a3 a4 a5]      served: a1 b1 c1 a2 b2 a3 a4 a5
//	        B [b1 b2]
//	        C [c1]
type ready struct {
	key   func(*Message) string
	lanes map[string]*lane
	ring  []*lane // lanes with messages, in turn order
	next  int     // index in ring whose turn it is
	n     int
}

type lane struct {
	key  string
	msgs []*Message
}

func newReady(key func(*Message) string) ready {
	return ready{key: key, lanes: map[string]*lane{}}
}

func (r *ready) Len() int { return r.n }

// Lanes is how many keys currently have something ready.
func (r *ready) Lanes() int { return len(r.ring) }

// push adds m at the back of its key's lane. A new lane joins the ring as
// the last turn of the current round: it waits at most one round, and a
// stream of brand-new tenants can't keep cutting in front of a busy one.
func (r *ready) push(m *Message) {
	k := ""
	if r.key != nil {
		k = r.key(m)
	}
	l, ok := r.lanes[k]
	if !ok {
		l = &lane{key: k}
		r.lanes[k] = l
		r.ring = append(r.ring, nil)
		copy(r.ring[r.next+1:], r.ring[r.next:])
		r.ring[r.next] = l
		if len(r.ring) > 1 {
			r.next++
		}
	}
	l.msgs = append(l.msgs, m)
	r.n++
}

// pop takes the head of the lane whose turn it is and moves the turn on.
func (r *ready) pop() *Message {
	if r.n == 0 {
		return nil
	}
	l := r.ring[r.next]
	m := l.msgs[0]
	l.msgs[0] = nil
	l.msgs = l.msgs[1:]
	r.n--
	if len(l.msgs) == 0 {
		delete(r.lanes, l.key)
		r.ring = append(r.ring[:r.next], r.ring[r.next+1:]...)
	} else {
		r.next++
	}
	if r.next >= len(r.ring) {
		r.next = 0
	}
	return m
}

// order returns every ready message in the order pop would hand them out,
// without changing anything.
func (r *ready) order() []*Message {
	out := make([]*Message, 0, r.n)
	pos := make([]int, len(r.ring))
	for len(out) < r.n {
		for i := range r.ring {
			l := r.ring[(r.next+i)%len(r.ring)]
			if p := &pos[(r.next+i)%len(r.ring)]; *p < len(l.msgs) {
				out = append(out, l.msgs[*p])
				*p++
			}
		}
	}
	return out
}

// rebuild re-buckets every ready message under a new key, keeping the
// current service order as the arrival order.
func (r *ready) rebuild(key func(*Message) string) {
	msgs := r.order()
	*r = newReady(key)
	for _, m := range msgs {
		r.push(m)
	}
}

// ShareBy makes every queue share its ready messages fairly between the
// values of attribute attr (e.g. "tenant"). "" means plain FIFO.
func (b *Broker) ShareBy(attr string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.shareBy = attr
	for _, q := range b.queues {
		q.ready.rebuild(b.laneKey())
	}
}

func (b *Broker) laneKey() func(*Message) string {
	if b.shareBy == "" {
		return nil
	}
	attr := b.shareBy
	return func(m *Message) string { return m.Attributes[attr] }
}
