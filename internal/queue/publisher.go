package queue

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mqv1 "github.com/90Ismail/martinet/gen/mq/v1"
	"github.com/90Ismail/martinet/internal/future"
	"github.com/90Ismail/martinet/internal/platform"
)

var ErrClosed = errors.New("queue: publisher closed")

// Publisher sends messages down one long-lived gRPC stream. Publish returns
// a future straight away; mq's ack, coming back on the same stream, resolves
// it.
//
//	Publish ──▶ unacked [m1 m2 m3 m4] ──SendStream──▶ mq
//	              ▲          └ sent so far             │
//	              └── ack pops the head, resolves it ◀─┘
//
// When the stream breaks, nobody knows which unacked messages mq already
// has. So Publisher reconnects and sends all of them again, in order, with
// the same send IDs, and mq drops the ones it has seen.
type Publisher struct {
	addr       string
	log        *slog.Logger
	ackTimeout time.Duration
	window     chan struct{} // one slot per unacked message
	wake       chan struct{} // something new to send
	cancel     context.CancelFunc
	done       chan struct{}

	mu       sync.Mutex
	unacked  []*pending
	sent     int       // how many of unacked went out on the current stream
	progress time.Time // last ack, or when we started waiting for one
	closed   bool
	onAck    func(Ack)
}

type pending struct {
	req *mqv1.SendRequest
	fut *future.Future[string]
	ack Ack
}

// NewPublisher allows window messages to be unacked at once. If mq goes
// quiet for ackTimeout while messages are waiting, it reconnects.
func NewPublisher(addr string, window int, ackTimeout time.Duration, log *slog.Logger) *Publisher {
	ctx, cancel := context.WithCancel(context.Background())
	p := &Publisher{addr: addr, log: log, ackTimeout: ackTimeout, window: make(chan struct{}, window),
		wake: make(chan struct{}, 1), cancel: cancel, done: make(chan struct{})}
	go p.run(ctx)
	return p
}

// OnAck calls fn, in order, for every message mq acks from now on. fn must be
// quick: the next ack waits for it.
func (p *Publisher) OnAck(fn func(Ack)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.onAck = fn
}

// Publish queues req and returns a future for mq's message ID. It blocks
// while the window is full: that's the backpressure, without it a slow mq
// would turn into an endless list of futures in memory.
func (p *Publisher) Publish(ctx context.Context, req *mqv1.SendRequest) (*future.Future[string], error) {
	if req.Queue == "" || req.SendId == "" {
		return nil, errors.New("queue: Publish needs a queue and a send ID")
	}
	select {
	case p.window <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.done:
		return nil, ErrClosed
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, ErrClosed
	}
	if len(p.unacked) == 0 {
		p.progress = time.Now()
	}
	m := &pending{req: req, fut: future.New[string]()}
	p.unacked = append(p.unacked, m)
	select {
	case p.wake <- struct{}{}:
	default:
	}
	return m.fut, nil
}

// Close stops sending. Futures that never got an ack fail with ErrClosed,
// which, as always, doesn't mean mq didn't get the message.
func (p *Publisher) Close() { p.cancel(); <-p.done }

func (p *Publisher) run(ctx context.Context) {
	for ctx.Err() == nil {
		err := p.stream(ctx)
		if ctx.Err() != nil {
			break
		}
		switch status.Code(err) {
		case codes.InvalidArgument, codes.ResourceExhausted, codes.Unimplemented:
			// mq refused the message itself, so resending can't help. Acks
			// are in order: the oldest unacked message is the refused one.
			p.settle(nil, err)
		}
		p.log.Warn("mq stream broke, resending unacked", "err", err)
		select {
		case <-time.After(50 * time.Millisecond):
		case <-ctx.Done():
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	for _, m := range p.unacked {
		m.fut.Resolve("", ErrClosed)
	}
	close(p.done)
}

// stream opens one stream and uses it until it breaks. It dials every time:
// a new stream on a connection that went silent would go nowhere too.
func (p *Publisher) stream(ctx context.Context) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	conn, err := platform.Dial(p.addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	p.mu.Lock()
	p.sent, p.progress = 0, time.Now()
	p.mu.Unlock()
	go p.watch(ctx, cancel)

	st, err := mqv1.NewMQClient(conn).SendStream(ctx)
	if err != nil {
		return err
	}
	// The sender must be gone before the next stream starts. One that lingers
	// could mark a message as sent there without sending it, and since acks
	// are matched by position, every ack after it would be off by one.
	sender := make(chan struct{})
	defer func() { cancel(nil); <-sender }()
	go func() {
		defer close(sender)
		for ctx.Err() == nil {
			if req := p.next(); req == nil {
				select {
				case <-p.wake:
				case <-ctx.Done():
				}
			} else if st.Send(req) != nil {
				return // Recv below returns the real error
			}
		}
	}()
	for {
		r, err := st.Recv()
		if err != nil {
			if cause := context.Cause(ctx); cause != nil {
				return cause
			}
			return err
		}
		p.settle(r, nil)
	}
}

// watch ends the stream if mq owes us an ack for too long. A dead connection
// looks exactly like a slow one, so a timeout is the only signal there is.
func (p *Publisher) watch(ctx context.Context, cancel context.CancelCauseFunc) {
	t := time.NewTicker(p.ackTimeout / 4)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		p.mu.Lock()
		stuck := len(p.unacked) > 0 && time.Since(p.progress) > p.ackTimeout
		p.mu.Unlock()
		if stuck {
			cancel(errors.New("no ack in time"))
			return
		}
	}
}

func (p *Publisher) next() *mqv1.SendRequest {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sent == len(p.unacked) {
		return nil
	}
	m := p.unacked[p.sent]
	p.sent++
	if m.ack.Tries++; m.ack.Tries == 1 {
		m.ack.SendID, m.ack.SentAt = m.req.SendId, time.Now()
	}
	return m.req
}

// settle resolves the oldest unacked message and frees its window slot.
func (p *Publisher) settle(r *mqv1.SendResponse, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.unacked) == 0 {
		return
	}
	m := p.unacked[0]
	p.unacked = p.unacked[1:]
	p.sent = max(p.sent-1, 0)
	p.progress = time.Now()
	if err == nil && p.onAck != nil {
		m.ack.Took, m.ack.Duplicate = time.Since(m.ack.SentAt), r.Duplicate
		p.onAck(m.ack)
	}
	m.fut.Resolve(r.GetId(), err)
	<-p.window
}
