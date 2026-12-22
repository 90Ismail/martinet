// Package faults breaks networks on purpose. Proxy sits between a client
// and a server as plain TCP, so gRPC sees the same thing it would see on a
// bad network (DDIA ch. 8, "Unreliable Networks").
package faults

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Direction of travel through the proxy.
type Direction int

const (
	Requests  Direction = iota // client -> server
	Responses                  // server -> client
)

// Proxy forwards TCP connections to a target.
type Proxy struct {
	ln     net.Listener
	target string
	delay  time.Duration
	mu     sync.Mutex
	links  []*link
}

type link struct {
	client, server net.Conn
	lost           [2]atomic.Bool // indexed by Direction
}

func (l *link) close() { l.client.Close(); l.server.Close() }

// NewProxy forwards to target, adding delay in each direction.
func NewProxy(target string, delay time.Duration) (*Proxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &Proxy{ln: ln, target: target, delay: delay}
	go p.accept()
	return p, nil
}

func (p *Proxy) Addr() string { return p.ln.Addr().String() }

func (p *Proxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		s, err := net.Dial("tcp", p.target)
		if err != nil {
			c.Close()
			continue
		}
		l := &link{client: c, server: s}
		p.mu.Lock()
		p.links = append(p.links, l)
		p.mu.Unlock()
		go p.pipe(l, c, s, Requests)
		go p.pipe(l, s, c, Responses)
	}
}

type chunk struct {
	data []byte
	due  time.Time
}

// pipe copies src to dst. Reading and writing are separate so that delay
// adds latency without limiting how much can be on the wire at once.
func (p *Proxy) pipe(l *link, src, dst net.Conn, dir Direction) {
	wire := make(chan chunk, 4096)
	go func() {
		defer close(wire)
		for {
			buf := make([]byte, 32<<10)
			n, err := src.Read(buf)
			if n > 0 {
				wire <- chunk{buf[:n], time.Now().Add(p.delay)}
			}
			if err != nil {
				return
			}
		}
	}()
	for c := range wire {
		time.Sleep(time.Until(c.due))
		if !l.lost[dir].Load() {
			_, _ = dst.Write(c.data) // after a cut this fails until src closes too
		}
	}
	l.close()
}

func (p *Proxy) each(fn func(*link)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, l := range p.links {
		fn(l)
	}
}

// Lose silently drops everything sent in one direction on the connections
// open right now, like a NAT that forgot about them. Nobody gets an error.
// New connections work.
func (p *Proxy) Lose(dir Direction) { p.each(func(l *link) { l.lost[dir].Store(true) }) }

// Cut closes every open connection, dropping whatever was in flight.
func (p *Proxy) Cut() { p.each((*link).close) }

// Close cuts everything and stops accepting.
func (p *Proxy) Close() { p.ln.Close(); p.Cut() }
