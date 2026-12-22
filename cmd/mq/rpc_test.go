package main

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mqv1 "github.com/90Ismail/martinet/gen/mq/v1"
	"github.com/90Ismail/martinet/internal/faults"
	"github.com/90Ismail/martinet/internal/future"
	"github.com/90Ismail/martinet/internal/ids"
	"github.com/90Ismail/martinet/internal/mq"
	"github.com/90Ismail/martinet/internal/platform"
	"github.com/90Ismail/martinet/internal/queue"
	"github.com/90Ismail/martinet/parquet"
)

type rig struct {
	b *mq.Broker
	p *faults.Proxy
}

// start runs a real mq gRPC server behind a fault proxy.
func start(t *testing.T, delay time.Duration, opts ...grpc.ServerOption) rig {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	r, gs := rig{b: mq.New(10)}, grpc.NewServer(opts...)
	mqv1.RegisterMQServer(gs, &server{b: r.b})
	go gs.Serve(ln)
	r.p, err = faults.NewProxy(ln.Addr().String(), delay)
	must(t, err)
	t.Cleanup(func() { r.p.Close(); gs.Stop() })
	return r
}

func (r rig) dial(t *testing.T) mqv1.MQClient {
	conn, err := platform.Dial(r.p.Addr())
	must(t, err)
	t.Cleanup(func() { conn.Close() })
	return mqv1.NewMQClient(conn)
}

func (r rig) publisher(t *testing.T, window int, ackTimeout time.Duration) *queue.Publisher {
	pub := queue.NewPublisher(r.p.Addr(), window, ackTimeout, slog.New(slog.DiscardHandler))
	t.Cleanup(pub.Close)
	return pub
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func testCtx(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// publish sends messages from..to-1, calling after (if any) once each is in.
func publish(t *testing.T, pub *queue.Publisher, from, to int, after func(i int)) (futs []*future.Future[string]) {
	for i := from; i < to; i++ {
		f, err := pub.Publish(testCtx(t), req(i))
		must(t, err)
		futs = append(futs, f)
		if after != nil {
			after(i)
		}
	}
	return futs
}

// inspect compares the queue with messages 0..n-1 in order.
func (r rig) inspect(n int) (lost, dups, misplaced int) {
	seen := map[string]bool{}
	got := r.b.Peek("q", 0)
	for i, m := range got {
		seen[string(m.Body)] = true
		if string(m.Body) != fmt.Sprint(i) {
			misplaced++
		}
	}
	return n - len(seen), len(got) - len(seen), misplaced
}

func req(i int) *mqv1.SendRequest {
	id := fmt.Sprint(i)
	return &mqv1.SendRequest{Queue: "q", Body: []byte(id), SendId: id}
}

func try(c mqv1.MQClient, r *mqv1.SendRequest) codes.Code {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, err := c.Send(ctx, r)
	return status.Code(err)
}

// DDIA figure 8-1: a lost request, a paused server and a lost response all
// look the same from the client, so whatever it does next has to be safe in
// all three cases.
func TestATimeoutDoesNotSayWhatHappened(t *testing.T) {
	for _, tc := range []struct {
		fault            string
		queued, plainDup int // after the timeout; after a retry with no send ID
	}{
		{"request lost", 0, 1},
		{"server paused", 1, 2},
		{"response lost", 1, 2},
	} {
		for _, sendID := range []string{"", "order-7"} {
			pause := make(chan struct{})
			if tc.fault != "server paused" {
				close(pause)
			}
			r := start(t, 0, grpc.UnaryInterceptor(
				func(ctx context.Context, in any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
					if _, ok := in.(*mqv1.SendRequest); ok {
						<-pause
					}
					return h(ctx, in)
				}))
			c := r.dial(t)
			_, err := c.Stats(testCtx(t), &mqv1.StatsRequest{}) // opens the connection
			must(t, err)
			switch tc.fault {
			case "request lost":
				r.p.Lose(faults.Requests)
			case "response lost":
				r.p.Lose(faults.Responses)
			}
			msg := &mqv1.SendRequest{Queue: "q", Body: []byte("x"), SendId: sendID}
			if got := try(c, msg); got != codes.DeadlineExceeded {
				t.Fatalf("%s: got %v, want DeadlineExceeded", tc.fault, got)
			}
			if tc.fault == "server paused" {
				close(pause) // it wakes up and carries on, long after we gave up
				time.Sleep(50 * time.Millisecond)
			} else if got := try(c, &mqv1.SendRequest{Queue: "other"}); got != codes.DeadlineExceeded {
				t.Fatalf("a new call on the dead connection should hang too, got %v", got)
			}
			queued := len(r.b.Peek("q", 0))
			if got := try(r.dial(t), msg); got != codes.OK {
				t.Fatalf("%s: retry on a new connection: %v", tc.fault, got)
			}
			retried, want := len(r.b.Peek("q", 0)), tc.plainDup
			if sendID != "" {
				want = 1
			}
			t.Logf("%-14s send_id=%-8q client saw DeadlineExceeded, queued %d, after retry %d", tc.fault, sendID, queued, retried)
			if queued != tc.queued || retried != want {
				t.Fatalf("want %d then %d", tc.queued, want)
			}
		}
	}
}

// Every future resolves and nothing is lost or reordered, however often the
// connection is cut. Without dedup, each resend of the window leaves copies.
func TestStreamSurvivesCuts(t *testing.T) {
	const n, cuts = 5000, 10
	for _, window := range []time.Duration{0, time.Minute} {
		r := start(t, time.Millisecond)
		r.b.DedupFor(window)
		_, err := future.All(testCtx(t), publish(t, r.publisher(t, 256, time.Second), 0, n, func(i int) {
			if i%(n/cuts) == n/cuts-1 {
				r.p.Cut()
			}
		}))
		must(t, err)
		lost, dups, misplaced := r.inspect(n)
		t.Logf("dedup=%-4v published %d, cut %d times: lost %d, duplicates %d, out of place %d",
			window, n, cuts, lost, dups, misplaced)
		if lost != 0 || (window > 0) != (dups == 0) || (window > 0 && misplaced > 0) {
			t.Fatal("unexpected loss, duplicates or order")
		}
	}
}

// A timeout can't say whether the request or the response was lost, but the
// ack that ends it can. Written as columns, that question reads two tiny
// columns and skips the rest. TRACE_OUT=/some/path.mcol keeps the file for
// parquetlab.
func TestTraceSaysWhichResendsWereNeeded(t *testing.T) {
	const n, cuts = 5000, 10
	r := start(t, time.Millisecond)
	pub, trace := r.publisher(t, 256, time.Second), &queue.Trace{}
	pub.OnAck(trace.Add)
	var futs []*future.Future[string]
	sub := ids.New("sub")
	for i := range n {
		f, err := pub.Publish(testCtx(t), &mqv1.SendRequest{Queue: "q", SendId: ids.New("evt") + ":" + sub})
		must(t, err)
		if futs = append(futs, f); i%(n/cuts) == n/cuts-1 {
			r.p.Cut()
		}
	}
	_, err := future.All(testCtx(t), futs)
	must(t, err)

	var buf bytes.Buffer
	cols := trace.Columns()
	metas, err := parquet.WriteFile(&buf, cols)
	must(t, err)
	if out := os.Getenv("TRACE_OUT"); out != "" {
		must(t, os.WriteFile(out, buf.Bytes(), 0o644))
	}
	plain := len(parquet.PlainString{}.Encode(nil, cols[0].Strings)) + 8*n*(len(cols)-1)
	for _, m := range metas {
		t.Logf("%-11s %-20s %6d bytes", m.Name, m.Encoding, m.Size)
	}
	t.Logf("whole file: %d bytes, PLAIN would be %d", buf.Len(), plain)

	f, err := parquet.OpenFile(bytes.NewReader(buf.Bytes()), int64(buf.Len()))
	must(t, err)
	tries, err := f.Ints("tries")
	must(t, err)
	dup, err := f.Ints("duplicate")
	must(t, err)
	resent, had := 0, 0
	for i := range tries {
		if tries[i] > 1 {
			resent++
		}
		had += int(dup[i])
	}
	t.Logf("%d resent: mq already had %d (response lost), needed %d (request lost); read %d of %d bytes",
		resent, had, resent-had, f.BytesRead, buf.Len())
	if len(tries) != n || had == 0 || had > resent || f.BytesRead*10 > int64(buf.Len()) {
		t.Fatal("unexpected trace")
	}
}

func TestStreamNoticesASilentConnection(t *testing.T) {
	r := start(t, 0)
	pub := r.publisher(t, 4, 200*time.Millisecond)
	_, err := future.All(testCtx(t), publish(t, pub, 0, 1, nil))
	must(t, err)
	r.p.Lose(faults.Responses) // no error, no close: mq gets the messages, we get silence
	futs := publish(t, pub, 1, 5, nil)
	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := pub.Publish(short, req(5)); err != context.DeadlineExceeded {
		t.Fatalf("a full window should block Publish, got %v", err)
	}
	_, err = future.All(testCtx(t), futs)
	must(t, err)
	if lost, dups, _ := r.inspect(5); lost != 0 || dups != 0 {
		t.Fatalf("lost %d, duplicates %d", lost, dups)
	}
}

// One message mq refuses must not be resent forever in front of the others.
func TestRefusedMessageFailsOnlyItsOwnFuture(t *testing.T) {
	pub := start(t, 0).publisher(t, 16, time.Second)
	big := req(1)
	big.Body = make([]byte, 5<<20) // over gRPC's 4 MB default
	futs := publish(t, pub, 0, 1, nil)
	f, err := pub.Publish(testCtx(t), big)
	must(t, err)
	futs = append(append(futs, f), publish(t, pub, 2, 3, nil)...)
	for i, want := range []codes.Code{codes.OK, codes.ResourceExhausted, codes.OK} {
		if _, err := futs[i].Wait(testCtx(t)); status.Code(err) != want {
			t.Errorf("message %d: got %v, want %v", i, err, want)
		}
	}
}

// The same 500 sends over a network with a 4ms round trip.
func TestLatencyIsPaidOncePerWait(t *testing.T) {
	const n = 500
	ctx := testCtx(t)
	run := func(name string, send func(r rig) error) time.Duration {
		r := start(t, 2*time.Millisecond)
		began := time.Now()
		must(t, send(r))
		d := time.Since(began)
		_, _, misplaced := r.inspect(n)
		t.Logf("%-23s %6v  %6.0f/s  out of place: %d", name, d.Round(time.Millisecond), n/d.Seconds(), misplaced)
		return d
	}
	oneByOne := run("one call at a time", func(r rig) error {
		c := r.dial(t)
		for i := range n {
			if _, err := c.Send(ctx, req(i)); err != nil {
				return err
			}
		}
		return nil
	})
	run("a future per unary call", func(r rig) error {
		c := r.dial(t)
		var futs []*future.Future[*mqv1.SendResponse]
		for i := range n {
			futs = append(futs, future.Go(func() (*mqv1.SendResponse, error) { return c.Send(ctx, req(i)) }))
		}
		_, err := future.All(ctx, futs)
		return err
	})
	stream := run("futures over one stream", func(r rig) error {
		_, err := future.All(ctx, publish(t, r.publisher(t, 256, time.Second), 0, n, nil))
		return err
	})
	if stream*5 > oneByOne {
		t.Errorf("stream took %v, one by one %v: expected at least 5x", stream, oneByOne)
	}
}
