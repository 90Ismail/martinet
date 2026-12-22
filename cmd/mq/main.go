// mq serves internal/mq over gRPC (proto/mq/v1/mq.proto).
package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	mqv1 "github.com/90Ismail/martinet/gen/mq/v1"
	"github.com/90Ismail/martinet/internal/mq"
	"github.com/90Ismail/martinet/internal/platform"
)

var depth = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "martinet_mq_messages", Help: "Messages per queue and state.",
}, []string{"queue", "state"})

var lanes = promauto.NewGaugeVec(prometheus.GaugeOpts{
	Name: "martinet_mq_ready_lanes", Help: "Tenants (or other MQ_SHARE_BY values) with messages ready, per queue.",
}, []string{"queue"})

type server struct {
	mqv1.UnimplementedMQServer
	b *mq.Broker
}

func toProto(m mq.Message) *mqv1.Message {
	return &mqv1.Message{Id: m.ID, Queue: m.Queue, Body: m.Body, Attributes: m.Attributes,
		ReceiveCount: m.ReceiveCount, EnqueuedAtMs: m.EnqueuedAt.UnixMilli(), Receipt: m.Receipt}
}

func ms(n int64) time.Duration { return time.Duration(n) * time.Millisecond }

func (s *server) Send(_ context.Context, r *mqv1.SendRequest) (*mqv1.SendResponse, error) {
	if r.Queue == "" {
		return nil, status.Error(codes.InvalidArgument, "queue required")
	}
	id, dup := s.b.SendOnce(r.Queue, r.SendId, r.Body, r.Attributes, ms(r.DelayMs))
	return &mqv1.SendResponse{Id: id, Duplicate: dup}, nil
}

func (s *server) SendStream(st mqv1.MQ_SendStreamServer) error {
	for {
		r, err := st.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		resp, err := s.Send(st.Context(), r)
		if err != nil {
			return err
		}
		if err := st.Send(resp); err != nil {
			return err
		}
	}
}

func (s *server) Receive(ctx context.Context, r *mqv1.ReceiveRequest) (*mqv1.ReceiveResponse, error) {
	max := int(r.Max)
	if max <= 0 {
		max = 1
	}
	vis := ms(r.VisibilityMs)
	if vis <= 0 {
		vis = 30 * time.Second
	}
	wait := min(ms(r.WaitMs), 20*time.Second)
	if dl, ok := ctx.Deadline(); ok {
		wait = min(wait, time.Until(dl)-100*time.Millisecond)
	}
	out := &mqv1.ReceiveResponse{}
	for _, m := range s.b.Receive(r.Queue, max, vis, wait) {
		out.Messages = append(out.Messages, toProto(m))
	}
	return out, nil
}

func receiptErr(err error) error {
	if err != nil {
		return status.Error(codes.FailedPrecondition, err.Error())
	}
	return nil
}

func (s *server) Ack(_ context.Context, r *mqv1.AckRequest) (*mqv1.AckResponse, error) {
	return &mqv1.AckResponse{}, receiptErr(s.b.Ack(r.Queue, r.Receipt))
}

func (s *server) Nack(_ context.Context, r *mqv1.NackRequest) (*mqv1.NackResponse, error) {
	return &mqv1.NackResponse{}, receiptErr(s.b.Nack(r.Queue, r.Receipt, ms(r.DelayMs)))
}

func (s *server) DeadLetter(_ context.Context, r *mqv1.DeadLetterRequest) (*mqv1.AckResponse, error) {
	return &mqv1.AckResponse{}, receiptErr(s.b.DeadLetter(r.Queue, r.Receipt, r.Reason))
}

func (s *server) Peek(_ context.Context, r *mqv1.PeekRequest) (*mqv1.PeekResponse, error) {
	out := &mqv1.PeekResponse{}
	for _, m := range s.b.Peek(r.Queue, int(r.Max)) {
		out.Messages = append(out.Messages, toProto(m))
	}
	return out, nil
}

func (s *server) Redrive(_ context.Context, r *mqv1.RedriveRequest) (*mqv1.RedriveResponse, error) {
	var match func(*mq.Message) bool
	if r.AttributeKey != "" {
		match = func(m *mq.Message) bool { return m.Attributes[r.AttributeKey] == r.AttributeValue }
	}
	return &mqv1.RedriveResponse{Moved: uint32(s.b.Redrive(r.Queue, int(r.Max), match))}, nil
}

func (s *server) Stats(context.Context, *mqv1.StatsRequest) (*mqv1.StatsResponse, error) {
	out := &mqv1.StatsResponse{}
	for _, q := range s.b.Stats() {
		out.Queues = append(out.Queues, &mqv1.QueueStats{Name: q.Name, Ready: uint64(q.Ready),
			Delayed: uint64(q.Delayed), InFlight: uint64(q.InFlight), Sent: q.Sent, Acked: q.Acked,
			DeadLettered: q.DeadLettered})
	}
	return out, nil
}

func main() {
	log := platform.Logger("mq")
	ctx, stop := platform.SignalContext()
	defer stop()

	maxReceives := uint32(platform.EnvInt("MQ_MAX_RECEIVES", 10))
	b := mq.New(maxReceives)
	if dir := platform.Env("MQ_DATA_DIR", ""); dir != "" {
		var err error
		if b, err = mq.Open(filepath.Join(dir, "mq.journal"), maxReceives, platform.Env("MQ_FSYNC", "") == "1"); err != nil {
			log.Error("journal", "err", err)
			return
		}
		defer b.Close()
		rec := b.Recovered()
		log.Info("journal recovered", "dir", dir, "queues", len(b.Stats()), "records", rec.Records,
			"legacy", rec.Legacy, "torn_tail", rec.Torn)
		if rec.Corrupt > 0 {
			log.Warn("journal had corrupt records; skipped them", "skipped", rec.Corrupt, "original", rec.Backup)
		}
	}
	// Share each queue round robin between tenants, so one noisy tenant
	// can't make the rest wait. MQ_SHARE_BY= (empty) is plain FIFO.
	shareBy, set := os.LookupEnv("MQ_SHARE_BY")
	if !set {
		shareBy = "tenant"
	}
	b.ShareBy(shareBy)
	log.Info("fair sharing", "by", shareBy)
	b.DedupFor(platform.EnvDuration("MQ_DEDUP_WINDOW", 5*time.Minute))

	gs, hs := platform.GRPCServer()
	mqv1.RegisterMQServer(gs, &server{b: b})
	if err := platform.ServeGRPC(ctx, log, platform.Env("GRPC_ADDR", ":7072"), gs, hs); err != nil {
		log.Error("grpc", "err", err)
		return
	}
	platform.ServeMetrics(ctx, log, platform.Env("METRICS_ADDR", ":9100"), nil)
	go func() {
		for range time.Tick(5 * time.Second) {
			if err := b.JournalErr(); err != nil {
				log.Error("journal write failed; state is no longer durable", "err", err)
			}
			for _, q := range b.Stats() {
				depth.WithLabelValues(q.Name, "ready").Set(float64(q.Ready))
				depth.WithLabelValues(q.Name, "delayed").Set(float64(q.Delayed))
				depth.WithLabelValues(q.Name, "in_flight").Set(float64(q.InFlight))
				lanes.WithLabelValues(q.Name).Set(float64(q.Lanes))
			}
		}
	}()
	<-ctx.Done()
}
