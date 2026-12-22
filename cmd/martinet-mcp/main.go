// martinet-mcp lets an AI agent work Martinet's on-call: it serves Martinet
// as Model Context Protocol tools over stdio (internal/mcp), backed by the
// same gRPC APIs martinetctl uses.
//
//	queue_stats        mq depths per queue
//	dlq_triage         the dead letter queue grouped by endpoint and failure
//	delivery_history   every attempt for a delivery or an event
//	endpoint_health    circuit breaker state per endpoint (pouls)
//	dlq_replay         replay one triage group  (only with -allow-writes)
//
// Read-only by default. Every tool call is logged to stderr, which is the
// audit trail of what the agent did; stdout is the protocol.
//
// Claude Code picks it up from .mcp.json in the repo root.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"time"

	martinetv1 "github.com/90Ismail/martinet/gen/martinet/v1"
	mqv1 "github.com/90Ismail/martinet/gen/mq/v1"
	"github.com/90Ismail/martinet/internal/mcp"
	"github.com/90Ismail/martinet/internal/oncall"
	"github.com/90Ismail/martinet/internal/platform"
	"github.com/90Ismail/martinet/internal/queue"
)

const maxReplay = 1000 // per call, whatever the agent asks for

func obj(props map[string]any, required ...string) map[string]any {
	s := map[string]any{"type": "object", "properties": props, "additionalProperties": false}
	if len(required) > 0 {
		s["required"] = required
	}
	return s
}

func field(typ, desc string) map[string]any { return map[string]any{"type": typ, "description": desc} }

func main() {
	allowWrites := flag.Bool("allow-writes", os.Getenv("MCP_ALLOW_WRITES") == "1", "expose dlq_replay (MCP_ALLOW_WRITES=1)")
	flag.Parse()
	log := slog.New(slog.NewTextHandler(os.Stderr, nil)).With("svc", "martinet-mcp")

	mqc, err := queue.Dial(platform.Env("MARTINET_MQ", "localhost:7072"))
	if err != nil {
		log.Error("mq", "err", err)
		os.Exit(1)
	}
	defer mqc.Close()
	statusConn, err := platform.Dial(platform.Env("MARTINET_STATUS", "localhost:9091"))
	if err != nil {
		log.Error("status", "err", err)
		os.Exit(1)
	}
	poulsConn, err := platform.Dial(platform.Env("MARTINET_POULS", "localhost:7071"))
	if err != nil {
		log.Error("pouls", "err", err)
		os.Exit(1)
	}
	status, pulse := martinetv1.NewStatusClient(statusConn), martinetv1.NewPulseClient(poulsConn)

	s := &mcp.Server{Name: "martinet", Version: "0.1.0"}
	add := func(t mcp.Tool) { // every call goes to the audit log
		call := t.Call
		t.Call = func(ctx context.Context, args json.RawMessage) (any, error) {
			ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			start := time.Now()
			out, err := call(ctx, args)
			log.Info("tool call", "tool", t.Name, "args", string(args), "took", time.Since(start).Round(time.Millisecond), "err", err)
			return out, err
		}
		s.Add(t)
	}

	add(mcp.Tool{
		Name:        "queue_stats",
		Description: "Depth of every Martinet queue: ready, delayed (waiting to retry), in flight (leased by a courier), and totals sent, acked and dead-lettered. 'deliveries' is the work queue; 'deliveries.dlq' holds deliveries that gave up.",
		ReadOnly:    true,
		Schema:      obj(map[string]any{}),
		Call: func(ctx context.Context, _ json.RawMessage) (any, error) {
			st, err := mqc.Raw().Stats(ctx, &mqv1.StatsRequest{})
			if err != nil {
				return nil, err
			}
			return st.Queues, nil
		},
	})

	add(mcp.Tool{
		Name: "dlq_triage",
		Description: "Start here when deliveries are failing. Groups the whole dead letter queue by endpoint and failure mode " +
			"(IPs, URLs and attempt counts are normalised away), biggest group first. Each group has an id, a count, " +
			"when it first and last failed, and sample delivery ids for delivery_history. as_of_ms marks this snapshot: " +
			"pass it, with a group id, to dlq_replay. Payloads and signing secrets are never shown.",
		ReadOnly: true,
		Schema:   obj(map[string]any{"top": field("integer", "how many groups to return, default 20")}),
		Call: func(ctx context.Context, raw json.RawMessage) (any, error) {
			var a struct {
				Top int `json:"top"`
			}
			if err := mcp.Args(raw, &a); err != nil {
				return nil, err
			}
			return oncall.Triage(ctx, mqc, cmpOr(a.Top, 20))
		},
	})

	add(mcp.Tool{
		Name: "delivery_history",
		Description: "Every attempt Martinet made for one delivery (delivery_id = event_id:subscription_id) or for every " +
			"delivery of one event (event_id): outcome, HTTP status, error, latency and which courier tried. " +
			"Use it on a triage group's sample ids to see how a delivery failed over time.",
		ReadOnly: true,
		Schema: obj(map[string]any{
			"delivery_id": field("string", "one delivery"),
			"event_id":    field("string", "every delivery of this event"),
			"last":        field("integer", "only the last N attempts per delivery, default 10"),
		}),
		Call: func(ctx context.Context, raw json.RawMessage) (any, error) {
			var a struct {
				DeliveryID string `json:"delivery_id"`
				EventID    string `json:"event_id"`
				Last       int    `json:"last"`
			}
			if err := mcp.Args(raw, &a); err != nil {
				return nil, err
			}
			var ds []*martinetv1.DeliveryStatus
			switch {
			case a.DeliveryID != "":
				d, err := status.GetDelivery(ctx, &martinetv1.GetDeliveryRequest{DeliveryId: a.DeliveryID})
				if err != nil {
					return nil, err
				}
				ds = []*martinetv1.DeliveryStatus{d}
			case a.EventID != "":
				r, err := status.ListEventDeliveries(ctx, &martinetv1.ListEventDeliveriesRequest{EventId: a.EventID})
				if err != nil {
					return nil, err
				}
				ds = r.Deliveries
			default:
				return nil, errors.New("give delivery_id or event_id")
			}
			return history(ds, cmpOr(a.Last, 10)), nil
		},
	})

	add(mcp.Tool{
		Name: "endpoint_health",
		Description: "Circuit breaker state per endpoint host from the stream processor: failure rate and p99 latency " +
			"in the latest 10s window, and whether couriers are currently skipping it (OPEN). Worst first. " +
			"Replaying into an OPEN endpoint just dead-letters again.",
		ReadOnly: true,
		Schema:   obj(map[string]any{}),
		Call: func(ctx context.Context, _ json.RawMessage) (any, error) {
			r, err := pulse.ListEndpointHealth(ctx, &martinetv1.ListEndpointHealthRequest{})
			if err != nil {
				return nil, err
			}
			type ep struct {
				Endpoint    string  `json:"endpoint"`
				State       string  `json:"state"`
				FailureRate float64 `json:"failure_rate"`
				Attempts    uint64  `json:"attempts"`
				P99Ms       float64 `json:"p99_latency_ms"`
				OpenUntilMs int64   `json:"open_until_ms,omitempty"`
			}
			out := []ep{}
			for _, h := range r.Endpoints {
				out = append(out, ep{h.Endpoint, strings.TrimPrefix(h.State.String(), "BREAKER_STATE_"),
					h.FailureRate, h.Attempts, h.P99LatencyMs, h.OpenUntilMs})
			}
			slices.SortFunc(out, func(a, b ep) int { return cmpFloat(b.FailureRate, a.FailureRate) })
			return map[string]any{"watermark_ms": r.WatermarkMs, "endpoints": out[:min(len(out), 50)]}, nil
		},
	})

	if *allowWrites {
		add(mcp.Tool{
			Name: "dlq_replay",
			Description: "Send the dead letters of one dlq_triage group back to the work queue, oldest first. " +
				"Only letters that died at or before as_of_ms are moved, so this replays what you saw and nothing newer, " +
				"and calling it again with the same arguments is safe (it moves nothing twice). " +
				"Check endpoint_health first: replaying into an endpoint that is still down only fills the DLQ again. " +
				fmt.Sprintf("Use dry_run to see the count first. At most %d per call; call again to continue.", maxReplay),
			Schema: obj(map[string]any{
				"group":    field("string", "group id from dlq_triage"),
				"as_of_ms": field("integer", "as_of_ms from the same dlq_triage result"),
				"max":      field("integer", fmt.Sprintf("most to replay in this call, default 100, at most %d", maxReplay)),
				"dry_run":  field("boolean", "count what would be replayed, move nothing"),
			}, "group", "as_of_ms"),
			Call: func(ctx context.Context, raw json.RawMessage) (any, error) {
				var a struct {
					Group  string `json:"group"`
					AsOfMs int64  `json:"as_of_ms"`
					Max    int    `json:"max"`
					DryRun bool   `json:"dry_run"`
				}
				if err := mcp.Args(raw, &a); err != nil {
					return nil, err
				}
				return oncall.Replay(ctx, mqc, a.Group, a.AsOfMs, min(cmpOr(a.Max, 100), maxReplay), a.DryRun)
			},
		})
	}

	ctx, stop := platform.SignalContext()
	defer stop()
	log.Info("serving MCP on stdio", "allow_writes", *allowWrites)
	if err := s.Serve(ctx, os.Stdin, os.Stdout); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("serve", "err", err)
		os.Exit(1)
	}
}

// history trims attempt lists so one hot delivery can't flood the context.
func history(ds []*martinetv1.DeliveryStatus, last int) any {
	type attempt struct {
		N       uint32 `json:"attempt"`
		AtMs    int64  `json:"at_ms"`
		Outcome string `json:"outcome"`
		HTTP    int32  `json:"http_status,omitempty"`
		Error   string `json:"error,omitempty"`
		Latency int64  `json:"latency_ms"`
		Worker  string `json:"worker"`
	}
	type delivery struct {
		ID           string    `json:"delivery_id"`
		LastOutcome  string    `json:"last_outcome"`
		DeadLettered bool      `json:"dead_lettered"`
		Attempts     int       `json:"attempts"`
		Shown        []attempt `json:"last_attempts"`
	}
	var out []delivery
	for _, d := range ds {
		dv := delivery{ID: d.DeliveryId, LastOutcome: strings.TrimPrefix(d.LastOutcome.String(), "ATTEMPT_OUTCOME_"),
			DeadLettered: d.DeadLettered, Attempts: len(d.Attempts)}
		for _, a := range d.Attempts[max(0, len(d.Attempts)-last):] {
			dv.Shown = append(dv.Shown, attempt{a.Attempt, a.AttemptedAtMs,
				strings.TrimPrefix(a.Outcome.String(), "ATTEMPT_OUTCOME_"), a.HttpStatus, a.Error, a.LatencyMs, a.Worker})
		}
		out = append(out, dv)
	}
	return out
}

func cmpOr(v, def int) int {
	if v <= 0 {
		return def
	}
	return v
}

func cmpFloat(a, b float64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}
