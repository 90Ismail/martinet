// Package oncall is what an AI agent needs to look after the dead letter
// queue: a triage that fits in a context window, and a replay that is safe
// to call twice.
//
// Both answer problems a human with martinetctl doesn't have:
//
//   - An agent reads everything a tool returns, and pays for it in context.
//     10,000 dead letters listed one by one don't fit; grouped by endpoint
//     and failure they are a dozen lines. (Triage)
//
//   - An agent retries. A tool call that times out, or a model that loses
//     track of what it already did, sends the same call again. "Replay
//     everything for this endpoint" run twice replays dead letters the
//     agent never looked at. Replay takes back exactly what triage showed,
//     so the second call finds nothing left to do. (Replay)
//
// The agent never sees signing secrets or event payloads: groups are built
// from attributes and the job's URL and type only.
package oncall

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	martinetv1 "github.com/90Ismail/martinet/gen/martinet/v1"
	mqv1 "github.com/90Ismail/martinet/gen/mq/v1"
	"github.com/90Ismail/martinet/internal/queue"
)

// DLQ is the part of the queue these tools use. *queue.Client has it.
type DLQ interface {
	PeekDLQ(ctx context.Context, max int) ([]*mqv1.Message, error)
	Redrive(ctx context.Context, max int, key, value string) (int, error)
}

// MaxScan caps how many dead letters one call reads from mq.
const MaxScan = 100_000

// letter is one dead letter, reduced to what the agent may see.
type letter struct {
	deadID, deliveryID, tenant, sub, url, eventType, reason string
	deadAtMs                                                int64
}

func decode(m *mqv1.Message) letter {
	a := m.Attributes
	l := letter{deadID: a[queue.AttrDeadID], deliveryID: a[queue.AttrDeliveryID], tenant: a[queue.AttrTenant],
		sub: a[queue.AttrSubscriptionID], reason: a[queue.AttrReason]}
	l.deadAtMs, _ = strconv.ParseInt(a[queue.AttrDeadAt], 10, 64)
	var job martinetv1.DeliveryJob
	if proto.Unmarshal(m.Body, &job) == nil { // "undecodable job" letters still group by reason
		l.url, l.eventType = job.Url, job.GetEvent().GetType()
	}
	return l
}

var (
	reURL      = regexp.MustCompile(`"?https?://[^\s"]+"?`)
	reAddr     = regexp.MustCompile(`\b\d{1,3}(\.\d{1,3}){3}(:\d+)?\b`)
	reHex      = regexp.MustCompile(`\b[0-9a-f]{12,}\b`)
	reAttempts = regexp.MustCompile(`after \d+ attempts`)
)

// Signature reduces a dead-letter reason to its failure mode: two reasons
// that differ only in an IP, a port, a URL or an attempt count are the same
// problem.
//
//	RETRYABLE_FAILURE after 6 attempts: Post "https://a.example/h": dial tcp 10.0.3.7:443: connect: connection refused
//	→ RETRYABLE_FAILURE after N attempts: Post <url>: dial tcp <addr>: connect: connection refused
func Signature(reason string) string {
	s := strings.TrimPrefix(reason, "ATTEMPT_OUTCOME_")
	s = reURL.ReplaceAllString(s, "<url>")
	s = reAddr.ReplaceAllString(s, "<addr>")
	s = reHex.ReplaceAllString(s, "<id>")
	return reAttempts.ReplaceAllString(s, "after N attempts")
}

// GroupID names one (subscription, signature) pair. It is a hash, so the
// same group has the same ID on every call and the agent can refer to it.
func GroupID(sub, signature string) string {
	h := sha256.Sum256([]byte(sub + "\x00" + signature))
	return hex.EncodeToString(h[:4])
}

// Group is every dead letter for one endpoint that failed the same way.
type Group struct {
	ID          string   `json:"group"`
	Tenant      string   `json:"tenant"`
	Sub         string   `json:"subscription_id"`
	URL         string   `json:"url"`
	Signature   string   `json:"failure"`
	Count       int      `json:"count"`
	FirstDeadMs int64    `json:"first_dead_at_ms"`
	LastDeadMs  int64    `json:"last_dead_at_ms"`
	EventTypes  []string `json:"event_types"`
	Sample      []string `json:"sample_delivery_ids"` // to look up with delivery_history
}

// Report is what dlq_triage returns.
type Report struct {
	Scanned int `json:"dead_letters"`
	// AsOfMs is the newest dead letter in this snapshot. Pass it back to
	// Replay: anything that died after it is something you haven't seen.
	AsOfMs       int64   `json:"as_of_ms"`
	Groups       []Group `json:"groups"`
	OtherGroups  int     `json:"other_groups,omitempty"` // smaller groups left out
	OtherLetters int     `json:"other_dead_letters,omitempty"`
}

// Triage groups the whole DLQ and returns the top groups, biggest first.
func Triage(ctx context.Context, dlq DLQ, top int) (Report, error) {
	msgs, err := dlq.PeekDLQ(ctx, MaxScan)
	if err != nil {
		return Report{}, err
	}
	groups := map[string]*Group{}
	var rep Report
	for _, m := range msgs {
		l := decode(m)
		sig := Signature(l.reason)
		id := GroupID(l.sub, sig)
		g, ok := groups[id]
		if !ok {
			g = &Group{ID: id, Tenant: l.tenant, Sub: l.sub, URL: l.url, Signature: sig, FirstDeadMs: l.deadAtMs}
			groups[id] = g
		}
		g.Count++
		g.FirstDeadMs, g.LastDeadMs = min(g.FirstDeadMs, l.deadAtMs), max(g.LastDeadMs, l.deadAtMs)
		if l.eventType != "" && !slices.Contains(g.EventTypes, l.eventType) && len(g.EventTypes) < 5 {
			g.EventTypes = append(g.EventTypes, l.eventType)
		}
		if len(g.Sample) < 3 {
			g.Sample = append(g.Sample, l.deliveryID)
		}
		rep.Scanned++
		rep.AsOfMs = max(rep.AsOfMs, l.deadAtMs)
	}
	all := make([]Group, 0, len(groups))
	for _, g := range groups {
		all = append(all, *g)
	}
	slices.SortFunc(all, func(a, b Group) int { return cmp.Or(b.Count-a.Count, strings.Compare(a.ID, b.ID)) })
	if top > 0 && len(all) > top {
		for _, g := range all[top:] {
			rep.OtherGroups++
			rep.OtherLetters += g.Count
		}
		all = all[:top]
	}
	rep.Groups = all
	return rep, nil
}

// ReplayResult is what dlq_replay returns.
type ReplayResult struct {
	Group    string `json:"group"`
	DryRun   bool   `json:"dry_run,omitempty"`
	Replayed int    `json:"replayed"`
	// Newer dead letters in the same group died after as_of_ms: the agent
	// hasn't seen them, so they stay put.
	Newer int `json:"left_newer,omitempty"`
	// OverMax didn't fit under max; call again to continue.
	OverMax int `json:"left_over_max,omitempty"`
	// NoDeadID letters were dead-lettered before dead_id existed and can't
	// be replayed one by one; use martinetctl dlq replay.
	NoDeadID int    `json:"left_without_dead_id,omitempty"`
	Note     string `json:"note,omitempty"`
}

// Replay moves up to max dead letters of group that died at or before
// asOfMs back to the work queue, oldest first.
//
// Calling it again with the same arguments is safe: what it moved is no
// longer in the DLQ, and anything that died since, including a replayed
// delivery that failed again, is newer than asOfMs and left alone.
//
// It isn't atomic: each letter is redriven by its own dead_id. If it fails
// halfway, calling it again finishes the job, for the same reason.
//
// asOfMs comes from the DLQ's own dead_at_ms values, never from this
// process's clock, so a clock that differs from mq's can't widen it.
func Replay(ctx context.Context, dlq DLQ, group string, asOfMs int64, max int, dryRun bool) (ReplayResult, error) {
	res := ReplayResult{Group: group, DryRun: dryRun}
	if asOfMs <= 0 {
		return res, fmt.Errorf("as_of_ms is required: take it from the dlq_triage result you are acting on")
	}
	msgs, err := dlq.PeekDLQ(ctx, MaxScan)
	if err != nil {
		return res, err
	}
	var todo []letter
	for _, m := range msgs {
		l := decode(m)
		switch {
		case GroupID(l.sub, Signature(l.reason)) != group:
		case l.deadAtMs > asOfMs:
			res.Newer++
		case l.deadID == "":
			res.NoDeadID++
		default:
			todo = append(todo, l)
		}
	}
	slices.SortStableFunc(todo, func(a, b letter) int { return cmp.Compare(a.deadAtMs, b.deadAtMs) })
	if max > 0 && len(todo) > max {
		res.OverMax, todo = len(todo)-max, todo[:max]
	}
	for _, l := range todo {
		if dryRun {
			res.Replayed++
			continue
		}
		n, err := dlq.Redrive(ctx, 0, queue.AttrDeadID, l.deadID)
		res.Replayed += n
		if err != nil {
			return res, fmt.Errorf("replayed %d, then: %w (calling again is safe)", res.Replayed, err)
		}
	}
	if len(todo) == 0 && res.NoDeadID == 0 {
		res.Note = "nothing to replay at or before as_of_ms: already replayed, or the group id is wrong"
	}
	return res, nil
}
