package mq

import (
	"testing"
	"time"
)

func TestSendOnceForgetsAfterTheWindow(t *testing.T) {
	b, c := newTest(5)
	first, _ := b.SendOnce("q", "k", []byte("x"), nil, 0)
	if id, dup := b.SendOnce("q", "k", []byte("x"), nil, 0); !dup || id != first {
		t.Fatalf("got %s dup=%v, want the first message %s", id, dup, first)
	}
	if _, dup := b.SendOnce("other", "k", nil, nil, 0); dup {
		t.Fatal("send IDs are per queue")
	}
	c.advance(6 * time.Minute)
	if _, dup := b.SendOnce("q", "k", []byte("x"), nil, 0); dup {
		t.Fatal("still remembered after the window")
	}
}
