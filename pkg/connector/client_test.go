package connector

import (
	"errors"
	"testing"
	"time"

	runnerapi "github.com/rouroumaibing/software-distribution-platform-runner/api/v1alpha1"
)

// Send must never park its caller: a stalled connection fills the outbox and
// every report path (reconcile status, log tail, agent ops) would otherwise
// pile up goroutines on the channel send. A full outbox surfaces as
// ErrOutboxFull so terminal-state senders can retry instead of losing the
// frame silently. See features/connector-backpressure.md.
func TestSend_ErrorsWhenOutboxFull(t *testing.T) {
	c := New("ws://127.0.0.1:1/nope", "target-a", "token")
	c.outbox = make(chan runnerapi.Message, 2)

	fill := map[string]string{"t": "x"}
	for i := 0; i < 2; i++ {
		if err := c.Send(runnerapi.MessageHeartbeat, fill); err != nil {
			t.Fatalf("send %d into empty outbox: %v", i, err)
		}
	}
	if got := len(c.outbox); got != 2 {
		t.Fatalf("outbox len = %d, want 2", got)
	}

	done := make(chan error, 1)
	go func() { done <- c.Send(runnerapi.MessageHeartbeat, fill) }()
	select {
	case err := <-done:
		if !errors.Is(err, ErrOutboxFull) {
			t.Fatalf("send into full outbox: got %v, want ErrOutboxFull", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Send blocked on a full outbox")
	}

	// Draining makes room again; subsequent sends must land.
	<-c.outbox
	if err := c.Send(runnerapi.MessageHeartbeat, fill); err != nil {
		t.Fatalf("send after drain: %v", err)
	}
	if got := len(c.outbox); got != 2 {
		t.Fatalf("outbox len after drain+send = %d, want 2", got)
	}
}

// Marshal failures must still surface as errors and must not consume outbox
// capacity.
func TestSend_MarshalError(t *testing.T) {
	c := New("ws://127.0.0.1:1/nope", "target-a", "token")
	c.outbox = make(chan runnerapi.Message, 1)

	if err := c.Send(runnerapi.MessageHeartbeat, make(chan int)); err == nil {
		t.Fatal("expected marshal error for unsupportable payload, got nil")
	}
	if got := len(c.outbox); got != 0 {
		t.Fatalf("outbox len = %d, want 0", got)
	}
}
