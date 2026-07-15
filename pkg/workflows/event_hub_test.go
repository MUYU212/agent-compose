package workflows

import (
	"testing"
	"time"
)

func TestEventHubRoutesByRunAndClosesSubscription(t *testing.T) {
	hub := NewEventHub()
	first := hub.Subscribe("run-1")
	second := hub.Subscribe("run-2")
	if !hub.Publish(WorkflowRunEvent{RunID: "run-1", Sequence: 1, Type: RunEventNodeStarted}) {
		t.Fatal("Publish returned false")
	}
	select {
	case event := <-first.C():
		if event.Sequence != 1 {
			t.Fatalf("event sequence = %d", event.Sequence)
		}
	case <-time.After(time.Second):
		t.Fatal("run-1 subscription did not receive event")
	}
	select {
	case event := <-second.C():
		t.Fatalf("run-2 received unrelated event %#v", event)
	default:
	}
	first.Close()
	if _, open := <-first.C(); open {
		t.Fatal("closed subscription channel remains open")
	}
}
