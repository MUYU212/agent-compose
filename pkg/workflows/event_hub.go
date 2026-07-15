package workflows

import "sync"

const defaultWorkflowEventBuffer = 128

type EventSubscription struct {
	hub   *EventHub
	runID string
	ch    chan WorkflowRunEvent
	once  sync.Once
}

func (s *EventSubscription) C() <-chan WorkflowRunEvent {
	if s == nil {
		return nil
	}
	return s.ch
}

func (s *EventSubscription) Close() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		s.hub.unsubscribe(s.runID, s)
	})
}

// EventHub is an in-memory latency optimization. It intentionally does not
// buffer history; callers replay durable events from Store before subscribing.
type EventHub struct {
	mu          sync.RWMutex
	buffer      int
	subscribers map[string]map[*EventSubscription]struct{}
}

func NewEventHub() *EventHub {
	return &EventHub{
		buffer:      defaultWorkflowEventBuffer,
		subscribers: make(map[string]map[*EventSubscription]struct{}),
	}
}

func (h *EventHub) Subscribe(runID string) *EventSubscription {
	if h == nil || runID == "" {
		return nil
	}
	buffer := h.buffer
	if buffer <= 0 {
		buffer = defaultWorkflowEventBuffer
	}
	subscription := &EventSubscription{hub: h, runID: runID, ch: make(chan WorkflowRunEvent, buffer)}
	h.mu.Lock()
	if h.subscribers == nil {
		h.subscribers = make(map[string]map[*EventSubscription]struct{})
	}
	if h.subscribers[runID] == nil {
		h.subscribers[runID] = make(map[*EventSubscription]struct{})
	}
	h.subscribers[runID][subscription] = struct{}{}
	h.mu.Unlock()
	return subscription
}

func (h *EventHub) Publish(event WorkflowRunEvent) bool {
	if h == nil || event.RunID == "" {
		return false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	delivered := false
	for subscription := range h.subscribers[event.RunID] {
		select {
		case subscription.ch <- event:
			delivered = true
		default:
		}
	}
	return delivered
}

func (h *EventHub) unsubscribe(runID string, subscription *EventSubscription) {
	if h == nil || subscription == nil {
		return
	}
	h.mu.Lock()
	if subscriptions := h.subscribers[runID]; subscriptions != nil {
		delete(subscriptions, subscription)
		if len(subscriptions) == 0 {
			delete(h.subscribers, runID)
		}
	}
	close(subscription.ch)
	h.mu.Unlock()
}
