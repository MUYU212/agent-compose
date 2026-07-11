package proxy

import (
	"encoding/json"
	"sort"

	protocolbridge "github.com/chaitin/ai-api-protocol-bridge"
)

// Responses output item types for tool calls.
const (
	responsesFunctionCallItemType   = "function_call"
	responsesCustomToolCallItemType = "custom_tool_call"
)

// responsesToolCallState tracks a single streamed function/custom tool call so
// the proxy can synthesize the response.output_item.done event that the bridge
// library's Responses stream encoder omits for StreamToolInputEnd.
type responsesToolCallState struct {
	itemType    string // responsesFunctionCallItemType | responsesCustomToolCallItemType
	name        string
	callID      string
	arguments   string
	outputIndex int
	hasIndex    bool
}

func (s responsesToolCallState) isCustom() bool {
	return s.itemType == responsesCustomToolCallItemType
}

// responsesToolCallTracker observes Responses stream events emitted by the
// bridge encoder and reconstructs enough tool-call state to emit the missing
// response.output_item.done event for streamed tool input.
//
// It is intentionally idempotent and forward-compatible: if the encoder already
// emits response.output_item.done for an item (the single-shot StreamToolCall
// path, or a future library fix), the tracker clears that item's state and
// OutputItemDoneAfter returns false so no duplicate is emitted.
type responsesToolCallTracker struct {
	states map[string]*responsesToolCallState
}

func newResponsesToolCallTracker() *responsesToolCallTracker {
	return &responsesToolCallTracker{states: make(map[string]*responsesToolCallState)}
}

// Observe inspects a single emitted Responses stream event and updates tracked
// tool-call state. Unknown event types are ignored.
func (t *responsesToolCallTracker) Observe(event protocolbridge.RawStreamEvent) {
	switch event.Event {
	case "response.output_item.added":
		var added struct {
			OutputIndex *int `json:"output_index"`
			Item        struct {
				ID     string `json:"id"`
				Type   string `json:"type"`
				Name   string `json:"name"`
				CallID string `json:"call_id"`
			} `json:"item"`
		}
		if err := json.Unmarshal(event.Data, &added); err != nil {
			return
		}
		if added.Item.ID == "" {
			return
		}
		if added.Item.Type != responsesFunctionCallItemType && added.Item.Type != responsesCustomToolCallItemType {
			return
		}
		state := &responsesToolCallState{
			itemType: added.Item.Type,
			name:     added.Item.Name,
			callID:   added.Item.CallID,
		}
		if added.OutputIndex != nil {
			state.outputIndex = *added.OutputIndex
			state.hasIndex = true
		}
		t.states[added.Item.ID] = state
	case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
		var delta struct {
			ItemID      string `json:"item_id"`
			Delta       string `json:"delta"`
			OutputIndex *int   `json:"output_index"`
		}
		if err := json.Unmarshal(event.Data, &delta); err != nil {
			return
		}
		if state := t.states[delta.ItemID]; state != nil {
			state.arguments += delta.Delta
			if delta.OutputIndex != nil {
				state.outputIndex = *delta.OutputIndex
				state.hasIndex = true
			}
		}
	case "response.output_item.done":
		// The encoder already emitted the done event; drop our state so we do not
		// synthesize a duplicate.
		var done struct {
			Item struct {
				ID string `json:"id"`
			} `json:"item"`
		}
		if err := json.Unmarshal(event.Data, &done); err != nil {
			return
		}
		if done.Item.ID != "" {
			delete(t.states, done.Item.ID)
		}
	}
}

// OutputItemDoneAfter builds the missing response.output_item.done event for the
// streamed tool call that just completed. endEvents are the events the encoder
// emitted for the StreamToolInputEnd part; they carry the matching
// function_call_arguments.done / custom_tool_call_input.done event. It returns
// (event, true) when a missing done event should be emitted, or (zero, false)
// when the encoder already produced one or no tracked tool call matches.
func (t *responsesToolCallTracker) OutputItemDoneAfter(endEvents []protocolbridge.RawStreamEvent) (protocolbridge.RawStreamEvent, bool) {
	itemID, outputIndex, hasIndex := responsesToolArgumentsDoneTarget(endEvents)
	if itemID == "" {
		return protocolbridge.RawStreamEvent{}, false
	}
	state, ok := t.states[itemID]
	if !ok {
		// Already completed by the encoder; nothing to synthesize.
		return protocolbridge.RawStreamEvent{}, false
	}
	event := buildResponsesToolOutputItemDoneEvent(itemID, outputIndex, hasIndex, state)
	delete(t.states, itemID)
	return event, true
}

// FinishPendingEvents synthesizes the missing function_call_arguments.done and
// response.output_item.done events for every tool call still open when the
// stream finishes. This is required for upstreams whose stream decoder never
// emits StreamToolInputEnd (notably chat_completions: its decoder emits
// StreamToolInputStart/Delta then StreamFinish directly). Without these events
// the Responses encoder leaves the function_call item in_progress and the
// consuming agent never sees a completed call, so it executes nothing.
//
// The events are returned in output_index order (arguments.done then
// output_item.done per item) and must be emitted before response.completed.
// All pending state is cleared.
func (t *responsesToolCallTracker) FinishPendingEvents() []protocolbridge.RawStreamEvent {
	if len(t.states) == 0 {
		return nil
	}
	type pending struct {
		itemID string
		state  *responsesToolCallState
	}
	pendings := make([]pending, 0, len(t.states))
	for id, st := range t.states {
		pendings = append(pendings, pending{id, st})
	}
	sort.Slice(pendings, func(i, j int) bool {
		return pendings[i].state.outputIndex < pendings[j].state.outputIndex
	})
	out := make([]protocolbridge.RawStreamEvent, 0, len(pendings)*2)
	for _, p := range pendings {
		out = append(out, buildResponsesToolArgumentsDoneEvent(p.itemID, p.state))
		out = append(out, buildResponsesToolOutputItemDoneEvent(p.itemID, p.state.outputIndex, p.state.hasIndex, p.state))
	}
	t.states = make(map[string]*responsesToolCallState)
	return out
}

// responsesToolArgumentsDoneTarget extracts the item_id (and output_index) from
// the arguments.done / custom_tool_call_input.done event in endEvents.
func responsesToolArgumentsDoneTarget(endEvents []protocolbridge.RawStreamEvent) (itemID string, outputIndex int, hasIndex bool) {
	for _, event := range endEvents {
		if event.Event != "response.function_call_arguments.done" && event.Event != "response.custom_tool_call_input.done" {
			continue
		}
		var done struct {
			ItemID      string `json:"item_id"`
			OutputIndex *int   `json:"output_index"`
		}
		if err := json.Unmarshal(event.Data, &done); err != nil {
			continue
		}
		if done.ItemID == "" {
			continue
		}
		if done.OutputIndex != nil {
			return done.ItemID, *done.OutputIndex, true
		}
		return done.ItemID, 0, false
	}
	return "", 0, false
}

func buildResponsesToolArgumentsDoneEvent(itemID string, state *responsesToolCallState) protocolbridge.RawStreamEvent {
	eventName := "response.function_call_arguments.done"
	if state.isCustom() {
		eventName = "response.custom_tool_call_input.done"
	}
	payload := map[string]any{
		"type":    eventName,
		"item_id": itemID,
	}
	if state.hasIndex {
		payload["output_index"] = state.outputIndex
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return protocolbridge.RawStreamEvent{}
	}
	return protocolbridge.RawStreamEvent{Event: eventName, Data: data}
}

func buildResponsesToolOutputItemDoneEvent(itemID string, outputIndex int, hasIndex bool, state *responsesToolCallState) protocolbridge.RawStreamEvent {
	item := map[string]any{
		"id":     itemID,
		"type":   state.itemType,
		"status": "completed",
		"name":   state.name,
	}
	if state.callID != "" {
		item["call_id"] = state.callID
	}
	if state.isCustom() {
		item["input"] = state.arguments
	} else {
		item["arguments"] = state.arguments
	}
	payload := map[string]any{
		"type": "response.output_item.done",
		"item": item,
	}
	if hasIndex {
		payload["output_index"] = outputIndex
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return protocolbridge.RawStreamEvent{}
	}
	return protocolbridge.RawStreamEvent{Event: "response.output_item.done", Data: data}
}
