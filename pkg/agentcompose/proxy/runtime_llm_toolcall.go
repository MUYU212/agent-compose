package proxy

import (
	"encoding/json"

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
	itemType  string // responsesFunctionCallItemType | responsesCustomToolCallItemType
	name      string
	callID    string
	arguments string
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
			Item struct {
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
		t.states[added.Item.ID] = &responsesToolCallState{
			itemType: added.Item.Type,
			name:     added.Item.Name,
			callID:   added.Item.CallID,
		}
	case "response.function_call_arguments.delta", "response.custom_tool_call_input.delta":
		var delta struct {
			ItemID string `json:"item_id"`
			Delta  string `json:"delta"`
		}
		if err := json.Unmarshal(event.Data, &delta); err != nil {
			return
		}
		if state := t.states[delta.ItemID]; state != nil {
			state.arguments += delta.Delta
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
