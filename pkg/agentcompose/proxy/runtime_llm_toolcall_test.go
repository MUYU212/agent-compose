package proxy

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	protocolbridge "github.com/chaitin/ai-api-protocol-bridge"
	"github.com/labstack/echo/v4"

	"agent-compose/pkg/llms"
)

// anthropicToolUseStream builds an Anthropic Messages SSE stream that emits a
// single tool_use content block. The cross-family bridge decodes this into
// StreamToolInputStart / StreamToolInputDelta / StreamToolInputEnd parts, which
// is the path where the Responses stream encoder omits response.output_item.done.
func anthropicToolUseStream() string {
	return strings.Join([]string{
		`data: {"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude","content":[],"stop_reason":null,"usage":{"input_tokens":1,"output_tokens":1}}}`,
		``,
		`data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"get_weather","input":{}}}`,
		``,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"city\":"}}`,
		``,
		`data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\"SF\"}"}}`,
		``,
		`data: {"type":"content_block_stop","index":0}`,
		``,
		`data: {"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":10}}`,
		``,
		`data: {"type":"message_stop"}`,
		``,
		``,
	}, "\n")
}

// TestRuntimeLLMResponsesStreamEmitsFunctionCallOutputItemDone is the regression
// test for a streamed function_call missing its response.output_item.done event.
// The bridge library's Responses stream encoder emits
// response.function_call_arguments.done for StreamToolInputEnd but never emits
// the matching response.output_item.done, so clients (e.g. the codex SDK) that
// rely on output_item.done to materialise the completed tool call never see it.
func TestRuntimeLLMResponsesStreamEmitsFunctionCallOutputItemDone(t *testing.T) {
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(anthropicToolUseStream())),
	}
	c := echo.New().NewContext(httptest.NewRequest(http.MethodPost, "/", nil), httptest.NewRecorder())
	if err := BridgeRuntimeLLMStreamResponse(c, resp, protocolbridge.ProtocolOpenAIResponses, protocolbridge.ProtocolAnthropicMessages, llms.ProviderFamilyAnthropic, "claude"); err != nil {
		t.Fatalf("BridgeRuntimeLLMStreamResponse returned error: %v", err)
	}
	rec := c.Response().Writer.(*httptest.ResponseRecorder)
	body := rec.Body.String()
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, body)
	}

	if !strings.Contains(body, "response.output_item.added") {
		t.Fatalf("missing response.output_item.added in stream:\n%s", body)
	}
	if !strings.Contains(body, "response.function_call_arguments.done") {
		t.Fatalf("missing response.function_call_arguments.done in stream:\n%s", body)
	}
	if !strings.Contains(body, "response.output_item.done") {
		t.Fatalf("REGRESSION: function_call stream is missing response.output_item.done:\n%s", body)
	}

	// The synthesized output_item.done must carry the completed function_call
	// item with its name and accumulated arguments so clients can execute it.
	if !strings.Contains(body, `"type":"function_call"`) || !strings.Contains(body, `"status":"completed"`) {
		t.Fatalf("output_item.done missing completed function_call item:\n%s", body)
	}
	if !strings.Contains(body, `"get_weather"`) {
		t.Fatalf("output_item.done missing tool name get_weather:\n%s", body)
	}
	if !strings.Contains(body, `"arguments":`) || !strings.Contains(body, `"city\":\"SF\"`) {
		t.Fatalf("output_item.done missing accumulated arguments {\"city\":\"SF\"}:\n%s", body)
	}
}

// TestRuntimeLLMResponsesStreamEmitsCustomToolCallOutputItemDone covers the
// custom_tool_call variant of the same path.
func TestRuntimeLLMResponsesStreamEmitsCustomToolCallOutputItemDone(t *testing.T) {
	// OpenAI Responses upstream with a custom_tool_call item, bridged transparently
	// Responses->Responses. The decoder turns the streamed custom tool input into
	// StreamToolInput* parts carrying the custom_tool_call provider metadata.
	stream := strings.Join([]string{
		`data: {"type":"response.created","response":{"id":"resp_1","object":"response","status":"in_progress","model":"gpt"}}`,
		``,
		`data: {"type":"response.output_item.added","output_index":0,"item":{"id":"fc_1","type":"custom_tool_call","status":"in_progress","name":"lookup","call_id":"call_1"}}`,
		``,
		`data: {"type":"response.custom_tool_call_input.delta","item_id":"fc_1","output_index":0,"delta":"{\"q\":"}`,
		``,
		`data: {"type":"response.custom_tool_call_input.delta","item_id":"fc_1","output_index":0,"delta":"\"hi\"}"}`,
		``,
		`data: {"type":"response.custom_tool_call_input.done","item_id":"fc_1","output_index":0}`,
		``,
		`data: {"type":"response.output_item.done","output_index":0,"item":{"id":"fc_1","type":"custom_tool_call","status":"completed","name":"lookup","call_id":"call_1","input":"{\"q\":\"hi\"}"}}`,
		``,
		`data: {"type":"response.completed","response":{"id":"resp_1","object":"response","status":"completed","model":"gpt"}}`,
		``,
		`data: [DONE]`,
		``,
		``,
	}, "\n")
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(stream)),
	}
	c := echo.New().NewContext(httptest.NewRequest(http.MethodPost, "/", nil), httptest.NewRecorder())
	if err := BridgeRuntimeLLMStreamResponse(c, resp, protocolbridge.ProtocolOpenAIResponses, protocolbridge.ProtocolOpenAIResponses, llms.ProviderFamilyOpenAI, "gpt"); err != nil {
		t.Fatalf("BridgeRuntimeLLMStreamResponse returned error: %v", err)
	}
	rec := c.Response().Writer.(*httptest.ResponseRecorder)
	body := rec.Body.String()

	// The upstream already provided output_item.done; the bridge must not drop it
	// nor duplicate it into a malformed second one. Count occurrences of the
	// completed custom_tool_call item.
	if !strings.Contains(body, `"type":"custom_tool_call"`) {
		t.Fatalf("custom_tool_call item missing from stream:\n%s", body)
	}
	count := strings.Count(body, "response.output_item.done")
	if count == 0 {
		t.Fatalf("REGRESSION: custom_tool_call stream missing response.output_item.done:\n%s", body)
	}
}
