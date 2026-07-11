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

// chatCompletionsToolCallStream builds an OpenAI chat_completions SSE stream
// that emits a single function tool_call, matching what DeepSeek-style reasoning
// models return (reasoning_content then tool_calls then finish_reason=tool_calls).
// The bridge chat decoder turns this into StreamToolInputStart / StreamToolInputDelta
// followed directly by StreamFinish — it never emits StreamToolInputEnd.
func chatCompletionsToolCallStream() string {
	return strings.Join([]string{
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":0,"model":"deepseek","choices":[{"index":0,"delta":{"role":"assistant","content":null,"reasoning_content":""},"finish_reason":null}]}`,
		``,
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":0,"model":"deepseek","choices":[{"index":0,"delta":{"reasoning_content":"The user wants me to run whoami."},"finish_reason":null}]}`,
		``,
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":0,"model":"deepseek","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"exec_command","arguments":""}}]},"finish_reason":null}]}`,
		``,
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":0,"model":"deepseek","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"cmd\":\"whoami\"}"}}]},"finish_reason":null}]}`,
		``,
		`data: {"id":"chatcmpl-1","object":"chat.completion.chunk","created":0,"model":"deepseek","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
		``,
		`data: [DONE]`,
		``,
		``,
	}, "\n")
}

// TestRuntimeLLMResponsesStreamFromChatClosesFunctionCallOnFinish is the
// regression test for chat_completions upstream leaving a streamed function_call
// open. The bridge chat stream decoder emits StreamToolInputStart/Delta then
// StreamFinish (no StreamToolInputEnd), so without compensation the Responses
// encoder never closes the function_call item (no function_call_arguments.done,
// no response.output_item.done) and the agent never executes the call.
func TestRuntimeLLMResponsesStreamFromChatClosesFunctionCallOnFinish(t *testing.T) {
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(chatCompletionsToolCallStream())),
	}
	c := echo.New().NewContext(httptest.NewRequest(http.MethodPost, "/", nil), httptest.NewRecorder())
	if err := BridgeRuntimeLLMStreamResponse(c, resp, protocolbridge.ProtocolOpenAIResponses, protocolbridge.ProtocolOpenAIChat, llms.ProviderFamilyOpenAI, "deepseek"); err != nil {
		t.Fatalf("BridgeRuntimeLLMStreamResponse returned error: %v", err)
	}
	rec := c.Response().Writer.(*httptest.ResponseRecorder)
	body := rec.Body.String()
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, body)
	}

	if !strings.Contains(body, "response.output_item.added") {
		t.Fatalf("missing response.output_item.added:\n%s", body)
	}
	if !strings.Contains(body, "response.function_call_arguments.delta") {
		t.Fatalf("missing response.function_call_arguments.delta:\n%s", body)
	}
	if !strings.Contains(body, "response.function_call_arguments.done") {
		t.Fatalf("REGRESSION: chat function_call stream missing response.function_call_arguments.done:\n%s", body)
	}
	if !strings.Contains(body, "response.output_item.done") {
		t.Fatalf("REGRESSION: chat function_call stream missing response.output_item.done:\n%s", body)
	}
	// The closed item must be the completed function_call with accumulated args.
	if !strings.Contains(body, `"exec_command"`) || !strings.Contains(body, `"status":"completed"`) {
		t.Fatalf("output_item.done missing completed exec_command item:\n%s", body)
	}
	if !strings.Contains(body, `"cmd\":\"whoami\"`) {
		t.Fatalf("output_item.done missing accumulated arguments {\"cmd\":\"whoami\"}:\n%s", body)
	}
	// output_item.done must come before response.completed (item closed first).
	doneIdx := strings.Index(body, "response.output_item.done")
	completedIdx := strings.Index(body, "response.completed")
	if doneIdx < 0 || completedIdx < 0 || doneIdx > completedIdx {
		t.Fatalf("output_item.done (%d) must precede response.completed (%d):\n%s", doneIdx, completedIdx, body)
	}
}
