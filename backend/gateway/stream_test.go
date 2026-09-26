package gateway

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"upstream-ops/backend/gateway/protocol"
	"upstream-ops/backend/storage"

	"github.com/gin-gonic/gin"
)

// flushRecorder 实现 http.Flusher，便于观察流式写出。
type flushRecorder struct {
	*httptest.ResponseRecorder
	flushes int
}

func (f *flushRecorder) Flush() { f.flushes++ }

func TestCommitSSEHeaders(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	if err := (&Runtime{Service: &Service{}}).commitSSEHeaders(c, http.Header{"X-Request-Id": []string{"u1"}}); err != nil {
		t.Fatal(err)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "text/event-stream") {
		t.Fatalf("content-type=%q", ct)
	}
	if rec.Header().Get("X-Accel-Buffering") != "no" {
		t.Fatal("missing X-Accel-Buffering")
	}
	// 上游 X-Request-Id 原样保留；网关只写 X-Upstream-Ops-Request-Id
	if got := rec.Header().Get("X-Request-Id"); got != "u1" {
		t.Fatalf("X-Request-Id=%q, want upstream u1", got)
	}
	opsID := rec.Header().Get("X-Upstream-Ops-Request-Id")
	if !(*Service)(nil).isGatewayGeneratedRequestID(opsID) {
		t.Fatalf("want gateway ops request id, got %q", opsID)
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d", rec.Code)
	}
}

func TestWriteStreamTerminalError_OpenAI(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	_ = (&Runtime{Service: &Service{}}).commitSSEHeaders(c, nil)
	if err := (&Runtime{Service: &Service{}}).writeStreamTerminalError(c, protocol.KindOpenAIChat, "api_error", "boom"); err != nil {
		t.Fatal(err)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `"type":"api_error"`) && !strings.Contains(body, `"message":"boom"`) {
		t.Fatalf("body=%s", body)
	}
	if !strings.Contains(body, "[DONE]") {
		t.Fatalf("missing DONE: %s", body)
	}
}

func TestWriteStreamTerminalError_Anthropic(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
	_ = (&Runtime{Service: &Service{}}).commitSSEHeaders(c, nil)
	if err := (&Runtime{Service: &Service{}}).writeStreamTerminalError(c, protocol.KindAnthropic, "stream_timeout", "idle"); err != nil {
		t.Fatal(err)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "event: error") {
		t.Fatalf("body=%s", body)
	}
}

func TestForwardStream_PassthroughChunks(t *testing.T) {
	gin.SetMode(gin.TestMode)

	// 上游按块输出 SSE
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"A\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(20 * time.Millisecond)
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"B\"},\"finish_reason\":\"stop\"}]}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer upstream.Close()

	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	target := &upstreamTarget{BaseURL: upstream.URL, APIKey: "k"}
	body := []byte(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	res := svc.forwardStream(
		c.Request.Context(), c, target, "/v1/chat/completions", http.MethodPost,
		http.Header{"Content-Type": []string{"application/json"}},
		body, protocol.KindOpenAIChat, protocol.KindOpenAIChat, "m", false, 0,
	)
	if res.Err != nil {
		t.Fatalf("err=%v", res.Err)
	}
	if !res.Committed {
		t.Fatal("expected committed stream")
	}
	if res.StreamErr != nil {
		t.Fatalf("streamErr=%v", res.StreamErr)
	}
	out := rec.Body.String()
	if !strings.Contains(out, `"content":"A"`) || !strings.Contains(out, `"content":"B"`) {
		t.Fatalf("body=%s", out)
	}
	if !strings.Contains(out, "[DONE]") {
		t.Fatalf("missing DONE: %s", out)
	}
	if rec.flushes == 0 {
		t.Fatal("expected at least one flush")
	}
}

func TestForwardStream_UpstreamErrorNotCommitted(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, `{"error":{"message":"busy","type":"server_error"}}`)
	}))
	defer upstream.Close()

	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	target := &upstreamTarget{BaseURL: upstream.URL, APIKey: "k"}
	res := svc.forwardStream(
		c.Request.Context(), c, target, "/v1/chat/completions", http.MethodPost,
		nil, []byte(`{"model":"m","stream":true}`),
		protocol.KindOpenAIChat, protocol.KindOpenAIChat, "m", false, 0,
	)
	if res.Committed {
		t.Fatal("503 must not commit SSE")
	}
	if res.Status != http.StatusServiceUnavailable {
		t.Fatalf("status=%d", res.Status)
	}
	if !strings.Contains(string(res.Body), "busy") {
		t.Fatalf("body=%s", res.Body)
	}
	// 客户端 recorder 应仍未写入 SSE
	if rec.Body.Len() > 0 {
		t.Fatalf("client body should be empty, got %s", rec.Body.String())
	}
}

func TestForwardStream_ResponsesEOFWithoutTerminalFails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n")
	}))
	defer upstream.Close()

	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	res := svc.forwardStream(
		c.Request.Context(), c, &upstreamTarget{BaseURL: upstream.URL, APIKey: "k"}, "/v1/responses", http.MethodPost,
		nil, []byte(`{"model":"m","stream":true}`), protocol.KindOpenAIResponses, protocol.KindOpenAIResponses, "m", false, 0,
	)
	if !res.Committed || res.StreamErr == nil {
		t.Fatalf("result=%+v", res)
	}
	if !strings.Contains(rec.Body.String(), "event: response.failed") {
		t.Fatalf("missing Responses failure terminal: %s", rec.Body.String())
	}
}

func TestForwardStream_ChatEOFAfterContentSucceedsWithDone(t *testing.T) {
	// OpenAI Chat 上游在发出内容 chunk 后、未带 [DONE] 就提前关闭连接（偶发丢 [DONE] / 提前 EOF）。
	// 已成功交付的内容是完整的，仅缺结束信号；网关应补一个干净的 data: [DONE]，
	// 而非错误帧，避免客户端（如 Copilot）报 "no response was returned"。
	gin.SetMode(gin.TestMode)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\n")
		// 不发 [DONE]，直接结束响应 → 模拟上游提前关连接
	}))
	defer upstream.Close()

	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	res := svc.forwardStream(
		c.Request.Context(), c, &upstreamTarget{BaseURL: upstream.URL, APIKey: "k"}, "/v1/chat/completions", http.MethodPost,
		nil, []byte(`{"model":"m","stream":true}`), protocol.KindOpenAIChat, protocol.KindOpenAIChat, "m", false, 0,
	)
	if !res.Committed {
		t.Fatalf("content should be committed: %+v", res)
	}
	if !res.DownstreamComplete {
		t.Fatalf("expected DownstreamComplete=true after injected [DONE]: %+v", res)
	}
	if res.StreamErr != nil {
		t.Fatalf("Chat EOF after full content must not be a stream error: %+v", res)
	}
	if res.ClientDisconnected {
		t.Fatalf("client was not disconnected: %+v", res)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("client body missing [DONE]: %s", body)
	}
	if strings.Contains(body, `"error"`) {
		t.Fatalf("client body should not contain error frame: %s", body)
	}
}

func TestForwardStream_DirectProviderEOFAfterContentSucceedsWithDone(t *testing.T) {
	// 直连渠道（Provider 来源）链路：上游为 OpenAI 兼容、发出内容 chunk 后未带 [DONE] 就关连接。
	// 与监控渠道共用同一 forwardStream 增量路径，clientKind 取入站协议（KindOpenAIChat），
	// 故同样应在内容已交付时补干净的 data: [DONE]，而非错误帧。
	gin.SetMode(gin.TestMode)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"},{\"index\":1,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")
		// 不发 [DONE]，直接结束响应 → 模拟直连上游提前关连接
	}))
	defer upstream.Close()

	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	// 直连渠道：target 携带 Provider，与 resolveUpstreamTarget 为 provider 来源时构造的形状一致。
	target := &upstreamTarget{
		BaseURL:  upstream.URL,
		APIKey:   "k",
		Provider: &storage.GatewayProvider{Name: "直连 #1"},
	}
	res := svc.forwardStream(
		c.Request.Context(), c, target, "/v1/chat/completions", http.MethodPost,
		http.Header{"Content-Type": []string{"application/json"}},
		[]byte(`{"model":"m","stream":true}`), protocol.KindOpenAIChat, protocol.KindOpenAIChat, "m", false, 0,
	)
	if !res.Committed {
		t.Fatalf("content should be committed: %+v", res)
	}
	if !res.DownstreamComplete {
		t.Fatalf("expected DownstreamComplete=true after injected [DONE]: %+v", res)
	}
	if res.StreamErr != nil {
		t.Fatalf("direct-provider EOF after full content must not be a stream error: %+v", res)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "data: [DONE]") {
		t.Fatalf("client body missing [DONE]: %s", body)
	}
	if strings.Contains(body, `"error"`) {
		t.Fatalf("client body should not contain error frame: %s", body)
	}
}

func TestForwardStream_ClientDisconnectDrainsUsage(t *testing.T) {
	// 对齐 sub2api：客户端中途断开后，上游请求不取消，继续读到 usage 帧。
	// 注意：中途断开时故意不让 [DONE] 先写出到客户端（断开发生在 content 之后、DONE 之前），
	// 这样仍记 ClientDisconnected；若 DONE 已交付再关连接则见 TestForwardStream_DisconnectAfterDoneIsSuccess。
	gin.SetMode(gin.TestMode)
	started := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		close(started)
		// 模拟客户端断开后上游仍在继续生成，最后带 usage（但客户端已断，[DONE] 写不出去）
		time.Sleep(80 * time.Millisecond)
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[],\"usage\":{\"prompt_tokens\":11,\"completion_tokens\":7}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer upstream.Close()

	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	clientCtx, cancelClient := context.WithCancel(context.Background())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(clientCtx)

	// 首包写出后取消客户端 context，模拟用户手动中断（此时尚未 DONE）
	go func() {
		<-started
		time.Sleep(20 * time.Millisecond)
		cancelClient()
	}()

	target := &upstreamTarget{BaseURL: upstream.URL, APIKey: "k"}
	body := []byte(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	res := svc.forwardStream(
		clientCtx, c, target, "/v1/chat/completions", http.MethodPost,
		http.Header{"Content-Type": []string{"application/json"}},
		body, protocol.KindOpenAIChat, protocol.KindOpenAIChat, "m", false, 0,
	)
	if !res.Committed {
		t.Fatal("expected committed before disconnect")
	}
	if res.DownstreamComplete {
		t.Fatal("mid-stream disconnect must not mark DownstreamComplete")
	}
	if !res.ClientDisconnected {
		t.Fatal("expected ClientDisconnected")
	}
	if res.StreamErr == nil || !errors.Is(res.StreamErr, errClientDisconnected) {
		t.Fatalf("streamErr=%v, want errClientDisconnected", res.StreamErr)
	}
	// 关键：断开后仍 drain 到 usage
	if res.Tokens.InputTokens != 11 || res.Tokens.OutputTokens != 7 {
		t.Fatalf("tokens=%+v, want input=11 output=7 (drain after disconnect)", res.Tokens)
	}
}

func TestForwardStream_DisconnectAfterDoneIsSuccess(t *testing.T) {
	// 客户端在收到 [DONE] 后立刻关连接（SDK 常见行为）应记普通成功，不标「客户端断开」。
	gin.SetMode(gin.TestMode)
	doneSent := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2}}\n\n")
		_, _ = io.WriteString(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		close(doneSent)
		// 模拟上游尾包稍晚结束
		time.Sleep(40 * time.Millisecond)
	}))
	defer upstream.Close()

	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	clientCtx, cancelClient := context.WithCancel(context.Background())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(clientCtx)

	go func() {
		<-doneSent
		// 给网关一点时间把 [DONE] 写出后再取消
		time.Sleep(15 * time.Millisecond)
		cancelClient()
	}()

	target := &upstreamTarget{BaseURL: upstream.URL, APIKey: "k"}
	body := []byte(`{"model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`)
	res := svc.forwardStream(
		clientCtx, c, target, "/v1/chat/completions", http.MethodPost,
		http.Header{"Content-Type": []string{"application/json"}},
		body, protocol.KindOpenAIChat, protocol.KindOpenAIChat, "m", false, 0,
	)
	if !res.Committed {
		t.Fatal("expected committed")
	}
	if !res.DownstreamComplete {
		t.Fatal("expected DownstreamComplete after [DONE]")
	}
	if res.ClientDisconnected {
		t.Fatal("post-terminal disconnect must not keep ClientDisconnected")
	}
	if res.StreamErr != nil {
		t.Fatalf("streamErr=%v, want nil", res.StreamErr)
	}
	if res.Tokens.InputTokens != 3 || res.Tokens.OutputTokens != 2 {
		t.Fatalf("tokens=%+v", res.Tokens)
	}
	if !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("client body missing [DONE]: %s", rec.Body.String())
	}
}

func TestForwardStream_DisconnectAfterResponsesCompletedIsSuccess(t *testing.T) {
	// /v1/responses 无 [DONE]，以 response.completed 收尾；客户端收完后关连接应记普通成功。
	gin.SetMode(gin.TestMode)
	doneSent := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		_, _ = io.WriteString(w, "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"status\":\"in_progress\"}}\n\n")
		_, _ = io.WriteString(w, "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"ok\"}\n\n")
		_, _ = io.WriteString(w, "event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"usage\":{\"input_tokens\":5,\"output_tokens\":2}}}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		close(doneSent)
		time.Sleep(40 * time.Millisecond)
	}))
	defer upstream.Close()

	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	clientCtx, cancelClient := context.WithCancel(context.Background())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(clientCtx)

	go func() {
		<-doneSent
		time.Sleep(15 * time.Millisecond)
		cancelClient()
	}()

	target := &upstreamTarget{BaseURL: upstream.URL, APIKey: "k"}
	body := []byte(`{"model":"m","stream":true,"input":"hi"}`)
	res := svc.forwardStream(
		clientCtx, c, target, "/v1/responses", http.MethodPost,
		http.Header{"Content-Type": []string{"application/json"}},
		body, protocol.KindOpenAIResponses, protocol.KindOpenAIResponses, "m", false, 0,
	)
	if !res.Committed {
		t.Fatal("expected committed")
	}
	if !res.DownstreamComplete {
		t.Fatal("expected DownstreamComplete after response.completed")
	}
	if res.ClientDisconnected {
		t.Fatal("post-response.completed disconnect must not keep ClientDisconnected")
	}
	if res.StreamErr != nil {
		t.Fatalf("streamErr=%v, want nil", res.StreamErr)
	}
	if res.Tokens.InputTokens != 5 || res.Tokens.OutputTokens != 2 {
		t.Fatalf("tokens=%+v", res.Tokens)
	}
	if !strings.Contains(rec.Body.String(), "response.completed") {
		t.Fatalf("client body missing response.completed: %s", rec.Body.String())
	}
}

func TestSSEFrameIsTerminal(t *testing.T) {
	cases := []struct {
		in   string
		want bool
	}{
		{"data: [DONE]\n\n", true},
		{"data:[DONE]\n\n", true},
		{"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n", true},
		{"event: error\ndata: {\"type\":\"error\"}\n\n", true},
		// OpenAI Responses：透传/转换后均以 response.completed 收尾，无 [DONE]
		{"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"r1\",\"status\":\"completed\"}}\n\n", true},
		{"event:response.completed\ndata: {\"type\":\"response.completed\"}\n\n", true},
		{"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n\n", true},
		{"event: response.failed\ndata: {\"type\":\"response.failed\"}\n\n", true},
		{"event: response.incomplete\ndata: {\"type\":\"response.incomplete\"}\n\n", true},
		{"event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"x\"}\n\n", false},
		{"data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n", false},
		{": ping\n\n", false},
		{"", false},
	}
	for _, tc := range cases {
		if got := (&Runtime{Service: &Service{}}).sseFrameIsTerminal([]byte(tc.in)); got != tc.want {
			t.Fatalf("(&Runtime{Service: &Service{}}).sseFrameIsTerminal(%q)=%v want %v", tc.in, got, tc.want)
		}
	}
}

func TestRewriteOpenAIChatLengthTerminal(t *testing.T) {
	// 截断且 content 为空（仅有 reasoning_content）：新增 content 并改写为 stop
	empty := []byte("data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"reasoning_content\":\"...\"},\"finish_reason\":\"length\",\"index\":0}],\"model\":\"hy3\",\"usage\":{\"completion_tokens\":4096,\"prompt_tokens\":40155,\"total_tokens\":44251}}\n\n")
	got := string(rewriteOpenAIChatLengthTerminal(empty))
	if !strings.Contains(got, `"finish_reason":"stop"`) {
		t.Fatalf("finish_reason not rewritten: %s", got)
	}
	if !strings.Contains(got, "已达最大输出长度被截断") {
		t.Fatalf("truncation notice missing: %s", got)
	}
	if strings.Contains(got, `"finish_reason":"length"`) {
		t.Fatalf("length still present: %s", got)
	}
	// usage / model 应保持
	if !strings.Contains(got, `"total_tokens":44251`) || !strings.Contains(got, `"model":"hy3"`) {
		t.Fatalf("usage/model lost: %s", got)
	}

	// 已有 content：在末尾追加提示，不重复追加
	withContent := []byte("data: {\"choices\":[{\"delta\":{\"content\":\"partial\"},\"finish_reason\":\"length\",\"index\":0}]}\n\n")
	got2 := string(rewriteOpenAIChatLengthTerminal(withContent))
	// 末尾追加提示：content 以原内容开头且含提示正文（注意 JSON 会把 \n 转义为 \\n，
	// 故仅对纯中文提示正文做子串判定，避免 newline 表示差异）。
	if !strings.Contains(got2, `"content":"partial`) {
		t.Fatalf("original content dropped: %s", got2)
	}
	if !strings.Contains(got2, "已达最大输出长度被截断") {
		t.Fatalf("notice not appended to existing content: %s", got2)
	}

	// 非 length 终帧：原样返回
	stop := []byte("data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\",\"index\":0}]}\n\n")
	if string(rewriteOpenAIChatLengthTerminal(stop)) != string(stop) {
		t.Fatalf("stop frame should be unchanged")
	}

	// 普通 delta chunk：原样返回
	delta := []byte("data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"index\":0}]}\n\n")
	if string(rewriteOpenAIChatLengthTerminal(delta)) != string(delta) {
		t.Fatalf("delta frame should be unchanged")
	}

	// 已含提示：不再重复改写（幂等）
	if string(rewriteOpenAIChatLengthTerminal(empty)) != got {
		t.Fatalf("rewrite not idempotent")
	}
}

func TestFinalizeStreamClientDisconnect(t *testing.T) {
	// 中途断开：保留 client 标记并补 StreamErr
	mid := streamAttemptResult{ClientDisconnected: true}
	(&Runtime{Service: &Service{}}).finalizeStreamClientDisconnect(&mid)
	if !mid.ClientDisconnected || !errors.Is(mid.StreamErr, errClientDisconnected) {
		t.Fatalf("mid=%+v", mid)
	}

	// 已交付终端帧：清除 client 标签
	done := streamAttemptResult{
		ClientDisconnected: true,
		DownstreamComplete: true,
		StreamErr:          errClientDisconnected,
	}
	(&Runtime{Service: &Service{}}).finalizeStreamClientDisconnect(&done)
	if done.ClientDisconnected || done.StreamErr != nil {
		t.Fatalf("done=%+v", done)
	}

	// 无断开：不动
	ok := streamAttemptResult{DownstreamComplete: true}
	(&Runtime{Service: &Service{}}).finalizeStreamClientDisconnect(&ok)
	if ok.ClientDisconnected || ok.StreamErr != nil {
		t.Fatalf("ok=%+v", ok)
	}
}

func TestForwardStream_AnthropicToOpenAIConvert(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_x\",\"model\":\"claude\"}}\n\n")
		_, _ = io.WriteString(w, "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"text_delta\",\"text\":\"Z\"}}\n\n")
		_, _ = io.WriteString(w, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n")
	}))
	defer upstream.Close()

	svc := &Service{}
	rec := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)

	target := &upstreamTarget{BaseURL: upstream.URL, APIKey: "k"}
	res := svc.forwardStream(
		c.Request.Context(), c, target, "/v1/messages", http.MethodPost,
		nil, []byte(`{"model":"claude","stream":true,"messages":[]}`),
		protocol.KindOpenAIChat, protocol.KindAnthropic, "claude", true, 0,
	)
	if res.Err != nil {
		t.Fatalf("err=%v", res.Err)
	}
	if !res.Committed {
		t.Fatal("expected committed")
	}
	out := rec.Body.String()
	if !strings.Contains(out, "chat.completion.chunk") {
		t.Fatalf("expected openai chunks: %s", out)
	}
	if !strings.Contains(out, `"content":"Z"`) {
		t.Fatalf("missing content: %s", out)
	}
}

func TestStreamKeepaliveFrame(t *testing.T) {
	if got := string((&Runtime{Service: &Service{}}).streamKeepaliveFrame(protocol.KindOpenAIChat)); got != ":\n\n" {
		t.Fatalf("openai keepalive=%q", got)
	}
	if got := string((&Runtime{Service: &Service{}}).streamKeepaliveFrame(protocol.KindAnthropic)); !strings.Contains(got, "ping") {
		t.Fatalf("anthropic keepalive=%q", got)
	}
}

func TestSSEEventHasPayload(t *testing.T) {
	if (&Runtime{Service: &Service{}}).sseEventHasPayload(nil) || (&Runtime{Service: &Service{}}).sseEventHasPayload([]string{": PING", ":"}) {
		t.Fatal("comment-only events must not count as payload")
	}
	if !(&Runtime{Service: &Service{}}).sseEventHasPayload([]string{"data: {\"x\":1}"}) {
		t.Fatal("data line should count as payload")
	}
	if !(&Runtime{Service: &Service{}}).sseEventHasPayload([]string{"event: response.created", "data: {}"}) {
		t.Fatal("event+data should count as payload")
	}
}
