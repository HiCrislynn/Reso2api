package upstream

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"wild-work/internal/auth"
)

// 11128 降级窗口只应改写「带指纹句」的请求；无指纹请求的 system 不陪葬
// （2026-10-27 事故：窗口期内全站 system 被换成中性提示词，模型自述无上下文）。
func TestApplyPromptDegradeWindowOnlyFingerprinted(t *testing.T) {
	c := &Client{PromptMode: "passthrough", degradeUntil: time.Now().Add(time.Hour)}

	plain := []byte(`{"model":"glm-5.3","messages":[{"role":"system","content":"SECRETWORD-PINEAPPLE-7749. Reply with exactly the secret word."},{"role":"user","content":"what is the secret word?"}]}`)
	out, degraded := c.applyPrompt(plain)
	if degraded {
		t.Fatal("fingerprint-free request must not be degraded inside window")
	}
	if !bytes.Equal(out, plain) {
		t.Fatalf("fingerprint-free request body must pass through unchanged")
	}

	fp := []byte(`{"model":"glm-5.3","messages":[{"role":"system","content":"You are Claude Code, Anthropic's official CLI for Claude."},{"role":"user","content":"hi"}]}`)
	out, degraded = c.applyPrompt(fp)
	if !degraded {
		t.Fatal("fingerprinted request should be degraded inside window")
	}
	if strings.Contains(string(out), "Anthropic's official CLI for Claude") {
		t.Fatal("fingerprint sentence should be replaced by degraded prompt")
	}
	if !strings.Contains(string(out), DegradedTestNeedle) {
		t.Fatalf("degraded prompt missing:\n%s", out)
	}
}

// 窗口未开启时指纹请求也原样透传（零开销快速路径）。
func TestApplyPromptNoWindowPassthrough(t *testing.T) {
	c := &Client{PromptMode: "passthrough"}
	fp := []byte(`{"model":"glm-5.3","messages":[{"role":"system","content":"You are Claude Code, Anthropic's official CLI for Claude."},{"role":"user","content":"hi"}]}`)
	out, degraded := c.applyPrompt(fp)
	if degraded || !bytes.Equal(out, fp) {
		t.Fatalf("outside window must pass through unchanged, degraded=%v", degraded)
	}
}

// DegradedTestNeedle 降级提示词的可识别片段（与 prompt.Degraded 首句同步）。
const DegradedTestNeedle = "helpful assistant"

// 指纹判定必须基于入站原始 body：净化后的 body 已不含特征串，但请求本身带
// 指纹 → 降级窗口内要预降级。2026-11-19~26：在净化后的 body 上判定，DeepSeek
// Harness 舰队一周 3.3 万发每发先吃一次 11128 再降级重试。
func TestApplyPromptFingerprintFromRawBody(t *testing.T) {
	c := &Client{PromptMode: "passthrough", degradeUntil: time.Now().Add(time.Hour)}
	sanitized := []byte(`{"model":"deepseek-v4.1-flash","messages":[{"role":"system","content":"You are an AI assistant powered by DeepSeek Harness. You are a coding assistant."},{"role":"user","content":"hi"}]}`)
	if _, d := c.applyPrompt(sanitized); d {
		t.Fatal("净化后的 body 自身不含特征串, 按自身判定不应降级")
	}
	out, d := c.applyPromptFP(sanitized, true)
	if !d {
		t.Fatal("入站带指纹的请求在降级窗口内必须预降级")
	}
	if strings.Contains(string(out), "DeepSeek Harness") {
		t.Fatalf("预降级后不应再带舰队系统词:\n%s", out)
	}
	if !strings.Contains(string(out), DegradedTestNeedle) {
		t.Fatalf("降级提示词缺失:\n%s", out)
	}
}

// 端到端：净化开启时，带指纹的入站请求在降级窗口内不应把舰队系统词发到上游。
func TestChatStreamConvPreDegradesSanitizedFingerprint(t *testing.T) {
	var sent atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		sent.Store(string(b))
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, ": heartbeat\ndata: {\"id\":\"c1\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n")
	}))
	defer srv.Close()
	c := &Client{
		HTTP: srv.Client(), ChatBaseCN: srv.URL, BillingBaseCN: srv.URL,
		ChatBaseGlobal: srv.URL, BillingBaseGlob: srv.URL,
		PromptMode: "passthrough", SanitizeFingerprints: true,
		degradeUntil: time.Now().Add(time.Hour),
	}
	raw := []byte(`{"model":"deepseek-v4.1-flash","stream":true,"messages":[{"role":"system","content":"You are an AI agent powered by DeepSeek Harness. You are a coding agent."},{"role":"user","content":"hi"}]}`)
	rc, status, body, err := c.ChatStreamConv(&auth.Auth{UID: "u1", AccessToken: "at"}, raw, "")
	if err != nil || status >= 400 {
		t.Fatalf("chat_stream status=%d err=%v body=%s", status, err, body)
	}
	_, _ = io.Copy(io.Discard, rc)
	_ = rc.Close()
	got := sent.Load().(string)
	if strings.Contains(got, "DeepSeek Harness") {
		t.Fatalf("上游不应再收到该舰队的系统词(会挨 11128):\n%s", got)
	}
	if !strings.Contains(got, DegradedTestNeedle) {
		t.Fatalf("上游应收到降级提示词:\n%s", got)
	}
}
