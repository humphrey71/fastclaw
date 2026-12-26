package fastclaw

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
)

// APIError captures FastClaw's standard /v1 error envelope.
type APIError struct {
	StatusCode int
	Type       string `json:"type"`
	Code       string `json:"code"`
	Message    string `json:"message"`
}

func (e *APIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("fastclaw HTTP %d (%s): %s", e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("fastclaw HTTP %d: %s", e.StatusCode, e.Message)
}

// ChatMessage is an OpenAI-compatible chat message.
type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// ChatRequest mirrors FastClaw POST /v1/chat/completions.
type ChatRequest struct {
	AgentID    string         `json:"agent_id"`
	Model      string         `json:"model,omitempty"`
	User       string         `json:"user"`
	Stream     bool           `json:"stream"`
	Messages   []ChatMessage  `json:"messages"`
	Images     []string       `json:"images,omitempty"`
	Params     map[string]any `json:"params,omitempty"`
	SessionKey string         `json:"-"`
}

// ChunkTool mirrors FastClaw's streaming tool step extension.
type ChunkTool struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Status    string         `json:"status"` // "running" | "done"
	Arguments string         `json:"arguments,omitempty"`
	Result    string         `json:"result,omitempty"`
	Truncated bool           `json:"truncated,omitempty"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

// TurnFile mirrors FastClaw's produced file metadata on the final chunk.
type TurnFile struct {
	Name        string `json:"name"`
	Path        string `json:"path"`
	Size        int64  `json:"size"`
	ContentType string `json:"content_type"`
	URL         string `json:"url"`
}

// CompletionUsage mirrors FastClaw's turn usage summary on the final chunk.
type CompletionUsage struct {
	PromptTokens        int      `json:"prompt_tokens"`
	CompletionTokens    int      `json:"completion_tokens"`
	TotalTokens         int      `json:"total_tokens"`
	InputTokens         int      `json:"input_tokens"`
	CacheReadTokens     int      `json:"cache_read_tokens"`
	CacheCreationTokens int      `json:"cache_creation_tokens"`
	ModelCalls          int      `json:"model_calls"`
	CostUSD             *float64 `json:"cost_usd"`
}

// ChunkChoice is one OpenAI streaming choice.
type ChunkChoice struct {
	Index int `json:"index"`
	Delta struct {
		Role    string `json:"role,omitempty"`
		Content string `json:"content,omitempty"`
	} `json:"delta"`
	FinishReason *string `json:"finish_reason"`
}

// StreamChunk mirrors FastClaw's chatCompletionChunk SSE payload.
type StreamChunk struct {
	ID      string           `json:"id"`
	Model   string           `json:"model"`
	Choices []ChunkChoice    `json:"choices"`
	Usage   *CompletionUsage `json:"usage,omitempty"`
	Files   []TurnFile       `json:"files,omitempty"`
	Tool    *ChunkTool       `json:"tool,omitempty"`
	Error   *APIError        `json:"error,omitempty"`
	TurnID  string           `json:"turn_id,omitempty"`
}

// UsageEventsPage mirrors GET /v1/usage/events.
type UsageEventsPage struct {
	Events    []pricing.UsageEvent `json:"events"`
	NextAfter int64                `json:"next_after"`
	HasMore   bool                 `json:"has_more"`
}

// FileResponse wraps a downloaded workspace file stream from FastClaw.
type FileResponse struct {
	ContentType  string
	Size         int64
	LastModified time.Time
	Body         io.ReadCloser
}

// Client talks to a FastClaw instance exclusively via documented /v1 endpoints.
type Client struct {
	baseURL    string
	apiKey     string
	apiHTTP    *http.Client
	streamHTTP *http.Client
}

// NewClient constructs a FastClaw /v1 client with separate pools for short API calls and long SSE streams.
func NewClient(baseURL, apiKey string) *Client {
	dialer := &net.Dialer{Timeout: 15 * time.Second, KeepAlive: 30 * time.Second}
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		apiKey:  apiKey,
		apiHTTP: &http.Client{
			Timeout: 30 * time.Second,
			Transport: &http.Transport{
				DialContext:         dialer.DialContext,
				MaxIdleConnsPerHost: 16,
				IdleConnTimeout:     90 * time.Second,
			},
		},
		streamHTTP: &http.Client{
			// No overall Timeout: video production turns run 30+ minutes with 15s SSE heartbeats.
			Transport: &http.Transport{
				DialContext:           dialer.DialContext,
				ResponseHeaderTimeout: 120 * time.Second,
				MaxIdleConnsPerHost:   32,
				IdleConnTimeout:       90 * time.Second,
			},
		},
	}
}

// VerifyAgent checks connectivity and key access to agentID via GET /v1/agents/{id}.
func (c *Client) VerifyAgent(ctx context.Context, agentID string) error {
	u := c.baseURL + "/v1/agents/" + url.PathEscape(agentID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	resp, err := c.apiHTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return decodeAPIError(resp)
	}
	return nil
}

// PutBillingHook registers the account billing authorization webhook via PUT /v1/billing/hook.
func (c *Client) PutBillingHook(ctx context.Context, hookURL, secret string) error {
	body, err := json.Marshal(map[string]string{
		"url":    hookURL,
		"secret": secret,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, c.baseURL+"/v1/billing/hook", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.apiHTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return decodeAPIError(resp)
	}
	return nil
}

// ListUsageEvents fetches metered usage events via GET /v1/usage/events.
func (c *Client) ListUsageEvents(ctx context.Context, after int64, limit int) (*UsageEventsPage, error) {
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	u := fmt.Sprintf("%s/v1/usage/events?after=%d&limit=%d", c.baseURL, after, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	resp, err := c.apiHTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, decodeAPIError(resp)
	}
	var page UsageEventsPage
	if err := json.NewDecoder(resp.Body).Decode(&page); err != nil {
		return nil, fmt.Errorf("decode usage events: %w", err)
	}
	return &page, nil
}

// StreamChat opens a streaming POST /v1/chat/completions turn and invokes onChunk for each SSE data frame.
// Canceling ctx aborts the HTTP request immediately, triggering FastClaw's clean sandbox kill and orphan tool padding.
func (c *Client) StreamChat(ctx context.Context, cr ChatRequest, onChunk func(StreamChunk) error) error {
	cr.Stream = true
	blob, err := json.Marshal(cr)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/chat/completions", bytes.NewReader(blob))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	if cr.AgentID != "" {
		req.Header.Set("X-Fastclaw-Agent-ID", cr.AgentID)
	}
	if cr.SessionKey != "" {
		req.Header.Set("X-Fastclaw-Session-Key", cr.SessionKey)
	}
	if cr.User != "" {
		req.Header.Set("X-Fastclaw-End-User", cr.User)
	}

	resp, err := c.streamHTTP.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return decodeAPIError(resp)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64<<10), 4<<20) // up to 4MB per SSE line

	for scanner.Scan() {
		line := strings.TrimRight(scanner.Text(), "\r")
		if line == "" || strings.HasPrefix(line, ":") {
			continue
		}
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if payload == "" || payload == "[DONE]" {
			continue
		}
		var chunk StreamChunk
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			// Skip malformed non-fatal frame instead of killing a 30-minute run.
			continue
		}
		if err := onChunk(chunk); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return nil
}

// FetchSessionFile downloads a workspace file via GET /v1/agents/{id}/sessions/{session}/files/{path...}.
func (c *Client) FetchSessionFile(ctx context.Context, agentID, sessionKey, endUser, relPath string) (*FileResponse, error) {
	u := c.fileEndpoint(agentID, sessionKey, relPath)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	if endUser != "" {
		req.Header.Set("X-Fastclaw-End-User", endUser)
	}
	// Use streamHTTP (no overall timeout) so large MP4/ZIP downloads never get clipped at 30s.
	resp, err := c.streamHTTP.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, decodeAPIError(resp)
	}
	var lm time.Time
	if rawLM := resp.Header.Get("Last-Modified"); rawLM != "" {
		if t, err := http.ParseTime(rawLM); err == nil {
			lm = t
		}
	}
	size := resp.ContentLength
	if size < 0 {
		if cl := resp.Header.Get("Content-Length"); cl != "" {
			if n, err := strconv.ParseInt(cl, 10, 64); err == nil {
				size = n
			}
		}
	}
	return &FileResponse{
		ContentType:  resp.Header.Get("Content-Type"),
		Size:         size,
		LastModified: lm,
		Body:         resp.Body,
	}, nil
}

// ProbeSessionFile checks whether a workspace file exists and reads its metadata without downloading the full payload.
func (c *Client) ProbeSessionFile(ctx context.Context, agentID, sessionKey, endUser, relPath string) (contentType string, size int64, modTime time.Time, ok bool) {
	probeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	fr, err := c.FetchSessionFile(probeCtx, agentID, sessionKey, endUser, relPath)
	if err != nil {
		return "", 0, time.Time{}, false
	}
	defer fr.Body.Close()
	if fr.Size < 0 {
		// If FastClaw streamed without Content-Length (chunked), read up to 1MB to measure small files or leave unknown (-1).
		n, err := io.Copy(io.Discard, io.LimitReader(fr.Body, 1<<20))
		if err == nil && n < 1<<20 {
			fr.Size = n
		}
	}
	return fr.ContentType, fr.Size, fr.LastModified, true
}

func (c *Client) fileEndpoint(agentID, sessionKey, relPath string) string {
	clean := strings.TrimLeft(relPath, "/")
	segs := strings.Split(clean, "/")
	for i, seg := range segs {
		segs[i] = url.PathEscape(seg)
	}
	return c.baseURL + "/v1/agents/" + url.PathEscape(agentID) +
		"/sessions/" + url.PathEscape(sessionKey) +
		"/files/" + strings.Join(segs, "/")
}

func decodeAPIError(resp *http.Response) error {
	blob, _ := io.ReadAll(io.LimitReader(resp.Body, 16<<10))
	var env struct {
		Error *APIError `json:"error"`
	}
	if json.Unmarshal(blob, &env) == nil && env.Error != nil && env.Error.Message != "" {
		env.Error.StatusCode = resp.StatusCode
		return env.Error
	}
	return &APIError{
		StatusCode: resp.StatusCode,
		Message:    strings.TrimSpace(string(blob)),
	}
}
