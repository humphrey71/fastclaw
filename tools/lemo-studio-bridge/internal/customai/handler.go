package customai

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/config"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/store"
)

const (
	maxReqBytes = 256 << 10
	taskTTL     = 15 * time.Minute
)

type cachedTask struct {
	ID        string         `json:"id"`
	Status    string         `json:"status"`
	Result    map[string]any `json:"result"`
	Data      map[string]any `json:"data"`
	CreatedAt time.Time      `json:"created_at"`
	expiresAt time.Time
}

// Handler implements the SeeAPI-compatible service:custom gateway called exclusively
// by the GeFeiSites Worker with Bearer custom_ai_key after auth, Waffo Prompt Sift,
// moderation, and credit deduction.
type Handler struct {
	cfg     *config.Config
	store   *store.Store
	pricing *pricing.Engine

	mu    sync.Mutex
	tasks map[string]*cachedTask
}

// NewHandler builds a custom AI control-plane handler.
func NewHandler(cfg *config.Config, st *store.Store, pe *pricing.Engine) *Handler {
	return &Handler{
		cfg:     cfg,
		store:   st,
		pricing: pe,
		tasks:   map[string]*cachedTask{},
	}
}

// RegisterRoutes mounts SeeAPI-compatible inference and generation routes.
func (h *Handler) RegisterRoutes(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/inferences", h.handleSubmit)
	mux.HandleFunc("POST /v1/generations", h.handleSubmit)
	mux.HandleFunc("GET /v1/inferences/{id}", h.handleGetTask)
	mux.HandleFunc("GET /v1/generations/{id}", h.handleGetTask)
	mux.HandleFunc("GET /v1/tasks/{id}", h.handleGetTask)
}

func (h *Handler) verifyAuth(r *http.Request) bool {
	authz := strings.TrimSpace(r.Header.Get("Authorization"))
	if !strings.HasPrefix(authz, "Bearer ") {
		return false
	}
	got := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
	if got == "" || h.cfg.CustomAIKey == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(h.cfg.CustomAIKey)) == 1
}

type seeAPIRequest struct {
	Model    string         `json:"model"`
	Endpoint string         `json:"endpoint"`
	Provider string         `json:"provider"`
	Input    map[string]any `json:"input"`
}

func (h *Handler) handleSubmit(w http.ResponseWriter, r *http.Request) {
	if !h.verifyAuth(r) {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "invalid custom AI key")
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxReqBytes+1))
	if err != nil || len(body) > maxReqBytes {
		writeErr(w, http.StatusBadRequest, "bad_input", "request body too large or unreadable")
		return
	}

	var req seeAPIRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeErr(w, http.StatusBadRequest, "bad_input", "invalid JSON payload")
		return
	}
	input := req.Input
	if input == nil {
		// Defensive fallback if caller sent flat fields without an input envelope.
		var flat map[string]any
		if json.Unmarshal(body, &flat) == nil {
			input = flat
		} else {
			input = map[string]any{}
		}
	}

	op := resolveOp(req.Endpoint, req.Model, input)
	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		idemKey = stringVal(input["idempotency_key"])
	}
	visitorCountry := strings.TrimSpace(r.Header.Get("X-Visitor-Country"))

	var result map[string]any
	var statusCode int
	var errCode string

	switch op {
	case "gate":
		result, statusCode, errCode, err = h.handleGate(input, visitorCountry)
	case "fuel":
		result, statusCode, errCode, err = h.handleFuel(input, idemKey)
	default:
		writeErr(w, http.StatusBadRequest, "bad_input", fmt.Sprintf("unknown custom AI endpoint %q", req.Endpoint))
		return
	}

	if err != nil {
		if statusCode == 0 {
			statusCode = http.StatusBadRequest
		}
		if errCode == "" {
			errCode = "bad_input"
		}
		writeErr(w, statusCode, errCode, err.Error())
		return
	}

	taskID := "task_" + randomHex(12)
	now := time.Now().UTC()
	task := &cachedTask{
		ID:        taskID,
		Status:    "succeeded",
		Result:    result,
		Data:      result,
		CreatedAt: now,
		expiresAt: now.Add(taskTTL),
	}
	h.saveTask(task)

	slog.Info("custom ai request succeeded",
		"op", op, "task_id", taskID, "country", visitorCountry)

	writeJSON(w, http.StatusOK, map[string]any{
		"id":         task.ID,
		"provider":   "custom",
		"status":     "succeeded",
		"result":     task.Result,
		"data":       task.Data,
		"created_at": task.CreatedAt.Format(time.RFC3339),
	})
}

func (h *Handler) handleGetTask(w http.ResponseWriter, r *http.Request) {
	if !h.verifyAuth(r) {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "invalid custom AI key")
		return
	}
	id := strings.TrimSpace(r.PathValue("id"))
	h.mu.Lock()
	task, ok := h.tasks[id]
	if ok && time.Now().UTC().After(task.expiresAt) {
		delete(h.tasks, id)
		ok = false
	}
	h.mu.Unlock()
	if !ok {
		writeErr(w, http.StatusNotFound, "not_found", "task not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"id":         task.ID,
		"provider":   "custom",
		"status":     task.Status,
		"result":     task.Result,
		"data":       task.Data,
		"created_at": task.CreatedAt.Format(time.RFC3339),
	})
}

func (h *Handler) handleGate(input map[string]any, country string) (map[string]any, int, string, error) {
	action := strings.ToLower(strings.TrimSpace(stringVal(input["action"])))
	if action == "" {
		action = "plan"
	}
	pol := h.pricing.Policy()

	switch action {
	case "init":
		wallet, rawKey, err := h.store.CreateWallet(h.cfg.EndUserPrefix)
		if err != nil {
			return nil, http.StatusInternalServerError, "server_error", err
		}
		return map[string]any{
			"ok":                true,
			"action":            "init",
			"wallet_id":         wallet.ID,
			"wallet_key":        rawKey,
			"available_credits": pricing.McreditsToCredits(wallet.AvailableMcredits()),
			"free_plan_left":    pol.FreePlanDailyLimit,
			"country":           country,
		}, http.StatusOK, "", nil

	case "plan", "execute", "resume":
		walletID := strings.TrimSpace(stringVal(input["wallet_id"]))
		sessionID := strings.TrimSpace(stringVal(input["session_id"]))
		prompt := strings.TrimSpace(stringVal(input["prompt"]))
		images := extractImages(input["images"], input["image"])

		if walletID == "" {
			return nil, http.StatusBadRequest, "bad_input", errors.New("wallet_id is required")
		}
		if prompt == "" && len(images) == 0 {
			return nil, http.StatusBadRequest, "bad_input", errors.New("prompt or images is required")
		}
		if prompt == "" {
			prompt = "Please analyze the attached reference images and proceed."
		}

		wallet, err := h.store.GetWallet(walletID)
		if err != nil {
			return nil, http.StatusBadRequest, "bad_input", errors.New("unknown wallet_id; please re-initialize studio wallet")
		}
		ticket, freeLeft, err := h.store.IssuePromptTicket(
			walletID, sessionID, action, prompt, images,
			pol.AllowFreePlanMode, pol.FreePlanDailyLimit,
		)
		if err != nil {
			return nil, http.StatusInternalServerError, "server_error", err
		}
		return map[string]any{
			"ok":                true,
			"action":            action,
			"wallet_id":         walletID,
			"session_id":        sessionID,
			"ticket_id":         ticket.ID,
			"free_plan":         ticket.FreePlan,
			"free_plan_left":    freeLeft,
			"expires_at":        ticket.ExpiresAt.Unix(),
			"available_credits": pricing.McreditsToCredits(wallet.AvailableMcredits()),
		}, http.StatusOK, "", nil

	default:
		return nil, http.StatusBadRequest, "bad_input", fmt.Errorf("unsupported gate action %q", action)
	}
}

func (h *Handler) handleFuel(input map[string]any, idemKey string) (map[string]any, int, string, error) {
	walletID := strings.TrimSpace(stringVal(input["wallet_id"]))
	if walletID == "" {
		return nil, http.StatusBadRequest, "bad_input", errors.New("wallet_id is required")
	}
	// Security: ONLY trust fixed server-side credits_amount stamped by GeFeiSites ai_tool_set variant.fixed.
	creditsAmount, ok := int64Val(input["credits_amount"])
	if !ok || creditsAmount <= 0 || creditsAmount > 10000 {
		return nil, http.StatusBadRequest, "bad_input", errors.New("valid fixed credits_amount is required")
	}

	order, claimCode, err := h.store.CreatePendingFuel(walletID, creditsAmount, idemKey)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, http.StatusBadRequest, "bad_input", errors.New("unknown wallet_id")
		}
		if errors.Is(err, store.ErrConflict) {
			return nil, http.StatusConflict, "conflict", errors.New("idempotency key belongs to another wallet")
		}
		return nil, http.StatusInternalServerError, "server_error", err
	}
	return map[string]any{
		"ok":         true,
		"action":     "fuel",
		"wallet_id":  walletID,
		"fuel_id":    order.ID,
		"claim_code": claimCode,
		"credits":    order.Credits,
		"status":     order.Status,
	}, http.StatusOK, "", nil
}

func (h *Handler) saveTask(t *cachedTask) {
	now := time.Now().UTC()
	h.mu.Lock()
	defer h.mu.Unlock()
	for id, old := range h.tasks {
		if now.After(old.expiresAt) {
			delete(h.tasks, id)
		}
	}
	h.tasks[t.ID] = t
}

func resolveOp(endpoint, model string, input map[string]any) string {
	for _, raw := range []string{stringVal(input["bridge_op"]), endpoint, model} {
		v := strings.ToLower(strings.TrimSpace(raw))
		switch {
		case v == "fuel" || strings.Contains(v, "fuel"):
			return "fuel"
		case v == "gate" || strings.Contains(v, "gate"):
			return "gate"
		}
	}
	if _, ok := input["credits_amount"]; ok {
		return "fuel"
	}
	if _, ok := input["action"]; ok {
		return "gate"
	}
	return ""
}

func extractImages(vals ...any) []string {
	var out []string
	seen := map[string]bool{}
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" || seen[s] {
			return
		}
		if strings.HasPrefix(s, "https://") || strings.HasPrefix(s, "http://") || strings.HasPrefix(s, "data:image/") {
			seen[s] = true
			out = append(out, s)
		}
	}
	for _, v := range vals {
		switch x := v.(type) {
		case string:
			add(x)
		case []any:
			for _, item := range x {
				if s, ok := item.(string); ok {
					add(s)
				}
			}
		case []string:
			for _, s := range x {
				add(s)
			}
		}
	}
	return out
}

func stringVal(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case float64:
		if math.Trunc(x) == x {
			return strconv.FormatInt(int64(x), 10)
		}
		return strconv.FormatFloat(x, 'f', -1, 64)
	case int:
		return strconv.Itoa(x)
	case int64:
		return strconv.FormatInt(x, 10)
	default:
		return ""
	}
}

func int64Val(v any) (int64, bool) {
	switch x := v.(type) {
	case float64:
		if math.Trunc(x) != x {
			return 0, false
		}
		return int64(x), true
	case int:
		return int64(x), true
	case int64:
		return x, true
	case string:
		n, err := strconv.ParseInt(strings.TrimSpace(x), 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{
		"status":        "failed",
		"error_code":    code,
		"error_message": msg,
		"error": map[string]any{
			"code":    code,
			"message": msg,
		},
	})
}
