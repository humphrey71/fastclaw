package billinghook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/store"
)

const (
	SignatureHeader  = "X-Fastclaw-Signature"
	MaxSkewSeconds   = 300
	MaxBodyBytes     = 64 << 10
)

// Estimate mirrors FastClaw internal/billing/hook.go Estimate.
type Estimate struct {
	Units float64 `json:"units"`
	Unit  string  `json:"unit"`
}

// AuthorizeRequest mirrors FastClaw internal/billing/hook.go AuthorizeRequest.
type AuthorizeRequest struct {
	ID         string    `json:"id"`
	Stage      string    `json:"stage"` // "turn" | "tool"
	Kind       string    `json:"kind"`  // "turn" | "image" | "video" | "tts" | "sandbox" | "skill"
	Provider   string    `json:"provider"`
	Model      string    `json:"model"`
	Estimate   *Estimate `json:"estimate,omitempty"`
	EndUser    string    `json:"end_user"`
	AgentID    string    `json:"agent_id"`
	SessionKey string    `json:"session_key"`
	Channel    string    `json:"channel"`
	TurnID     string    `json:"turn_id"`
}

// Handler answers FastClaw's synchronous pre-turn & pre-tool billing authorization hook.
type Handler struct {
	secret        string
	endUserPrefix string
	store         *store.Store
	pricing       *pricing.Engine
	now           func() time.Time
}

// NewHandler creates a FastClaw billing authorization webhook handler.
func NewHandler(secret, endUserPrefix string, st *store.Store, pe *pricing.Engine) *Handler {
	return &Handler{
		secret:        secret,
		endUserPrefix: endUserPrefix,
		store:         st,
		pricing:       pe,
		now:           time.Now,
	}
}

// ServeHTTP verifies X-Fastclaw-Signature and authorizes or refuses the turn/tool call.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if h.secret == "" {
		http.Error(w, "billing hook secret not configured", http.StatusServiceUnavailable)
		return
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, MaxBodyBytes+1))
	if err != nil || len(body) > MaxBodyBytes {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	if err := VerifySignature(h.secret, r.Header.Get(SignatureHeader), body, h.now()); err != nil {
		slog.Warn("billing hook signature rejected", "error", err)
		http.Error(w, "invalid signature", http.StatusUnauthorized)
		return
	}

	var req AuthorizeRequest
	if err := json.Unmarshal(body, &req); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	allow, msg := h.evaluate(req)
	writeDecision(w, allow, msg)
}

func (h *Handler) evaluate(req AuthorizeRequest) (bool, string) {
	// Never block unrelated sessions belonging to the same FastClaw account (e.g. console chats).
	if h.endUserPrefix != "" && !strings.HasPrefix(req.EndUser, h.endUserPrefix) {
		return true, ""
	}

	// Check whether this session is running a free Plan Mode turn (tools are already disabled by FastClaw).
	if req.SessionKey != "" {
		if sess, err := h.store.GetSessionByFastClawKey(req.SessionKey); err == nil {
			if sess.ActiveTurnMode == "plan" && sess.ActiveTurnFreePlan && req.Stage == "turn" {
				return true, ""
			}
		}
	}

	wallet, err := h.store.GetWalletByEndUser(req.EndUser)
	if err != nil {
		return false, "INSUFFICIENT_CREDITS: Studio wallet not found. Please sign in and allocate credits on lemoopuscar.com."
	}

	avail := wallet.AvailableMcredits()
	minStart := h.pricing.MinStartMcredits()
	stopFloor := h.pricing.StopFloorMcredits()

	if req.Stage == "turn" {
		if avail < minStart {
			return false, fmt.Sprintf(
				"INSUFFICIENT_CREDITS: At least %.1f studio credits are required to start or resume production (current balance: %.1f).",
				pricing.McreditsToCredits(minStart), pricing.McreditsToCredits(avail),
			)
		}
		return true, ""
	}

	// Pre-tool stage ("image", "video", "tts", "sandbox", "skill").
	var estUnits float64 = 1
	if req.Estimate != nil && req.Estimate.Units > 0 {
		estUnits = req.Estimate.Units
	}
	estMC := h.pricing.EstimateHookMcredits(req.Kind, req.Provider, req.Model, estUnits)

	if avail <= stopFloor || (avail-stopFloor) < estMC {
		return false, fmt.Sprintf(
			"INSUFFICIENT_CREDITS: Remaining studio balance (%.1f credits) is below the safety threshold for %s. Please top up credits to resume right where you left off.",
			pricing.McreditsToCredits(avail), req.Kind,
		)
	}
	return true, ""
}

// VerifySignature validates FastClaw's X-Fastclaw-Signature header (t=<unix>,v1=<hex>).
func VerifySignature(secret, header string, body []byte, now time.Time) error {
	header = strings.TrimSpace(header)
	if header == "" {
		return fmt.Errorf("missing %s header", SignatureHeader)
	}
	var tsStr, v1 string
	for _, part := range strings.Split(header, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch kv[0] {
		case "t":
			tsStr = kv[1]
		case "v1":
			v1 = kv[1]
		}
	}
	if tsStr == "" || v1 == "" {
		return fmt.Errorf("malformed signature header")
	}
	ts, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid signature timestamp")
	}
	skew := math.Abs(float64(now.Unix() - ts))
	if skew > MaxSkewSeconds {
		return fmt.Errorf("signature timestamp out of window")
	}
	gotMAC, err := hex.DecodeString(v1)
	if err != nil {
		return fmt.Errorf("invalid signature hex")
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(tsStr))
	mac.Write([]byte("."))
	mac.Write(body)
	wantMAC := mac.Sum(nil)
	if !hmac.Equal(gotMAC, wantMAC) {
		return fmt.Errorf("signature mismatch")
	}
	return nil
}

// Sign computes X-Fastclaw-Signature (helper for tests).
func Sign(secret string, ts int64, body []byte) string {
	t := strconv.FormatInt(ts, 10)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(t))
	mac.Write([]byte("."))
	mac.Write(body)
	return "t=" + t + ",v1=" + hex.EncodeToString(mac.Sum(nil))
}

func writeDecision(w http.ResponseWriter, allow bool, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	resp := map[string]any{"allow": allow}
	if !allow && msg != "" {
		resp["message"] = msg
	}
	_ = json.NewEncoder(w).Encode(resp)
}
