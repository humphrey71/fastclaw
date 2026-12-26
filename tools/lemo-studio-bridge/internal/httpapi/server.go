package httpapi

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/billinghook"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/config"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/customai"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/store"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/studio"
)

const walletKeyHeader = "X-Studio-Wallet-Key"

// Server exposes the companion BFF HTTP & SSE endpoints.
type Server struct {
	cfg     *config.Config
	store   *store.Store
	pricing *pricing.Engine
	mgr     *studio.Manager
	custom  *customai.Handler
	hook    *billinghook.Handler
	mux     *http.ServeMux
}

// NewServer wires all routes onto a Go 1.22+ http.ServeMux.
func NewServer(
	cfg *config.Config,
	st *store.Store,
	pe *pricing.Engine,
	mgr *studio.Manager,
	custom *customai.Handler,
	hook *billinghook.Handler,
) *Server {
	s := &Server{
		cfg:     cfg,
		store:   st,
		pricing: pe,
		mgr:     mgr,
		custom:  custom,
		hook:    hook,
		mux:     http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) registerRoutes() {
	// Health
	s.mux.HandleFunc("OPTIONS /healthz", s.handleCORSPreflight)
	s.mux.HandleFunc("GET /healthz", s.withCORS(s.handleHealth))

	// GeFeiSites service:custom (SeeAPI-compatible) control plane
	s.custom.RegisterRoutes(s.mux)

	// FastClaw billing authorization webhook
	s.mux.Handle("POST /internal/fastclaw/authorize", s.hook)

	// Operator admin telemetry & testing tools (Bearer BRIDGE_ADMIN_TOKEN)
	s.mux.HandleFunc("GET /internal/admin/usage-summary", s.requireAdmin(s.handleAdminSummary))
	s.mux.HandleFunc("GET /internal/admin/pricing", s.requireAdmin(s.handleAdminPricing))
	s.mux.HandleFunc("POST /internal/admin/wallets/{id}/grant", s.requireAdmin(s.handleAdminGrant))

	// Browser studio data plane
	s.mux.HandleFunc("OPTIONS /studio/", s.handleCORSPreflight)
	s.mux.HandleFunc("GET /studio/api/wallet", s.withCORS(s.handleGetWallet))
	s.mux.HandleFunc("POST /studio/api/fuel/claim", s.withCORS(s.handleClaimFuel))
	s.mux.HandleFunc("POST /studio/api/sessions", s.withCORS(s.handleCreateSession))
	s.mux.HandleFunc("GET /studio/api/sessions/{id}", s.withCORS(s.handleGetSession))
	s.mux.HandleFunc("POST /studio/api/sessions/{id}/turns", s.withCORS(s.handleStartTurn))
	s.mux.HandleFunc("GET /studio/api/sessions/{id}/stream", s.withCORS(s.handleStreamSession))
	s.mux.HandleFunc("POST /studio/api/sessions/{id}/cancel", s.withCORS(s.handleCancelSession))

	// Signed artifact playback (with HTTP Range) & ZIP download
	s.mux.HandleFunc("GET /studio/api/sessions/{id}/files/{path...}", s.withCORS(s.handleGetFile))
	s.mux.HandleFunc("GET /studio/api/sessions/{id}/bundle.zip", s.withCORS(s.handleBundleZIP))
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	pol := s.pricing.Policy()
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":               true,
		"service":          "lemo-studio-bridge",
		"agent_id":         s.cfg.FastClawAgentID,
		"llm_billing_mode": pol.LLMBillingMode,
		"bill_tools":       pol.BillTools,
		"credit_usd_value": pol.CreditUSDValue,
		"markup":           pol.Markup,
	})
}

func (s *Server) handleGetWallet(w http.ResponseWriter, r *http.Request) {
	wallet, ok := s.authWallet(w, r)
	if !ok {
		return
	}
	pol := s.pricing.Policy()
	sessions := s.store.ListSessions(wallet.ID)
	sessViews := make([]map[string]any, 0, len(sessions))
	for _, sess := range sessions {
		sessViews = append(sessViews, map[string]any{
			"id":             sess.ID,
			"title":          sess.Title,
			"stage":          sess.Stage,
			"running":        s.mgr.IsRunning(sess.ID),
			"artifact_count": len(sess.Artifacts),
			"usage":          sess.Usage,
			"created_at":     sess.CreatedAt,
			"updated_at":     sess.UpdatedAt,
		})
	}
	today := time.Now().UTC().Format("2006-01-02")
	freeUsed := 0
	if wallet.FreePlanDate == today {
		freeUsed = wallet.FreePlanUsed
	}
	freeLeft := pol.FreePlanDailyLimit - freeUsed
	if freeLeft < 0 {
		freeLeft = 0
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"wallet": map[string]any{
			"id":                wallet.ID,
			"credited_credits":  pricing.McreditsToCredits(wallet.CreditedMcred),
			"spent_credits":     pricing.McreditsToCredits(wallet.SpentMcred),
			"available_credits": pricing.McreditsToCredits(wallet.AvailableMcredits()),
			"free_plan_left":    freeLeft,
			"usage":             wallet.Usage,
			"created_at":        wallet.CreatedAt,
		},
		"policy": map[string]any{
			"credit_usd_value":     pol.CreditUSDValue,
			"markup":               pol.Markup,
			"llm_billing_mode":     pol.LLMBillingMode,
			"bill_tools":           pol.BillTools,
			"min_start_credits":    pol.MinStartCredits,
			"stop_floor_credits":   pol.StopFloorCredits,
			"allow_free_plan_mode": pol.AllowFreePlanMode,
			"free_plan_daily":      pol.FreePlanDailyLimit,
		},
		"sessions": sessViews,
	})
}

func (s *Server) handleClaimFuel(w http.ResponseWriter, r *http.Request) {
	wallet, ok := s.authWallet(w, r)
	if !ok {
		return
	}
	var req struct {
		FuelID    string `json:"fuel_id"`
		ClaimCode string `json:"claim_code"`
	}
	if err := decodeJSON(r, &req, 16<<10); err != nil {
		writeErr(w, http.StatusBadRequest, "bad_input", "invalid json")
		return
	}
	if req.FuelID == "" || req.ClaimCode == "" {
		writeErr(w, http.StatusBadRequest, "bad_input", "fuel_id and claim_code are required")
		return
	}
	updated, order, already, err := s.store.ClaimFuel(wallet.ID, req.FuelID, req.ClaimCode)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			writeErr(w, http.StatusNotFound, "not_found", "fuel order not found")
		case errors.Is(err, store.ErrInvalidClaimCode):
			writeErr(w, http.StatusForbidden, "invalid_claim_code", "invalid claim code")
		default:
			writeErr(w, http.StatusInternalServerError, "server_error", "could not claim fuel")
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"already_claimed":   already,
		"fuel_id":           order.ID,
		"credits_added":     order.Credits,
		"available_credits": pricing.McreditsToCredits(updated.AvailableMcredits()),
		"credited_credits":  pricing.McreditsToCredits(updated.CreditedMcred),
		"spent_credits":     pricing.McreditsToCredits(updated.SpentMcred),
	})
}

func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	wallet, ok := s.authWallet(w, r)
	if !ok {
		return
	}
	var req struct {
		Title string `json:"title"`
	}
	_ = decodeJSON(r, &req, 16<<10)
	sess, err := s.store.CreateSession(wallet.ID, strings.TrimSpace(req.Title), s.cfg.SessionKeyPrefix)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, "server_error", "could not create session")
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"session": s.sessionPayload(sess),
	})
}

func (s *Server) handleGetSession(w http.ResponseWriter, r *http.Request) {
	wallet, ok := s.authWallet(w, r)
	if !ok {
		return
	}
	sess, err := s.store.GetSession(wallet.ID, r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusNotFound, "not_found", "session not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"session":           s.sessionPayload(sess),
		"available_credits": pricing.McreditsToCredits(wallet.AvailableMcredits()),
	})
}

func (s *Server) handleStartTurn(w http.ResponseWriter, r *http.Request) {
	wallet, ok := s.authWallet(w, r)
	if !ok {
		return
	}
	var req struct {
		TicketID     string `json:"ticket_id"`
		Mode         string `json:"mode"`
		ApprovedPlan string `json:"approved_plan"`
	}
	if err := decodeJSON(r, &req, 64<<10); err != nil {
		writeErr(w, http.StatusBadRequest, "bad_input", "invalid json")
		return
	}
	if strings.TrimSpace(req.TicketID) == "" {
		writeErr(w, http.StatusBadRequest, "bad_input", "ticket_id is required (must pass Waffo prompt sift gate first)")
		return
	}
	sess, err := s.mgr.StartTurn(studio.StartTurnRequest{
		WalletID:     wallet.ID,
		SessionID:    r.PathValue("id"),
		TicketID:     strings.TrimSpace(req.TicketID),
		Mode:         strings.TrimSpace(req.Mode),
		ApprovedPlan: req.ApprovedPlan,
	})
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			writeErr(w, http.StatusNotFound, "not_found", "session not found")
		case errors.Is(err, store.ErrInvalidTicket):
			writeErr(w, http.StatusForbidden, "invalid_ticket", "prompt ticket is missing, used, or expired")
		case errors.Is(err, studio.ErrInsufficientCredits):
			writeErr(w, http.StatusPaymentRequired, "insufficient_credits", err.Error())
		case errors.Is(err, studio.ErrTurnAlreadyRunning), errors.Is(err, studio.ErrWalletBusy):
			writeErr(w, http.StatusConflict, "turn_running", err.Error())
		default:
			writeErr(w, http.StatusBadRequest, "bad_input", err.Error())
		}
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{
		"ok":      true,
		"session": s.sessionPayload(sess),
	})
}

func (s *Server) handleCancelSession(w http.ResponseWriter, r *http.Request) {
	wallet, ok := s.authWallet(w, r)
	if !ok {
		return
	}
	sessionID := r.PathValue("id")
	if _, err := s.store.GetSession(wallet.ID, sessionID); err != nil {
		writeErr(w, http.StatusNotFound, "not_found", "session not found")
		return
	}
	stopped := s.mgr.CancelSession(wallet.ID, sessionID, "user_cancel")
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"stopped": stopped,
	})
}

func (s *Server) handleStreamSession(w http.ResponseWriter, r *http.Request) {
	wallet, ok := s.authWallet(w, r)
	if !ok {
		return
	}
	sessionID := r.PathValue("id")
	var afterSeq int64
	if raw := strings.TrimSpace(r.URL.Query().Get("after_seq")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 0 {
			afterSeq = n
		}
	} else if raw := strings.TrimSpace(r.Header.Get("Last-Event-ID")); raw != "" {
		if n, err := strconv.ParseInt(raw, 10, 64); err == nil && n >= 0 {
			afterSeq = n
		}
	}

	backlog, ch, unsub, err := s.mgr.Subscribe(wallet.ID, sessionID, afterSeq)
	if err != nil {
		writeErr(w, http.StatusNotFound, "not_found", "session not found")
		return
	}
	defer unsub()

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming_unsupported", "streaming unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	writeEvt := func(ev store.SessionEvent) {
		blob, err := json.Marshal(ev)
		if err != nil {
			return
		}
		fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.Seq, ev.Type, blob)
		flusher.Flush()
	}

	lastSent := afterSeq
	for _, ev := range backlog {
		writeEvt(ev)
		if ev.Seq > lastSent {
			lastSent = ev.Seq
		}
	}

	// Send an initial sync heartbeat comment so proxies open the stream immediately.
	fmt.Fprint(w, ": connected\n\n")
	flusher.Flush()

	ping := time.NewTicker(15 * time.Second)
	defer ping.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev := <-ch:
			if ev.Seq <= lastSent {
				continue
			}
			writeEvt(ev)
			lastSent = ev.Seq
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		}
	}
}

func (s *Server) handleGetFile(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	relPath := r.PathValue("path")

	var sess *store.Session
	var wallet *store.Wallet
	var err error

	// Allow either signed URL (?exp=&sig=) for direct <img>/<video>/<a> tags, or wallet key header.
	q := r.URL.Query()
	if s.mgr.FileProxy().VerifySig("file", sessionID, relPath, q.Get("exp"), q.Get("sig")) {
		sess, err = s.store.GetSession("", sessionID)
		if err == nil {
			wallet, err = s.store.GetWallet(sess.WalletID)
		}
	} else {
		var ok bool
		wallet, ok = s.authWallet(w, r)
		if !ok {
			return
		}
		sess, err = s.store.GetSession(wallet.ID, sessionID)
	}
	if err != nil || sess == nil || wallet == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	s.mgr.FileProxy().ServeArtifact(w, r, sess, wallet, relPath)
}

func (s *Server) handleBundleZIP(w http.ResponseWriter, r *http.Request) {
	sessionID := r.PathValue("id")
	var sess *store.Session
	var wallet *store.Wallet
	var err error

	q := r.URL.Query()
	if s.mgr.FileProxy().VerifySig("bundle", sessionID, "", q.Get("exp"), q.Get("sig")) {
		sess, err = s.store.GetSession("", sessionID)
		if err == nil {
			wallet, err = s.store.GetWallet(sess.WalletID)
		}
	} else {
		var ok bool
		wallet, ok = s.authWallet(w, r)
		if !ok {
			return
		}
		sess, err = s.store.GetSession(wallet.ID, sessionID)
	}
	if err != nil || sess == nil || wallet == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	s.mgr.FileProxy().ServeBundleZIP(w, r, sess, wallet)
}

func (s *Server) handleAdminSummary(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}
	writeJSON(w, http.StatusOK, s.store.AdminSummary(limit))
}

func (s *Server) handleAdminPricing(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.pricing.Policy())
}

func (s *Server) handleAdminGrant(w http.ResponseWriter, r *http.Request) {
	walletID := r.PathValue("id")
	var req struct {
		Credits float64 `json:"credits"`
		Reason  string  `json:"reason"`
	}
	if err := decodeJSON(r, &req, 16<<10); err != nil || req.Credits <= 0 {
		writeErr(w, http.StatusBadRequest, "bad_input", "credits (positive number) is required")
		return
	}
	if req.Reason == "" {
		req.Reason = "admin test grant"
	}
	wallet, err := s.store.AdminGrant(walletID, req.Credits, req.Reason)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeErr(w, http.StatusNotFound, "not_found", "wallet not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, "server_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":                true,
		"wallet_id":         wallet.ID,
		"available_credits": pricing.McreditsToCredits(wallet.AvailableMcredits()),
		"credited_credits":  pricing.McreditsToCredits(wallet.CreditedMcred),
	})
}

func (s *Server) sessionPayload(sess *store.Session) map[string]any {
	return map[string]any{
		"id":             sess.ID,
		"wallet_id":      sess.WalletID,
		"title":          sess.Title,
		"stage":          sess.Stage,
		"running":        s.mgr.IsRunning(sess.ID),
		"last_plan_text": sess.LastPlanText,
		"next_seq":       sess.NextSeq,
		"artifacts":      s.mgr.FormatArtifactsWithURLs(sess),
		"bundle_url":     s.mgr.FileProxy().SignBundleURL(sess.ID, 2*time.Hour),
		"usage":          sess.Usage,
		"usage_items":    sess.UsageItems,
		"created_at":     sess.CreatedAt,
		"updated_at":     sess.UpdatedAt,
	}
}

func (s *Server) authWallet(w http.ResponseWriter, r *http.Request) (*store.Wallet, bool) {
	rawKey := strings.TrimSpace(r.Header.Get(walletKeyHeader))
	if rawKey == "" {
		rawKey = strings.TrimSpace(r.URL.Query().Get("wallet_key"))
	}
	wallet, err := s.store.AuthWallet(rawKey)
	if err != nil {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "missing or invalid studio wallet key")
		return nil, false
	}
	return wallet, true
}

func (s *Server) requireAdmin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.AdminToken == "" {
			writeErr(w, http.StatusServiceUnavailable, "not_configured", "BRIDGE_ADMIN_TOKEN is not configured")
			return
		}
		authz := strings.TrimSpace(r.Header.Get("Authorization"))
		got := strings.TrimSpace(strings.TrimPrefix(authz, "Bearer "))
		if !strings.HasPrefix(authz, "Bearer ") || subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.AdminToken)) != 1 {
			writeErr(w, http.StatusUnauthorized, "unauthorized", "invalid admin token")
			return
		}
		next(w, r)
	}
}

func (s *Server) withCORS(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.applyCORSHeaders(w, r)
		next(w, r)
	}
}

func (s *Server) handleCORSPreflight(w http.ResponseWriter, r *http.Request) {
	s.applyCORSHeaders(w, r)
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) applyCORSHeaders(w http.ResponseWriter, r *http.Request) {
	origin := strings.TrimRight(strings.TrimSpace(r.Header.Get("Origin")), "/")
	if origin != "" && s.originAllowed(origin) {
		w.Header().Set("Access-Control-Allow-Origin", origin)
		w.Header().Set("Vary", "Origin")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
		w.Header().Set("Access-Control-Allow-Headers", "Content-Type, Authorization, X-Studio-Wallet-Key, Last-Event-ID")
		w.Header().Set("Access-Control-Max-Age", "86400")
	}
}

func (s *Server) originAllowed(origin string) bool {
	for _, allowed := range s.cfg.AllowedOrigins {
		if allowed == "*" || strings.EqualFold(allowed, origin) {
			return true
		}
	}
	return false
}

func decodeJSON(r *http.Request, dst any, maxBytes int64) error {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBytes+1))
	if err != nil || int64(len(body)) > maxBytes {
		return errors.New("body too large")
	}
	if len(strings.TrimSpace(string(body))) == 0 {
		return errors.New("empty body")
	}
	return json.Unmarshal(body, dst)
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]any{
			"code":    code,
			"message": msg,
		},
	})
}
