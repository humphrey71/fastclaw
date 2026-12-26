package studio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/config"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/fastclaw"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/store"
)

var (
	ErrTurnAlreadyRunning  = errors.New("a turn is already running for this session")
	ErrWalletBusy          = errors.New("another production turn is already running on this wallet")
	ErrInsufficientCredits = errors.New("insufficient studio credits")
)

var workspacePathRe = regexp.MustCompile(`/workspace/([^\s)"'<>\]` + "`" + `,;]+)`)

type activeRun struct {
	sessionID  string
	walletID   string
	mode       string // "plan" | "execute"
	freePlan   bool
	cancel     context.CancelFunc
	mu         sync.Mutex
	stopReason string // "" | "user_cancel" | "insufficient_credits"
}

func (a *activeRun) setStopReason(r string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stopReason == "" {
		a.stopReason = r
	}
}

func (a *activeRun) getStopReason() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stopReason
}

// Manager orchestrates interactive FastClaw turns, real-time E2B artifact discovery,
// cancellation/resume, SSE fan-out, and usage polling with credit-floor circuit breaking.
type Manager struct {
	cfg     *config.Config
	store   *store.Store
	pricing *pricing.Engine
	fc      *fastclaw.Client
	files   *FileProxy

	mu            sync.Mutex
	activeBySess  map[string]*activeRun
	activeByWlt   map[string]map[string]struct{}
	subs          map[string]map[chan store.SessionEvent]struct{}
	probeInFlight map[string]bool
	probedAt      map[string]time.Time
}

// NewManager creates the studio runtime orchestrator.
func NewManager(cfg *config.Config, st *store.Store, pe *pricing.Engine, fc *fastclaw.Client, fp *FileProxy) *Manager {
	return &Manager{
		cfg:           cfg,
		store:         st,
		pricing:       pe,
		fc:            fc,
		files:         fp,
		activeBySess:  map[string]*activeRun{},
		activeByWlt:   map[string]map[string]struct{}{},
		subs:          map[string]map[chan store.SessionEvent]struct{}{},
		probeInFlight: map[string]bool{},
		probedAt:      map[string]time.Time{},
	}
}

// FileProxy exposes signed artifact and ZIP serving.
func (m *Manager) FileProxy() *FileProxy { return m.files }

// StartTurnRequest describes an incoming turn launch authorized by a GeFeiSites Waffo-sifted prompt ticket.
type StartTurnRequest struct {
	WalletID     string
	SessionID    string
	TicketID     string
	Mode         string // "plan" | "execute" (optional: defaults from ticket.Action)
	ApprovedPlan string
}

// StartTurn consumes a Waffo-approved PromptTicket and launches an asynchronous FastClaw SSE turn.
func (m *Manager) StartTurn(req StartTurnRequest) (*store.Session, error) {
	wallet, err := m.store.GetWallet(req.WalletID)
	if err != nil {
		return nil, err
	}
	sess, err := m.store.GetSession(req.WalletID, req.SessionID)
	if err != nil {
		return nil, err
	}

	ticket, err := m.store.ConsumePromptTicket(req.WalletID, req.TicketID)
	if err != nil {
		return nil, err
	}
	if ticket.SessionID != "" && ticket.SessionID != sess.ID {
		return nil, store.ErrInvalidTicket
	}

	mode := strings.TrimSpace(req.Mode)
	if mode == "" {
		if ticket.Action == "plan" {
			mode = "plan"
		} else {
			mode = "execute"
		}
	}
	if mode != "plan" && mode != "execute" {
		return nil, fmt.Errorf("mode must be plan or execute")
	}

	freePlan := mode == "plan" && ticket.FreePlan && m.pricing.Policy().AllowFreePlanMode
	if !freePlan {
		minStart := m.pricing.MinStartMcredits()
		if wallet.AvailableMcredits() < minStart {
			return nil, fmt.Errorf("%w: need at least %.1f credits (available: %.1f)",
				ErrInsufficientCredits,
				pricing.McreditsToCredits(minStart),
				pricing.McreditsToCredits(wallet.AvailableMcredits()),
			)
		}
	}

	runCtx, cancel := context.WithCancel(context.Background())
	run := &activeRun{
		sessionID: sess.ID,
		walletID:  wallet.ID,
		mode:      mode,
		freePlan:  freePlan,
		cancel:    cancel,
	}

	m.mu.Lock()
	if _, exists := m.activeBySess[sess.ID]; exists {
		m.mu.Unlock()
		cancel()
		return nil, ErrTurnAlreadyRunning
	}
	if m.cfg.MaxConcurrentPerWallet > 0 && len(m.activeByWlt[wallet.ID]) >= m.cfg.MaxConcurrentPerWallet {
		m.mu.Unlock()
		cancel()
		return nil, ErrWalletBusy
	}
	m.activeBySess[sess.ID] = run
	if m.activeByWlt[wallet.ID] == nil {
		m.activeByWlt[wallet.ID] = map[string]struct{}{}
	}
	m.activeByWlt[wallet.ID][sess.ID] = struct{}{}
	m.mu.Unlock()

	newStage := "executing"
	if mode == "plan" {
		newStage = "planning"
	}
	updated, err := m.store.UpdateSession(sess.ID, func(s *store.Session) {
		s.Stage = newStage
		s.ActiveTurnMode = mode
		s.ActiveTurnFreePlan = freePlan
		if s.Title == "" || s.Title == "Untitled Film" {
			s.Title = deriveTitle(ticket.Prompt)
		}
	})
	if err != nil {
		m.clearActive(run)
		cancel()
		return nil, err
	}

	m.emit(sess.ID, "user_message", map[string]any{
		"mode":   mode,
		"action": ticket.Action,
		"prompt": ticket.Prompt,
		"images": ticket.Images,
	}, true)
	m.emit(sess.ID, "turn_started", map[string]any{
		"mode":      mode,
		"stage":     newStage,
		"free_plan": freePlan,
	}, true)

	go m.runFastClawTurn(runCtx, run, updated, wallet, ticket, req.ApprovedPlan)
	return updated, nil
}

// CancelSession interrupts an active turn cleanly (killing the E2B command while keeping workspace files).
func (m *Manager) CancelSession(walletID, sessionID, reason string) bool {
	if reason == "" {
		reason = "user_cancel"
	}
	m.mu.Lock()
	run, ok := m.activeBySess[sessionID]
	if ok && walletID != "" && run.walletID != walletID {
		ok = false
	}
	m.mu.Unlock()
	if !ok {
		return false
	}
	run.setStopReason(reason)
	run.cancel()
	return true
}

// CancelWalletForCredits stops any active paid execution turns on a wallet that dropped below stop floor.
func (m *Manager) CancelWalletForCredits(walletID string) {
	m.mu.Lock()
	var targets []*activeRun
	for sessID := range m.activeByWlt[walletID] {
		if run, ok := m.activeBySess[sessID]; ok && !run.freePlan {
			targets = append(targets, run)
		}
	}
	m.mu.Unlock()

	for _, run := range targets {
		slog.Warn("circuit breaker: pausing active turn due to credit floor",
			"wallet", walletID, "session", run.sessionID)
		run.setStopReason("insufficient_credits")
		run.cancel()
	}
}

// IsRunning reports whether a session currently has an active turn.
func (m *Manager) IsRunning(sessionID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.activeBySess[sessionID]
	return ok
}

// Subscribe registers a live SSE event channel and returns historical events after afterSeq.
func (m *Manager) Subscribe(walletID, sessionID string, afterSeq int64) (backlog []store.SessionEvent, ch chan store.SessionEvent, unsubscribe func(), err error) {
	sess, err := m.store.GetSession(walletID, sessionID)
	if err != nil {
		return nil, nil, nil, err
	}
	ch = make(chan store.SessionEvent, 128)
	m.mu.Lock()
	if m.subs[sessionID] == nil {
		m.subs[sessionID] = map[chan store.SessionEvent]struct{}{}
	}
	m.subs[sessionID][ch] = struct{}{}
	m.mu.Unlock()

	for _, ev := range sess.Events {
		if ev.Seq > afterSeq {
			backlog = append(backlog, ev)
		}
	}
	unsub := func() {
		m.mu.Lock()
		if set, ok := m.subs[sessionID]; ok {
			delete(set, ch)
			if len(set) == 0 {
				delete(m.subs, sessionID)
			}
		}
		m.mu.Unlock()
	}
	return backlog, ch, unsub, nil
}

// FormatArtifactsWithURLs decorates session artifacts with signed playback/download URLs.
func (m *Manager) FormatArtifactsWithURLs(sess *store.Session) []map[string]any {
	if sess == nil || len(sess.Artifacts) == 0 {
		return []map[string]any{}
	}
	arts := make([]*store.Artifact, 0, len(sess.Artifacts))
	for _, a := range sess.Artifacts {
		arts = append(arts, a)
	}
	sort.Slice(arts, func(i, j int) bool {
		if arts[i].IsFinalMP4 != arts[j].IsFinalMP4 {
			return arts[i].IsFinalMP4
		}
		if arts[i].IsFinalZIP != arts[j].IsFinalZIP {
			return arts[i].IsFinalZIP
		}
		return arts[i].Discovered.Before(arts[j].Discovered)
	})
	out := make([]map[string]any, 0, len(arts))
	for _, a := range arts {
		viewURL := m.files.SignFileURL(sess.ID, a.Path, 2*time.Hour)
		out = append(out, map[string]any{
			"path":          a.Path,
			"name":          a.Name,
			"category":      a.Category,
			"content_type":  a.ContentType,
			"size":          a.Size,
			"is_final_mp4":  a.IsFinalMP4,
			"is_final_zip":  a.IsFinalZIP,
			"url":           viewURL,
			"download_url":  viewURL + "&download=1",
			"discovered_at": a.Discovered,
			"updated_at":    a.UpdatedAt,
		})
	}
	return out
}

func (m *Manager) runFastClawTurn(ctx context.Context, run *activeRun, sess *store.Session, wallet *store.Wallet, ticket *store.PromptTicket, approvedPlan string) {
	defer m.clearActive(run)
	defer run.cancel()

	params := map[string]any{
		"studio_workbench": "lemo-opuscar",
		"studio_stage":     run.mode,
	}
	reqModel := ""
	if run.mode == "plan" {
		params["planMode"] = true
		params["studio_plan_guidance"] = "Output a clear, concise numbered film production plan (style, scenes/storyboard beats, duration, audio/narration, deliverables: final MP4 + project ZIP) so the user can review or adjust before sandbox execution."
		if m.cfg.FastClawPlanModel != "" {
			reqModel = m.cfg.FastClawPlanModel
		}
	} else {
		params["studio_artifact_hint"] = "When you save any storyboard frame, preview clip, audio track, final MP4 video, or project ZIP under /workspace, mention its exact /workspace/<path> in your progress update so the studio preview gallery updates in real time. At completion, deliver both the final MP4 and a project ZIP under /workspace."
		if strings.TrimSpace(approvedPlan) != "" {
			params["approved_plan"] = strings.TrimSpace(approvedPlan)
		}
	}

	chatReq := fastclaw.ChatRequest{
		AgentID:    m.cfg.FastClawAgentID,
		Model:      reqModel,
		User:       wallet.FastClawEndUser,
		SessionKey: sess.FastClawSessionKey,
		Stream:     true,
		Messages: []fastclaw.ChatMessage{
			{Role: "user", Content: ticket.Prompt},
		},
		Images: ticket.Images,
		Params: params,
	}

	var textBuf strings.Builder
	unpersistedChars := 0
	var finalTurnID string
	var finalFiles []fastclaw.TurnFile
	var finalUsage *fastclaw.CompletionUsage
	var streamErrObj *fastclaw.APIError

	err := m.fc.StreamChat(ctx, chatReq, func(chunk fastclaw.StreamChunk) error {
		if chunk.TurnID != "" {
			finalTurnID = chunk.TurnID
		}
		if chunk.Error != nil {
			streamErrObj = chunk.Error
		}
		if chunk.Usage != nil {
			finalUsage = chunk.Usage
		}
		if len(chunk.Files) > 0 {
			finalFiles = chunk.Files
		}

		// Tool events
		if chunk.Tool != nil {
			m.emit(sess.ID, "tool", map[string]any{
				"id":        chunk.Tool.ID,
				"name":      chunk.Tool.Name,
				"status":    chunk.Tool.Status,
				"arguments": chunk.Tool.Arguments,
				"result":    chunk.Tool.Result,
				"truncated": chunk.Tool.Truncated,
			}, chunk.Tool.Status == "done")
			unpersistedChars = 0

			// E2B real-time artifact discovery from tool arguments & results.
			if chunk.Tool.Status == "done" {
				for _, cand := range extractCandidatePaths(chunk.Tool.Name, chunk.Tool.Arguments, chunk.Tool.Result) {
					m.probeAndPublishArtifact(sess, wallet, cand, true)
				}
			}
		}

		// Assistant text deltas
		for _, ch := range chunk.Choices {
			if ch.Delta.Content != "" {
				textBuf.WriteString(ch.Delta.Content)
				unpersistedChars += len(ch.Delta.Content)
				persistNow := unpersistedChars >= 4096
				if persistNow {
					unpersistedChars = 0
				}
				m.emit(sess.ID, "text_delta", map[string]any{
					"delta": ch.Delta.Content,
					"mode":  run.mode,
				}, persistNow)

				if strings.Contains(ch.Delta.Content, "/workspace/") || strings.Contains(textBuf.String(), "/workspace/") {
					tail := textBuf.String()
					if len(tail) > 1024 {
						tail = tail[len(tail)-1024:]
					}
					for _, cand := range extractWorkspacePaths(tail) {
						m.probeAndPublishArtifact(sess, wallet, cand, false)
					}
				}
			}
		}
		return nil
	})

	// Record free plan turn_id so delayed usage_events (5s settle window) are never charged.
	if finalTurnID != "" {
		_, _ = m.store.UpdateSession(sess.ID, func(s *store.Session) {
			s.LastTurnID = finalTurnID
			if run.freePlan {
				if s.FreePlanTurns == nil {
					s.FreePlanTurns = map[string]bool{}
				}
				s.FreePlanTurns[finalTurnID] = true
			}
		})
	}

	// Merge authoritative final turn files reported by FastClaw workspace diff.
	if len(finalFiles) > 0 {
		for _, tf := range finalFiles {
			art := buildArtifact(tf.Path, tf.ContentType, tf.Size)
			if art.Path == "" {
				continue
			}
			if changed, uerr := m.store.UpsertArtifact(sess.ID, art); uerr == nil && changed {
				m.emitArtifact(sess.ID, art)
			}
		}
	}

	// Classify terminal outcome: user cancel, credit pause, API error, or normal completion.
	stopReason := run.getStopReason()
	if stopReason != "" || errors.Is(err, context.Canceled) {
		if stopReason == "" {
			stopReason = "user_cancel"
		}
		stage := "paused"
		if stopReason == "insufficient_credits" {
			stage = "paused_credits"
		}
		_, _ = m.store.UpdateSession(sess.ID, func(s *store.Session) {
			s.Stage = stage
			s.ActiveTurnMode = ""
			s.ActiveTurnFreePlan = false
		})
		m.emit(sess.ID, "turn_paused", map[string]any{
			"reason":  stopReason,
			"stage":   stage,
			"turn_id": finalTurnID,
		}, true)
		return
	}

	if err != nil || streamErrObj != nil {
		errCode := "agent_error"
		errMsg := ""
		if streamErrObj != nil {
			if streamErrObj.Code != "" {
				errCode = streamErrObj.Code
			}
			errMsg = streamErrObj.Message
		} else if apiErr, ok := err.(*fastclaw.APIError); ok {
			if apiErr.Code != "" {
				errCode = apiErr.Code
			}
			errMsg = apiErr.Message
		} else {
			errMsg = err.Error()
		}
		stage := "failed"
		if errCode == "payment_required" || strings.Contains(errMsg, "INSUFFICIENT_CREDITS") {
			stage = "paused_credits"
			errCode = "insufficient_credits"
		}
		_, _ = m.store.UpdateSession(sess.ID, func(s *store.Session) {
			s.Stage = stage
			s.ActiveTurnMode = ""
			s.ActiveTurnFreePlan = false
		})
		m.emit(sess.ID, "turn_error", map[string]any{
			"code":    errCode,
			"message": errMsg,
			"stage":   stage,
			"turn_id": finalTurnID,
		}, true)
		return
	}

	// Success.
	finalStage := "completed"
	if run.mode == "plan" {
		finalStage = "plan_ready"
	}
	replyText := strings.TrimSpace(textBuf.String())
	_, _ = m.store.UpdateSession(sess.ID, func(s *store.Session) {
		s.Stage = finalStage
		s.ActiveTurnMode = ""
		s.ActiveTurnFreePlan = false
		if run.mode == "plan" && replyText != "" {
			s.LastPlanText = replyText
		}
	})

	finishData := map[string]any{
		"mode":       run.mode,
		"stage":      finalStage,
		"turn_id":    finalTurnID,
		"bundle_url": m.files.SignBundleURL(sess.ID, 2*time.Hour),
	}
	if finalUsage != nil {
		finishData["turn_usage"] = finalUsage
	}
	m.emit(sess.ID, "turn_finished", finishData, true)
}

func (m *Manager) clearActive(run *activeRun) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if cur, ok := m.activeBySess[run.sessionID]; ok && cur == run {
		delete(m.activeBySess, run.sessionID)
	}
	if set, ok := m.activeByWlt[run.walletID]; ok {
		delete(set, run.sessionID)
		if len(set) == 0 {
			delete(m.activeByWlt, run.walletID)
		}
	}
}

func (m *Manager) probeAndPublishArtifact(sess *store.Session, wallet *store.Wallet, relPath string, force bool) {
	clean := cleanRelPath(relPath)
	if clean == "" {
		return
	}
	probeKey := sess.ID + "|" + clean
	now := time.Now()
	m.mu.Lock()
	if m.probeInFlight[probeKey] {
		m.mu.Unlock()
		return
	}
	if !force {
		if last, ok := m.probedAt[probeKey]; ok && now.Sub(last) < 8*time.Second {
			m.mu.Unlock()
			return
		}
	}
	m.probeInFlight[probeKey] = true
	m.probedAt[probeKey] = now
	m.mu.Unlock()

	go func() {
		defer func() {
			m.mu.Lock()
			delete(m.probeInFlight, probeKey)
			m.mu.Unlock()
		}()
		ct, size, _, ok := m.fc.ProbeSessionFile(context.Background(), m.cfg.FastClawAgentID, sess.FastClawSessionKey, wallet.FastClawEndUser, clean)
		if !ok {
			return
		}
		art := buildArtifact(clean, ct, size)
		if changed, err := m.store.UpsertArtifact(sess.ID, art); err == nil && changed {
			m.emitArtifact(sess.ID, art)
		}
	}()
}

func (m *Manager) emitArtifact(sessionID string, art store.Artifact) {
	viewURL := m.files.SignFileURL(sessionID, art.Path, 2*time.Hour)
	m.emit(sessionID, "artifact", map[string]any{
		"path":         art.Path,
		"name":         art.Name,
		"category":     art.Category,
		"content_type": art.ContentType,
		"size":         art.Size,
		"is_final_mp4": art.IsFinalMP4,
		"is_final_zip": art.IsFinalZIP,
		"url":          viewURL,
		"download_url": viewURL + "&download=1",
		"bundle_url":   m.files.SignBundleURL(sessionID, 2*time.Hour),
	}, true)
}

func (m *Manager) emit(sessionID, evType string, data map[string]any, persistNow bool) {
	ev, err := m.store.AppendSessionEvent(sessionID, evType, data, persistNow)
	if err != nil {
		return
	}
	m.mu.Lock()
	subs := make([]chan store.SessionEvent, 0, len(m.subs[sessionID]))
	for ch := range m.subs[sessionID] {
		subs = append(subs, ch)
	}
	m.mu.Unlock()
	for _, ch := range subs {
		select {
		case ch <- ev:
		default:
			// Slow browser client drops frames safely; it can catch up via after_seq.
		}
	}
}

// RunUsagePoller continuously pulls FastClaw /v1/usage/events, debits wallets, emits live billing events,
// and triggers circuit-breaker pauses if any running wallet hits the safety reserve floor.
func (m *Manager) RunUsagePoller(ctx context.Context) {
	ticker := time.NewTicker(m.cfg.UsagePollInterval)
	defer ticker.Stop()

	for {
		m.pollUsageOnce(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (m *Manager) pollUsageOnce(ctx context.Context) {
	for {
		cursor := m.store.UsageCursor()
		pctx, cancel := context.WithTimeout(ctx, 15*time.Second)
		page, err := m.fc.ListUsageEvents(pctx, cursor, 500)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				slog.Warn("usage events poll failed", "cursor", cursor, "error", err)
			}
			return
		}
		if len(page.Events) == 0 && page.NextAfter <= cursor {
			return
		}
		results, err := m.store.ApplyUsageEvents(page.Events, page.NextAfter, m.pricing)
		if err != nil {
			slog.Error("apply usage events failed", "error", err)
			return
		}

		stopFloor := m.pricing.StopFloorMcredits()
		notifiedWallets := map[string]bool{}
		for _, res := range results {
			if res.Duplicate || res.SessionID == "" {
				continue
			}
			sess, err := m.store.GetSession(res.WalletID, res.SessionID)
			if err != nil {
				continue
			}
			m.emit(res.SessionID, "billing", map[string]any{
				"item":              res.LineItem,
				"session_usage":     sess.Usage,
				"available_credits": pricing.McreditsToCredits(res.AvailableMcredits),
				"stop_floor":        pricing.McreditsToCredits(stopFloor),
			}, false)

			if res.WalletID != "" && res.AvailableMcredits <= stopFloor && !notifiedWallets[res.WalletID] {
				notifiedWallets[res.WalletID] = true
				m.CancelWalletForCredits(res.WalletID)
			}
		}

		if !page.HasMore {
			return
		}
	}
}

func extractCandidatePaths(toolName, argsJSON, resultText string) []string {
	seen := map[string]bool{}
	var out []string
	add := func(raw string) {
		p := cleanRelPath(raw)
		if p == "" || seen[p] {
			return
		}
		seen[p] = true
		out = append(out, p)
	}
	if toolName == "write_file" || toolName == "apply_patch" {
		var obj map[string]any
		if json.Unmarshal([]byte(argsJSON), &obj) == nil {
			if p, _ := obj["path"].(string); p != "" {
				add(p)
			}
		}
	}
	var resObj map[string]any
	if json.Unmarshal([]byte(resultText), &resObj) == nil {
		for _, key := range []string{"images", "videos", "files"} {
			if arr, ok := resObj[key].([]any); ok {
				for _, item := range arr {
					if s, ok := item.(string); ok {
						add(s)
					}
				}
			}
		}
	}
	for _, p := range extractWorkspacePaths(resultText) {
		add(p)
	}
	for _, p := range extractWorkspacePaths(argsJSON) {
		add(p)
	}
	return out
}

func extractWorkspacePaths(text string) []string {
	matches := workspacePathRe.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		return nil
	}
	out := make([]string, 0, len(matches))
	for _, m := range matches {
		raw := strings.TrimRight(m[1], ".,;:!?")
		if unesc, err := url.PathUnescape(raw); err == nil {
			raw = unesc
		}
		if p := cleanRelPath(raw); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func buildArtifact(rawPath, contentType string, size int64) store.Artifact {
	clean := cleanRelPath(rawPath)
	if clean == "" {
		return store.Artifact{}
	}
	ext := strings.ToLower(path.Ext(clean))
	if contentType == "" || contentType == "application/octet-stream" {
		if guess := mime.TypeByExtension(ext); guess != "" {
			contentType = guess
		}
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	cat := classifyArtifact(ext, contentType)
	lower := strings.ToLower(clean)
	isFinalMP4 := ext == ".mp4" && (strings.Contains(lower, "final") || strings.Contains(lower, "output") || strings.Contains(lower, "film") || strings.Contains(lower, "render") || !strings.Contains(lower, "/"))
	isFinalZIP := ext == ".zip"
	return store.Artifact{
		Path:        clean,
		Name:        path.Base(clean),
		Category:    cat,
		ContentType: contentType,
		Size:        size,
		IsFinalMP4:  isFinalMP4,
		IsFinalZIP:  isFinalZIP,
	}
}

func classifyArtifact(ext, contentType string) string {
	switch {
	case strings.HasPrefix(contentType, "image/"), ext == ".png", ext == ".jpg", ext == ".jpeg", ext == ".webp", ext == ".gif", ext == ".svg":
		return "image"
	case strings.HasPrefix(contentType, "video/"), ext == ".mp4", ext == ".webm", ext == ".mov":
		return "video"
	case strings.HasPrefix(contentType, "audio/"), ext == ".mp3", ext == ".wav", ext == ".ogg", ext == ".m4a":
		return "audio"
	case ext == ".zip", ext == ".tar", ext == ".gz", ext == ".tgz":
		return "archive"
	case ext == ".py", ext == ".js", ext == ".ts", ext == ".html", ext == ".css", ext == ".json", ext == ".md", ext == ".srt", ext == ".vtt":
		return "script"
	default:
		return "file"
	}
}

func deriveTitle(prompt string) string {
	s := strings.Join(strings.Fields(strings.TrimSpace(prompt)), " ")
	runes := []rune(s)
	if len(runes) > 48 {
		return string(runes[:48]) + "…"
	}
	if len(runes) == 0 {
		return "Untitled Film"
	}
	return s
}
