package store

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
)

var (
	ErrNotFound         = errors.New("not found")
	ErrUnauthorized     = errors.New("unauthorized")
	ErrInvalidTicket    = errors.New("invalid or expired prompt ticket")
	ErrAlreadyClaimed   = errors.New("fuel already claimed")
	ErrInvalidClaimCode = errors.New("invalid claim code")
	ErrConflict         = errors.New("conflict")
)

// Wallet stores one member's bridge fuel balance and cumulative telemetry.
// Keyed by unguessable WalletID + KeyHash (never trusts raw GeFeiSites member_id).
type Wallet struct {
	ID              string         `json:"id"`
	KeyHash         string         `json:"key_hash"`
	FastClawEndUser string         `json:"fastclaw_end_user"`
	CreditedMcred   int64          `json:"credited_mcredits"`
	SpentMcred      int64          `json:"spent_mcredits"`
	FreePlanDate    string         `json:"free_plan_date"`
	FreePlanUsed    int            `json:"free_plan_used"`
	CreatedAt       time.Time      `json:"created_at"`
	UpdatedAt       time.Time      `json:"updated_at"`
	Usage           UsageAggregate `json:"usage"`
}

// AvailableMcredits returns remaining spendable mcredits (clamped >= 0).
func (w *Wallet) AvailableMcredits() int64 {
	rem := w.CreditedMcred - w.SpentMcred
	if rem < 0 {
		return 0
	}
	return rem
}

// UsageAggregate tracks real token & tool usage for billing tuning and UI telemetry.
type UsageAggregate struct {
	LLMCalls            int64            `json:"llm_calls"`
	InputTokens         int64            `json:"input_tokens"`
	OutputTokens        int64            `json:"output_tokens"`
	CacheReadTokens     int64            `json:"cache_read_tokens"`
	CacheCreationTokens int64            `json:"cache_creation_tokens"`
	ObservedUSD         float64          `json:"observed_usd"`
	BilledUSD           float64          `json:"billed_usd"`
	BilledMcredits      int64            `json:"billed_mcredits"`
	ImageCount          float64          `json:"image_count"`
	VideoCount          float64          `json:"video_count"`
	TTSChars            float64          `json:"tts_chars"`
	SandboxSeconds      float64          `json:"sandbox_seconds"`
	SearchCalls         float64          `json:"search_calls"`
	FetchCalls          float64          `json:"fetch_calls"`
	SkillRuns           float64          `json:"skill_runs"`
	ByModel             map[string]int64 `json:"by_model_tokens,omitempty"`
}

func (u *UsageAggregate) add(ev pricing.UsageEvent, pr pricing.PriceResult) {
	u.ObservedUSD += pr.ObservedUSD
	u.BilledUSD += pr.BilledUSD
	u.BilledMcredits += pr.BilledMcredits
	switch ev.Kind {
	case "llm":
		u.LLMCalls++
		u.InputTokens += ev.InputTokens
		u.OutputTokens += ev.OutputTokens
		u.CacheReadTokens += ev.CacheReadTokens
		u.CacheCreationTokens += ev.CacheCreationTokens
		if u.ByModel == nil {
			u.ByModel = map[string]int64{}
		}
		m := ev.Model
		if m == "" {
			m = "unknown"
		}
		u.ByModel[m] += ev.InputTokens + ev.OutputTokens + ev.CacheReadTokens + ev.CacheCreationTokens
	case "image":
		u.ImageCount += ev.Units
	case "video":
		u.VideoCount += ev.Units
	case "tts":
		u.TTSChars += ev.Units
	case "sandbox":
		u.SandboxSeconds += ev.Units
	case "search":
		u.SearchCalls += ev.Units
	case "fetch":
		u.FetchCalls += ev.Units
	case "skill":
		u.SkillRuns += ev.Units
	}
}

// FuelOrder represents a 2PC credit transfer from GeFeiSites studio-fuel.
type FuelOrder struct {
	ID             string    `json:"id"`
	IdempotencyKey string    `json:"idempotency_key,omitempty"`
	WalletID       string    `json:"wallet_id"`
	Credits        int64     `json:"credits"`
	Mcredits       int64     `json:"mcredits"`
	ClaimCodeHash  string    `json:"claim_code_hash"`
	Status         string    `json:"status"` // "pending" | "claimed" | "expired"
	CreatedAt      time.Time `json:"created_at"`
	ClaimedAt      time.Time `json:"claimed_at,omitempty"`
}

// PromptTicket holds a Waffo Prompt Sift-approved prompt from GeFeiSites studio-gate.
type PromptTicket struct {
	ID        string    `json:"id"`
	WalletID  string    `json:"wallet_id"`
	SessionID string    `json:"session_id,omitempty"`
	Action    string    `json:"action"` // "plan" | "execute" | "resume"
	Prompt    string    `json:"prompt"`
	Images    []string  `json:"images,omitempty"`
	FreePlan  bool      `json:"free_plan"`
	Used      bool      `json:"used"`
	CreatedAt time.Time `json:"created_at"`
	ExpiresAt time.Time `json:"expires_at"`
}

// Artifact describes one intermediate or final deliverable inside a session's workspace.
type Artifact struct {
	Path        string    `json:"path"`
	Name        string    `json:"name"`
	Category    string    `json:"category"` // "image" | "video" | "audio" | "archive" | "script" | "file"
	ContentType string    `json:"content_type"`
	Size        int64     `json:"size"`
	IsFinalMP4  bool      `json:"is_final_mp4,omitempty"`
	IsFinalZIP  bool      `json:"is_final_zip,omitempty"`
	Discovered  time.Time `json:"discovered_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// SessionEvent is one replayable SSE event persisted for disconnect/refresh recovery.
type SessionEvent struct {
	Seq       int64          `json:"seq"`
	Type      string         `json:"type"` // "user_message" | "turn_started" | "text_delta" | "tool" | "artifact" | "billing" | "turn_finished" | "turn_paused" | "turn_error" | "status"
	Timestamp time.Time      `json:"ts"`
	Data      map[string]any `json:"data,omitempty"`
}

// UsageLineItem is one itemized debit/observation row visible to the user & admin.
type UsageLineItem struct {
	EventID             int64     `json:"event_id"`
	TurnID              string    `json:"turn_id,omitempty"`
	Kind                string    `json:"kind"`
	Provider            string    `json:"provider,omitempty"`
	Model               string    `json:"model,omitempty"`
	InputTokens         int64     `json:"input_tokens,omitempty"`
	OutputTokens        int64     `json:"output_tokens,omitempty"`
	CacheReadTokens     int64     `json:"cache_read_tokens,omitempty"`
	CacheCreationTokens int64     `json:"cache_creation_tokens,omitempty"`
	Units               float64   `json:"units,omitempty"`
	Unit                string    `json:"unit,omitempty"`
	ObservedUSD         float64   `json:"observed_usd"`
	BilledMcredits      int64     `json:"billed_mcredits"`
	Source              string    `json:"source"`
	CreatedAt           time.Time `json:"created_at"`
}

// Session represents one interactive video production project.
type Session struct {
	ID                 string               `json:"id"`
	WalletID           string               `json:"wallet_id"`
	Title              string               `json:"title"`
	FastClawSessionKey string               `json:"fastclaw_session_key"`
	Stage              string               `json:"stage"` // "idle" | "planning" | "plan_ready" | "executing" | "paused" | "paused_credits" | "completed" | "failed"
	LastPlanText       string               `json:"last_plan_text,omitempty"`
	ActiveTurnMode     string               `json:"active_turn_mode,omitempty"` // "plan" | "execute" | ""
	ActiveTurnFreePlan bool                 `json:"active_turn_free_plan,omitempty"`
	LastTurnID         string               `json:"last_turn_id,omitempty"`
	FreePlanTurns      map[string]bool      `json:"free_plan_turns,omitempty"` // turn_id -> true
	NextSeq            int64                `json:"next_seq"`
	Events             []SessionEvent       `json:"events,omitempty"`
	Artifacts          map[string]*Artifact `json:"artifacts,omitempty"`
	Usage              UsageAggregate       `json:"usage"`
	UsageItems         []UsageLineItem      `json:"usage_items,omitempty"`
	CreatedAt          time.Time            `json:"created_at"`
	UpdatedAt          time.Time            `json:"updated_at"`
}

// LedgerEntry is appended to ledger.jsonl for immutable auditability.
type LedgerEntry struct {
	Time     time.Time      `json:"ts"`
	Type     string         `json:"type"`
	WalletID string         `json:"wallet_id,omitempty"`
	Session  string         `json:"session_id,omitempty"`
	EventID  int64          `json:"event_id,omitempty"`
	DeltaMC  int64          `json:"delta_mcredits,omitempty"`
	Detail   map[string]any `json:"detail,omitempty"`
}

type snapshot struct {
	Version             int                      `json:"version"`
	UsageCursor         int64                    `json:"usage_cursor"`
	SeenUsageEventIDs   []int64                  `json:"seen_usage_event_ids,omitempty"`
	Wallets             map[string]*Wallet       `json:"wallets"`
	FuelOrders          map[string]*FuelOrder    `json:"fuel_orders"`
	FuelByIdempotency   map[string]string        `json:"fuel_by_idempotency,omitempty"`
	PromptTickets       map[string]*PromptTicket `json:"prompt_tickets"`
	Sessions            map[string]*Session      `json:"sessions"`
	SessionByFastClawID map[string]string        `json:"session_by_fastclaw_key,omitempty"`
	WalletByEndUser     map[string]string        `json:"wallet_by_end_user,omitempty"`
	GlobalUsage         UsageAggregate           `json:"global_usage"`
}

const (
	maxSessionEvents   = 4000
	maxUsageItems      = 500
	maxSeenEventWindow = 20000
)

// Store provides crash-safe atomic JSON snapshot + append-only JSONL ledger persistence.
type Store struct {
	mu           sync.RWMutex
	dir          string
	statePath    string
	ledgerPath   string
	snap         snapshot
	seenEventSet map[int64]struct{}
}

// Open loads or initializes persistent state in dir.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir %s: %w", dir, err)
	}
	s := &Store{
		dir:        dir,
		statePath:  filepath.Join(dir, "state.json"),
		ledgerPath: filepath.Join(dir, "ledger.jsonl"),
		snap: snapshot{
			Version:             1,
			Wallets:             map[string]*Wallet{},
			FuelOrders:          map[string]*FuelOrder{},
			FuelByIdempotency:   map[string]string{},
			PromptTickets:       map[string]*PromptTicket{},
			Sessions:            map[string]*Session{},
			SessionByFastClawID: map[string]string{},
			WalletByEndUser:     map[string]string{},
		},
		seenEventSet: map[int64]struct{}{},
	}
	raw, err := os.ReadFile(s.statePath)
	if err != nil {
		if os.IsNotExist(err) {
			return s, nil
		}
		return nil, fmt.Errorf("read state %s: %w", s.statePath, err)
	}
	if err := json.Unmarshal(raw, &s.snap); err != nil {
		return nil, fmt.Errorf("decode state %s: %w", s.statePath, err)
	}
	s.ensureMapsLocked()
	for _, id := range s.snap.SeenUsageEventIDs {
		s.seenEventSet[id] = struct{}{}
	}
	// Any session stuck in "executing" or "planning" across a process restart becomes paused cleanly.
	recovered := false
	for _, sess := range s.snap.Sessions {
		if sess.Stage == "executing" || sess.Stage == "planning" {
			sess.Stage = "paused"
			sess.ActiveTurnMode = ""
			sess.ActiveTurnFreePlan = false
			sess.UpdatedAt = time.Now().UTC()
			recovered = true
		}
	}
	if recovered {
		_ = s.persistLocked()
	}
	return s, nil
}

func (s *Store) ensureMapsLocked() {
	if s.snap.Wallets == nil {
		s.snap.Wallets = map[string]*Wallet{}
	}
	if s.snap.FuelOrders == nil {
		s.snap.FuelOrders = map[string]*FuelOrder{}
	}
	if s.snap.FuelByIdempotency == nil {
		s.snap.FuelByIdempotency = map[string]string{}
	}
	if s.snap.PromptTickets == nil {
		s.snap.PromptTickets = map[string]*PromptTicket{}
	}
	if s.snap.Sessions == nil {
		s.snap.Sessions = map[string]*Session{}
	}
	if s.snap.SessionByFastClawID == nil {
		s.snap.SessionByFastClawID = map[string]string{}
	}
	if s.snap.WalletByEndUser == nil {
		s.snap.WalletByEndUser = map[string]string{}
	}
}

func (s *Store) persistLocked() error {
	data, err := json.MarshalIndent(&s.snap, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.statePath + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, s.statePath)
}

func (s *Store) appendLedgerLocked(entry LedgerEntry) {
	if entry.Time.IsZero() {
		entry.Time = time.Now().UTC()
	}
	line, err := json.Marshal(entry)
	if err != nil {
		return
	}
	f, err := os.OpenFile(s.ledgerPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	_, _ = f.Write(append(line, '\n'))
}

// CreateWallet mints a new unguessable wallet_id and 256-bit wallet_key.
func (s *Store) CreateWallet(endUserPrefix string) (wallet *Wallet, rawKey string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	id := "w_" + randomHex(12)
	rawKey = "wlt_" + randomHex(24)
	now := time.Now().UTC()
	w := &Wallet{
		ID:              id,
		KeyHash:         sha256Hex(rawKey),
		FastClawEndUser: endUserPrefix + id,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	s.snap.Wallets[id] = w
	s.snap.WalletByEndUser[w.FastClawEndUser] = id
	s.appendLedgerLocked(LedgerEntry{Type: "wallet_created", WalletID: id})
	if err := s.persistLocked(); err != nil {
		return nil, "", err
	}
	return cloneWallet(w), rawKey, nil
}

// AuthWallet verifies rawKey and returns the owning Wallet.
func (s *Store) AuthWallet(rawKey string) (*Wallet, error) {
	if rawKey == "" {
		return nil, ErrUnauthorized
	}
	wantHash := sha256Hex(rawKey)
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, w := range s.snap.Wallets {
		if subtle.ConstantTimeCompare([]byte(w.KeyHash), []byte(wantHash)) == 1 {
			return cloneWallet(w), nil
		}
	}
	return nil, ErrUnauthorized
}

// GetWallet returns a snapshot of a wallet by ID.
func (s *Store) GetWallet(walletID string) (*Wallet, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	w, ok := s.snap.Wallets[walletID]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneWallet(w), nil
}

// GetWalletByEndUser resolves a FastClaw X-Fastclaw-End-User value to its Wallet.
func (s *Store) GetWalletByEndUser(endUser string) (*Wallet, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.snap.WalletByEndUser[endUser]
	if !ok {
		return nil, ErrNotFound
	}
	w, ok := s.snap.Wallets[id]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneWallet(w), nil
}

// CreatePendingFuel creates a 2PC pending fuel order and returns the one-time claim code.
// Idempotent on idempotencyKey when non-empty.
func (s *Store) CreatePendingFuel(walletID string, credits int64, idempotencyKey string) (*FuelOrder, string, error) {
	if credits <= 0 {
		return nil, "", fmt.Errorf("credits must be positive")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.snap.Wallets[walletID]; !ok {
		return nil, "", ErrNotFound
	}
	if idempotencyKey != "" {
		if existingID, ok := s.snap.FuelByIdempotency[idempotencyKey]; ok {
			if existing, ok := s.snap.FuelOrders[existingID]; ok {
				if existing.WalletID != walletID {
					return nil, "", ErrConflict
				}
				// Re-issue a fresh claim code only if still pending so a retried GeFeiSites call succeeds.
				if existing.Status == "pending" {
					code := "clm_" + randomHex(20)
					existing.ClaimCodeHash = sha256Hex(code)
					_ = s.persistLocked()
					cp := *existing
					return &cp, code, nil
				}
				cp := *existing
				return &cp, "", nil
			}
		}
	}
	code := "clm_" + randomHex(20)
	order := &FuelOrder{
		ID:             "fuel_" + randomHex(12),
		IdempotencyKey: idempotencyKey,
		WalletID:       walletID,
		Credits:        credits,
		Mcredits:       credits * pricing.McreditsPerCredit,
		ClaimCodeHash:  sha256Hex(code),
		Status:         "pending",
		CreatedAt:      time.Now().UTC(),
	}
	s.snap.FuelOrders[order.ID] = order
	if idempotencyKey != "" {
		s.snap.FuelByIdempotency[idempotencyKey] = order.ID
	}
	s.appendLedgerLocked(LedgerEntry{
		Type:     "fuel_pending",
		WalletID: walletID,
		Detail:   map[string]any{"fuel_id": order.ID, "credits": credits, "idempotency_key": idempotencyKey},
	})
	if err := s.persistLocked(); err != nil {
		return nil, "", err
	}
	cp := *order
	return &cp, code, nil
}

// ClaimFuel finalizes a 2PC fuel order and credits the wallet atomically.
func (s *Store) ClaimFuel(walletID, fuelID, claimCode string) (*Wallet, *FuelOrder, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.snap.Wallets[walletID]
	if !ok {
		return nil, nil, false, ErrNotFound
	}
	order, ok := s.snap.FuelOrders[fuelID]
	if !ok || order.WalletID != walletID {
		return nil, nil, false, ErrNotFound
	}
	if order.Status == "claimed" {
		cp := *order
		return cloneWallet(w), &cp, true, nil
	}
	if order.Status != "pending" {
		return nil, nil, false, ErrInvalidClaimCode
	}
	if subtle.ConstantTimeCompare([]byte(order.ClaimCodeHash), []byte(sha256Hex(claimCode))) != 1 {
		return nil, nil, false, ErrInvalidClaimCode
	}
	now := time.Now().UTC()
	order.Status = "claimed"
	order.ClaimedAt = now
	w.CreditedMcred += order.Mcredits
	w.UpdatedAt = now
	s.appendLedgerLocked(LedgerEntry{
		Type:     "fuel_claimed",
		WalletID: walletID,
		DeltaMC:  order.Mcredits,
		Detail:   map[string]any{"fuel_id": order.ID, "credits": order.Credits},
	})
	if err := s.persistLocked(); err != nil {
		return nil, nil, false, err
	}
	cp := *order
	return cloneWallet(w), &cp, false, nil
}

// AdminGrant adds credits directly to a wallet (for operator testing before public pricing tuning).
func (s *Store) AdminGrant(walletID string, credits float64, reason string) (*Wallet, error) {
	mc := pricing.CreditsToMcredits(credits)
	if mc <= 0 {
		return nil, fmt.Errorf("credits must be positive")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.snap.Wallets[walletID]
	if !ok {
		return nil, ErrNotFound
	}
	w.CreditedMcred += mc
	w.UpdatedAt = time.Now().UTC()
	s.appendLedgerLocked(LedgerEntry{
		Type:     "admin_grant",
		WalletID: walletID,
		DeltaMC:  mc,
		Detail:   map[string]any{"credits": credits, "reason": reason},
	})
	if err := s.persistLocked(); err != nil {
		return nil, err
	}
	return cloneWallet(w), nil
}

// IssuePromptTicket stores a Waffo-approved prompt for single-use execution.
func (s *Store) IssuePromptTicket(walletID, sessionID, action, prompt string, images []string, freePlanAllowed bool, freePlanDailyLimit int) (*PromptTicket, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	w, ok := s.snap.Wallets[walletID]
	if !ok {
		return nil, 0, ErrNotFound
	}
	now := time.Now().UTC()
	today := now.Format("2006-01-02")
	if w.FreePlanDate != today {
		w.FreePlanDate = today
		w.FreePlanUsed = 0
	}
	isFreePlan := false
	if action == "plan" && freePlanAllowed && w.FreePlanUsed < freePlanDailyLimit {
		isFreePlan = true
		w.FreePlanUsed++
	}
	freeLeft := freePlanDailyLimit - w.FreePlanUsed
	if freeLeft < 0 {
		freeLeft = 0
	}
	t := &PromptTicket{
		ID:        "pt_" + randomHex(16),
		WalletID:  walletID,
		SessionID: sessionID,
		Action:    action,
		Prompt:    prompt,
		Images:    append([]string(nil), images...),
		FreePlan:  isFreePlan,
		CreatedAt: now,
		ExpiresAt: now.Add(15 * time.Minute),
	}
	s.snap.PromptTickets[t.ID] = t
	s.pruneExpiredTicketsLocked(now)
	if err := s.persistLocked(); err != nil {
		return nil, 0, err
	}
	cp := *t
	return &cp, freeLeft, nil
}

// ConsumePromptTicket validates and marks a prompt ticket as consumed.
func (s *Store) ConsumePromptTicket(walletID, ticketID string) (*PromptTicket, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.snap.PromptTickets[ticketID]
	if !ok || t.WalletID != walletID || t.Used || time.Now().UTC().After(t.ExpiresAt) {
		return nil, ErrInvalidTicket
	}
	t.Used = true
	if err := s.persistLocked(); err != nil {
		return nil, err
	}
	cp := *t
	return &cp, nil
}

func (s *Store) pruneExpiredTicketsLocked(now time.Time) {
	for id, t := range s.snap.PromptTickets {
		if t.Used || now.After(t.ExpiresAt.Add(time.Hour)) {
			delete(s.snap.PromptTickets, id)
		}
	}
}

// CreateSession creates a new interactive video production session for a wallet.
func (s *Store) CreateSession(walletID, title, sessionKeyPrefix string) (*Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.snap.Wallets[walletID]; !ok {
		return nil, ErrNotFound
	}
	id := "s_" + randomHex(10)
	if title == "" {
		title = "Untitled Film"
	}
	now := time.Now().UTC()
	sess := &Session{
		ID:                 id,
		WalletID:           walletID,
		Title:              title,
		FastClawSessionKey: sessionKeyPrefix + id,
		Stage:              "idle",
		FreePlanTurns:      map[string]bool{},
		Artifacts:          map[string]*Artifact{},
		CreatedAt:          now,
		UpdatedAt:          now,
	}
	s.snap.Sessions[id] = sess
	s.snap.SessionByFastClawID[sess.FastClawSessionKey] = id
	if err := s.persistLocked(); err != nil {
		return nil, err
	}
	return cloneSession(sess), nil
}

// GetSession returns a cloned Session owned by walletID.
func (s *Store) GetSession(walletID, sessionID string) (*Session, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sess, ok := s.snap.Sessions[sessionID]
	if !ok || (walletID != "" && sess.WalletID != walletID) {
		return nil, ErrNotFound
	}
	return cloneSession(sess), nil
}

// GetSessionByFastClawKey looks up a session by X-Fastclaw-Session-Key.
func (s *Store) GetSessionByFastClawKey(fcKey string) (*Session, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.snap.SessionByFastClawID[fcKey]
	if !ok {
		return nil, ErrNotFound
	}
	sess, ok := s.snap.Sessions[id]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneSession(sess), nil
}

// ListSessions returns all sessions owned by walletID, newest updated first.
func (s *Store) ListSessions(walletID string) []*Session {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*Session
	for _, sess := range s.snap.Sessions {
		if sess.WalletID == walletID {
			out = append(out, cloneSessionSummary(sess))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].UpdatedAt.After(out[j].UpdatedAt)
	})
	return out
}

// UpdateSession applies a mutation function to a session and persists atomically.
func (s *Store) UpdateSession(sessionID string, fn func(*Session)) (*Session, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.snap.Sessions[sessionID]
	if !ok {
		return nil, ErrNotFound
	}
	fn(sess)
	sess.UpdatedAt = time.Now().UTC()
	if err := s.persistLocked(); err != nil {
		return nil, err
	}
	return cloneSession(sess), nil
}

// AppendSessionEvent records one replayable event and persists when persistNow is true.
func (s *Store) AppendSessionEvent(sessionID, evType string, data map[string]any, persistNow bool) (SessionEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.snap.Sessions[sessionID]
	if !ok {
		return SessionEvent{}, ErrNotFound
	}
	sess.NextSeq++
	ev := SessionEvent{
		Seq:       sess.NextSeq,
		Type:      evType,
		Timestamp: time.Now().UTC(),
		Data:      data,
	}
	sess.Events = append(sess.Events, ev)
	if len(sess.Events) > maxSessionEvents {
		sess.Events = sess.Events[len(sess.Events)-maxSessionEvents:]
	}
	sess.UpdatedAt = ev.Timestamp
	if persistNow {
		if err := s.persistLocked(); err != nil {
			return ev, err
		}
	}
	return ev, nil
}

// UpsertArtifact adds or updates a discovered artifact on a session. Returns true if new or changed.
func (s *Store) UpsertArtifact(sessionID string, art Artifact) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.snap.Sessions[sessionID]
	if !ok {
		return false, ErrNotFound
	}
	if sess.Artifacts == nil {
		sess.Artifacts = map[string]*Artifact{}
	}
	prev, existed := sess.Artifacts[art.Path]
	if existed && prev.Size == art.Size && prev.ContentType == art.ContentType {
		return false, nil
	}
	now := time.Now().UTC()
	if existed {
		art.Discovered = prev.Discovered
	} else {
		art.Discovered = now
	}
	art.UpdatedAt = now
	cp := art
	sess.Artifacts[art.Path] = &cp
	sess.UpdatedAt = now
	if err := s.persistLocked(); err != nil {
		return false, err
	}
	return true, nil
}

// UsageCursor returns the last persisted FastClaw usage_events ID cursor.
func (s *Store) UsageCursor() int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snap.UsageCursor
}

// AppliedUsageResult reports the effect of applying a single FastClaw usage event.
type AppliedUsageResult struct {
	Duplicate         bool
	WalletID          string
	SessionID         string
	AvailableMcredits int64
	Price             pricing.PriceResult
	LineItem          UsageLineItem
}

// ApplyUsageEvents atomically records a batch of FastClaw usage events and advances cursor.
func (s *Store) ApplyUsageEvents(events []pricing.UsageEvent, nextCursor int64, pe *pricing.Engine) ([]AppliedUsageResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	results := make([]AppliedUsageResult, 0, len(events))
	dirty := false
	for _, ev := range events {
		if _, dup := s.seenEventSet[ev.ID]; dup {
			results = append(results, AppliedUsageResult{Duplicate: true})
			continue
		}
		s.seenEventSet[ev.ID] = struct{}{}
		s.snap.SeenUsageEventIDs = append(s.snap.SeenUsageEventIDs, ev.ID)
		if len(s.snap.SeenUsageEventIDs) > maxSeenEventWindow {
			drop := s.snap.SeenUsageEventIDs[0]
			s.snap.SeenUsageEventIDs = s.snap.SeenUsageEventIDs[1:]
			delete(s.seenEventSet, drop)
		}
		dirty = true

		walletID := s.snap.WalletByEndUser[ev.EndUser]
		sessionID := s.snap.SessionByFastClawID[ev.SessionKey]
		var sess *Session
		if sessionID != "" {
			sess = s.snap.Sessions[sessionID]
			if walletID == "" && sess != nil {
				walletID = sess.WalletID
			}
		}

		// Ignore usage events belonging to unrelated FastClaw end users / console chats.
		if walletID == "" && sess == nil {
			continue
		}

		isFreePlan := false
		if sess != nil {
			if ev.TurnID != "" && sess.FreePlanTurns[ev.TurnID] {
				isFreePlan = true
			} else if ev.TurnID == "" && sess.ActiveTurnMode == "plan" && sess.ActiveTurnFreePlan {
				isFreePlan = true
			} else if sess.ActiveTurnMode == "plan" && sess.ActiveTurnFreePlan && (sess.LastTurnID == "" || sess.LastTurnID == ev.TurnID) {
				isFreePlan = true
			}
		}

		pr := pe.PriceEvent(ev, isFreePlan)
		s.snap.GlobalUsage.add(ev, pr)

		item := UsageLineItem{
			EventID:             ev.ID,
			TurnID:              ev.TurnID,
			Kind:                ev.Kind,
			Provider:            ev.Provider,
			Model:               ev.Model,
			InputTokens:         ev.InputTokens,
			OutputTokens:        ev.OutputTokens,
			CacheReadTokens:     ev.CacheReadTokens,
			CacheCreationTokens: ev.CacheCreationTokens,
			Units:               ev.Units,
			Unit:                ev.Unit,
			ObservedUSD:         pr.ObservedUSD,
			BilledMcredits:      pr.BilledMcredits,
			Source:              pr.Source,
			CreatedAt:           ev.CreatedAt,
		}

		var avail int64
		if w, ok := s.snap.Wallets[walletID]; ok {
			w.SpentMcred += pr.BilledMcredits
			w.Usage.add(ev, pr)
			w.UpdatedAt = time.Now().UTC()
			avail = w.AvailableMcredits()
		}
		if sess != nil {
			sess.Usage.add(ev, pr)
			sess.UsageItems = append(sess.UsageItems, item)
			if len(sess.UsageItems) > maxUsageItems {
				sess.UsageItems = sess.UsageItems[len(sess.UsageItems)-maxUsageItems:]
			}
			sess.UpdatedAt = time.Now().UTC()
		}

		entryType := "usage_observed"
		if pr.BilledMcredits > 0 {
			entryType = "usage_debit"
		}
		s.appendLedgerLocked(LedgerEntry{
			Type:     entryType,
			WalletID: walletID,
			Session:  sessionID,
			EventID:  ev.ID,
			DeltaMC:  -pr.BilledMcredits,
			Detail: map[string]any{
				"kind":                  ev.Kind,
				"provider":              ev.Provider,
				"model":                 ev.Model,
				"input_tokens":          ev.InputTokens,
				"output_tokens":         ev.OutputTokens,
				"cache_read_tokens":     ev.CacheReadTokens,
				"cache_creation_tokens": ev.CacheCreationTokens,
				"units":                 ev.Units,
				"unit":                  ev.Unit,
				"observed_usd":          pr.ObservedUSD,
				"source":                pr.Source,
				"turn_id":               ev.TurnID,
			},
		})
		results = append(results, AppliedUsageResult{
			WalletID:          walletID,
			SessionID:         sessionID,
			AvailableMcredits: avail,
			Price:             pr,
			LineItem:          item,
		})
	}

	if nextCursor > s.snap.UsageCursor {
		s.snap.UsageCursor = nextCursor
		dirty = true
	}
	if dirty {
		if err := s.persistLocked(); err != nil {
			return results, err
		}
	}
	return results, nil
}

// AdminUsageSummary returns global & per-session telemetry so the operator can inspect real token costs.
type AdminUsageSummary struct {
	UsageCursor   int64             `json:"usage_cursor"`
	WalletCount   int               `json:"wallet_count"`
	SessionCount  int               `json:"session_count"`
	GlobalUsage   UsageAggregate    `json:"global_usage"`
	RecentSession []SessionCostItem `json:"recent_sessions"`
}

type SessionCostItem struct {
	SessionID   string         `json:"session_id"`
	WalletID    string         `json:"wallet_id"`
	Title       string         `json:"title"`
	Stage       string         `json:"stage"`
	Artifacts   int            `json:"artifacts"`
	Usage       UsageAggregate `json:"usage"`
	UpdatedAt   time.Time      `json:"updated_at"`
}

func (s *Store) AdminSummary(limit int) AdminUsageSummary {
	if limit <= 0 {
		limit = 50
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	items := make([]SessionCostItem, 0, len(s.snap.Sessions))
	for _, sess := range s.snap.Sessions {
		items = append(items, SessionCostItem{
			SessionID: sess.ID,
			WalletID:  sess.WalletID,
			Title:     sess.Title,
			Stage:     sess.Stage,
			Artifacts: len(sess.Artifacts),
			Usage:     cloneUsage(sess.Usage),
			UpdatedAt: sess.UpdatedAt,
		})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].UpdatedAt.After(items[j].UpdatedAt)
	})
	if len(items) > limit {
		items = items[:limit]
	}
	return AdminUsageSummary{
		UsageCursor:   s.snap.UsageCursor,
		WalletCount:   len(s.snap.Wallets),
		SessionCount:  len(s.snap.Sessions),
		GlobalUsage:   cloneUsage(s.snap.GlobalUsage),
		RecentSession: items,
	}
}

func cloneWallet(w *Wallet) *Wallet {
	cp := *w
	cp.Usage = cloneUsage(w.Usage)
	return &cp
}

func cloneUsage(u UsageAggregate) UsageAggregate {
	cp := u
	if u.ByModel != nil {
		cp.ByModel = make(map[string]int64, len(u.ByModel))
		for k, v := range u.ByModel {
			cp.ByModel[k] = v
		}
	}
	return cp
}

func cloneSession(s *Session) *Session {
	cp := *s
	cp.Usage = cloneUsage(s.Usage)
	if s.FreePlanTurns != nil {
		cp.FreePlanTurns = make(map[string]bool, len(s.FreePlanTurns))
		for k, v := range s.FreePlanTurns {
			cp.FreePlanTurns[k] = v
		}
	}
	if s.Events != nil {
		cp.Events = append([]SessionEvent(nil), s.Events...)
	}
	if s.UsageItems != nil {
		cp.UsageItems = append([]UsageLineItem(nil), s.UsageItems...)
	}
	if s.Artifacts != nil {
		cp.Artifacts = make(map[string]*Artifact, len(s.Artifacts))
		for k, v := range s.Artifacts {
			ac := *v
			cp.Artifacts[k] = &ac
		}
	}
	return &cp
}

func cloneSessionSummary(s *Session) *Session {
	cp := *s
	cp.Usage = cloneUsage(s.Usage)
	cp.Events = nil
	cp.UsageItems = nil
	if s.Artifacts != nil {
		cp.Artifacts = make(map[string]*Artifact, len(s.Artifacts))
		for k, v := range s.Artifacts {
			ac := *v
			cp.Artifacts[k] = &ac
		}
	}
	return &cp
}

func randomHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

func sha256Hex(v string) string {
	sum := sha256.Sum256([]byte(v))
	return hex.EncodeToString(sum[:])
}
