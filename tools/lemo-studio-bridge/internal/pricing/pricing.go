package pricing

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"strings"
	"sync"
	"time"
)

// McreditsPerCredit defines internal accounting precision: 1 credit = 1000 mcredits.
const McreditsPerCredit int64 = 1000

// TokenRate defines USD cost per 1M tokens for each token class.
type TokenRate struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cache_read"`
	CacheWrite float64 `json:"cache_write"`
}

// CostUSD computes upstream USD cost for disjoint token counts.
func (r TokenRate) CostUSD(in, out, cacheRead, cacheCreate int64) float64 {
	cr := r.CacheRead
	if cr == 0 {
		cr = r.Input
	}
	cw := r.CacheWrite
	if cw == 0 {
		cw = r.Input
	}
	return (float64(in)*r.Input +
		float64(out)*r.Output +
		float64(cacheRead)*cr +
		float64(cacheCreate)*cw) / 1e6
}

// ToolRates holds optional upstream USD unit rates for non-LLM usage events.
type ToolRates struct {
	ImageDefault        float64            `json:"image_default"`
	VideoPerSecDefault  float64            `json:"video_per_sec_default"`
	VideoDefaultSec     float64            `json:"video_default_sec"`
	TTSPer1KChars       float64            `json:"tts_per_1k_chars"`
	SandboxPerSecE2B    float64            `json:"sandbox_per_sec_e2b"`
	SandboxPerSecDocker float64            `json:"sandbox_per_sec_docker"`
	SandboxExecOnly     bool               `json:"sandbox_exec_only"`
	SandboxAuthCapSec   float64            `json:"sandbox_auth_cap_sec"`
	SearchPerCall       float64            `json:"search_per_call"`
	FetchPerCall        float64            `json:"fetch_per_call"`
	SkillDefault        float64            `json:"skill_default"`
	SkillOverrides      map[string]float64 `json:"skill_overrides"`
	ImageModelOverrides map[string]float64 `json:"image_model_overrides"`
	VideoModelOverrides map[string]float64 `json:"video_model_overrides"`
}

// Policy configures credit conversion and guard rails.
type Policy struct {
	CreditUSDValue     float64              `json:"credit_usd_value"`
	Markup             float64              `json:"markup"`
	LLMBillingMode     string               `json:"llm_billing_mode"` // "token_rates_or_cost_usd" | "token_rates_only"
	BillTools          bool                 `json:"bill_tools"`
	MinStartCredits    float64              `json:"min_start_credits"`
	StopFloorCredits   float64              `json:"stop_floor_credits"`
	FreePlanDailyLimit int                  `json:"free_plan_daily_limit"`
	AllowFreePlanMode  bool                 `json:"allow_free_plan_mode"`
	TokenRates         map[string]TokenRate `json:"token_rates_usd_per_1m"`
	ToolRates          ToolRates            `json:"tool_rates_usd"`
}

// DefaultPolicy returns the initial Token-first billing policy with full tool telemetry.
func DefaultPolicy() Policy {
	return Policy{
		CreditUSDValue:     0.10,
		Markup:             2.0,
		LLMBillingMode:     "token_rates_or_cost_usd",
		BillTools:          false, // Measure real consumption first; charge strictly by actual tokens unless enabled.
		MinStartCredits:    5.0,
		StopFloorCredits:   1.5,
		FreePlanDailyLimit: 15,
		AllowFreePlanMode:  true,
		TokenRates: map[string]TokenRate{
			"default":             {Input: 3.0, Output: 15.0, CacheRead: 0.3, CacheWrite: 3.75},
			"claude-opus-4-5":     {Input: 5.0, Output: 25.0, CacheRead: 0.5, CacheWrite: 6.25},
			"claude-opus-4-1":     {Input: 15.0, Output: 75.0, CacheRead: 1.5, CacheWrite: 18.75},
			"claude-sonnet-4-5":   {Input: 3.0, Output: 15.0, CacheRead: 0.3, CacheWrite: 3.75},
			"claude-sonnet-4":     {Input: 3.0, Output: 15.0, CacheRead: 0.3, CacheWrite: 3.75},
			"claude-haiku-4-5":    {Input: 1.0, Output: 5.0, CacheRead: 0.1, CacheWrite: 1.25},
			"gpt-5":               {Input: 1.25, Output: 10.0, CacheRead: 0.125, CacheWrite: 1.25},
			"gpt-5-mini":          {Input: 0.25, Output: 2.0, CacheRead: 0.025, CacheWrite: 0.25},
			"gpt-4o":              {Input: 2.5, Output: 10.0, CacheRead: 1.25, CacheWrite: 2.5},
			"deepseek-v4-1-flash": {Input: 0.3, Output: 1.2, CacheRead: 0.03, CacheWrite: 0.3},
		},
		ToolRates: ToolRates{
			ImageDefault:        0.04,
			VideoPerSecDefault:  0.05,
			VideoDefaultSec:     5,
			TTSPer1KChars:       0.03,
			SandboxPerSecE2B:    0.001,
			SandboxPerSecDocker: 0.0005,
			SandboxExecOnly:     true,
			SandboxAuthCapSec:   120,
			SearchPerCall:       0.005,
			FetchPerCall:        0.005,
			SkillDefault:        0.05,
			SkillOverrides:      map[string]float64{},
			ImageModelOverrides: map[string]float64{},
			VideoModelOverrides: map[string]float64{},
		},
	}
}

// UsageEvent mirrors FastClaw's GET /v1/usage/events row.
type UsageEvent struct {
	ID                  int64          `json:"id"`
	CreatedAt           time.Time      `json:"created_at"`
	Kind                string         `json:"kind"`
	Provider            string         `json:"provider"`
	Model               string         `json:"model"`
	InputTokens         int64          `json:"input_tokens"`
	OutputTokens        int64          `json:"output_tokens"`
	CacheReadTokens     int64          `json:"cache_read_tokens"`
	CacheCreationTokens int64          `json:"cache_creation_tokens"`
	Units               float64        `json:"units"`
	Unit                string         `json:"unit"`
	CostUSD             *float64       `json:"cost_usd"`
	Detail              map[string]any `json:"detail"`
	EndUser             string         `json:"end_user"`
	AgentID             string         `json:"agent_id"`
	SessionKey          string         `json:"session_key"`
	Channel             string         `json:"channel"`
	TurnID              string         `json:"turn_id"`
}

// PriceResult records both observed upstream USD cost and actual billed mcredits.
type PriceResult struct {
	ObservedUSD    float64 `json:"observed_usd"`
	BilledUSD      float64 `json:"billed_usd"`
	BilledMcredits int64   `json:"billed_mcredits"`
	Source         string  `json:"source"` // "fastclaw_cost_usd" | "token_rate" | "tool_rate" | "observed_only" | "free_plan"
}

// Engine prices FastClaw usage events and pre-tool authorization estimates.
// When backed by a file, it hot-reloads whenever the file mtime advances.
type Engine struct {
	mu       sync.RWMutex
	filePath string
	lastMod  time.Time
	lastChk  time.Time
	policy   Policy
}

// NewEngine loads policy from filePath (or falls back to DefaultPolicy if empty).
func NewEngine(filePath string) (*Engine, error) {
	e := &Engine{
		filePath: filePath,
		policy:   DefaultPolicy(),
	}
	if filePath != "" {
		if err := e.reloadLocked(true); err != nil {
			return nil, err
		}
	}
	return e, nil
}

// Policy returns a copy of the active pricing policy, hot-reloading at most once per 5s.
func (e *Engine) Policy() Policy {
	e.maybeReload()
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.policy
}

func (e *Engine) maybeReload() {
	if e.filePath == "" {
		return
	}
	e.mu.RLock()
	tooSoon := time.Since(e.lastChk) < 5*time.Second
	e.mu.RUnlock()
	if tooSoon {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if time.Since(e.lastChk) < 5*time.Second {
		return
	}
	e.lastChk = time.Now()
	if err := e.reloadLocked(false); err != nil {
		slog.Warn("pricing reload failed; keeping previous policy", "file", e.filePath, "error", err)
	}
}

func (e *Engine) reloadLocked(force bool) error {
	info, err := os.Stat(e.filePath)
	if err != nil {
		return fmt.Errorf("stat pricing file %s: %w", e.filePath, err)
	}
	if !force && !info.ModTime().After(e.lastMod) {
		return nil
	}
	raw, err := os.ReadFile(e.filePath)
	if err != nil {
		return fmt.Errorf("read pricing file %s: %w", e.filePath, err)
	}
	p := DefaultPolicy()
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Errorf("parse pricing file %s: %w", e.filePath, err)
	}
	normalizePolicy(&p)
	e.policy = p
	e.lastMod = info.ModTime()
	e.lastChk = time.Now()
	slog.Info("pricing policy loaded",
		"file", e.filePath,
		"credit_usd_value", p.CreditUSDValue,
		"markup", p.Markup,
		"llm_billing_mode", p.LLMBillingMode,
		"bill_tools", p.BillTools,
	)
	return nil
}

func normalizePolicy(p *Policy) {
	if p.CreditUSDValue <= 0 {
		p.CreditUSDValue = 0.10
	}
	if p.Markup <= 0 {
		p.Markup = 2.0
	}
	if p.LLMBillingMode != "token_rates_only" {
		p.LLMBillingMode = "token_rates_or_cost_usd"
	}
	if p.MinStartCredits < 0 {
		p.MinStartCredits = 0
	}
	if p.StopFloorCredits < 0 {
		p.StopFloorCredits = 0
	}
	if p.TokenRates == nil {
		p.TokenRates = DefaultPolicy().TokenRates
	}
	if _, ok := p.TokenRates["default"]; !ok {
		p.TokenRates["default"] = TokenRate{Input: 3.0, Output: 15.0, CacheRead: 0.3, CacheWrite: 3.75}
	}
	if p.ToolRates.VideoDefaultSec <= 0 {
		p.ToolRates.VideoDefaultSec = 5
	}
	if p.ToolRates.SandboxAuthCapSec <= 0 {
		p.ToolRates.SandboxAuthCapSec = 120
	}
}

// CreditsToMcredits converts credit float to rounded integer mcredits.
func CreditsToMcredits(credits float64) int64 {
	if credits <= 0 {
		return 0
	}
	return int64(math.Round(credits * float64(McreditsPerCredit)))
}

// McreditsToCredits formats integer mcredits as a float rounded to 3 decimal places.
func McreditsToCredits(mc int64) float64 {
	return math.Round(float64(mc)) / float64(McreditsPerCredit)
}

// USDToMcredits converts upstream USD cost to billed mcredits under the policy.
func (p Policy) USDToMcredits(upstreamUSD float64) int64 {
	if upstreamUSD <= 0 {
		return 0
	}
	credits := (upstreamUSD * p.Markup) / p.CreditUSDValue
	mc := int64(math.Ceil(credits * float64(McreditsPerCredit)))
	if mc < 1 {
		mc = 1
	}
	return mc
}

// MinStartMcredits returns the minimum wallet balance needed to start an execute turn.
func (e *Engine) MinStartMcredits() int64 {
	return CreditsToMcredits(e.Policy().MinStartCredits)
}

// StopFloorMcredits returns the reserve floor below which active turns are paused.
func (e *Engine) StopFloorMcredits() int64 {
	return CreditsToMcredits(e.Policy().StopFloorCredits)
}

// PriceEvent computes observed upstream USD and billed mcredits for a FastClaw usage event.
// When freePlan is true (a Plan Mode turn covered by free daily quota), observed cost is
// still tracked for telemetry, while billed mcredits is 0.
func (e *Engine) PriceEvent(ev UsageEvent, freePlan bool) PriceResult {
	p := e.Policy()

	switch ev.Kind {
	case "llm":
		if ev.Detail != nil {
			if byok, _ := ev.Detail["byok"].(bool); byok {
				return PriceResult{Source: "byok_zero"}
			}
		}
		var upstreamUSD float64
		source := "token_rate"
		if p.LLMBillingMode != "token_rates_only" && ev.CostUSD != nil && *ev.CostUSD >= 0 {
			upstreamUSD = *ev.CostUSD
			source = "fastclaw_cost_usd"
		} else {
			rate := lookupTokenRate(p.TokenRates, ev.Model)
			upstreamUSD = rate.CostUSD(ev.InputTokens, ev.OutputTokens, ev.CacheReadTokens, ev.CacheCreationTokens)
		}
		if freePlan {
			return PriceResult{
				ObservedUSD:    roundUSD(upstreamUSD),
				BilledUSD:      0,
				BilledMcredits: 0,
				Source:         "free_plan",
			}
		}
		return PriceResult{
			ObservedUSD:    roundUSD(upstreamUSD),
			BilledUSD:      roundUSD(upstreamUSD * p.Markup),
			BilledMcredits: p.USDToMcredits(upstreamUSD),
			Source:         source,
		}

	default:
		observedUSD := estimateToolEventUSD(p.ToolRates, ev)
		if freePlan {
			return PriceResult{
				ObservedUSD:    roundUSD(observedUSD),
				BilledUSD:      0,
				BilledMcredits: 0,
				Source:         "free_plan",
			}
		}
		if !p.BillTools {
			return PriceResult{
				ObservedUSD:    roundUSD(observedUSD),
				BilledUSD:      0,
				BilledMcredits: 0,
				Source:         "observed_only",
			}
		}
		return PriceResult{
			ObservedUSD:    roundUSD(observedUSD),
			BilledUSD:      roundUSD(observedUSD * p.Markup),
			BilledMcredits: p.USDToMcredits(observedUSD),
			Source:         "tool_rate",
		}
	}
}

// EstimateHookMcredits returns the estimated mcredits for a pre-tool billing hook request.
// When BillTools is false, it returns 0 (only the stop floor guard applies).
func (e *Engine) EstimateHookMcredits(kind, provider, model string, units float64) int64 {
	p := e.Policy()
	if !p.BillTools {
		return 0
	}
	if units <= 0 {
		units = 1
	}
	var usd float64
	switch kind {
	case "image":
		usd = units * lookupMapRate(p.ToolRates.ImageModelOverrides, model, p.ToolRates.ImageDefault)
	case "video":
		perSec := lookupMapRate(p.ToolRates.VideoModelOverrides, model, p.ToolRates.VideoPerSecDefault)
		usd = units * perSec * p.ToolRates.VideoDefaultSec
	case "tts":
		usd = (units / 1000.0) * p.ToolRates.TTSPer1KChars
	case "sandbox":
		capped := units
		if capped > p.ToolRates.SandboxAuthCapSec {
			capped = p.ToolRates.SandboxAuthCapSec
		}
		usd = capped * sandboxRate(p.ToolRates, provider)
	case "skill":
		usd = units * lookupMapRate(p.ToolRates.SkillOverrides, provider, p.ToolRates.SkillDefault)
	default:
		return 0
	}
	return p.USDToMcredits(usd)
}

func estimateToolEventUSD(tr ToolRates, ev UsageEvent) float64 {
	units := ev.Units
	if units <= 0 {
		units = 1
	}
	switch ev.Kind {
	case "image":
		return units * lookupMapRate(tr.ImageModelOverrides, ev.Model, tr.ImageDefault)
	case "video":
		dur := tr.VideoDefaultSec
		if ev.Detail != nil {
			switch d := ev.Detail["duration"].(type) {
			case float64:
				if d > 0 {
					dur = d
				}
			case int:
				if d > 0 {
					dur = float64(d)
				}
			}
		}
		perSec := lookupMapRate(tr.VideoModelOverrides, ev.Model, tr.VideoPerSecDefault)
		return units * perSec * dur
	case "tts":
		return (units / 1000.0) * tr.TTSPer1KChars
	case "sandbox":
		if tr.SandboxExecOnly && ev.Detail != nil {
			if op, _ := ev.Detail["op"].(string); op != "" && op != "exec" {
				return 0
			}
		}
		return units * sandboxRate(tr, ev.Provider)
	case "search":
		return units * tr.SearchPerCall
	case "fetch":
		return units * tr.FetchPerCall
	case "skill":
		return units * lookupMapRate(tr.SkillOverrides, ev.Provider, tr.SkillDefault)
	default:
		return 0
	}
}

func sandboxRate(tr ToolRates, provider string) float64 {
	if strings.EqualFold(strings.TrimSpace(provider), "docker") {
		return tr.SandboxPerSecDocker
	}
	return tr.SandboxPerSecE2B
}

func lookupTokenRate(rates map[string]TokenRate, model string) TokenRate {
	id := normalizeModelKey(model)
	if r, ok := rates[id]; ok {
		return r
	}
	// Try matching prefix for dated model snapshots (e.g. claude-sonnet-4-5-20250929).
	for k, r := range rates {
		if k == "default" {
			continue
		}
		nk := normalizeModelKey(k)
		if id == nk || strings.HasPrefix(id, nk+"-") {
			return r
		}
	}
	if def, ok := rates["default"]; ok {
		return def
	}
	return TokenRate{Input: 3.0, Output: 15.0, CacheRead: 0.3, CacheWrite: 3.75}
}

func lookupMapRate(overrides map[string]float64, key string, fallback float64) float64 {
	if len(overrides) == 0 {
		return fallback
	}
	k := normalizeModelKey(key)
	for rawKey, v := range overrides {
		if normalizeModelKey(rawKey) == k && v >= 0 {
			return v
		}
	}
	return fallback
}

func normalizeModelKey(model string) string {
	id := strings.ToLower(strings.TrimSpace(model))
	if i := strings.LastIndex(id, "/"); i >= 0 {
		id = id[i+1:]
	}
	return strings.ReplaceAll(id, ".", "-")
}

func roundUSD(v float64) float64 {
	return math.Round(v*1e6) / 1e6
}
