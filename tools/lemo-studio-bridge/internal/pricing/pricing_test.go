package pricing

import (
	"math"
	"os"
	"path/filepath"
	"testing"
)

func TestPriceEventTokenFirstAndObservedTools(t *testing.T) {
	eng, err := NewEngine("")
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	// 1. LLM event with FastClaw cost_usd present.
	cost := 0.50
	res := eng.PriceEvent(UsageEvent{
		Kind:         "llm",
		Model:        "anthropic/claude-sonnet-4-5",
		InputTokens:  100000,
		OutputTokens: 10000,
		CostUSD:      &cost,
	}, false)
	// $0.50 * 2.0 / $0.10 = 10.0 credits = 10000 mcredits.
	if res.Source != "fastclaw_cost_usd" {
		t.Fatalf("got source %q, want fastclaw_cost_usd", res.Source)
	}
	if res.BilledMcredits != 10000 {
		t.Fatalf("got %d mcredits, want 10000", res.BilledMcredits)
	}

	// 2. LLM event with nil cost_usd falls back to token rate table.
	resNil := eng.PriceEvent(UsageEvent{
		Kind:                "llm",
		Model:               "claude-sonnet-4-5-20250929",
		InputTokens:         1_000_000, // $3.00
		OutputTokens:        0,
		CacheReadTokens:     1_000_000, // $0.30
		CacheCreationTokens: 0,
		CostUSD:             nil,
	}, false)
	if resNil.Source != "token_rate" {
		t.Fatalf("got source %q, want token_rate", resNil.Source)
	}
	if math.Abs(resNil.ObservedUSD-3.30) > 1e-6 {
		t.Fatalf("got observed USD %v, want 3.30", resNil.ObservedUSD)
	}
	// $3.30 * 2.0 / $0.10 = 66 credits = 66000 mcredits.
	if resNil.BilledMcredits != 66000 {
		t.Fatalf("got %d mcredits, want 66000", resNil.BilledMcredits)
	}

	// 3. Free Plan Mode records observed USD but charges 0 mcredits.
	resFree := eng.PriceEvent(UsageEvent{
		Kind:    "llm",
		Model:   "claude-sonnet-4-5",
		CostUSD: &cost,
	}, true)
	if resFree.BilledMcredits != 0 || resFree.Source != "free_plan" || resFree.ObservedUSD != 0.50 {
		t.Fatalf("unexpected free plan result: %+v", resFree)
	}

	// 4. Default policy has bill_tools=false: E2B sandbox & video are observed for telemetry, billed 0.
	resE2B := eng.PriceEvent(UsageEvent{
		Kind:     "sandbox",
		Provider: "e2b",
		Units:    120,
		Unit:     "second",
		Detail:   map[string]any{"op": "exec"},
	}, false)
	if resE2B.BilledMcredits != 0 || resE2B.Source != "observed_only" || math.Abs(resE2B.ObservedUSD-0.12) > 1e-6 {
		t.Fatalf("unexpected e2b observed result: %+v", resE2B)
	}
}

func TestPricingFileBillToolsEnabled(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "pricing.json")
	raw := `{
		"credit_usd_value": 0.10,
		"markup": 2.0,
		"bill_tools": true,
		"tool_rates_usd": {
			"video_per_sec_default": 0.05,
			"video_default_sec": 5,
			"sandbox_per_sec_e2b": 0.001,
			"sandbox_exec_only": true,
			"sandbox_auth_cap_sec": 60
		}
	}`
	if err := os.WriteFile(fp, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	eng, err := NewEngine(fp)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	res := eng.PriceEvent(UsageEvent{
		Kind:     "video",
		Provider: "grouter",
		Model:    "veo",
		Units:    1,
		Detail:   map[string]any{"duration": float64(5)},
	}, false)
	// $0.25 * 2.0 / $0.10 = 5.0 credits = 5000 mcredits.
	if res.BilledMcredits != 5000 {
		t.Fatalf("got %d mcredits, want 5000", res.BilledMcredits)
	}
	// Pre-tool hook sandbox timeout 600s is capped at 60s -> $0.06 * 2.0 / $0.10 = 1200 mcredits.
	est := eng.EstimateHookMcredits("sandbox", "e2b", "", 600)
	if est != 1200 {
		t.Fatalf("got hook estimate %d, want 1200", est)
	}
}
