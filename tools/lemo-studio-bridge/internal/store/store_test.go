package store

import (
	"testing"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
)

func TestWallet2PCFuelAndUsageIdempotency(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	pe, err := pricing.NewEngine("")
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}

	w, rawKey, err := st.CreateWallet("lemo:")
	if err != nil {
		t.Fatalf("CreateWallet: %v", err)
	}
	if authed, err := st.AuthWallet(rawKey); err != nil || authed.ID != w.ID {
		t.Fatalf("AuthWallet failed: %v", err)
	}
	if _, err := st.AuthWallet("wlt_wrong"); err == nil {
		t.Fatal("expected unauthorized for wrong key")
	}

	// 2PC fuel: pending does not credit until claimed with matching claim code.
	order, code, err := st.CreatePendingFuel(w.ID, 30, "idem-1")
	if err != nil {
		t.Fatalf("CreatePendingFuel: %v", err)
	}
	wBefore, _ := st.GetWallet(w.ID)
	if wBefore.AvailableMcredits() != 0 {
		t.Fatalf("pending fuel credited prematurely: %d", wBefore.AvailableMcredits())
	}
	if _, _, _, err := st.ClaimFuel(w.ID, order.ID, "wrong-code"); err == nil {
		t.Fatal("expected wrong claim code to fail")
	}
	wAfter, _, already, err := st.ClaimFuel(w.ID, order.ID, code)
	if err != nil || already {
		t.Fatalf("ClaimFuel failed: err=%v already=%v", err, already)
	}
	if wAfter.AvailableMcredits() != 30000 {
		t.Fatalf("got %d mcredits, want 30000", wAfter.AvailableMcredits())
	}
	// Re-claiming is idempotent and does not double-credit.
	wAgain, _, already, err := st.ClaimFuel(w.ID, order.ID, code)
	if err != nil || !already || wAgain.AvailableMcredits() != 30000 {
		t.Fatalf("idempotent claim failed: err=%v already=%v mc=%d", err, already, wAgain.AvailableMcredits())
	}

	// Usage application + deduplication across restarts.
	sess, err := st.CreateSession(w.ID, "Demo", "lemo:")
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	cost := 0.25 // 5000 mcredits at 2x markup
	events := []pricing.UsageEvent{
		{
			ID:           101,
			Kind:         "llm",
			Model:        "claude-sonnet-4-5",
			InputTokens:  50000,
			OutputTokens: 2000,
			CostUSD:      &cost,
			EndUser:      w.FastClawEndUser,
			SessionKey:   sess.FastClawSessionKey,
			TurnID:       "trn_1",
		},
	}
	res1, err := st.ApplyUsageEvents(events, 101, pe)
	if err != nil || len(res1) != 1 || res1[0].Duplicate {
		t.Fatalf("first ApplyUsageEvents: %+v err=%v", res1, err)
	}
	if res1[0].AvailableMcredits != 25000 {
		t.Fatalf("got avail %d, want 25000", res1[0].AvailableMcredits)
	}

	// Re-open from disk and replay same event ID -> must dedupe.
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if st2.UsageCursor() != 101 {
		t.Fatalf("cursor not persisted: %d", st2.UsageCursor())
	}
	res2, err := st2.ApplyUsageEvents(events, 101, pe)
	if err != nil || len(res2) != 1 || !res2[0].Duplicate {
		t.Fatalf("expected duplicate on replay: %+v err=%v", res2, err)
	}
	wReopen, _ := st2.GetWallet(w.ID)
	if wReopen.AvailableMcredits() != 25000 {
		t.Fatalf("balance drifted after replay: %d", wReopen.AvailableMcredits())
	}
}
