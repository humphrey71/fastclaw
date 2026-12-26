package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/billinghook"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/config"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/customai"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/fastclaw"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/store"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/studio"
)

func TestEndToEndPlanFuelExecuteArtifactAndBundle(t *testing.T) {
	// Mock FastClaw server simulating /v1/chat/completions (SSE), workspace file download, and usage events.
	var lastPlanMode bool
	fcSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/chat/completions":
			var body struct {
				Params map[string]any `json:"params"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			lastPlanMode, _ = body.Params["planMode"].(bool)

			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			fl, _ := w.(http.Flusher)
			if lastPlanMode {
				fmt.Fprint(w, `data: {"id":"c1","model":"claude-sonnet-4-5","choices":[{"index":0,"delta":{"content":"1. Style: dark-keynote\n2. Render 30s MP4 + ZIP"}}]}`+"\n\n")
				fmt.Fprint(w, `data: {"id":"c1","model":"claude-sonnet-4-5","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"turn_id":"trn_plan_1"}`+"\n\n")
			} else {
				fmt.Fprint(w, `data: {"id":"c2","model":"claude-sonnet-4-5","choices":[{"index":0,"delta":{}}],"tool":{"id":"t1","name":"exec","status":"done","result":"Saved /workspace/frames/shot1.png and /workspace/final.mp4"}}`+"\n\n")
				fmt.Fprint(w, `data: {"id":"c2","model":"claude-sonnet-4-5","choices":[{"index":0,"delta":{"content":"Done! Rendered /workspace/final.mp4"}}],"finish_reason":"stop","files":[{"name":"final.mp4","path":"final.mp4","size":8,"content_type":"video/mp4","url":"http://mock/final.mp4"}],"turn_id":"trn_exec_1"}`+"\n\n")
			}
			fmt.Fprint(w, "data: [DONE]\n\n")
			if fl != nil {
				fl.Flush()
			}
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/files/"):
			if strings.HasSuffix(r.URL.Path, "final.mp4") {
				w.Header().Set("Content-Type", "video/mp4")
				_, _ = w.Write([]byte("MP4BYTES"))
				return
			}
			if strings.HasSuffix(r.URL.Path, "shot1.png") {
				w.Header().Set("Content-Type", "image/png")
				_, _ = w.Write([]byte("PNGBYTES"))
				return
			}
			http.NotFound(w, r)
		default:
			http.NotFound(w, r)
		}
	}))
	defer fcSrv.Close()

	dataDir := t.TempDir()
	cfg := &config.Config{
		PublicURL:              "https://studio-api.lemoopuscar.com",
		AllowedOrigins:         []string{"https://lemoopuscar.com"},
		DataDir:                dataDir,
		FastClawBaseURL:        fcSrv.URL,
		FastClawAPIKey:         "fc_test_key",
		FastClawAgentID:        "agt_demo",
		CustomAIKey:            "custom_secret_key_for_test_1234567890",
		BillingHookSecret:      "hook_secret_key_for_test_123456789012",
		FileSigningSecret:      "file_signing_secret_1234567890",
		AdminToken:             "admin_secret_123",
		EndUserPrefix:          "lemo:",
		SessionKeyPrefix:       "lemo:",
		MaxConcurrentPerWallet: 1,
		UsagePollInterval:      time.Second,
		FileCacheMaxBytes:      64 << 20,
	}
	st, err := store.Open(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	pe, err := pricing.NewEngine("")
	if err != nil {
		t.Fatal(err)
	}
	fc := fastclaw.NewClient(cfg.FastClawBaseURL, cfg.FastClawAPIKey)
	fp, err := studio.NewFileProxy(cfg.FileSigningSecret, cfg.PublicURL, dataDir, cfg.FileCacheMaxBytes, cfg.FastClawAgentID, fc)
	if err != nil {
		t.Fatal(err)
	}
	mgr := studio.NewManager(cfg, st, pe, fc, fp)
	srv := NewServer(cfg, st, pe, mgr, customai.NewHandler(cfg, st, pe), billinghook.NewHandler(cfg.BillingHookSecret, cfg.EndUserPrefix, st, pe))

	// Step 1: GeFeiSites studio-gate init mints wallet_id + wallet_key.
	initReq := httptest.NewRequest(http.MethodPost, "/v1/inferences", bytes.NewBufferString(`{
		"endpoint": "studio-gate",
		"input": {"action": "init", "prompt": "init studio"}
	}`))
	initReq.Header.Set("Authorization", "Bearer "+cfg.CustomAIKey)
	initRR := httptest.NewRecorder()
	srv.ServeHTTP(initRR, initReq)
	if initRR.Code != http.StatusOK {
		t.Fatalf("gate init failed: %d %s", initRR.Code, initRR.Body.String())
	}
	var initResp struct {
		Result struct {
			WalletID  string `json:"wallet_id"`
			WalletKey string `json:"wallet_key"`
		} `json:"result"`
	}
	if err := json.Unmarshal(initRR.Body.Bytes(), &initResp); err != nil {
		t.Fatal(err)
	}
	if initResp.Result.WalletID == "" || initResp.Result.WalletKey == "" {
		t.Fatalf("missing wallet credentials: %+v", initResp)
	}

	// Step 2: Create studio session.
	csReq := httptest.NewRequest(http.MethodPost, "/studio/api/sessions", bytes.NewBufferString(`{"title":"Launch Film"}`))
	csReq.Header.Set("X-Studio-Wallet-Key", initResp.Result.WalletKey)
	csRR := httptest.NewRecorder()
	srv.ServeHTTP(csRR, csReq)
	if csRR.Code != http.StatusCreated {
		t.Fatalf("create session: %d %s", csRR.Code, csRR.Body.String())
	}
	var csResp struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
	}
	_ = json.Unmarshal(csRR.Body.Bytes(), &csResp)
	sessID := csResp.Session.ID

	// Step 3: Gate plan prompt -> Launch free Plan Mode turn (0 wallet credits required).
	planGateBody := fmt.Sprintf(`{"endpoint":"studio-gate","input":{"action":"plan","wallet_id":%q,"session_id":%q,"prompt":"Make a 30s dark-keynote explainer"}}`, initResp.Result.WalletID, sessID)
	pgReq := httptest.NewRequest(http.MethodPost, "/v1/inferences", bytes.NewBufferString(planGateBody))
	pgReq.Header.Set("Authorization", "Bearer "+cfg.CustomAIKey)
	pgRR := httptest.NewRecorder()
	srv.ServeHTTP(pgRR, pgReq)
	if pgRR.Code != http.StatusOK {
		t.Fatalf("gate plan: %d %s", pgRR.Code, pgRR.Body.String())
	}
	var pgResp struct {
		Result struct {
			TicketID string `json:"ticket_id"`
		} `json:"result"`
	}
	_ = json.Unmarshal(pgRR.Body.Bytes(), &pgResp)

	turnReq := httptest.NewRequest(http.MethodPost, "/studio/api/sessions/"+sessID+"/turns",
		bytes.NewBufferString(fmt.Sprintf(`{"ticket_id":%q,"mode":"plan"}`, pgResp.Result.TicketID)))
	turnReq.Header.Set("X-Studio-Wallet-Key", initResp.Result.WalletKey)
	turnRR := httptest.NewRecorder()
	srv.ServeHTTP(turnRR, turnReq)
	if turnRR.Code != http.StatusAccepted {
		t.Fatalf("start plan turn: %d %s", turnRR.Code, turnRR.Body.String())
	}
	waitUntilIdle(t, mgr, sessID)
	if !lastPlanMode {
		t.Fatal("expected planMode=true to be sent to FastClaw")
	}

	// Step 4: 2PC Fuel allocation via GeFeiSites studio-fuel -> claim -> execute turn.
	fuelBody := fmt.Sprintf(`{"endpoint":"studio-fuel","input":{"wallet_id":%q,"credits_amount":30}}`, initResp.Result.WalletID)
	fReq := httptest.NewRequest(http.MethodPost, "/v1/inferences", bytes.NewBufferString(fuelBody))
	fReq.Header.Set("Authorization", "Bearer "+cfg.CustomAIKey)
	fReq.Header.Set("Idempotency-Key", "idem-fuel-1")
	fRR := httptest.NewRecorder()
	srv.ServeHTTP(fRR, fReq)
	if fRR.Code != http.StatusOK {
		t.Fatalf("studio-fuel: %d %s", fRR.Code, fRR.Body.String())
	}
	var fResp struct {
		Result struct {
			FuelID    string `json:"fuel_id"`
			ClaimCode string `json:"claim_code"`
		} `json:"result"`
	}
	_ = json.Unmarshal(fRR.Body.Bytes(), &fResp)

	claimReq := httptest.NewRequest(http.MethodPost, "/studio/api/fuel/claim",
		bytes.NewBufferString(fmt.Sprintf(`{"fuel_id":%q,"claim_code":%q}`, fResp.Result.FuelID, fResp.Result.ClaimCode)))
	claimReq.Header.Set("X-Studio-Wallet-Key", initResp.Result.WalletKey)
	claimRR := httptest.NewRecorder()
	srv.ServeHTTP(claimRR, claimReq)
	if claimRR.Code != http.StatusOK {
		t.Fatalf("claim fuel: %d %s", claimRR.Code, claimRR.Body.String())
	}

	execGateBody := fmt.Sprintf(`{"endpoint":"studio-gate","input":{"action":"execute","wallet_id":%q,"session_id":%q,"prompt":"Approved, render the film"}}`, initResp.Result.WalletID, sessID)
	egReq := httptest.NewRequest(http.MethodPost, "/v1/inferences", bytes.NewBufferString(execGateBody))
	egReq.Header.Set("Authorization", "Bearer "+cfg.CustomAIKey)
	egRR := httptest.NewRecorder()
	srv.ServeHTTP(egRR, egReq)
	var egResp struct {
		Result struct {
			TicketID string `json:"ticket_id"`
		} `json:"result"`
	}
	_ = json.Unmarshal(egRR.Body.Bytes(), &egResp)

	execTurnReq := httptest.NewRequest(http.MethodPost, "/studio/api/sessions/"+sessID+"/turns",
		bytes.NewBufferString(fmt.Sprintf(`{"ticket_id":%q,"mode":"execute"}`, egResp.Result.TicketID)))
	execTurnReq.Header.Set("X-Studio-Wallet-Key", initResp.Result.WalletKey)
	execTurnRR := httptest.NewRecorder()
	srv.ServeHTTP(execTurnRR, execTurnReq)
	if execTurnRR.Code != http.StatusAccepted {
		t.Fatalf("start execute turn: %d %s", execTurnRR.Code, execTurnRR.Body.String())
	}
	waitUntilIdle(t, mgr, sessID)

	// Step 5: Verify artifacts & ZIP bundle download.
	getReq := httptest.NewRequest(http.MethodGet, "/studio/api/sessions/"+sessID, nil)
	getReq.Header.Set("X-Studio-Wallet-Key", initResp.Result.WalletKey)
	getRR := httptest.NewRecorder()
	srv.ServeHTTP(getRR, getReq)
	if getRR.Code != http.StatusOK || !strings.Contains(getRR.Body.String(), "final.mp4") {
		t.Fatalf("expected final.mp4 artifact: %d %s", getRR.Code, getRR.Body.String())
	}

	zipReq := httptest.NewRequest(http.MethodGet, "/studio/api/sessions/"+sessID+"/bundle.zip", nil)
	zipReq.Header.Set("X-Studio-Wallet-Key", initResp.Result.WalletKey)
	zipRR := httptest.NewRecorder()
	srv.ServeHTTP(zipRR, zipReq)
	if zipRR.Code != http.StatusOK || zipRR.Header().Get("Content-Type") != "application/zip" || zipRR.Body.Len() < 30 {
		t.Fatalf("expected zip bundle, got %d ct=%s len=%d", zipRR.Code, zipRR.Header().Get("Content-Type"), zipRR.Body.Len())
	}
}

func waitUntilIdle(t *testing.T, mgr *studio.Manager, sessionID string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if !mgr.IsRunning(sessionID) {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("session %s still running after timeout", sessionID)
}
