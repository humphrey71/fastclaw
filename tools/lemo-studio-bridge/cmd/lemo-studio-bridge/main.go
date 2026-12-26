package main

import (
	"bufio"
	"context"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/billinghook"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/config"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/customai"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/fastclaw"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/httpapi"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/pricing"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/store"
	"github.com/fastclaw-ai/fastclaw/tools/lemo-studio-bridge/internal/studio"
)

func main() {
	envFile := flag.String("env", ".env", "optional path to a .env file (does not override existing environment variables)")
	registerHookOnly := flag.Bool("register-hook", false, "register FastClaw PUT /v1/billing/hook and exit")
	flag.Parse()

	if *envFile != "" {
		loadDotEnv(*envFile)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load()
	if err != nil {
		slog.Error("configuration error", "error", err)
		os.Exit(1)
	}

	fc := fastclaw.NewClient(cfg.FastClawBaseURL, cfg.FastClawAPIKey)

	if *registerHookOnly {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if cfg.BillingHookURL == "" || len(cfg.BillingHookSecret) < 32 {
			slog.Error("FASTCLAW_BILLING_HOOK_URL (or BRIDGE_PUBLIC_URL) and FASTCLAW_BILLING_HOOK_SECRET (>=32 chars) are required")
			os.Exit(1)
		}
		if err := fc.PutBillingHook(ctx, cfg.BillingHookURL, cfg.BillingHookSecret); err != nil {
			slog.Error("failed to register billing hook", "url", cfg.BillingHookURL, "error", err)
			os.Exit(1)
		}
		slog.Info("registered FastClaw billing hook", "url", cfg.BillingHookURL)
		return
	}

	pe, err := pricing.NewEngine(cfg.PricingFile)
	if err != nil {
		slog.Error("failed to load pricing policy", "error", err)
		os.Exit(1)
	}

	st, err := store.Open(cfg.DataDir)
	if err != nil {
		slog.Error("failed to open persistent store", "dir", cfg.DataDir, "error", err)
		os.Exit(1)
	}

	fp, err := studio.NewFileProxy(cfg.FileSigningSecret, cfg.PublicURL, cfg.DataDir, cfg.FileCacheMaxBytes, cfg.FastClawAgentID, fc)
	if err != nil {
		slog.Error("failed to initialize file proxy", "error", err)
		os.Exit(1)
	}

	mgr := studio.NewManager(cfg, st, pe, fc, fp)
	customHandler := customai.NewHandler(cfg, st, pe)
	hookHandler := billinghook.NewHandler(cfg.BillingHookSecret, cfg.EndUserPrefix, st, pe)
	apiSrv := httpapi.NewServer(cfg, st, pe, mgr, customHandler, hookHandler)

	// Verify FastClaw connectivity on boot (non-fatal warning so systemd can still come up while FastClaw restarts).
	verifyCtx, verifyCancel := context.WithTimeout(context.Background(), 10*time.Second)
	if err := fc.VerifyAgent(verifyCtx, cfg.FastClawAgentID); err != nil {
		slog.Warn("FastClaw agent check failed on startup (will keep retrying on traffic)",
			"base_url", cfg.FastClawBaseURL, "agent_id", cfg.FastClawAgentID, "error", err)
	} else {
		slog.Info("FastClaw agent verified", "agent_id", cfg.FastClawAgentID)
	}
	verifyCancel()

	if cfg.AutoRegisterHook {
		hctx, hcancel := context.WithTimeout(context.Background(), 10*time.Second)
		if err := fc.PutBillingHook(hctx, cfg.BillingHookURL, cfg.BillingHookSecret); err != nil {
			slog.Warn("auto-register billing hook failed (check FastClaw hook URL rules)",
				"url", cfg.BillingHookURL, "error", err)
		} else {
			slog.Info("auto-registered FastClaw billing hook", "url", cfg.BillingHookURL)
		}
		hcancel()
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go mgr.RunUsagePoller(rootCtx)

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           apiSrv,
		ReadHeaderTimeout: 15 * time.Second,
		// WriteTimeout is intentionally 0 so 30+ minute SSE turns and large MP4/ZIP streams are never severed.
		IdleTimeout: 120 * time.Second,
	}

	go func() {
		<-rootCtx.Done()
		slog.Info("shutting down lemo-studio-bridge")
		shCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shCtx)
	}()

	slog.Info("lemo-studio-bridge listening",
		"addr", cfg.ListenAddr,
		"public_url", cfg.PublicURL,
		"agent_id", cfg.FastClawAgentID,
		"data_dir", cfg.DataDir,
	)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error("server exited with error", "error", err)
		os.Exit(1)
	}
}

// loadDotEnv reads KEY=VALUE lines without overwriting already-set environment variables.
func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		line = strings.TrimPrefix(line, "export ")
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if len(v) >= 2 && ((v[0] == '"' && v[len(v)-1] == '"') || (v[0] == '\'' && v[len(v)-1] == '\'')) {
			v = v[1 : len(v)-1]
		}
		if k != "" && os.Getenv(k) == "" {
			_ = os.Setenv(k, v)
		}
	}
}
