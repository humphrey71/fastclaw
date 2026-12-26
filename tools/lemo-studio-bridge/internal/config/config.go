package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime settings loaded from environment variables.
type Config struct {
	ListenAddr             string
	PublicURL              string
	AllowedOrigins         []string
	DataDir                string
	PricingFile            string
	FastClawBaseURL        string
	FastClawAPIKey         string
	FastClawAgentID        string
	FastClawPlanModel      string
	CustomAIKey            string
	BillingHookSecret      string
	BillingHookURL         string
	AutoRegisterHook       bool
	FileSigningSecret      string
	AdminToken             string
	UsagePollInterval      time.Duration
	FileCacheMaxBytes      int64
	EndUserPrefix          string
	SessionKeyPrefix       string
	MaxConcurrentPerWallet int
}

// Load reads environment variables, validates required fields, and fills defaults.
func Load() (*Config, error) {
	cfg := &Config{
		ListenAddr:             envOr("BRIDGE_LISTEN_ADDR", "127.0.0.1:8790"),
		PublicURL:              strings.TrimRight(strings.TrimSpace(os.Getenv("BRIDGE_PUBLIC_URL")), "/"),
		AllowedOrigins:         splitCSV(envOr("BRIDGE_ALLOWED_ORIGINS", "https://lemoopuscar.com,https://www.lemoopuscar.com")),
		DataDir:                envOr("BRIDGE_DATA_DIR", "./data"),
		PricingFile:            strings.TrimSpace(os.Getenv("BRIDGE_PRICING_FILE")),
		FastClawBaseURL:        strings.TrimRight(strings.TrimSpace(os.Getenv("FASTCLAW_BASE_URL")), "/"),
		FastClawAPIKey:         strings.TrimSpace(os.Getenv("FASTCLAW_API_KEY")),
		FastClawAgentID:        strings.TrimSpace(os.Getenv("FASTCLAW_AGENT_ID")),
		FastClawPlanModel:      strings.TrimSpace(os.Getenv("FASTCLAW_PLAN_MODEL")),
		CustomAIKey:            strings.TrimSpace(os.Getenv("GEFEISITES_CUSTOM_AI_KEY")),
		BillingHookSecret:      strings.TrimSpace(os.Getenv("FASTCLAW_BILLING_HOOK_SECRET")),
		BillingHookURL:         strings.TrimSpace(os.Getenv("FASTCLAW_BILLING_HOOK_URL")),
		AutoRegisterHook:       envBool("AUTO_REGISTER_BILLING_HOOK", false),
		FileSigningSecret:      strings.TrimSpace(os.Getenv("BRIDGE_FILE_SIGNING_SECRET")),
		AdminToken:             strings.TrimSpace(os.Getenv("BRIDGE_ADMIN_TOKEN")),
		EndUserPrefix:          envOr("BRIDGE_END_USER_PREFIX", "lemo:"),
		SessionKeyPrefix:       envOr("BRIDGE_SESSION_KEY_PREFIX", "lemo:"),
		MaxConcurrentPerWallet: envInt("BRIDGE_MAX_CONCURRENT_PER_WALLET", 1),
	}

	pollSec := envInt("USAGE_POLL_INTERVAL_SEC", 3)
	if pollSec < 1 {
		pollSec = 1
	}
	if pollSec > 60 {
		pollSec = 60
	}
	cfg.UsagePollInterval = time.Duration(pollSec) * time.Second

	cacheMB := envInt("FILE_CACHE_MAX_MB", 2048)
	if cacheMB < 64 {
		cacheMB = 64
	}
	cfg.FileCacheMaxBytes = int64(cacheMB) << 20

	if cfg.PricingFile == "" {
		if _, err := os.Stat("./pricing.json"); err == nil {
			cfg.PricingFile = "./pricing.json"
		}
	}

	if cfg.BillingHookURL == "" && cfg.PublicURL != "" {
		cfg.BillingHookURL = cfg.PublicURL + "/internal/fastclaw/authorize"
	}

	if cfg.FileSigningSecret == "" && cfg.CustomAIKey != "" {
		sum := sha256.Sum256([]byte("lemo-studio-bridge-file-signing:" + cfg.CustomAIKey))
		cfg.FileSigningSecret = hex.EncodeToString(sum[:])
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate checks required secrets and URLs.
func (c *Config) Validate() error {
	var missing []string
	if c.FastClawBaseURL == "" {
		missing = append(missing, "FASTCLAW_BASE_URL")
	}
	if c.FastClawAPIKey == "" {
		missing = append(missing, "FASTCLAW_API_KEY")
	}
	if c.FastClawAgentID == "" {
		missing = append(missing, "FASTCLAW_AGENT_ID")
	}
	if c.CustomAIKey == "" {
		missing = append(missing, "GEFEISITES_CUSTOM_AI_KEY")
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required environment variables: %s", strings.Join(missing, ", "))
	}
	if c.AutoRegisterHook {
		if c.BillingHookURL == "" {
			return errors.New("AUTO_REGISTER_BILLING_HOOK=true requires FASTCLAW_BILLING_HOOK_URL or BRIDGE_PUBLIC_URL")
		}
		if len(c.BillingHookSecret) < 32 {
			return errors.New("FASTCLAW_BILLING_HOOK_SECRET must be at least 32 characters when AUTO_REGISTER_BILLING_HOOK=true")
		}
	}
	if c.BillingHookSecret != "" && len(c.BillingHookSecret) < 32 {
		return errors.New("FASTCLAW_BILLING_HOOK_SECRET must be at least 32 characters")
	}
	return nil
}

func envOr(name, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(name)); v != "" {
		return v
	}
	return fallback
}

func envBool(name string, fallback bool) bool {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return b
}

func envInt(name string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func splitCSV(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		p := strings.TrimRight(strings.TrimSpace(part), "/")
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
