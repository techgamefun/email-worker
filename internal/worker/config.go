package worker

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DatabaseURL             string
	Concurrency             int
	PollInterval            time.Duration
	ExitWhenIdle            bool
	IdleExitInterval        time.Duration
	CampaignSendingEnabled  bool
	GmailMonitoringEnabled  bool
	GoogleOAuthClientID     string
	GoogleOAuthClientSecret string
	GmailTokenEncryptionKey string
	FrontendURL             string
	EmailUnsubscribeSecret  string
	AccessTokenSecret       string
	EmailMonitorInterval    time.Duration
}

type LookupEnv func(string) (string, bool)

func LoadConfig(lookup LookupEnv) (Config, error) {
	cfg := Config{
		Concurrency:          10,
		PollInterval:         2 * time.Second,
		IdleExitInterval:     45 * time.Second,
		EmailMonitorInterval: 5 * time.Minute,
	}
	cfg.DatabaseURL = env(lookup, "DATABASE_URL")
	cfg.GoogleOAuthClientID = env(lookup, "GOOGLE_OAUTH_CLIENT_ID")
	cfg.GoogleOAuthClientSecret = env(lookup, "GOOGLE_OAUTH_CLIENT_SECRET")
	cfg.GmailTokenEncryptionKey = env(lookup, "GMAIL_TOKEN_ENCRYPTION_KEY")
	cfg.FrontendURL = strings.Split(env(lookup, "FRONTEND_URL"), ",")[0]
	cfg.EmailUnsubscribeSecret = env(lookup, "EMAIL_UNSUBSCRIBE_SECRET")
	cfg.AccessTokenSecret = env(lookup, "ACCESS_TOKEN_SECRET")

	campaignSendingEnabled, err := envBool(lookup, "EMAIL_WORKER_CAMPAIGN_SENDING_ENABLED", false)
	if err != nil {
		return Config{}, err
	}
	gmailMonitoringEnabled, err := envBool(lookup, "EMAIL_WORKER_GMAIL_MONITORING_ENABLED", false)
	if err != nil {
		return Config{}, err
	}
	cfg.CampaignSendingEnabled = campaignSendingEnabled
	cfg.GmailMonitoringEnabled = gmailMonitoringEnabled
	cfg.ExitWhenIdle, err = envBool(lookup, "EMAIL_WORKER_EXIT_WHEN_IDLE", false)
	if err != nil {
		return Config{}, err
	}

	concurrency, err := envInt(lookup, "EMAIL_WORKER_CONCURRENCY", cfg.Concurrency)
	if err != nil {
		return Config{}, err
	}
	cfg.Concurrency = concurrency
	pollInterval, err := envDuration(lookup, "EMAIL_WORKER_POLL_INTERVAL", cfg.PollInterval)
	if err != nil {
		return Config{}, err
	}
	cfg.PollInterval = pollInterval
	cfg.IdleExitInterval, err = envDuration(lookup, "EMAIL_WORKER_IDLE_EXIT_INTERVAL", cfg.IdleExitInterval)
	if err != nil {
		return Config{}, err
	}
	monitorInterval, err := envInt(lookup, "EMAIL_MONITOR_INTERVAL_SECONDS", 300)
	if err != nil {
		return Config{}, err
	}
	if monitorInterval < 30 || monitorInterval > 86_400 {
		return Config{}, fmt.Errorf("EMAIL_MONITOR_INTERVAL_SECONDS must be an integer between 30 and 86400")
	}
	cfg.EmailMonitorInterval = time.Duration(monitorInterval) * time.Second

	if cfg.DatabaseURL == "" {
		return Config{}, fmt.Errorf("DATABASE_URL is required")
	}
	databaseURL, err := url.Parse(cfg.DatabaseURL)
	if err != nil || (databaseURL.Scheme != "postgres" && databaseURL.Scheme != "postgresql") || databaseURL.Host == "" {
		return Config{}, fmt.Errorf("DATABASE_URL must be an absolute PostgreSQL URL")
	}
	if cfg.Concurrency < 1 || cfg.Concurrency > 50 {
		return Config{}, fmt.Errorf("EMAIL_WORKER_CONCURRENCY must be between 1 and 50")
	}
	if cfg.PollInterval <= 0 {
		return Config{}, fmt.Errorf("EMAIL_WORKER_POLL_INTERVAL must be positive")
	}
	if cfg.IdleExitInterval <= 0 {
		return Config{}, fmt.Errorf("EMAIL_WORKER_IDLE_EXIT_INTERVAL must be positive")
	}
	if cfg.CampaignSendingEnabled || cfg.GmailMonitoringEnabled {
		if cfg.GoogleOAuthClientID == "" || cfg.GoogleOAuthClientSecret == "" {
			return Config{}, fmt.Errorf("GOOGLE_OAUTH_CLIENT_ID and GOOGLE_OAUTH_CLIENT_SECRET are required when email jobs are enabled")
		}
		if cfg.GmailTokenEncryptionKey == "" {
			return Config{}, fmt.Errorf("GMAIL_TOKEN_ENCRYPTION_KEY is required when email jobs are enabled")
		}
		decodedKey, decodeErr := base64.URLEncoding.DecodeString(cfg.GmailTokenEncryptionKey)
		if decodeErr != nil || len(decodedKey) != 32 {
			return Config{}, fmt.Errorf("GMAIL_TOKEN_ENCRYPTION_KEY must be a URL-safe base64 Fernet key")
		}
		if cfg.CampaignSendingEnabled {
			if cfg.FrontendURL == "" {
				return Config{}, fmt.Errorf("FRONTEND_URL is required when campaign sending is enabled")
			}
			frontendURL, parseErr := url.Parse(cfg.FrontendURL)
			if parseErr != nil || (frontendURL.Scheme != "https" && frontendURL.Scheme != "http") || frontendURL.Hostname() == "" {
				return Config{}, fmt.Errorf("FRONTEND_URL must begin with an absolute HTTP(S) URL when campaign sending is enabled")
			}
			if cfg.EmailUnsubscribeSecret == "" && cfg.AccessTokenSecret == "" {
				return Config{}, fmt.Errorf("EMAIL_UNSUBSCRIBE_SECRET or ACCESS_TOKEN_SECRET is required when campaign sending is enabled")
			}
			if cfg.EmailUnsubscribeSecret != "" && len(cfg.EmailUnsubscribeSecret) < 32 {
				return Config{}, fmt.Errorf("EMAIL_UNSUBSCRIBE_SECRET must contain at least 32 characters")
			}
			if cfg.EmailUnsubscribeSecret == "" {
				secret, decodeErr := hex.DecodeString(cfg.AccessTokenSecret)
				if decodeErr != nil || len(secret) < 32 {
					return Config{}, fmt.Errorf("ACCESS_TOKEN_SECRET must be at least 64 hexadecimal characters when used for unsubscribe links")
				}
			}
		}
	}
	return cfg, nil
}

func env(lookup LookupEnv, key string) string {
	value, _ := lookup(key)
	return strings.TrimSpace(value)
}

func envInt(lookup LookupEnv, key string, fallback int) (int, error) {
	value, ok := lookup(key)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", key, err)
	}
	return parsed, nil
}

func envBool(lookup LookupEnv, key string, fallback bool) (bool, error) {
	value, ok := lookup(key)
	if !ok {
		return fallback, nil
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(value))
	if err != nil {
		return false, fmt.Errorf("%s must be a boolean: %w", key, err)
	}
	return parsed, nil
}

func envDuration(lookup LookupEnv, key string, fallback time.Duration) (time.Duration, error) {
	value, ok := lookup(key)
	if !ok {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(value))
	if err != nil {
		return 0, fmt.Errorf("%s must be a duration: %w", key, err)
	}
	return parsed, nil
}
