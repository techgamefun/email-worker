package tests

import (
	"strings"
	"testing"

	worker "email-worker/internal/worker"
)

func TestEmailWorkerLoadsRequiredConfiguration(t *testing.T) {
	cfg, err := worker.LoadConfig(lookup(baseEmailWorkerConfig()))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ExitWhenIdle || cfg.IdleExitInterval.Seconds() != 45 {
		t.Fatal("idle exit must default to disabled with a 45-second interval")
	}
}

func TestEmailWorkerLoadsScheduledIdleExit(t *testing.T) {
	values := baseEmailWorkerConfig()
	values["EMAIL_WORKER_EXIT_WHEN_IDLE"] = "true"
	values["EMAIL_WORKER_IDLE_EXIT_INTERVAL"] = "60s"

	cfg, err := worker.LoadConfig(lookup(values))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.ExitWhenIdle || cfg.IdleExitInterval.Seconds() != 60 {
		t.Fatalf("idle exit = %t with interval %s", cfg.ExitWhenIdle, cfg.IdleExitInterval)
	}
}

func TestEmailWorkerRequiresGmailOAuthConfiguration(t *testing.T) {
	values := baseEmailWorkerConfig()
	delete(values, "GOOGLE_OAUTH_CLIENT_ID")
	_, err := worker.LoadConfig(lookup(values))
	if err == nil || !strings.Contains(err.Error(), "GOOGLE_OAUTH_CLIENT_ID") {
		t.Fatalf("expected Gmail OAuth configuration error, got %v", err)
	}
}

func lookup(values map[string]string) worker.LookupEnv {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

func baseEmailWorkerConfig() map[string]string {
	return map[string]string{
		"DATABASE_URL":               "postgres://worker:secret@db.example.test/app",
		"GOOGLE_OAUTH_CLIENT_ID":     "client-id",
		"GOOGLE_OAUTH_CLIENT_SECRET": "client-secret",
		"GMAIL_TOKEN_ENCRYPTION_KEY": "MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDA=",
		"FRONTEND_URL":               "https://app.example.test",
		"EMAIL_UNSUBSCRIBE_SECRET":   strings.Repeat("s", 32),
	}
}
