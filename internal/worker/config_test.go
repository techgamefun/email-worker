package worker

import (
	"strings"
	"testing"
)

func TestEmailWorkerJobsAreDisabledByDefault(t *testing.T) {
	cfg, err := LoadConfig(func(key string) (string, bool) {
		value, ok := baseEmailWorkerConfig()[key]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.CampaignSendingEnabled || cfg.GmailMonitoringEnabled {
		t.Fatal("email workloads must be opt-in")
	}
	if cfg.ExitWhenIdle || cfg.IdleExitInterval.Seconds() != 45 {
		t.Fatal("idle exit must default to disabled with a 45-second interval")
	}
}

func TestEmailWorkerLoadsScheduledIdleExit(t *testing.T) {
	values := baseEmailWorkerConfig()
	values["EMAIL_WORKER_GMAIL_MONITORING_ENABLED"] = "true"
	values["EMAIL_WORKER_EXIT_WHEN_IDLE"] = "true"
	values["EMAIL_WORKER_IDLE_EXIT_INTERVAL"] = "60s"
	values["GOOGLE_OAUTH_CLIENT_ID"] = "client-id"
	values["GOOGLE_OAUTH_CLIENT_SECRET"] = "client-secret"
	values["GMAIL_TOKEN_ENCRYPTION_KEY"] = "MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDA="

	cfg, err := LoadConfig(func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.ExitWhenIdle || cfg.IdleExitInterval.Seconds() != 60 {
		t.Fatalf("idle exit = %t with interval %s", cfg.ExitWhenIdle, cfg.IdleExitInterval)
	}
}

func TestEmailWorkerLoadsEnabledWorkloads(t *testing.T) {
	values := baseEmailWorkerConfig()
	values["EMAIL_WORKER_CAMPAIGN_SENDING_ENABLED"] = "true"
	values["EMAIL_WORKER_GMAIL_MONITORING_ENABLED"] = "true"
	values["GOOGLE_OAUTH_CLIENT_ID"] = "client-id"
	values["GOOGLE_OAUTH_CLIENT_SECRET"] = "client-secret"
	values["GMAIL_TOKEN_ENCRYPTION_KEY"] = "MDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDAwMDA="
	values["FRONTEND_URL"] = "https://app.example.test"
	values["EMAIL_UNSUBSCRIBE_SECRET"] = strings.Repeat("s", 32)

	cfg, err := LoadConfig(func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	})
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.CampaignSendingEnabled || !cfg.GmailMonitoringEnabled {
		t.Fatal("campaign sending and Gmail monitoring should be enabled")
	}
}

func TestEmailWorkerRequiresGmailOAuthConfiguration(t *testing.T) {
	values := baseEmailWorkerConfig()
	values["EMAIL_WORKER_GMAIL_MONITORING_ENABLED"] = "true"
	_, err := LoadConfig(func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	})
	if err == nil || !strings.Contains(err.Error(), "GOOGLE_OAUTH_CLIENT_ID") {
		t.Fatalf("expected Gmail OAuth configuration error, got %v", err)
	}
}

func baseEmailWorkerConfig() map[string]string {
	return map[string]string{
		"DATABASE_URL": "postgres://worker:secret@db.example.test/app",
	}
}
