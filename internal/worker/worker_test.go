package worker

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestEmailWorkerExitsAfterIdleInterval(t *testing.T) {
	runner := New(
		Config{
			ExitWhenIdle:     true,
			IdleExitInterval: 15 * time.Millisecond,
			PollInterval:     time.Millisecond,
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	done := make(chan struct{})
	go func() {
		runner.runEmailJobsFromSources(context.Background(), make(chan job), []emailJobSource{
			{jobType: "test", claim: func(context.Context) (string, error) { return "", nil }},
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("email worker did not exit after remaining idle")
	}
}

func TestEmailWorkerWaitsForActiveJobsBeforeIdleExit(t *testing.T) {
	runner := New(
		Config{
			ExitWhenIdle:     true,
			IdleExitInterval: 15 * time.Millisecond,
			PollInterval:     time.Millisecond,
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	jobs := make(chan job)
	claimed := false
	source := emailJobSource{
		jobType: "test",
		claim: func(context.Context) (string, error) {
			if claimed {
				return "", nil
			}
			claimed = true
			return "job-1", nil
		},
	}
	done := make(chan struct{})
	go func() {
		runner.runEmailJobsFromSources(context.Background(), jobs, []emailJobSource{source})
		close(done)
	}()

	select {
	case current := <-jobs:
		if current.id != "job-1" {
			t.Fatalf("dispatched job ID = %q, want job-1", current.id)
		}
	case <-time.After(time.Second):
		t.Fatal("email worker did not dispatch its claimed job")
	}

	time.Sleep(30 * time.Millisecond)
	select {
	case <-done:
		t.Fatal("email worker exited while a job was still active")
	default:
	}
	runner.inFlight.Add(-1)

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("email worker did not exit after the active job completed")
	}
}
