package tests

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	worker "email-worker/internal/worker"
)

func TestEmailWorkerExitsAfterIdleInterval(t *testing.T) {
	runner := worker.New(
		worker.Config{
			ExitWhenIdle:     true,
			IdleExitInterval: 15 * time.Millisecond,
			PollInterval:     time.Millisecond,
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	done := make(chan struct{})
	go func() {
		runner.RunEmailJobsFromSources(context.Background(), make(chan worker.EmailJob), []worker.EmailJobSource{
			{JobType: "test", Claim: func(context.Context) (string, error) { return "", nil }},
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
	runner := worker.New(
		worker.Config{
			ExitWhenIdle:     true,
			IdleExitInterval: 15 * time.Millisecond,
			PollInterval:     time.Millisecond,
		},
		slog.New(slog.NewTextHandler(io.Discard, nil)),
	)
	jobs := make(chan worker.EmailJob)
	claimed := false
	source := worker.EmailJobSource{
		JobType: "test",
		Claim: func(context.Context) (string, error) {
			if claimed {
				return "", nil
			}
			claimed = true
			return "job-1", nil
		},
	}
	done := make(chan struct{})
	go func() {
		runner.RunEmailJobsFromSources(context.Background(), jobs, []worker.EmailJobSource{source})
		close(done)
	}()

	select {
	case current := <-jobs:
		if current.ID != "job-1" {
			t.Fatalf("dispatched job ID = %q, want job-1", current.ID)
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
	runner.MarkEmailJobComplete()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("email worker did not exit after the active job completed")
	}
}
