package worker

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type job struct {
	jobType string
	id      string
}

type Runner struct {
	config      Config
	logger      *slog.Logger
	httpClient  *http.Client
	database    *pgxpool.Pool
	gmailTokens *gmailTokenCache
	inFlight    atomic.Int32
}

type emailJobSource struct {
	jobType string
	claim   func(context.Context) (string, error)
}

func New(config Config, logger *slog.Logger) *Runner {
	return &Runner{
		config: config,
		logger: logger,
		httpClient: &http.Client{
			Timeout: 90 * time.Second,
		},
		gmailTokens: newGmailTokenCache(),
	}
}

func (r *Runner) Run(ctx context.Context) error {
	if !r.config.CampaignSendingEnabled && !r.config.GmailMonitoringEnabled {
		return fmt.Errorf("enable campaign sending or Gmail monitoring with the EMAIL_WORKER_*_ENABLED settings")
	}
	database, err := openDatabase(ctx, r.config.DatabaseURL, r.config.Concurrency)
	if err != nil {
		return err
	}
	r.database = database
	defer database.Close()

	pollCtx, stopPolling := context.WithCancel(ctx)
	defer stopPolling()
	jobs := make(chan job)
	var workers sync.WaitGroup
	for index := 0; index < r.config.Concurrency; index++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			r.consume(ctx, jobs)
		}()
	}
	producerDone := make(chan struct{})
	go func() {
		defer close(producerDone)
		r.runEmailJobs(pollCtx, jobs)
	}()

	r.logger.Info(
		"email worker started",
		"concurrency", r.config.Concurrency,
		"exit_when_idle", r.config.ExitWhenIdle,
		"idle_exit_interval", r.config.IdleExitInterval,
		"campaign_sending_enabled", r.config.CampaignSendingEnabled,
		"gmail_monitoring_enabled", r.config.GmailMonitoringEnabled,
	)
	select {
	case <-ctx.Done():
		stopPolling()
		<-producerDone
		close(jobs)
		workers.Wait()
		return ctx.Err()
	case <-producerDone:
		close(jobs)
		workers.Wait()
		return nil
	}
}

func openDatabase(ctx context.Context, connectionString string, maxConnections int) (*pgxpool.Pool, error) {
	config, err := pgxpool.ParseConfig(connectionString)
	if err != nil {
		return nil, fmt.Errorf("parse PostgreSQL connection configuration: %w", err)
	}
	config.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	config.MaxConns = int32(maxConnections + 4)
	config.MinConns = 1
	config.MaxConnLifetime = 30 * time.Minute
	config.MaxConnIdleTime = 5 * time.Minute
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create PostgreSQL connection pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	return pool, nil
}

func (r *Runner) consume(ctx context.Context, jobs <-chan job) {
	for current := range jobs {
		var err error
		switch current.jobType {
		case "campaign_email":
			err = r.processCampaignRecipient(ctx, current.id)
		case "gmail_monitor":
			err = r.processGmailMonitor(ctx, current.id)
		default:
			err = fmt.Errorf("unsupported email job type %q", current.jobType)
		}
		if err != nil {
			r.logger.Error("email job processing failed", "type", current.jobType, "id", current.id, "error", err)
		} else {
			r.logger.Debug("email job finished", "type", current.jobType, "id", current.id)
		}
		r.inFlight.Add(-1)
	}
}

func (r *Runner) runEmailJobs(ctx context.Context, jobs chan<- job) {
	var sources []emailJobSource
	if r.config.CampaignSendingEnabled {
		sources = append(sources, emailJobSource{
			jobType: "campaign_email",
			claim:   r.claimDueCampaignRecipient,
		})
	}
	if r.config.GmailMonitoringEnabled {
		sources = append(sources, emailJobSource{
			jobType: "gmail_monitor",
			claim:   r.claimDueGmailAccount,
		})
	}
	r.runEmailJobsFromSources(ctx, jobs, sources)
}

func (r *Runner) runEmailJobsFromSources(ctx context.Context, jobs chan<- job, sources []emailJobSource) {
	pollTimer := time.NewTimer(0)
	defer pollTimer.Stop()
	lastActivity := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-pollTimer.C:
		}
		foundWork := false
		claimFailed := false
		for _, source := range sources {
			id, err := source.claim(ctx)
			if err != nil {
				r.logger.Error("could not claim email job", "type", source.jobType, "error", err)
				claimFailed = true
				continue
			}
			if id == "" {
				continue
			}
			foundWork = true
			lastActivity = time.Now()
			r.inFlight.Add(1)
			select {
			case jobs <- job{jobType: source.jobType, id: id}:
			case <-ctx.Done():
				r.inFlight.Add(-1)
				return
			}
		}
		if !foundWork && !claimFailed && r.config.ExitWhenIdle &&
			r.inFlight.Load() == 0 && time.Since(lastActivity) >= r.config.IdleExitInterval {
			r.logger.Info("email worker idle; stopping job polling")
			return
		}
		pollTimer.Reset(r.config.PollInterval)
	}
}
