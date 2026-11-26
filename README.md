# Go email worker

This standalone Go service owns campaign email delivery and Gmail reply/bounce
monitoring. It polls PostgreSQL for due campaign recipients and Gmail accounts;
it does not use Upstash queues or depend on the provider `background-worker`.
The Agent API continues to own campaign and Gmail endpoints and shared database
models.

Both workloads are opt-in. In particular,
`EMAIL_WORKER_CAMPAIGN_SENDING_ENABLED=true` can immediately send due recipients
in running campaigns. Enable it only after the provider worker with the old
email implementation has been replaced, and verify behavior with a controlled
staging campaign first.

## Configuration

Copy `.env.example` to `.env` for local runs. The worker loads `.env` without
overriding process environment variables. Configure:

- `DATABASE_URL`: the Agent PostgreSQL database, with access to campaign,
  contact, company, organization, and connected Gmail account tables.
- `EMAIL_WORKER_CAMPAIGN_SENDING_ENABLED` and
  `EMAIL_WORKER_GMAIL_MONITORING_ENABLED`: independent opt-in switches;
  at least one must be enabled to start the worker.
- `EMAIL_WORKER_CONCURRENCY`: maximum in-flight email jobs (1–50, default 10).
- `EMAIL_WORKER_POLL_INTERVAL`: database polling interval (default 2s).
- `EMAIL_WORKER_EXIT_WHEN_IDLE`: stop after no claimable work for the configured
  idle interval and no in-flight jobs; defaults to `false` for a long-running
  service.
- `EMAIL_WORKER_IDLE_EXIT_INTERVAL`: idle duration before a scheduled worker
  exits (default 45s).
- `GOOGLE_OAUTH_CLIENT_ID` and `GOOGLE_OAUTH_CLIENT_SECRET`: the OAuth client
  used by the Agent API.
- `GMAIL_TOKEN_ENCRYPTION_KEY`: the same Fernet key used by the API to encrypt
  `connected_gmail_accounts.encrypted_refresh_token`.
- `EMAIL_MONITOR_INTERVAL_SECONDS`: Gmail monitoring cadence (30–86400,
  default 300).
- For campaign sending, `FRONTEND_URL` and `EMAIL_UNSUBSCRIBE_SECRET`; if the
  dedicated secret is omitted, `ACCESS_TOKEN_SECRET` must match the API's value.

The worker uses PostgreSQL row/advisory locks when claiming work, and stores
delivery, reply, and bounce outcomes in the existing application tables.

## Local checks

```powershell
go test .\...
go vet .\...
go run .\cmd\worker
```

Automated tests are kept in the top-level `tests` directory and exercise the
worker through its exported package API.

## Scheduled GitHub Actions worker

The included `.github/workflows/email-worker.yml` runs every 15 minutes and can
also be started manually. It tests and builds the worker, then processes due
work until the database has had no claimable work for 45 seconds and all active
jobs have completed. The 6-hour GitHub job
timeout is a hard ceiling, not the normal run duration.

Set these repository **Actions variables** to enable the workload(s):

- `EMAIL_WORKER_GMAIL_MONITORING_ENABLED`: set to `true` to monitor Gmail
  replies and bounces.
- `EMAIL_WORKER_CAMPAIGN_SENDING_ENABLED`: set to `true` to send campaign
  email. This can immediately send due recipients in running campaigns; first
  validate with a controlled staging campaign.
- `FRONTEND_URL`: required when campaign sending is enabled.

Unset workload variables default to `false`. If both are false, GitHub skips the
job. Configure these repository **Actions secrets**:
`DATABASE_URL`, `GOOGLE_OAUTH_CLIENT_ID`, `GOOGLE_OAUTH_CLIENT_SECRET`, and
`GMAIL_TOKEN_ENCRYPTION_KEY`. Campaign sending additionally requires
`EMAIL_UNSUBSCRIBE_SECRET` (or `ACCESS_TOKEN_SECRET` matching the API).

The schedule is every 15 minutes, so Gmail monitoring cannot run more often
than that under this workflow, even though its in-run monitor interval defaults
to five minutes. GitHub only discovers workflows at the repository root's
`.github/workflows` directory; this project must be the repository root, or
the workflow must be moved to the parent repository root with its paths
adjusted.

## Deployment

Deploy this directory as its own long-running background service, built from
`Dockerfile`, with no inbound port. Supply the required variables above. Do not
run this scheduled workflow and a Render email-worker with the same workloads
enabled unless you intend to run both. PostgreSQL claims and account locks
prevent duplicate claims, but overlapping worker instances can still compete
for capacity. Do not run an older `background-worker` version with email
features enabled at the same time. The provider worker now handles only
PageSpeed, keywords, Ahrefs, and HypeStat jobs.
