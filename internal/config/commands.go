package config

import (
	"errors"
	"fmt"
	"time"
)

// Common holds settings shared by the server and worker.
type Common struct {
	DatabaseURL string
	DBMaxConns  int
	LogLevel    string
	LogFormat   string
}

func (c *Common) bind(l *Loader) {
	l.String(&c.DatabaseURL, "database-url", "TASKQ_DATABASE_URL", "", "Postgres connection string")
	l.Int(&c.DBMaxConns, "db-max-conns", "TASKQ_DB_MAX_CONNS", 10, "maximum Postgres connections")
	l.String(&c.LogLevel, "log-level", "TASKQ_LOG_LEVEL", "info", "debug, info, warn or error")
	l.String(&c.LogFormat, "log-format", "TASKQ_LOG_FORMAT", "json", "json or text")
}

func (c *Common) validate() error {
	var errs []error
	if c.DatabaseURL == "" {
		errs = append(errs, errors.New("database URL is required (--database-url or $TASKQ_DATABASE_URL)"))
	}
	if c.DBMaxConns < 1 || c.DBMaxConns > 1000 {
		errs = append(errs, fmt.Errorf("db-max-conns must be between 1 and 1000, got %d", c.DBMaxConns))
	}
	return errors.Join(errs...)
}

// Server configures taskq-server.
type Server struct {
	Common
	Listen          string
	APIToken        string
	Migrate         bool
	Cron            bool
	CronInterval    time.Duration
	ReclaimInterval time.Duration
	Retention       time.Duration
	ShutdownTimeout time.Duration
	// Args are the positional arguments left after flags.
	Args []string
}

// LoadServer parses server flags and environment.
func LoadServer(args []string, lookup func(string) (string, bool)) (Server, error) {
	var c Server
	l := NewLoader("taskq-server", lookup)
	c.bind(l)
	l.String(&c.Listen, "listen", "TASKQ_LISTEN", ":8900", "HTTP listen address for the API and /metrics")
	l.String(&c.APIToken, "api-token", "TASKQ_API_TOKEN", "", "bearer token required on /v1 routes (empty disables auth)")
	l.Bool(&c.Migrate, "migrate", "TASKQ_MIGRATE", true, "apply database migrations on startup")
	l.Bool(&c.Cron, "cron", "TASKQ_CRON", true, "run the cron scheduler (one replica leads at a time)")
	l.Duration(&c.CronInterval, "cron-interval", "TASKQ_CRON_INTERVAL", time.Second, "cron tick and leader-retry interval")
	l.Duration(&c.ReclaimInterval, "reclaim-interval", "TASKQ_RECLAIM_INTERVAL", 5*time.Second, "how often to reclaim expired leases")
	l.Duration(&c.Retention, "retention", "TASKQ_RETENTION", 7*24*time.Hour, "delete finished jobs older than this (0 keeps forever)")
	l.Duration(&c.ShutdownTimeout, "shutdown-timeout", "TASKQ_SHUTDOWN_TIMEOUT", 15*time.Second, "time allowed for in-flight HTTP requests on shutdown")
	if err := l.Parse(args); err != nil {
		return c, err
	}
	c.Args = l.FlagSet().Args()
	var errs []error
	errs = append(errs, c.validate())
	if c.CronInterval <= 0 || c.ReclaimInterval <= 0 {
		errs = append(errs, errors.New("cron-interval and reclaim-interval must be positive"))
	}
	if c.Retention < 0 {
		errs = append(errs, errors.New("retention must not be negative"))
	}
	return c, errors.Join(errs...)
}

// Worker configures taskq-worker.
type Worker struct {
	Common
	MetricsListen  string
	Queues         map[string]int
	LeaseTTL       time.Duration
	PollInterval   time.Duration
	ShutdownGrace  time.Duration
	JobTimeout     time.Duration
	WebhookSecret  string
	WebhookTimeout time.Duration
}

// LoadWorker parses worker flags and environment.
func LoadWorker(args []string, lookup func(string) (string, bool)) (Worker, error) {
	var c Worker
	var queues string
	l := NewLoader("taskq-worker", lookup)
	c.bind(l)
	l.String(&c.MetricsListen, "metrics-listen", "TASKQ_METRICS_LISTEN", ":8902", "listen address for /metrics and /healthz")
	l.String(&queues, "queues", "TASKQ_QUEUES", "default=4,webhooks=8,cpu=2", "queues to consume as name=concurrency,...")
	l.Duration(&c.LeaseTTL, "lease-ttl", "TASKQ_LEASE_TTL", 30*time.Second, "job lease duration; heartbeats renew it every third")
	l.Duration(&c.PollInterval, "poll-interval", "TASKQ_POLL_INTERVAL", time.Second, "idle wait between empty polls")
	l.Duration(&c.ShutdownGrace, "shutdown-grace", "TASKQ_SHUTDOWN_GRACE", 30*time.Second, "time running jobs get to finish on shutdown")
	l.Duration(&c.JobTimeout, "job-timeout", "TASKQ_JOB_TIMEOUT", 5*time.Minute, "maximum run time of one attempt (0 = none)")
	l.String(&c.WebhookSecret, "webhook-secret", "TASKQ_WEBHOOK_SECRET", "", "HMAC-SHA256 key for signing webhook deliveries")
	l.Duration(&c.WebhookTimeout, "webhook-timeout", "TASKQ_WEBHOOK_TIMEOUT", 10*time.Second, "HTTP timeout per webhook delivery")
	if err := l.Parse(args); err != nil {
		return c, err
	}
	var errs []error
	errs = append(errs, c.validate())
	q, err := ParseQueues(queues)
	if err != nil {
		errs = append(errs, fmt.Errorf("queues: %w", err))
	}
	c.Queues = q
	if c.LeaseTTL < 3*time.Second {
		errs = append(errs, fmt.Errorf("lease-ttl must be at least 3s, got %s", c.LeaseTTL))
	}
	if c.JobTimeout < 0 {
		errs = append(errs, errors.New("job-timeout must not be negative"))
	}
	return c, errors.Join(errs...)
}
