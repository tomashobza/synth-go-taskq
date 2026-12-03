// Package examples contains the handlers taskq-worker ships with: webhook
// delivery and two CPU-bound jobs.
package examples

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/synthetics/go-taskq/pkg/worker"
)

// Kinds registered by Register.
const (
	KindWebhook   = "webhook.deliver"
	KindPrimes    = "cpu.primes"
	KindHashChain = "cpu.hashchain"
)

// Options configure the example handlers.
type Options struct {
	// WebhookSecret signs deliveries; empty disables the signature header.
	WebhookSecret string
	// HTTPClient is used for webhook delivery; it should carry a timeout.
	HTTPClient *http.Client
}

// Register adds every example handler to w.
func Register(w *worker.Worker, opts Options) {
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: 10 * time.Second}
	}
	wh := &Webhook{Client: opts.HTTPClient, Secret: []byte(opts.WebhookSecret)}
	w.Register(KindWebhook, wh)
	w.RegisterFunc(KindPrimes, Primes)
	w.RegisterFunc(KindHashChain, HashChain)
}

// WebhookPayload is the job payload for webhook.deliver.
type WebhookPayload struct {
	URL   string          `json:"url"`
	Event string          `json:"event"`
	Body  json.RawMessage `json:"body"`
}

// Webhook POSTs a JSON event to a subscriber URL.
type Webhook struct {
	Client *http.Client
	Secret []byte
}

// Signature headers sent with every delivery.
const (
	HeaderSignature = "X-Taskq-Signature"
	HeaderDelivery  = "X-Taskq-Delivery"
	HeaderEvent     = "X-Taskq-Event"
	HeaderTimestamp = "X-Taskq-Timestamp"
)

// Sign returns the hex HMAC-SHA256 of "timestamp.body". Including the
// timestamp lets receivers reject replays of old deliveries.
func Sign(secret []byte, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(timestamp))
	mac.Write([]byte("."))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

// Handle implements worker.Handler.
func (h *Webhook) Handle(ctx context.Context, job *worker.Job) error {
	var p WebhookPayload
	if err := job.Decode(&p); err != nil {
		return err
	}
	u, err := url.Parse(p.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return worker.Permanent(fmt.Errorf("webhook url %q must be an absolute http(s) URL", p.URL))
	}
	if p.Event == "" {
		return worker.Permanent(errors.New("webhook event is required"))
	}
	body := []byte(p.Body)
	if len(body) == 0 {
		body = []byte("{}")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return worker.Permanent(err)
	}
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "taskq-webhook/1")
	// The delivery id is the job id so receivers can dedupe retries.
	req.Header.Set(HeaderDelivery, strconv.FormatInt(job.ID, 10))
	req.Header.Set(HeaderEvent, p.Event)
	req.Header.Set(HeaderTimestamp, ts)
	if len(h.Secret) > 0 {
		req.Header.Set(HeaderSignature, Sign(h.Secret, ts, body))
	}

	start := time.Now()
	resp, err := h.Client.Do(req)
	if err != nil {
		return fmt.Errorf("deliver %s: %w", p.Event, err)
	}
	defer func() { _ = resp.Body.Close() }()
	// Drain a bounded amount so the connection can be reused.
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	elapsed := time.Since(start)

	switch code := resp.StatusCode; {
	case code >= 200 && code < 300:
		return job.SetResult(map[string]any{"status": code, "duration_ms": elapsed.Milliseconds()})
	case code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable:
		err := fmt.Errorf("receiver returned %d", code)
		if d, ok := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok {
			return worker.RetryAfter(err, d)
		}
		return err
	case code == http.StatusRequestTimeout || code >= 500:
		return fmt.Errorf("receiver returned %d: %s", code, snippet)
	default:
		// Other 4xx mean the receiver rejected the request itself; repeating
		// the same bytes will not change the answer.
		return worker.Permanent(fmt.Errorf("receiver rejected delivery with %d: %s", code, snippet))
	}
}

// parseRetryAfter accepts delta-seconds or an HTTP date, capped at one day.
func parseRetryAfter(v string, now time.Time) (time.Duration, bool) {
	if v == "" {
		return 0, false
	}
	var d time.Duration
	if secs, err := strconv.Atoi(v); err == nil {
		if secs < 0 {
			return 0, false
		}
		d = time.Duration(min(secs, 86400)) * time.Second
	} else if t, err := http.ParseTime(v); err == nil {
		d = max(t.Sub(now), 0)
	} else {
		return 0, false
	}
	return min(d, 24*time.Hour), true
}
