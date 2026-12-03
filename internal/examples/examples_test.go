package examples

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/synthetics/go-taskq/pkg/taskq"
	"github.com/synthetics/go-taskq/pkg/worker"
)

func job(kind, payload string) *worker.Job {
	return &worker.Job{Job: taskq.Job{ID: 99, Kind: kind, Payload: json.RawMessage(payload), Attempts: 1}}
}

func TestWebhookDeliversSignedRequest(t *testing.T) {
	secret := []byte("shh")
	var got *http.Request
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()

	h := &Webhook{Client: srv.Client(), Secret: secret}
	j := job(KindWebhook, `{"url":"`+srv.URL+`/hook","event":"order.paid","body":{"order":42}}`)
	if err := h.Handle(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	if got.Method != http.MethodPost || got.URL.Path != "/hook" || string(gotBody) != `{"order":42}` {
		t.Fatalf("request: %s %s %s", got.Method, got.URL.Path, gotBody)
	}
	if got.Header.Get(HeaderDelivery) != "99" || got.Header.Get(HeaderEvent) != "order.paid" {
		t.Fatalf("headers: %v", got.Header)
	}
	want := Sign(secret, got.Header.Get(HeaderTimestamp), gotBody)
	if got.Header.Get(HeaderSignature) != want {
		t.Fatalf("signature %q, want %q", got.Header.Get(HeaderSignature), want)
	}
	var res map[string]any
	if err := json.Unmarshal(j.Result(), &res); err != nil || res["status"] != float64(202) {
		t.Fatalf("result %s (%v)", j.Result(), err)
	}
}

func TestWebhookStatusHandling(t *testing.T) {
	cases := []struct {
		status     int
		retryAfter string
		wantErr    bool
		permanent  bool
	}{
		{200, "", false, false},
		{204, "", false, false},
		{400, "", true, true},
		{410, "", true, true},
		{408, "", true, false},
		{429, "7", true, false},
		{500, "", true, false},
		{503, "", true, false},
	}
	for _, c := range cases {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if c.retryAfter != "" {
				w.Header().Set("Retry-After", c.retryAfter)
			}
			w.WriteHeader(c.status)
		}))
		h := &Webhook{Client: srv.Client()}
		err := h.Handle(context.Background(), job(KindWebhook, `{"url":"`+srv.URL+`","event":"e"}`))
		srv.Close()
		if (err != nil) != c.wantErr || worker.IsPermanent(err) != c.permanent {
			t.Errorf("status %d: err=%v permanent=%v", c.status, err, worker.IsPermanent(err))
		}
	}
}

func TestWebhookRejectsBadPayloads(t *testing.T) {
	h := &Webhook{Client: http.DefaultClient}
	for _, p := range []string{
		`{"url":"ftp://x/y","event":"e"}`,
		`{"url":"/relative","event":"e"}`,
		`{"url":"http://example.invalid"}`,
		`not json`,
	} {
		if err := h.Handle(context.Background(), job(KindWebhook, p)); !worker.IsPermanent(err) {
			t.Errorf("%s: got %v, want permanent error", p, err)
		}
	}
}

func TestWebhookNetworkErrorIsRetryable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	url := srv.URL
	srv.Close()
	h := &Webhook{Client: &http.Client{Timeout: time.Second}}
	err := h.Handle(context.Background(), job(KindWebhook, `{"url":"`+url+`","event":"e"}`))
	if err == nil || worker.IsPermanent(err) {
		t.Fatalf("got %v, want retryable error", err)
	}
}

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		in   string
		want time.Duration
		ok   bool
	}{
		{"", 0, false},
		{"30", 30 * time.Second, true},
		{"-5", 0, false},
		{"99999999999", 24 * time.Hour, true},
		{now.Add(time.Minute).Format(http.TimeFormat), time.Minute, true},
		{now.Add(-time.Minute).Format(http.TimeFormat), 0, true},
		{"soon", 0, false},
	}
	for _, c := range cases {
		got, ok := parseRetryAfter(c.in, now)
		if got != c.want || ok != c.ok {
			t.Errorf("%q: got %v %v, want %v %v", c.in, got, ok, c.want, c.ok)
		}
	}
}

func TestPrimes(t *testing.T) {
	cases := map[int]PrimesResult{
		2:         {1, 2},
		10:        {4, 7},
		100:       {25, 97},
		1_000_000: {78498, 999983},
	}
	for limit, want := range cases {
		got, err := countPrimes(context.Background(), limit)
		if err != nil || got != want {
			t.Errorf("limit %d: got %+v %v, want %+v", limit, got, err, want)
		}
	}
	j := job(KindPrimes, `{"limit":30}`)
	if err := Primes(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	if string(j.Result()) != `{"count":10,"largest":29}` {
		t.Fatalf("result %s", j.Result())
	}
	for _, p := range []string{`{"limit":1}`, `{"limit":100000000}`} {
		if err := Primes(context.Background(), job(KindPrimes, p)); !worker.IsPermanent(err) {
			t.Errorf("%s: got %v, want permanent", p, err)
		}
	}
}

func TestCPUJobsHonourCancellation(t *testing.T) {
	ctx, cancel := context.WithCancelCause(context.Background())
	cause := errors.New("stop now")
	cancel(cause)
	if _, err := countPrimes(ctx, 5_000_000); !errors.Is(err, cause) {
		t.Fatalf("primes: %v", err)
	}
	if _, err := hashChain(ctx, []byte("x"), 1_000_000); !errors.Is(err, cause) {
		t.Fatalf("hashchain: %v", err)
	}
}

func TestHashChain(t *testing.T) {
	one := sha256.Sum256([]byte("seed"))
	two := sha256.Sum256(one[:])
	for rounds, want := range map[int][32]byte{1: one, 2: two} {
		got, err := hashChain(context.Background(), []byte("seed"), rounds)
		if err != nil || got != hex.EncodeToString(want[:]) {
			t.Errorf("rounds %d: got %s %v", rounds, got, err)
		}
	}
	j := job(KindHashChain, `{"seed":"seed","rounds":2}`)
	if err := HashChain(context.Background(), j); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(j.Result()), hex.EncodeToString(two[:])) {
		t.Fatalf("result %s", j.Result())
	}
	for _, p := range []string{`{"seed":"","rounds":2}`, `{"seed":"x","rounds":0}`} {
		if err := HashChain(context.Background(), job(KindHashChain, p)); !worker.IsPermanent(err) {
			t.Errorf("%s: got %v, want permanent", p, err)
		}
	}
}
