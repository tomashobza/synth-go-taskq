// Package fakehook is a webhook receiver for local development and tests. It
// records deliveries in memory, verifies signatures, and can be told to fail.
package fakehook

import (
	"crypto/hmac"
	"encoding/json"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/synthetics/go-taskq/internal/examples"
)

// Delivery is one received webhook.
type Delivery struct {
	Endpoint   string          `json:"endpoint"`
	DeliveryID string          `json:"delivery_id"`
	Event      string          `json:"event"`
	Body       json.RawMessage `json:"body"`
	Verified   bool            `json:"signature_verified"`
	Status     int             `json:"status"`
	ReceivedAt time.Time       `json:"received_at"`
}

// Receiver serves:
//
//	POST /hooks/{endpoint}          record a delivery; ?fail_rate=0.5 fails that share with 503
//	POST /status/{code}             always answer with code
//	GET  /deliveries[?endpoint=x]   list recorded deliveries
//	DELETE /deliveries              clear the log
type Receiver struct {
	Secret []byte
	Log    *slog.Logger
	// Rand returns [0,1); tests make failures deterministic with it.
	Rand func() float64
	// MaxKept bounds memory; older deliveries are dropped first.
	MaxKept int

	mu         sync.Mutex
	deliveries []Delivery
}

// Handler returns the HTTP handler.
func (rc *Receiver) Handler() http.Handler {
	if rc.Rand == nil {
		rc.Rand = rand.Float64
	}
	if rc.Log == nil {
		rc.Log = slog.New(slog.DiscardHandler)
	}
	if rc.MaxKept <= 0 {
		rc.MaxKept = 10_000
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /hooks/{endpoint}", rc.receive)
	mux.HandleFunc("POST /status/{code}", func(w http.ResponseWriter, r *http.Request) {
		code, err := strconv.Atoi(r.PathValue("code"))
		if err != nil || code < 200 || code > 599 {
			http.Error(w, "bad status", http.StatusBadRequest)
			return
		}
		w.WriteHeader(code)
	})
	mux.HandleFunc("GET /deliveries", rc.list)
	mux.HandleFunc("DELETE /deliveries", func(w http.ResponseWriter, _ *http.Request) {
		rc.mu.Lock()
		rc.deliveries = nil
		rc.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok\n")) })
	return mux
}

func (rc *Receiver) receive(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		http.Error(w, "body too large", http.StatusRequestEntityTooLarge)
		return
	}
	d := Delivery{
		Endpoint:   r.PathValue("endpoint"),
		DeliveryID: r.Header.Get(examples.HeaderDelivery),
		Event:      r.Header.Get(examples.HeaderEvent),
		Status:     http.StatusOK,
		ReceivedAt: time.Now().UTC(),
	}
	if json.Valid(body) {
		d.Body = body
	}
	if len(rc.Secret) > 0 {
		want := examples.Sign(rc.Secret, r.Header.Get(examples.HeaderTimestamp), body)
		d.Verified = hmac.Equal([]byte(want), []byte(r.Header.Get(examples.HeaderSignature)))
		if !d.Verified {
			d.Status = http.StatusUnauthorized
		}
	}
	if d.Status == http.StatusOK {
		if rate, err := strconv.ParseFloat(r.URL.Query().Get("fail_rate"), 64); err == nil && rc.Rand() < rate {
			d.Status = http.StatusServiceUnavailable
		}
	}
	rc.mu.Lock()
	rc.deliveries = append(rc.deliveries, d)
	if over := len(rc.deliveries) - rc.MaxKept; over > 0 {
		rc.deliveries = append([]Delivery(nil), rc.deliveries[over:]...)
	}
	rc.mu.Unlock()
	rc.Log.Info("webhook received", "endpoint", d.Endpoint, "delivery_id", d.DeliveryID, "event", d.Event, "status", d.Status)
	w.WriteHeader(d.Status)
}

func (rc *Receiver) list(w http.ResponseWriter, r *http.Request) {
	endpoint := r.URL.Query().Get("endpoint")
	rc.mu.Lock()
	out := make([]Delivery, 0, len(rc.deliveries))
	for _, d := range rc.deliveries {
		if endpoint == "" || d.Endpoint == endpoint {
			out = append(out, d)
		}
	}
	rc.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"deliveries": out})
}
