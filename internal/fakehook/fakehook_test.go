package fakehook_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/synthetics/go-taskq/internal/examples"
	"github.com/synthetics/go-taskq/internal/fakehook"
	"github.com/synthetics/go-taskq/pkg/taskq"
	"github.com/synthetics/go-taskq/pkg/worker"
)

func deliveries(t *testing.T, base string) []fakehook.Delivery {
	t.Helper()
	resp, err := http.Get(base + "/deliveries")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct{ Deliveries []fakehook.Delivery }
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out.Deliveries
}

func deliver(t *testing.T, secret, url string) error {
	t.Helper()
	h := &examples.Webhook{Client: http.DefaultClient, Secret: []byte(secret)}
	return h.Handle(context.Background(), &worker.Job{Job: taskq.Job{
		ID: 5, Kind: examples.KindWebhook,
		Payload: json.RawMessage(`{"url":"` + url + `","event":"user.created","body":{"id":1}}`),
	}})
}

func TestReceiverVerifiesSignatures(t *testing.T) {
	rc := &fakehook.Receiver{Secret: []byte("k")}
	srv := httptest.NewServer(rc.Handler())
	defer srv.Close()

	if err := deliver(t, "k", srv.URL+"/hooks/users"); err != nil {
		t.Fatalf("signed delivery: %v", err)
	}
	if err := deliver(t, "wrong", srv.URL+"/hooks/users"); !worker.IsPermanent(err) {
		t.Fatalf("bad signature should be rejected permanently (401): %v", err)
	}
	got := deliveries(t, srv.URL)
	if len(got) != 2 || !got[0].Verified || got[1].Verified || got[0].DeliveryID != "5" || got[0].Event != "user.created" {
		t.Fatalf("deliveries: %+v", got)
	}
	if string(got[0].Body) != `{"id":1}` {
		t.Fatalf("body: %s", got[0].Body)
	}
}

func TestReceiverFailRateAndStatus(t *testing.T) {
	rc := &fakehook.Receiver{Rand: func() float64 { return 0.4 }, MaxKept: 2}
	srv := httptest.NewServer(rc.Handler())
	defer srv.Close()
	if err := deliver(t, "", srv.URL+"/hooks/a?fail_rate=0.5"); err == nil || worker.IsPermanent(err) {
		t.Fatalf("simulated 503 should be retryable: %v", err)
	}
	if err := deliver(t, "", srv.URL+"/hooks/a?fail_rate=0.3"); err != nil {
		t.Fatalf("below fail rate: %v", err)
	}
	if err := deliver(t, "", srv.URL+"/status/410"); !worker.IsPermanent(err) {
		t.Fatalf("410: %v", err)
	}
	if err := deliver(t, "", srv.URL+"/hooks/b"); err != nil {
		t.Fatal(err)
	}
	got := deliveries(t, srv.URL)
	if len(got) != 2 || got[0].Endpoint != "a" || got[1].Endpoint != "b" {
		t.Fatalf("MaxKept should keep the newest two: %+v", got)
	}
	req, _ := http.NewRequest(http.MethodDelete, srv.URL+"/deliveries", nil)
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != http.StatusNoContent {
		t.Fatalf("clear: %v", err)
	}
	if len(deliveries(t, srv.URL)) != 0 {
		t.Fatal("not cleared")
	}
}
