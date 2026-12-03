package client_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/synthetics/go-taskq/pkg/client"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

func TestNewRejectsBadURL(t *testing.T) {
	for _, u := range []string{"", "localhost:8900", "://x"} {
		if _, err := client.New(u); err == nil {
			t.Errorf("%q: expected error", u)
		}
	}
}

func TestRequestShape(t *testing.T) {
	var gotAuth, gotQuery, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth, gotQuery, gotPath = r.Header.Get("Authorization"), r.URL.RawQuery, r.URL.Path
		_, _ = w.Write([]byte(`{"jobs":[{"id":3,"state":"dead"}],"next_cursor":3}`))
	}))
	defer srv.Close()
	c, _ := client.New(srv.URL+"/", client.WithToken("t"))
	list, err := c.List(context.Background(), taskq.ListFilter{Queue: "a b", State: taskq.StateDead, BeforeID: 9, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer t" || gotPath != "/v1/jobs" || gotQuery != "cursor=9&limit=2&queue=a+b&state=dead" {
		t.Fatalf("auth=%q path=%q query=%q", gotAuth, gotPath, gotQuery)
	}
	if len(list.Jobs) != 1 || list.Jobs[0].State != taskq.StateDead || list.NextCursor != 3 {
		t.Fatalf("decoded %+v", list)
	}
}

func TestErrorDecoding(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/jobs/1":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":"not_found","message":"not found"}}`))
		case "/v1/jobs/2/cancel":
			w.WriteHeader(http.StatusConflict)
			_, _ = w.Write([]byte(`{"error":{"code":"conflict","message":"already dead"}}`))
		default:
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte("upstream exploded\n"))
		}
	}))
	defer srv.Close()
	c, _ := client.New(srv.URL)
	ctx := context.Background()
	if _, err := c.Get(ctx, 1); !errors.Is(err, taskq.ErrNotFound) {
		t.Fatalf("404: %v", err)
	}
	if _, err := c.Cancel(ctx, 2); !errors.Is(err, taskq.ErrConflict) || errors.Is(err, taskq.ErrNotFound) {
		t.Fatalf("409: %v", err)
	}
	_, err := c.Queues(ctx)
	var ae *client.APIError
	if !errors.As(err, &ae) || ae.Status != 502 || ae.Message != "upstream exploded" {
		t.Fatalf("502: %#v", err)
	}
}
