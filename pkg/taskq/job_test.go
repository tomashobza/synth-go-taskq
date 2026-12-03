package taskq_test

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

func TestNormalizeDefaults(t *testing.T) {
	r := taskq.EnqueueRequest{Queue: "emails", Kind: "send.v2"}
	if err := r.Normalize(); err != nil {
		t.Fatal(err)
	}
	if r.MaxAttempts != taskq.DefaultMaxAttempts || string(r.Payload) != "{}" {
		t.Fatalf("defaults: %+v", r)
	}
}

func TestNormalizeErrors(t *testing.T) {
	ok := func() taskq.EnqueueRequest { return taskq.EnqueueRequest{Queue: "q", Kind: "k"} }
	cases := []struct {
		field  string
		mutate func(*taskq.EnqueueRequest)
	}{
		{"queue", func(r *taskq.EnqueueRequest) { r.Queue = "" }},
		{"queue", func(r *taskq.EnqueueRequest) { r.Queue = "has space" }},
		{"queue", func(r *taskq.EnqueueRequest) { r.Queue = strings.Repeat("q", 129) }},
		{"kind", func(r *taskq.EnqueueRequest) { r.Kind = "-leading-dash" }},
		{"priority", func(r *taskq.EnqueueRequest) { r.Priority = taskq.MinPriority - 1 }},
		{"max_attempts", func(r *taskq.EnqueueRequest) { r.MaxAttempts = taskq.MaxMaxAttempts + 1 }},
		{"unique_key", func(r *taskq.EnqueueRequest) { r.UniqueKey = strings.Repeat("k", 256) }},
		{"payload", func(r *taskq.EnqueueRequest) { r.Payload = json.RawMessage("{") }},
		{"payload", func(r *taskq.EnqueueRequest) {
			r.Payload = json.RawMessage(`"` + strings.Repeat("x", taskq.MaxPayloadBytes) + `"`)
		}},
	}
	for _, c := range cases {
		r := ok()
		c.mutate(&r)
		err := r.Normalize()
		var ve *taskq.ValidationError
		if !errors.As(err, &ve) || ve.Field != c.field {
			t.Errorf("want %s error, got %v", c.field, err)
		}
	}
}

func TestValidNameAcceptsCommonForms(t *testing.T) {
	for _, n := range []string{"default", "webhook.deliver", "cron:nightly", "a-b_c", "Q1"} {
		if !taskq.ValidName(n) {
			t.Errorf("%q rejected", n)
		}
	}
}

func TestStates(t *testing.T) {
	for _, s := range taskq.AllStates {
		if !s.Valid() {
			t.Errorf("%s invalid", s)
		}
	}
	if taskq.State("retrying").Valid() {
		t.Error("unknown state accepted")
	}
	terminal := map[taskq.State]bool{taskq.StateSucceeded: true, taskq.StateCancelled: true, taskq.StateDead: true}
	for _, s := range taskq.AllStates {
		if s.Terminal() != terminal[s] {
			t.Errorf("%s: Terminal() = %v", s, s.Terminal())
		}
	}
}
