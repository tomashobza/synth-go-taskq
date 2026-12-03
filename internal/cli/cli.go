// Package cli implements taskqctl, the command-line client for the taskq API.
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/synthetics/go-taskq/pkg/client"
	"github.com/synthetics/go-taskq/pkg/taskq"
)

const usage = `usage: taskqctl [global flags] <command> [flags] [args]

commands:
  enqueue  --queue Q --kind K [--payload JSON | --payload-file F] [--priority N]
           [--run-at RFC3339 | --delay D] [--unique-key KEY] [--max-attempts N]
  get      <job-id>
  list     [--queue Q] [--kind K] [--state S] [--limit N] [--cursor ID]
  cancel   <job-id>
  retry    <job-id>
  stats    [queue]
  pause    <queue>
  resume   <queue>
  cron     list | get <name> | delete <name>
  cron     set <name> --spec SPEC --queue Q --kind K [--payload JSON] [--priority N]
           [--max-attempts N] [--disabled]

global flags:
  --server URL     API base URL [$TASKQ_SERVER] (default http://localhost:8900)
  --token TOKEN    API bearer token [$TASKQ_API_TOKEN]
  --output FORMAT  table or json (default table)
`

// errUsage marks errors caused by bad command-line input (exit code 2).
var errUsage = errors.New("usage error")

func usageErr(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errUsage, fmt.Sprintf(format, args...))
}

type app struct {
	client *client.Client
	out    io.Writer
	json   bool
	stdin  io.Reader
	now    func() time.Time
}

// Env carries process inputs so tests can run the CLI in-process.
type Env struct {
	Stdin  io.Reader
	Stdout io.Writer
	Stderr io.Writer
	Getenv func(string) string
	Now    func() time.Time
}

// Run executes taskqctl with args (without the program name) and returns the
// process exit code.
func Run(ctx context.Context, args []string, env Env) int {
	if env.Getenv == nil {
		env.Getenv = os.Getenv
	}
	if env.Now == nil {
		env.Now = time.Now
	}
	err := run(ctx, args, env)
	switch {
	case err == nil:
		return 0
	case errors.Is(err, flag.ErrHelp):
		_, _ = io.WriteString(env.Stdout, usage)
		return 0
	case errors.Is(err, errUsage):
		fmt.Fprintf(env.Stderr, "taskqctl: %v\n\n%s", err, usage)
		return 2
	default:
		fmt.Fprintf(env.Stderr, "taskqctl: %v\n", err)
		return 1
	}
}

func run(ctx context.Context, args []string, env Env) error {
	global := flag.NewFlagSet("taskqctl", flag.ContinueOnError)
	global.SetOutput(io.Discard)
	server := global.String("server", or(env.Getenv("TASKQ_SERVER"), "http://localhost:8900"), "")
	token := global.String("token", env.Getenv("TASKQ_API_TOKEN"), "")
	output := global.String("output", "table", "")
	if err := global.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usageErr("%v", err)
	}
	if *output != "table" && *output != "json" {
		return usageErr("--output must be table or json")
	}
	rest := global.Args()
	if len(rest) == 0 {
		return usageErr("missing command")
	}
	c, err := client.New(*server, client.WithToken(*token))
	if err != nil {
		return usageErr("%v", err)
	}
	a := &app{client: c, out: env.Stdout, json: *output == "json", stdin: env.Stdin, now: env.Now}

	cmd, cmdArgs := rest[0], rest[1:]
	switch cmd {
	case "enqueue":
		return a.enqueue(ctx, cmdArgs)
	case "get":
		return a.byID(ctx, cmdArgs, a.client.Get)
	case "cancel":
		return a.byID(ctx, cmdArgs, a.client.Cancel)
	case "retry":
		return a.byID(ctx, cmdArgs, a.client.Retry)
	case "list":
		return a.list(ctx, cmdArgs)
	case "stats":
		return a.stats(ctx, cmdArgs)
	case "pause":
		return a.pause(ctx, cmdArgs, a.client.Pause)
	case "resume":
		return a.pause(ctx, cmdArgs, a.client.Resume)
	case "cron":
		return a.cron(ctx, cmdArgs)
	case "help":
		return flag.ErrHelp
	default:
		return usageErr("unknown command %q", cmd)
	}
}

func or(v, def string) string {
	if v != "" {
		return v
	}
	return def
}

func newFlags(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return fs
}

func parse(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return err
		}
		return usageErr("%s: %v", fs.Name(), err)
	}
	return nil
}

func oneArg(fs *flag.FlagSet, what string) (string, error) {
	if fs.NArg() != 1 {
		return "", usageErr("%s: expected exactly one %s", fs.Name(), what)
	}
	return fs.Arg(0), nil
}

func (a *app) emit(v any, table func(w *tabwriter.Writer)) error {
	if a.json {
		enc := json.NewEncoder(a.out)
		enc.SetIndent("", "  ")
		return enc.Encode(v)
	}
	tw := tabwriter.NewWriter(a.out, 0, 4, 2, ' ', 0)
	table(tw)
	return tw.Flush()
}

func (a *app) readPayload(inline, file string) (json.RawMessage, error) {
	if inline != "" && file != "" {
		return nil, usageErr("use either --payload or --payload-file, not both")
	}
	var raw []byte
	switch {
	case inline != "":
		raw = []byte(inline)
	case file == "-":
		b, err := io.ReadAll(io.LimitReader(a.stdin, taskq.MaxPayloadBytes+1))
		if err != nil {
			return nil, err
		}
		raw = b
	case file != "":
		b, err := os.ReadFile(file) //nolint:gosec // reading a user-named file is the point
		if err != nil {
			return nil, err
		}
		raw = b
	default:
		return nil, nil
	}
	if !json.Valid(raw) {
		return nil, usageErr("payload is not valid JSON")
	}
	return json.RawMessage(raw), nil
}

func (a *app) enqueue(ctx context.Context, args []string) error {
	fs := newFlags("enqueue")
	var req taskq.EnqueueRequest
	var payload, payloadFile, runAt string
	var delay time.Duration
	fs.StringVar(&req.Queue, "queue", "default", "")
	fs.StringVar(&req.Kind, "kind", "", "")
	fs.StringVar(&payload, "payload", "", "")
	fs.StringVar(&payloadFile, "payload-file", "", "")
	fs.IntVar(&req.Priority, "priority", 0, "")
	fs.StringVar(&runAt, "run-at", "", "")
	fs.DurationVar(&delay, "delay", 0, "")
	fs.StringVar(&req.UniqueKey, "unique-key", "", "")
	fs.IntVar(&req.MaxAttempts, "max-attempts", 0, "")
	if err := parse(fs, args); err != nil {
		return err
	}
	if req.Kind == "" {
		return usageErr("enqueue: --kind is required")
	}
	if fs.NArg() > 0 {
		return usageErr("enqueue: unexpected arguments %q", fs.Args())
	}
	p, err := a.readPayload(payload, payloadFile)
	if err != nil {
		return err
	}
	req.Payload = p
	switch {
	case runAt != "" && delay != 0:
		return usageErr("use either --run-at or --delay, not both")
	case runAt != "":
		t, err := time.Parse(time.RFC3339, runAt)
		if err != nil {
			return usageErr("--run-at: %v", err)
		}
		req.RunAt = &t
	case delay != 0:
		t := a.now().Add(delay)
		req.RunAt = &t
	}
	res, err := a.client.Enqueue(ctx, req)
	if err != nil {
		return err
	}
	return a.emit(res, func(w *tabwriter.Writer) {
		verb := "enqueued"
		if res.Duplicate {
			verb = "duplicate of active"
		}
		fmt.Fprintf(w, "%s job %d\tqueue=%s\tkind=%s\tstate=%s\trun_at=%s\n",
			verb, res.Job.ID, res.Job.Queue, res.Job.Kind, res.Job.State, res.Job.RunAt.Format(time.RFC3339))
	})
}

func (a *app) byID(ctx context.Context, args []string, op func(context.Context, int64) (taskq.Job, error)) error {
	fs := newFlags("job")
	if err := parse(fs, args); err != nil {
		return err
	}
	s, err := oneArg(fs, "job id")
	if err != nil {
		return err
	}
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id <= 0 {
		return usageErr("invalid job id %q", s)
	}
	job, err := op(ctx, id)
	if err != nil {
		return err
	}
	return a.emit(job, func(w *tabwriter.Writer) { jobDetail(w, job) })
}

func jobDetail(w io.Writer, j taskq.Job) {
	row := func(k string, v any) { fmt.Fprintf(w, "%s:\t%v\n", k, v) }
	row("id", j.ID)
	row("queue", j.Queue)
	row("kind", j.Kind)
	row("state", j.State)
	row("priority", j.Priority)
	row("attempts", fmt.Sprintf("%d/%d", j.Attempts, j.MaxAttempts))
	row("run_at", j.RunAt.Format(time.RFC3339))
	if j.UniqueKey != nil {
		row("unique_key", *j.UniqueKey)
	}
	if j.LeaseOwner != nil {
		row("lease_owner", *j.LeaseOwner)
	}
	if j.LastError != nil {
		row("last_error", firstLine(*j.LastError))
	}
	row("payload", string(j.Payload))
	if len(j.Result) > 0 {
		row("result", string(j.Result))
	}
	row("created_at", j.CreatedAt.Format(time.RFC3339))
	if j.FinishedAt != nil {
		row("finished_at", j.FinishedAt.Format(time.RFC3339))
	}
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}

func (a *app) list(ctx context.Context, args []string) error {
	fs := newFlags("list")
	var f taskq.ListFilter
	var state string
	fs.StringVar(&f.Queue, "queue", "", "")
	fs.StringVar(&f.Kind, "kind", "", "")
	fs.StringVar(&state, "state", "", "")
	fs.IntVar(&f.Limit, "limit", 20, "")
	fs.Int64Var(&f.BeforeID, "cursor", 0, "")
	if err := parse(fs, args); err != nil {
		return err
	}
	f.State = taskq.State(state)
	list, err := a.client.List(ctx, f)
	if err != nil {
		return err
	}
	return a.emit(list, func(w *tabwriter.Writer) {
		fmt.Fprintln(w, "ID\tQUEUE\tKIND\tSTATE\tPRI\tATTEMPTS\tRUN AT\tLAST ERROR")
		for _, j := range list.Jobs {
			lastErr := ""
			if j.LastError != nil {
				lastErr = truncate(firstLine(*j.LastError), 60)
			}
			fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%d\t%d/%d\t%s\t%s\n", j.ID, j.Queue, j.Kind, j.State, j.Priority,
				j.Attempts, j.MaxAttempts, j.RunAt.Format(time.RFC3339), lastErr)
		}
		if list.NextCursor != 0 {
			fmt.Fprintf(w, "more: --cursor %d\n", list.NextCursor)
		}
	})
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n-1]) + "…"
}

func (a *app) stats(ctx context.Context, args []string) error {
	fs := newFlags("stats")
	if err := parse(fs, args); err != nil {
		return err
	}
	var stats []taskq.QueueStats
	switch fs.NArg() {
	case 0:
		s, err := a.client.Queues(ctx)
		if err != nil {
			return err
		}
		stats = s
	case 1:
		s, err := a.client.Queue(ctx, fs.Arg(0))
		if err != nil {
			return err
		}
		stats = []taskq.QueueStats{s}
	default:
		return usageErr("stats: at most one queue")
	}
	return a.emit(stats, func(w *tabwriter.Writer) { statsTable(w, stats) })
}

func statsTable(w io.Writer, stats []taskq.QueueStats) {
	fmt.Fprintln(w, "QUEUE\tPAUSED\tPENDING\tRUNNING\tSUCCEEDED\tCANCELLED\tDEAD\tOLDEST PENDING")
	for _, q := range stats {
		fmt.Fprintf(w, "%s\t%t\t%d\t%d\t%d\t%d\t%d\t%s\n", q.Queue, q.Paused,
			q.Counts[taskq.StatePending], q.Counts[taskq.StateRunning], q.Counts[taskq.StateSucceeded],
			q.Counts[taskq.StateCancelled], q.Counts[taskq.StateDead],
			(time.Duration(q.OldestPendingAge * float64(time.Second))).Round(time.Second))
	}
}

func (a *app) pause(ctx context.Context, args []string, op func(context.Context, string) (taskq.QueueStats, error)) error {
	fs := newFlags("pause")
	if err := parse(fs, args); err != nil {
		return err
	}
	q, err := oneArg(fs, "queue name")
	if err != nil {
		return err
	}
	s, err := op(ctx, q)
	if err != nil {
		return err
	}
	return a.emit(s, func(w *tabwriter.Writer) { statsTable(w, []taskq.QueueStats{s}) })
}
