package cli

import (
	"context"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/synthetics/go-taskq/pkg/taskq"
)

func (a *app) cron(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return usageErr("cron: missing subcommand (list, get, set, delete)")
	}
	sub, args := args[0], args[1:]
	switch sub {
	case "list":
		list, err := a.client.ListCron(ctx)
		if err != nil {
			return err
		}
		return a.emit(list, func(w *tabwriter.Writer) {
			fmt.Fprintln(w, "NAME\tSPEC\tQUEUE\tKIND\tENABLED\tNEXT RUN\tLAST RUN")
			for _, c := range list {
				fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%t\t%s\t%s\n", c.Name, c.Spec, c.Queue, c.Kind, c.Enabled, ts(c.NextRunAt), ts(c.LastRunAt))
			}
		})
	case "get":
		fs := newFlags("cron get")
		if err := parse(fs, args); err != nil {
			return err
		}
		name, err := oneArg(fs, "schedule name")
		if err != nil {
			return err
		}
		c, err := a.client.GetCron(ctx, name)
		if err != nil {
			return err
		}
		return a.emit(c, func(w *tabwriter.Writer) { cronDetail(w, c) })
	case "set":
		return a.cronSet(ctx, args)
	case "delete":
		fs := newFlags("cron delete")
		if err := parse(fs, args); err != nil {
			return err
		}
		name, err := oneArg(fs, "schedule name")
		if err != nil {
			return err
		}
		if err := a.client.DeleteCron(ctx, name); err != nil {
			return err
		}
		return a.emit(map[string]string{"deleted": name}, func(w *tabwriter.Writer) {
			fmt.Fprintf(w, "deleted schedule %s\n", name)
		})
	default:
		return usageErr("cron: unknown subcommand %q", sub)
	}
}

func (a *app) cronSet(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "" || args[0][0] == '-' {
		return usageErr("cron set: schedule name must come first")
	}
	name, args := args[0], args[1:]
	fs := newFlags("cron set")
	var in taskq.CronInput
	var payload string
	var disabled bool
	fs.StringVar(&in.Spec, "spec", "", "")
	fs.StringVar(&in.Queue, "queue", "default", "")
	fs.StringVar(&in.Kind, "kind", "", "")
	fs.StringVar(&payload, "payload", "", "")
	fs.IntVar(&in.Priority, "priority", 0, "")
	fs.IntVar(&in.MaxAttempts, "max-attempts", 0, "")
	fs.BoolVar(&disabled, "disabled", false, "")
	if err := parse(fs, args); err != nil {
		return err
	}
	if in.Spec == "" || in.Kind == "" {
		return usageErr("cron set: --spec and --kind are required")
	}
	p, err := a.readPayload(payload, "")
	if err != nil {
		return err
	}
	in.Payload = p
	enabled := !disabled
	in.Enabled = &enabled
	c, err := a.client.PutCron(ctx, name, in)
	if err != nil {
		return err
	}
	return a.emit(c, func(w *tabwriter.Writer) { cronDetail(w, c) })
}

func cronDetail(w io.Writer, c taskq.CronSchedule) {
	row := func(k string, v any) { fmt.Fprintf(w, "%s:\t%v\n", k, v) }
	row("name", c.Name)
	row("spec", c.Spec)
	row("queue", c.Queue)
	row("kind", c.Kind)
	row("payload", string(c.Payload))
	row("enabled", c.Enabled)
	row("next_run_at", ts(c.NextRunAt))
	row("last_run_at", ts(c.LastRunAt))
}

func ts(t *time.Time) string {
	if t == nil {
		return "-"
	}
	return t.UTC().Format(time.RFC3339)
}
