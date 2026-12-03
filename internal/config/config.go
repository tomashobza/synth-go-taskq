// Package config binds command-line flags with environment-variable defaults.
// Precedence: flag, then environment, then the built-in default.
package config

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Loader registers flags whose defaults come from the environment.
type Loader struct {
	fs     *flag.FlagSet
	lookup func(string) (string, bool)
	errs   []error
}

// NewLoader creates a loader for a command. lookup is usually os.LookupEnv.
func NewLoader(name string, lookup func(string) (string, bool)) *Loader {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	return &Loader{fs: fs, lookup: lookup}
}

// FlagSet exposes the underlying flag set, e.g. for usage output.
func (l *Loader) FlagSet() *flag.FlagSet { return l.fs }

func (l *Loader) env(name string) (string, bool) {
	if name == "" {
		return "", false
	}
	v, ok := l.lookup(name)
	return v, ok && v != ""
}

func usage(u, env string) string {
	if env == "" {
		return u
	}
	return u + " [$" + env + "]"
}

// String binds a string flag.
func (l *Loader) String(p *string, name, env, def, help string) {
	if v, ok := l.env(env); ok {
		def = v
	}
	l.fs.StringVar(p, name, def, usage(help, env))
}

// Int binds an int flag.
func (l *Loader) Int(p *int, name, env string, def int, help string) {
	if v, ok := l.env(env); ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			l.errs = append(l.errs, fmt.Errorf("$%s: invalid integer %q", env, v))
		} else {
			def = n
		}
	}
	l.fs.IntVar(p, name, def, usage(help, env))
}

// Duration binds a time.Duration flag.
func (l *Loader) Duration(p *time.Duration, name, env string, def time.Duration, help string) {
	if v, ok := l.env(env); ok {
		d, err := time.ParseDuration(v)
		if err != nil {
			l.errs = append(l.errs, fmt.Errorf("$%s: invalid duration %q", env, v))
		} else {
			def = d
		}
	}
	l.fs.DurationVar(p, name, def, usage(help, env))
}

// Bool binds a bool flag.
func (l *Loader) Bool(p *bool, name, env string, def bool, help string) {
	if v, ok := l.env(env); ok {
		b, err := strconv.ParseBool(v)
		if err != nil {
			l.errs = append(l.errs, fmt.Errorf("$%s: invalid boolean %q", env, v))
		} else {
			def = b
		}
	}
	l.fs.BoolVar(p, name, def, usage(help, env))
}

// Parse parses args and reports any environment parse errors together.
func (l *Loader) Parse(args []string) error {
	if err := l.fs.Parse(args); err != nil {
		return err
	}
	return errors.Join(l.errs...)
}

// ParseQueues parses "emails=4,webhooks=8" into queue concurrency. A bare
// name gets concurrency 1.
func ParseQueues(s string) (map[string]int, error) {
	out := map[string]int{}
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		name, num, hasNum := strings.Cut(part, "=")
		name = strings.TrimSpace(name)
		n := 1
		if hasNum {
			var err error
			n, err = strconv.Atoi(strings.TrimSpace(num))
			if err != nil || n < 1 {
				return nil, fmt.Errorf("queue %q: concurrency must be a positive integer, got %q", name, num)
			}
		}
		if name == "" {
			return nil, fmt.Errorf("empty queue name in %q", s)
		}
		if _, dup := out[name]; dup {
			return nil, fmt.Errorf("queue %q listed twice", name)
		}
		out[name] = n
	}
	if len(out) == 0 {
		return nil, errors.New("no queues configured")
	}
	return out, nil
}
