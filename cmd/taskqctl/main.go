// Command taskqctl is the command-line client for the taskq API.
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"

	"github.com/synthetics/go-taskq/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := cli.Run(ctx, os.Args[1:], cli.Env{Stdin: os.Stdin, Stdout: os.Stdout, Stderr: os.Stderr})
	stop()
	os.Exit(code)
}
