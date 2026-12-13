package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"

	"consensus"
)

func main() {
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	if err := consensus.RunLivePostgresDemo(ctx, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "raft-demo: %v\n", err)
		os.Exit(1)
	}
}
