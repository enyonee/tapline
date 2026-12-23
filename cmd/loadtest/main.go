//go:build loadtest

// Command loadtest measures one listener replica against local fake sources and a fake internal API.
// It never reaches a public service: every source listens on 127.0.0.1. Build: go build -tags loadtest ./cmd/loadtest.
//
//	loadtest run -out DIR mix-500-r1-p2 ws-2000-r10-p7 mix-500-r1-p2-noisy mix-500-r1-p2-restart
//	loadtest listener -api URL -health ADDR   (started by run as the measured process)
//	loadtest ingest -api URL -conns FILE -rate 200 -batch 1   (signed batches straight to the API intake)
package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: loadtest run|listener|ingest ...")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "listener":
		err = runListener(os.Args[2:])
	case "run":
		err = runScenarios(os.Args[2:])
	case "ingest":
		err = runIngest(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "loadtest:", err)
		os.Exit(1)
	}
}
