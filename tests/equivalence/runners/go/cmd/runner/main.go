// Command runner executes OpenTelemetry SDK Equivalence Test Specification scenarios
// in either --mode reference (official Go OTel SDK -> OTLP/gRPC) or --mode mmap
// (otlp-mmap Go SDK -> .otlp shared memory).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/jsuereth/otlp-mmap/tests/equivalence/runners/go/internal/harness"
	"github.com/jsuereth/otlp-mmap/tests/equivalence/runners/go/scenarios"
)

func main() {
	var (
		mode       string
		scenarioID string
		endpoint   string
		mmapFile   string
		mmapDir    string
		configPath string
		listOnly   bool
	)

	flag.StringVar(&mode, "mode", "", "Execution mode: reference or mmap")
	flag.StringVar(&scenarioID, "scenario", "", "Scenario ID (e.g. A1, B3, C5, D2, E3, F1_trace_based, G3, H2)")
	flag.StringVar(&endpoint, "endpoint", "", "OTLP/gRPC endpoint URL for --mode reference (e.g. http://127.0.0.1:4317)")
	flag.StringVar(&mmapFile, "mmap-file", "", "Target .otlp shared-memory file path for --mode mmap")
	flag.StringVar(&mmapDir, "mmap-dir", "", "Target directory for multi-file scenarios (e.g. H2) in --mode mmap")
	flag.StringVar(&configPath, "config", "", "Optional path to OTel 1.0 declarative YAML config")
	flag.BoolVar(&listOnly, "list", false, "List all supported scenario IDs and exit")
	flag.Parse()

	if listOnly {
		for _, d := range scenarios.All() {
			fmt.Printf("%s\t[%s]\t%s\n", d.ID, d.Suite, d.Title)
		}
		return
	}

	if scenarioID == "" {
		fmt.Fprintln(os.Stderr, "error: --scenario is required (use --list to inspect available scenarios)")
		os.Exit(2)
	}

	desc, err := scenarios.Resolve(scenarioID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(2)
	}

	opts := harness.Options{
		Mode:       strings.ToLower(strings.TrimSpace(mode)),
		ScenarioID: desc.ID,
		Endpoint:   endpoint,
		MmapFile:   mmapFile,
		MmapDir:    mmapDir,
		ConfigPath: configPath,
	}

	ctx := context.Background()
	switch opts.Mode {
	case "reference":
		err = harness.RunReference(ctx, desc, opts)
	case "mmap":
		err = harness.RunMmap(ctx, desc, opts)
	default:
		fmt.Fprintf(os.Stderr, "error: invalid --mode %q (expected 'reference' or 'mmap')\n", mode)
		os.Exit(2)
	}

	if err != nil {
		fmt.Fprintf(os.Stderr, "scenario %s (%s) failed: %v\n", desc.ID, opts.Mode, err)
		os.Exit(1)
	}
}
