package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"whatever/internal/config"
	"whatever/internal/logger"
	proto "whatever/internal/protocol"
	reg "whatever/internal/registry"

	// side-effect imports
	_ "whatever/internal/domains/execution"
	_ "whatever/internal/domains/exporter"
	_ "whatever/internal/domains/features"
	_ "whatever/internal/domains/market"
	_ "whatever/internal/domains/provider"
	_ "whatever/internal/domains/risk"
	_ "whatever/internal/domains/universe"
	_ "whatever/internal/engine"
)

const defaultConfigPath = "configs/data_logger.json"

func main() {
	log := logger.NewLogger(logger.DefaultLoggerConfig())
	os.Exit(run(os.Args[1:], log))
}

/*
run parses args, loads and builds the config, then validates it, describes it or runs its engine. It
returns the exit code: 0 on success, 1 on config or run errors, 2 on a flag error.
*/
func run(args []string, log *logger.Logger) int {
	fs := flag.NewFlagSet("whatever", flag.ContinueOnError)
	configPath := fs.String("config", defaultConfigPath, "path to the config file")
	validateOnly := fs.Bool("validate-only", false,
		"validate the config and exit without running the engine")
	describePath := fs.String("describe", "",
		"write the config's manifest to this path and exit without running the engine")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}

	cfg, err := config.Load(*configPath)
	if err != nil {
		reportErrors(log, *configPath, []error{err})
		return 1
	}

	// Building checks that the setup can run: it lists each provider's assets and
	// asks the exporter whether it can write. It writes nothing, so a dry run stops
	// after it. Errors are collected rather than fatal so that one pass reports
	// every independent problem.
	eng, errs := build(cfg, log)
	if len(errs) > 0 {
		reportErrors(log, *configPath, errs)
		return 1
	}

	if *describePath != "" {
		if err := writeManifest(*describePath, eng.Describe()); err != nil {
			log.Error(err, fmt.Sprintf("%s: describe failed", *configPath))
			return 1
		}
		log.Info(fmt.Sprintf("%s: manifest written to %s", *configPath, *describePath))
		return 0
	}

	if *validateOnly {
		log.Info(fmt.Sprintf("%s: config valid", *configPath))
		return 0
	}

	ctx, cancel := signal.NotifyContext(context.Background(),
		syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	log.Info(fmt.Sprintf("whtv starting with engine: %s", cfg.Engine.Type))

	if err := eng.Run(ctx); err != nil {
		log.Error(err, "engine stopped with error")
		return 1
	}

	log.Info("whtv shutdown complete")
	return 0
}

// writeManifest writes m, encoded, to path, creating its directory.
func writeManifest(path string, m proto.Manifest) error {
	b, err := m.Encode()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}

	// owner-only, as a run's rows: it embeds the config verbatim
	return os.WriteFile(path, b, 0o600)
}

// parts returns a joined error's parts, or err alone.
func parts(err error) []error {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		return joined.Unwrap()
	}
	return []error{err}
}

// reportErrors logs each config error on its own line, a joined error split into its parts, then
// their count.
func reportErrors(log *logger.Logger, path string, errs []error) {
	var all []error
	for _, err := range errs {
		all = append(all, parts(err)...)
	}

	for _, e := range all {
		log.Error(e, fmt.Sprintf("%s: %v", path, e))
	}
	log.Error(fmt.Errorf("%d config error(s)", len(all)),
		fmt.Sprintf("%s: %d config error(s)", path, len(all)))
}

// build instantiates every enabled component and wires the engine. Errors from
// both phases are merged; the engine is nil whenever any error was recorded.
func build(cfg *config.Config, log *logger.Logger) (reg.Runnable, []error) {
	c, errs := instantiate(cfg, log)
	eng, wireErrs := wire(cfg, c, log)
	errs = append(errs, wireErrs...)
	if len(errs) > 0 {
		return nil, errs
	}
	return eng, nil
}
