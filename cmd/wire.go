package main

import (
	"encoding/json"
	"fmt"

	"whatever/internal/config"
	"whatever/internal/logger"
	reg "whatever/internal/registry"
)

// wire validates references between instantiated components, resolves the
// engine's dependencies and constructs it. Errors are accumulated rather than
// fatal; the engine is nil whenever any error was recorded.
func wire(cfg *config.Config, c *components, log *logger.Logger) (reg.Runnable, []error) {
	var errs []error

	if !reg.Engines.Has(cfg.Engine.Type) {
		errs = append(errs, fmt.Errorf("engine %q not registered", cfg.Engine.Type))
	}

	// 1. Resolve engine dependencies. The engine block's own keys stay untouched
	// under "options"; only resolved instances are injected here.
	engineOpts := cfg.Engine.Opts()
	engineOpts["_config"] = json.RawMessage(cfg.Raw) // for the engine's manifest
	engineOpts["_features"] = c.features
	engineOpts["_universes"] = c.universes

	engineOpts["_streams"] = c.streams
	engineOpts["_providers"] = c.providers

	if c.exporter != nil {
		engineOpts["_exporter"] = c.exporter
	}

	// 2. Create engine. Without a stream table, and so without providers, this is
	// a guaranteed failure, so it is skipped rather than attempted: the data
	// entry's error is already reported. The skip is reported as a consequence,
	// not counted as a config error of its own.
	if c.streams == nil || !reg.Engines.Has(cfg.Engine.Type) {
		log.Warn(fmt.Sprintf(
			"engine %q not constructed: unresolved dependencies; errors inside its "+
				"'options' block will surface once the above are fixed", cfg.Engine.Type))
		return nil, errs
	}

	// a joined error is reported per part, each its own config error
	eng, err := reg.Engines.Create(cfg.Engine.Type, engineOpts)
	if err != nil {
		for _, e := range parts(err) {
			errs = append(errs, fmt.Errorf("engine %q: %w", cfg.Engine.Type, e))
		}
		return nil, errs
	}

	if len(errs) > 0 {
		return nil, errs
	}
	return eng, nil
}
