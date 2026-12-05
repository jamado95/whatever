package main

import (
	"fmt"
	"maps"

	"whatever/internal/config"
	"whatever/internal/logger"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	reg "whatever/internal/registry"
)

// components holds every instantiated component, keyed the way wiring resolves them.
type components struct {
	subscriptions []proto.Subscription          // built and unique, as configured; nil when one failed
	streams       *proto.Streams                // built once from the subscriptions; nil without them
	providers     map[string]proto.DataProvider // by config name
	strategies    map[string]proto.Strategy     // by type
	features      []proto.Feature
	featuresV2    []feature.Spec            // the feature engine's variants, from reg.FeatureTypes
	universes     map[string]proto.Universe // the universes built without error, by name
	exporter      proto.Exporter            // data_logger's (reg.Exporters); nil when absent or disabled
	exporterV2    proto.ExporterV2          // data_logger_v2's (reg.ExportersV2); likewise
}

// instantiate constructs every enabled component from the registries,
// accumulating errors instead of stopping at the first. The returned
// components are never nil, so wiring can still report reference errors in
// the same pass.
func instantiate(cfg *config.Config, log *logger.Logger) (*components, []error) {
	var errs []error
	c := &components{
		universes:  make(map[string]proto.Universe),
		providers:  make(map[string]proto.DataProvider),
		strategies: make(map[string]proto.Strategy),
		features:   make([]proto.Feature, 0),
	}

	// 0. Subscriptions, then the stream table and the universes built from the registry over it;
	// feature specs use only those built. A subscription failing to build leaves neither: they would
	// only restate its error.
	errs = append(errs, c.addSubscriptions(cfg.Subscriptions)...)
	if c.subscriptions != nil {
		c.streams = proto.NewStreams(c.subscriptions)
		for _, uc := range cfg.Universes {
			errs = append(errs, c.addUniverse(uc, cfg.Features)...)
		}
	}

	// 1. Providers
	for _, pc := range cfg.Providers {
		if err := c.addProvider(pc, log); err != nil {
			errs = append(errs, err)
		}
	}

	// 2.1 Features: the originals, one per variant, for data_logger
	for _, fc := range cfg.Features {
		if ferrs := c.addFeature(fc, log); len(ferrs) != 0 {
			errs = append(errs, ferrs...)
		}
	}

	// 2.2 Feature specs: the feature engine's variants, from the same entries. An unregistered type
	// is reported here only; until the originals retire, a bad option on a type in both registries
	// is reported by both.
	for _, fc := range cfg.Features {
		if ferrs := c.addFeatureV2(fc, log); len(ferrs) != 0 {
			errs = append(errs, ferrs...)
		}
	}

	// 3. Strategies
	for _, sc := range cfg.Strategies {
		if serr := c.addStrategy(sc, log); serr != nil {
			errs = append(errs, serr)
		}
	}

	// 4. Exporter (optional)
	if err := c.addExporter(cfg.Engine, log); err != nil {
		errs = append(errs, err)
	}

	return c, errs
}

/*
addSubscriptions builds each entry of cfg with proto.NewSubscription into c.subscriptions, in order.
An invalid entry and a duplicate of an earlier one are errors, prefixed subscriptions[i]; an invalid
entry is not checked for duplicates, but a later valid copy of it is. Any error leaves
c.subscriptions nil.
*/
func (c *components) addSubscriptions(cfg []config.SubscriptionConfig) []error {
	var errs []error
	subs := make([]proto.Subscription, 0, len(cfg))
	seen := make(map[string]bool, len(cfg))

	for i, sc := range cfg {
		s, verrs := proto.NewSubscription(sc.Symbol, sc.Timeframe, sc.Provider, sc.Derive)
		at := fmt.Sprintf("subscriptions[%d]", i)
		for _, err := range verrs {
			errs = append(errs, fmt.Errorf("%s: %w", at, err))
		}

		switch {
		case len(verrs) > 0:
		case seen[s.ID()]:
			errs = append(errs, fmt.Errorf("%s: duplicate subscription %q", at, s.ID()))
		default:
			subs = append(subs, s)
		}
		seen[s.ID()] = true
	}

	if len(errs) == 0 {
		c.subscriptions = subs
	}
	return errs
}

/*
addUniverse builds cfg from reg.Universes over the stream table, validates the universe it returns
and keeps it in c.universes when both pass. A universe an enabled feature of fcfg names that selects
no stream is an error. Errors are prefixed universe "name", a joined one per part: Load has validated
the name.
*/
func (c *components) addUniverse(cfg config.UniverseConfig, fcfg []config.FeatureConfig) []error {
	if !reg.Universes.Has(cfg.Type) {
		return []error{fmt.Errorf("universe %q: type %q not registered", cfg.Name, cfg.Type)}
	}

	opts := make(map[string]any, len(cfg.Opts)+1)
	maps.Copy(opts, cfg.Opts)
	opts["_streams"] = c.streams

	// a factory's joined error per part, then what the universe it returns breaks of its contract
	u, err := reg.Universes.Create(cfg.Type, opts)
	var verrs []error
	if err != nil {
		verrs = parts(err)
	} else {
		verrs = u.Validate()
	}
	if len(verrs) > 0 {
		errs := make([]error, len(verrs))
		for i, e := range verrs {
			errs[i] = fmt.Errorf("universe %q: %w", cfg.Name, e)
		}
		return errs
	}

	// an unmatched name already explains an empty universe
	for _, f := range fcfg {
		if !f.Disabled && f.Universe == cfg.Name && len(u.Index) == 0 {
			return []error{fmt.Errorf("universe %q: selects no streams", cfg.Name)}
		}
	}

	c.universes[cfg.Name] = u
	return nil
}

/*
withUniverse returns a copy of a feature variant's opts with universe name, as addUniverse built it,
under _universe, for factories checking its streams or pairs. Without a name, or for one that failed
to resolve, it returns opts.
*/
func (c *components) withUniverse(name string, opts map[string]any) map[string]any {
	u, ok := c.universes[name]
	if name == "" || !ok {
		return opts
	}
	out := make(map[string]any, len(opts)+1)
	maps.Copy(out, opts)
	out["_universe"] = u
	return out
}

// addProvider builds an enabled provider, keyed by its instance name.
func (c *components) addProvider(cfg config.ComponentConfig, log *logger.Logger) error {
	if cfg.Disabled {
		log.Info(fmt.Sprintf("skipping disabled provider: %s", cfg.Type))
		return nil
	}
	if !reg.Providers.Has(cfg.Type) {
		return fmt.Errorf("provider %q not registered", cfg.Type)
	}

	prov, err := reg.Providers.Create(cfg.Type, cfg.Opts)
	if err != nil {
		return fmt.Errorf("provider %q: %w", cfg.Type, err)
	}

	c.providers[cfg.Name] = prov
	log.Info(fmt.Sprintf("created provider: %s", cfg.Name))
	return nil
}

/*
addFeature builds an enabled entry's variants from reg.Features: the originals, which
data_logger runs. An entry without variants is one without options. A type reg.Features lacks is
skipped: one only in reg.FeatureTypes runs on the feature engine only, and addFeatureV2 reports one
in neither.

Deprecated: the feature engine's variants come from addFeatureV2. This goes when the
originals retire.
*/
func (c *components) addFeature(cfg config.FeatureConfig, log *logger.Logger) []error {
	if cfg.Disabled {
		log.Info(fmt.Sprintf("skipping disabled feature: %s", cfg.Type))
		return nil
	}
	if !reg.Features.Has(cfg.Type) {
		// addFeatureV2 reports a type neither registry has
		if reg.FeatureTypes.Has(cfg.Type) {
			log.Info(fmt.Sprintf("feature %s runs on the feature engine only", cfg.Type))
		}
		return nil
	}

	var errs []error

	variants := []map[string]any{nil}
	if len(cfg.Variants) != 0 {
		variants = cfg.Variants
	}

	for i, opts := range variants {
		feature, err := reg.Features.Create(cfg.Type, opts)
		if err != nil {
			errs = append(errs, fmt.Errorf("feature %q variant %d: %w", cfg.Type, i, err))
			continue
		}

		c.features = append(c.features, feature)
	}

	return errs
}

/*
addFeatureV2 builds an enabled entry's variants from reg.FeatureTypes, each validated, as
specs on the entry's universe. An entry without variants is one without options. On a resolved
universe, each variant's options carry it (withUniverse). A spec on a universe that failed to resolve
is dropped, its error already reported.
*/
func (c *components) addFeatureV2(cfg config.FeatureConfig, log *logger.Logger) []error {
	if cfg.Disabled {
		return nil
	}
	if !reg.FeatureTypes.Has(cfg.Type) {
		return []error{fmt.Errorf("feature %q not registered", cfg.Type)}
	}

	var errs []error
	variants := []map[string]any{nil}
	if len(cfg.Variants) != 0 {
		variants = cfg.Variants
	}

	for i, opts := range variants {
		f, err := reg.FeatureTypes.Create(cfg.Type, c.withUniverse(cfg.Universe, opts))
		if err == nil {
			err = f.Validate()
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("feature %q variant %d: %w", cfg.Type, i, err))
			continue
		}
		// a universe that failed to resolve is already reported
		if _, ok := c.universes[cfg.Universe]; cfg.Universe != "" && !ok {
			continue
		}

		c.featuresV2 = append(c.featuresV2, feature.Spec{Type: cfg.Type, Universe: cfg.Universe, Feature: f})
		log.Info(fmt.Sprintf("created feature: %s", f.ID))
	}

	return errs
}

// addStrategy builds an enabled strategy, keyed by its type.
func (c *components) addStrategy(cfg config.ComponentConfig, log *logger.Logger) error {
	if cfg.Disabled {
		log.Info(fmt.Sprintf("skipping disabled strategy: %s", cfg.Type))
		return nil
	}
	if !reg.Strategies.Has(cfg.Type) {
		return fmt.Errorf("strategy %q not registered", cfg.Type)
	}

	strat, err := reg.Strategies.Create(cfg.Type, cfg.Opts)
	if err != nil {
		return fmt.Errorf("strategy %q: %w", cfg.Type, err)
	}

	c.strategies[cfg.Type] = strat
	log.Info(fmt.Sprintf("created strategy: %s", cfg.Type))
	return nil
}

/*
addExporter builds the engine's exporter into c.exporter and c.exporterV2, from each registry
holding its type: data_logger runs the former, data_logger_v2 the latter. A missing or disabled
exporter block is not an error: the engine treats it as optional, and both stay nil. An option
error is reported once, from the first build.
*/
func (c *components) addExporter(cfg config.EngineConfig, log *logger.Logger) error {
	if cfg.Exporter == nil {
		return nil
	}

	exporterCfg := cfg.Exporter

	exporterType, _ := exporterCfg["type"].(string)
	if exporterType == "" {
		return fmt.Errorf("exporter: missing required 'type' field")
	}

	if disabled, ok := exporterCfg["disabled"].(bool); ok && disabled {
		log.Info(fmt.Sprintf("skipping disabled exporter: %s", exporterType))
		return nil
	}

	inV1, inV2 := reg.Exporters.Has(exporterType), reg.ExportersV2.Has(exporterType)
	if !inV1 && !inV2 {
		return fmt.Errorf("exporter %q not registered", exporterType)
	}

	// Runtime context for filename generation. These are dependency keys, so
	// config.Decode strips them rather than rejecting them as unknown fields.
	opts := make(map[string]any, len(exporterCfg)+3)
	maps.Copy(opts, exporterCfg)

	// Multi-sub: inject a non-sub-specific label so the filename does not
	// carry a single subscription's identity.
	opts["_symbol"] = "multi"
	opts["_timeframe"] = "multi"
	opts["_engine"] = cfg.Type

	if inV1 {
		exporter, err := reg.Exporters.Create(exporterType, opts)
		if err != nil {
			return fmt.Errorf("exporter %q: %w", exporterType, err)
		}
		c.exporter = exporter
	}
	if inV2 {
		exporter, err := reg.ExportersV2.Create(exporterType, opts)
		if err != nil {
			return fmt.Errorf("exporter %q: %w", exporterType, err)
		}
		c.exporterV2 = exporter
	}

	log.Info(fmt.Sprintf("created exporter: %s", exporterType))
	return nil
}
