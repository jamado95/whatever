package main

import (
	"encoding/json"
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
	subscriptions []proto.Subscription      // every data entry's, in order; nil when one failed
	streams       *proto.Streams            // built once from the subscriptions; nil without them
	providers     []proto.DataProvider      // one instance per direct stream, by its index; nil where none built
	features      []feature.Spec            // the feature engine's variants, from reg.Features
	universes     map[string]proto.Universe // the universes built without error, by name
	exporter      proto.Exporter            // nil when absent or disabled
}

// instantiate constructs every enabled component from the registries,
// accumulating errors instead of stopping at the first. The returned
// components are never nil, so wiring can still report reference errors in
// the same pass.
func instantiate(cfg *config.Config, log *logger.Logger) (*components, []error) {
	var errs []error
	c := &components{
		universes: make(map[string]proto.Universe),
	}

	// 0. Data entries: subscriptions, the stream table and their providers, then the universes built
	// from the registry over the table; feature specs use only those built. A subscription failing to
	// build leaves neither table nor providers: they would only restate its error.
	errs = append(errs, c.addData(cfg.Data, log)...)
	if c.streams != nil {
		for _, uc := range cfg.Universes {
			errs = append(errs, c.addUniverse(uc, cfg.Features)...)
		}
	}

	// 1. Feature specs: the feature engine's variants
	for _, fc := range cfg.Features {
		if ferrs := c.addFeature(fc, log); len(ferrs) != 0 {
			errs = append(errs, ferrs...)
		}
	}

	// 2. Exporter (optional)
	if err := c.addExporter(cfg.Engine, log); err != nil {
		errs = append(errs, err)
	}

	return c, errs
}

/*
addData builds each data entry of cfg, in order, prefixing its errors data[i] (name). Its
subscriptions, symbol by symbol across its timeframes, are built with proto.NewSubscription, the
entry's name as provider, into c.subscriptions; any of them failing leaves c.subscriptions, the
stream table and the providers nil. A provider declared twice, equal in type, options, symbol and
timeframe to one of an earlier entry, is an error naming both. Then the stream table is built, and
addProviders builds each entry's providers at their streams' indices.
*/
func (c *components) addData(cfg []config.DataConfig, log *logger.Logger) []error {
	var errs []error
	var subs []proto.Subscription
	entries := make([][]proto.Subscription, len(cfg)) // each entry's subscriptions
	failed := false
	declared := make(map[string]string) // provider type, options, symbol and timeframe → the entry declaring them

	for i, dc := range cfg {
		at := config.DataPath(i, dc.Name)
		// map keys marshal sorted, so equal options encode equally
		opts, err := json.Marshal(dc.Provider.Opts)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s.provider: %w", at, err))
			continue
		}

		var entry []proto.Subscription
		for _, sym := range dc.Symbol {
			for _, tf := range dc.Timeframe {
				s, verrs := proto.NewSubscription(sym, tf, dc.Name, dc.Derive[tf])
				for _, err := range verrs {
					errs = append(errs, fmt.Errorf("%s: %w", at, err))
				}
				if len(verrs) > 0 {
					failed = true
					continue
				}

				key := fmt.Sprintf("%s %s %s %s", dc.Provider.Type, opts, sym, tf)
				if prev, ok := declared[key]; ok {
					errs = append(errs, fmt.Errorf("%s: %s %s is declared by %s too", at, sym, tf, prev))
				} else {
					declared[key] = at
				}
				entry = append(entry, s)
			}
		}

		subs = append(subs, entry...)
		entries[i] = entry
	}

	if failed || len(subs) == 0 {
		return errs
	}
	c.subscriptions = subs
	c.streams = proto.NewStreams(subs)
	c.providers = make([]proto.DataProvider, c.streams.Directs)
	for i, dc := range cfg {
		if err := c.addProviders(config.DataPath(i, dc.Name), dc.Provider, entries[i], log); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

/*
addProviders builds one provider of cfg per subscription of subs, each from a copy of its options,
into c.providers at its stream's index. An unregistered type or a factory error is reported once,
prefixed at.provider, and leaves the rest unbuilt.
*/
func (c *components) addProviders(at string, cfg config.ComponentConfig, subs []proto.Subscription, log *logger.Logger) error {
	if !reg.Providers.Has(cfg.Type) {
		return fmt.Errorf("%s.provider: type %q not registered", at, cfg.Type)
	}

	for _, s := range subs {
		prov, err := reg.Providers.Create(cfg.Type, maps.Clone(cfg.Opts))
		if err != nil {
			return fmt.Errorf("%s.provider: %w", at, err)
		}
		i, _ := c.streams.Index(s.ID())
		c.providers[i] = prov
		log.Info(fmt.Sprintf("created provider: %s for %s", cfg.Type, s.ID()))
	}
	return nil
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

/*
addFeature builds an enabled entry's variants from reg.Features, each validated, as specs on the
entry's universe. An entry without variants is one without options. On a resolved universe, each
variant's options carry it (withUniverse). A spec on a universe that failed to resolve is dropped, its
error already reported.
*/
func (c *components) addFeature(cfg config.FeatureConfig, log *logger.Logger) []error {
	if cfg.Disabled {
		log.Info(fmt.Sprintf("skipping disabled feature: %s", cfg.Type))
		return nil
	}
	if !reg.Features.Has(cfg.Type) {
		return []error{fmt.Errorf("feature %q not registered", cfg.Type)}
	}

	var errs []error
	variants := []map[string]any{nil}
	if len(cfg.Variants) != 0 {
		variants = cfg.Variants
	}

	for i, opts := range variants {
		f, err := reg.Features.Create(cfg.Type, c.withUniverse(cfg.Universe, opts))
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

		c.features = append(c.features, feature.Spec{Type: cfg.Type, Universe: cfg.Universe, Feature: f})
		log.Info(fmt.Sprintf("created feature: %s", f.ID))
	}

	return errs
}

/*
addExporter builds the engine's exporter from reg.Exporters into c.exporter. A missing or disabled
exporter block is not an error: the engine treats it as optional, and it stays nil.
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

	if !reg.Exporters.Has(exporterType) {
		return fmt.Errorf("exporter %q not registered", exporterType)
	}

	// Runtime context for the file name: a dependency key, so config.Decode strips it rather than
	// rejecting it as an unknown field.
	opts := make(map[string]any, len(exporterCfg)+1)
	maps.Copy(opts, exporterCfg)
	opts["_engine"] = cfg.Type

	exporter, err := reg.Exporters.Create(exporterType, opts)
	if err != nil {
		return fmt.Errorf("exporter %q: %w", exporterType, err)
	}
	c.exporter = exporter

	log.Info(fmt.Sprintf("created exporter: %s", exporterType))
	return nil
}
