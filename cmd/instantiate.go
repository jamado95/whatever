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
	streams   *proto.Streams            // built once from the data entries; nil when one failed, or without any
	providers []proto.DataProvider      // one instance per direct stream, by its index; nil without streams
	features  []feature.Spec            // the feature engine's variants, from reg.Features
	universes map[string]proto.Universe // the universes built without error, by name
	exporter  proto.Exporter            // nil when absent or disabled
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

	// 0. Data entries: the stream table and its providers, then, given a table, the universes built from
	// the registry over it; feature specs use only those built.
	errs = append(errs, c.addData(cfg.Data, log)...)
	if c.streams != nil {
		for _, uc := range cfg.Universes {
			errs = append(errs, c.addUniverse(uc, cfg.Features)...)
		}
	}

	// 1. Feature specs: the feature engine's variants
	for i, fc := range cfg.Features {
		errs = append(errs, c.addFeature(i, fc, log)...)
	}

	// 2. Exporter (optional)
	if err := c.addExporter(cfg.Engine, log); err != nil {
		errs = append(errs, err)
	}

	return c, errs
}

/*
addData builds each data entry of cfg, in order, prefixing its errors data[i] (name). It lists the
entry's assets from its provider type's index, which may do I/O, and takes the direct streams its filters
choose, logging their warnings. A provider declared twice, equal in type, options, symbol and timeframe
to one of an earlier entry, is an error naming both. Without an error in any entry, the direct streams
and each entry's derive, under its name, make the stream table, and each direct stream gets its own
provider instance, at its index. With one, there is neither: streams missing from a table would make
references to them errors too.
*/
func (c *components) addData(cfg []config.DataConfig, log *logger.Logger) []error {
	var errs []error
	var directs []proto.Stream
	derive := make(map[string]map[proto.Timeframe]proto.TimeframeDerivationSet, len(cfg))
	blocks := make(map[string]config.ComponentConfig, len(cfg)) // each entry's provider block, by its name
	declared := make(map[string]string)                         // provider type, options, symbol and timeframe → the entry declaring them

	for i, dc := range cfg {
		at := config.DataPath(i, dc.Name)
		// map keys marshal sorted, so equal options encode equally
		opts, err := json.Marshal(dc.Provider.Opts)
		if err != nil {
			errs = append(errs, fmt.Errorf("%s.provider: %w", at, err))
			continue
		}

		if !reg.Providers.Has(dc.Provider.Type) {
			errs = append(errs, fmt.Errorf("%s.provider: type %q not registered", at, dc.Provider.Type))
			continue
		}

		provAssetIdx, err := reg.Providers.CreateAssetIndex(dc.Provider.Type, maps.Clone(dc.Provider.Opts))
		if err != nil {
			errs = append(errs, fmt.Errorf("%s.provider: %w", at, err))
			continue
		}

		assets, err := provAssetIdx.List()
		if err != nil {
			errs = append(errs, fmt.Errorf("%s.provider: %w", at, err))
			continue
		}

		entry, warnings, derrs := dc.Directs(at, assets)
		for _, w := range warnings {
			log.Warn(w)
		}
		errs = append(errs, derrs...)

		for _, s := range entry {
			key := fmt.Sprintf("%s %s %s %s", dc.Provider.Type, opts, s.Symbol, s.Timeframe)
			if prev, ok := declared[key]; ok {
				errs = append(errs, fmt.Errorf("%s: %s %s is declared by %s too", at, s.Symbol, s.Timeframe, prev))
			} else {
				declared[key] = at
			}
		}

		directs = append(directs, entry...)
		derive[dc.Name] = dc.Derive
		blocks[dc.Name] = dc.Provider
	}

	if len(errs) > 0 || len(directs) == 0 {
		return errs
	}

	streams := proto.NewStreams(directs, derive)
	providers := make([]proto.DataProvider, streams.Directs)
	for i, s := range streams.All[:streams.Directs] {
		block := blocks[s.Provider]
		prov, err := reg.Providers.Create(block.Type, maps.Clone(block.Opts))
		if err != nil {
			return []error{fmt.Errorf("provider of stream %s: %w", s.ID(), err)}
		}
		providers[i] = prov
		log.Info(fmt.Sprintf("created provider: %s for %s", block.Type, s.ID()))
	}
	c.streams, c.providers = streams, providers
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

// selected returns the streams and pairs of universe name, every stream and no pair without one. It is
// false without a stream table or on a universe that failed to resolve, either already reported.
func (c *components) selected(name string) (streams []int, pairs [][2]int, ok bool) {
	if c.streams == nil {
		return nil, nil, false
	}
	if name == "" {
		streams = make([]int, len(c.streams.All))
		for i := range streams {
			streams[i] = i
		}
		return streams, nil, true
	}
	u, ok := c.universes[name]
	return u.Index, u.Pairs, ok
}

// coordinates is a spec's At: pairs for a pair feature, otherwise streams.
func coordinates(pair bool, streams []int, pairs [][2]int) [][2]int {
	if pair {
		return pairs
	}
	at := make([][2]int, len(streams))
	for i, s := range streams {
		at[i] = [2]int{s, -1}
	}
	return at
}

/*
addFeature builds feature entry i, if enabled: its variants from reg.Features, each validated, as specs
on the streams or pairs of the entry's universe (selected). An entry without variants is one without
options. On a resolved universe, each variant's options carry it (withUniverse). A pair feature without
a pair to run on is an error, once per entry; where selected is false, variants are only checked. Errors
are prefixed features[i] (type), then .variants[j] for a variant given.
*/
func (c *components) addFeature(i int, cfg config.FeatureConfig, log *logger.Logger) []error {
	if cfg.Disabled {
		log.Info(fmt.Sprintf("skipping disabled feature: %s", cfg.Type))
		return nil
	}
	at := config.FeaturePath(i, cfg.Type)
	if !reg.Features.Has(cfg.Type) {
		return []error{fmt.Errorf("%s: type not registered", at)}
	}

	var errs []error
	streams, pairs, ok := c.selected(cfg.Universe)
	noPair := false
	variants := []map[string]any{nil}
	if len(cfg.Variants) != 0 {
		variants = cfg.Variants
	}

	for j, opts := range variants {
		f, err := reg.Features.Create(cfg.Type, c.withUniverse(cfg.Universe, opts))
		if err == nil {
			err = f.Validate()
		}
		if err != nil {
			vat := at
			if len(cfg.Variants) != 0 {
				vat = fmt.Sprintf("%s.variants[%d]", at, j)
			}
			errs = append(errs, fmt.Errorf("%s: %w", vat, err))
			continue
		}
		if !ok {
			continue
		}
		if f.Pair && len(pairs) == 0 {
			noPair = true
			continue
		}

		c.features = append(c.features,
			feature.Spec{Type: cfg.Type, Feature: f, At: coordinates(f.Pair, streams, pairs)})
		log.Info(fmt.Sprintf("created feature: %s", f.ID))
	}
	if noPair {
		errs = append(errs, fmt.Errorf("%s: a pair feature, but no pair is selected", at))
	}

	return errs
}

/*
addExporter builds the engine's exporter from reg.Exporters into c.exporter once its Check passes. A
missing or disabled exporter block is not an error: the engine treats it as optional, and it stays nil.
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
	if err == nil {
		err = exporter.Check()
	}
	if err != nil {
		return fmt.Errorf("exporter %q: %w", exporterType, err)
	}
	c.exporter = exporter

	log.Info(fmt.Sprintf("created exporter: %s", exporterType))
	return nil
}
