package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path"
	"slices"
	"strings"

	proto "whatever/internal/protocol"
)

type Config struct {
	Data      []DataConfig     `json:"data"`
	Features  []FeatureConfig  `json:"features"`
	Universes []UniverseConfig `json:"universes"`
	Engine    EngineConfig     `json:"engine"`

	Raw []byte `json:"-"` // the file's bytes, as Load read them
}

/*
DataConfig is a data entry: a provider block, and the filters choosing its direct streams from the
provider's assets (Directs), each ID symbol:timeframe:name. The composition root asks the provider for
its assets, passes the direct streams and derive to proto.NewStreams, and builds one provider instance
per direct stream from the block.
*/
type DataConfig struct {
	Name      string                                           `json:"name"`
	Provider  ComponentConfig                                  `json:"provider"`
	Symbol    []string                                         `json:"symbol"` // globs
	Timeframe []proto.Timeframe                                `json:"timeframe"`
	Derive    map[proto.Timeframe]proto.TimeframeDerivationSet `json:"derive"` // windows per direct timeframe
}

/*
check returns d's shape errors, each prefixed at: its name, its provider's type, its lists, and each
derive key and window. A key outside the entry's timeframes covers an unknown one, since map keys
decode without Timeframe's checks.
*/
func (d DataConfig) check(at string) []error {
	var errs []error
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	if d.Name == "" {
		fail("%s: missing required 'name' field", at)
	} else if strings.HasPrefix(d.Name, proto.DerivedProviderPrefix) {
		// reserved for derived streams, so their IDs never collide with direct ones
		fail("%s: name must not start with %q", at, proto.DerivedProviderPrefix)
	}
	if d.Provider.Type == "" {
		fail("%s.provider: missing required 'type' field", at)
	}

	errs = append(errs, checkList(at+".symbol", d.Symbol)...)
	for i, sym := range d.Symbol {
		if err := CheckGlob(fmt.Sprintf("%s.symbol[%d]", at, i), sym); err != nil {
			errs = append(errs, err)
		}
	}
	errs = append(errs, checkList(at+".timeframe", d.Timeframe)...)

	for _, tf := range slices.Sorted(maps.Keys(d.Derive)) {
		if !slices.Contains(d.Timeframe, tf) {
			fail("%s.derive: %q is not one of the entry's timeframes", at, tf)
		}
	}
	for _, tf := range d.Timeframe {
		for _, w := range d.Derive[tf].List() {
			if w.TimeframeMs() <= tf.TimeframeMs() {
				fail("%s.derive.%s: %q must be coarser than %q", at, tf, w, tf)
			} else if w.TimeframeMs()%tf.TimeframeMs() != 0 {
				fail("%s.derive.%s: %q must be a multiple of %q", at, tf, w, tf)
			}
		}
	}

	return errs
}

/*
Directs returns d's direct streams: each of assets that a symbol glob matches at one of d's timeframes,
once, with d's name as provider. A glob matching nothing at every timeframe is an error; one matching
nothing at some is a warning, and the streams it does match are returned. Both are prefixed at.
*/
func (d DataConfig) Directs(at string, assets []proto.Asset) (directs []proto.Stream, warnings []string, errs []error) {
	seen := make(map[proto.Asset]bool)
	for i, glob := range d.Symbol {
		var missing []proto.Timeframe
		for _, tf := range d.Timeframe {
			found := false
			for _, a := range assets {
				if ok, _ := path.Match(glob, a.Symbol); !ok || a.Timeframe != tf {
					continue
				}
				found = true
				if !seen[a] {
					seen[a] = true
					directs = append(directs, proto.Stream{Symbol: a.Symbol, Timeframe: tf, Provider: d.Name})
				}
			}
			if !found {
				missing = append(missing, tf)
			}
		}

		switch len(missing) {
		case 0:
		case len(d.Timeframe):
			errs = append(errs, fmt.Errorf("%s.symbol[%d]: %q matches no asset at %v", at, i, glob, missing))
		default:
			warnings = append(warnings, fmt.Sprintf("%s.symbol[%d]: %q matches no asset at %v, skipped", at, i, glob, missing))
		}
	}
	return directs, warnings, errs
}

// checkList returns an error for a list absent or empty, or one per empty or repeated value, each
// prefixed at.
func checkList[T ~string](at string, l []T) []error {
	if len(l) == 0 {
		return []error{fmt.Errorf("%s: at least one value is required", at)}
	}

	var errs []error
	seen := make(map[T]bool, len(l))
	for i, v := range l {
		switch {
		case v == "":
			errs = append(errs, fmt.Errorf("%s[%d]: empty value", at, i))
		case seen[v]:
			errs = append(errs, fmt.Errorf("%s[%d]: repeated value %q", at, i, v))
		}
		seen[v] = true
	}
	return errs
}

type FeatureConfig struct {
	Type     string           `json:"type"`
	Disabled bool             `json:"disabled"`
	Universe string           `json:"universe"` // a universe's name; every variant runs on it
	Variants []map[string]any `json:"variants"`
}

// UniverseConfig is a universes entry: a named component whose non-reserved keys are its type's
// options, checked by its factory rather than here.
type UniverseConfig struct {
	Name string
	Type string
	Opts map[string]any
}

// UnmarshalJSON takes name and type, each a string if present, and leaves every other key in Opts.
func (u *UniverseConfig) UnmarshalJSON(data []byte) error {
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	for _, f := range []struct {
		key string
		dst *string
	}{{"name", &u.Name}, {"type", &u.Type}} {
		v, ok := raw[f.key]
		if !ok {
			continue
		}
		s, ok := v.(string)
		if !ok {
			return fmt.Errorf("universe '%s' must be a string", f.key)
		}
		*f.dst = s
		delete(raw, f.key)
	}
	u.Opts = raw

	return nil
}

// ComponentConfig is a component block: its type, and every other key as the component's own
// options, validated by its factory rather than here.
type ComponentConfig struct {
	Type string         `json:"type"`
	Opts map[string]any `json:"-"`
}

// EngineConfig separates the key the composition root resolves into an instance
// (Exporter) from the engine's own tuning, which stays raw under Options for the
// engine factory to decode. Keeping the two key sets disjoint is what lets each be
// validated strictly by exactly one reader. The provider is not named here: data
// entries carry it.
type EngineConfig struct {
	Type     string         `json:"type"`
	Exporter map[string]any `json:"exporter"`
	Options  map[string]any `json:"options"`
}

// Opts builds the option map handed to an engine factory: the raw options
// block, into which the composition root injects resolved dependencies. The
// resolution key (exporter) is deliberately absent — it is this package's to
// read, not the engine's.
func (e EngineConfig) Opts() map[string]any {
	opts := make(map[string]any, 5)
	if e.Options != nil {
		opts[OptionsKey] = e.Options
	}
	return opts
}

// UnmarshalJSON takes type, if a string, and collects every other key into Opts.
// This is the one block type that cannot reject unknown keys here — the
// remainder is by definition the component's own config, and is checked when
// its factory decodes it. A missing type is reported by validate, path-named.
func (c *ComponentConfig) UnmarshalJSON(data []byte) error {
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	if t, ok := raw["type"].(string); ok {
		c.Type = t
	}
	delete(raw, "type")
	c.Opts = raw

	return nil
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var cfg Config
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("failed to parse config: %w", err)
	}
	// Raw is embedded in manifests as JSON, so nothing may follow the config
	if err := dec.Decode(&json.RawMessage{}); err != io.EOF {
		return nil, fmt.Errorf("failed to parse config: content after the config object")
	}

	if errs := cfg.validate(); len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	cfg.Raw = data
	return &cfg, nil
}

// validate returns every shape error in the file: features, data entries, universes and the engine,
// each path-named.
func (c *Config) validate() []error {
	var errs []error
	fail := func(format string, args ...any) {
		errs = append(errs, fmt.Errorf(format, args...))
	}

	universes := make(map[string]bool, len(c.Universes))
	for _, u := range c.Universes {
		universes[u.Name] = true
	}

	for i, f := range c.Features {
		if f.Type == "" {
			fail("%s: missing required 'type' field", FeaturePath(i, f.Type))
		}
		if !f.Disabled && f.Universe != "" && !universes[f.Universe] {
			fail("%s: unknown universe %q", FeaturePath(i, f.Type), f.Universe)
		}
	}

	if len(c.Data) == 0 {
		fail("data: at least one entry is required")
	}

	// names are unique, so stream IDs are unique across entries
	names := make(map[string]bool, len(c.Data))
	for i, d := range c.Data {
		at := DataPath(i, d.Name)
		errs = append(errs, d.check(at)...)
		if d.Name != "" && names[d.Name] {
			fail("%s: duplicate name %q", at, d.Name)
		}
		names[d.Name] = true
	}

	named := make(map[string]bool, len(c.Universes))
	for i, u := range c.Universes {
		if u.Name == "" {
			fail("universes[%d]: missing required 'name' field", i)
		} else if named[u.Name] {
			fail("universes[%d]: duplicate universe name %q", i, u.Name)
		}
		named[u.Name] = true

		if u.Type == "" {
			fail("%s: missing required 'type' field", universePath(i, u.Name))
		}
	}

	if c.Engine.Type == "" {
		fail("engine: missing required 'type' field")
	}

	return errs
}

// DataPath is data entry i's error prefix, data[i] (name).
func DataPath(i int, name string) string { return entryPath("data", i, name) }

// FeaturePath is feature entry i's error prefix, features[i] (type).
func FeaturePath(i int, typ string) string { return entryPath("features", i, typ) }

// universePath is universe i's error prefix, universes[i] (name).
func universePath(i int, name string) string { return entryPath("universes", i, name) }

// entryPath is the error prefix of entry i of block, with its label unless empty.
func entryPath(block string, i int, label string) string {
	if label == "" {
		return fmt.Sprintf("%s[%d]", block, i)
	}
	return fmt.Sprintf("%s[%d] (%s)", block, i, label)
}
