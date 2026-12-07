package proto

import "encoding/json"

/*
ManifestVersion is the manifest format's version. It is bumped when a reader of the previous version
would misread a manifest: a field removed, renamed or changing meaning. Added fields do not bump it.
*/
const ManifestVersion = 1

// Manifest describes a run, or a config not run: the config as loaded, and what the engine built.
type Manifest struct {
	Version int               `json:"version"`
	Config  json.RawMessage   `json:"config"` // the config file as loaded
	Engine  EngineDescription `json:"engine"`
}

// Encode returns m as every manifest file holds it: JSON indented by two spaces, newline-terminated.
func (m Manifest) Encode() ([]byte, error) {
	b, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}

/*
EngineDescription is what an engine built: its parsed options, its lookback and stride, the stream
table, the universes and the features. Streams and features are named by ID, never by index.
*/
type EngineDescription struct {
	Type      string                         `json:"type"`
	Options   any                            `json:"options"` // the engine's parsed options
	Lookback  int                            `json:"lookback"`
	StrideMs  int64                          `json:"stride_ms"`
	Streams   []StreamDescription            `json:"streams"`   // in table order
	Universes map[string]UniverseDescription `json:"universes"` // by name
	Features  map[string]FeatureDescription  `json:"features"`  // by composed ID
}

// StreamDescription is one entry of the stream table.
type StreamDescription struct {
	ID        string     `json:"id"`
	Symbol    string     `json:"symbol"`
	Timeframe Timeframe  `json:"timeframe"`
	Provider  string     `json:"provider"` // the instance feeding it: its source's when derived
	Kind      StreamKind `json:"kind"`
	Source    string     `json:"source"` // the source's stream ID; "" when direct
	Period    int64      `json:"period"`
	Window    int64      `json:"window"`
}

// UniverseDescription is a resolved universe: its streams and pairs, by stream ID.
type UniverseDescription struct {
	Name    string      `json:"name"`
	Streams []string    `json:"streams"`
	Pairs   [][2]string `json:"pairs"`
}

// FeatureDescription is one composed ID of the feature graph and where it runs.
type FeatureDescription struct {
	ID       string            `json:"id"` // composed
	Type     string            `json:"type"`
	Variant  string            `json:"variant"`
	Universe string            `json:"universe"` // its spec's; "" runs on every stream
	Pair     bool              `json:"pair"`
	Lookback int               `json:"lookback"`
	Value    ValueDescription  `json:"value"`
	Deps     map[string]string `json:"deps,omitempty"`    // dependency type → composed ID
	Streams  []string          `json:"streams,omitempty"` // where it runs, in table order
	Pairs    [][2]string       `json:"pairs,omitempty"`   // likewise, a pair feature's
}

// ValueDescription is a feature's value type.
type ValueDescription struct {
	Kind   string   `json:"kind"`             // "float", "int" or "struct"
	Fields []string `json:"fields,omitempty"` // a struct's json field names, in field order
}
