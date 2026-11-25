package proto

// Exporter writes records out of the engine. Export's features map composed IDs to values; it is
// valid only during the call, so an exporter copies what it keeps.
type Exporter interface {
	ID() string
	Init() error
	Export(md MarketData, features map[string]any) error
	Close() error
}
