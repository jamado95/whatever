package proto

// Exporter writes records out of the engine. Export's features map composed IDs to values; it is
// valid only during the call, so an exporter copies what it keeps.
type Exporter interface {
	ID() string
	Init() error
	Export(md MarketData, features map[string]any) error
	Close() error
}

/*
Row is one exported record: a stream's update at a frame and what the engine computed for it there.
The engine fills and reuses it, so it is valid only during Export: an exporter copies what it keeps.
New sections, as strategy signals, are added as fields.
*/
type Row struct {
	Sub    Subscription // the stream's: its ID, symbol and timeframe
	Candle Candle       // its update at the frame
	// Features holds its results Fresh at the column, by composed ID. A pair result's value is a
	// map[string]any from the other stream's ID to that pair's value.
	Features map[string]any
}

// ExporterV2 writes rows out of the engine: data_logger's, beside the v1 Exporter, which no engine runs.
type ExporterV2 interface {
	ID() string
	Init() error
	Export(row Row) error
	Close() error
}
