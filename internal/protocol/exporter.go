package proto

/*
Row is one exported record: a stream's update at a frame and what the engine computed for it there.
The engine fills and reuses it, so it is valid only during Export: an exporter copies what it keeps.
New sections, as strategy signals, are added as fields.
*/
type Row struct {
	Stream Stream // its ID, symbol and timeframe
	Candle Candle // its update at the frame
	// Features holds its results Fresh at the column, by composed ID. A pair result's value is a
	// map[string]any from the other stream's ID to that pair's value.
	Features map[string]any
}

// Exporter writes rows out of the engine.
type Exporter interface {
	ID() string
	// Check returns why the exporter could not write, if it could not. It may do I/O but writes
	// nothing. The composition root calls it whenever it builds one, on a run and a dry run alike.
	Check() error
	// Manifest stores the run's manifest, for the exporter to write beside its rows; called before
	// Init. It performs no I/O.
	Manifest(m Manifest)
	Init() error
	Export(row Row) error
	Close() error
}
