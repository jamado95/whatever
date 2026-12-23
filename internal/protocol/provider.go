package proto

type Side string

const (
	Buy  Side = "buy"
	Sell Side = "sell"
)

type Candle struct {
	OpenTs  int64
	CloseTs int64
	Open    float64
	High    float64
	Low     float64
	Close   float64
	Volume  float64
}

// Asset is what a provider serves: one symbol at one timeframe.
type Asset struct {
	Symbol    string
	Timeframe Timeframe
}

// MarketData is one candle on a provider's data channel, which belongs to one stream.
type MarketData struct {
	Candle     Candle
	ReceivedAt *int64
}

type DataError struct {
	Code    string
	Message string
}

func (e DataError) Error() string {
	return e.Message
}

type DataProvider interface {
	ID() string
	// Assets returns the assets the provider can serve, each once, in a stable order. It may do
	// I/O, and needs no Open.
	Assets() ([]Asset, error)
	// Open starts producing a's candles and returns its data and error channels, both closed once
	// the provider stops, at the end of its data or after Close. A provider opens once.
	Open(a Asset) (<-chan MarketData, <-chan error, error)
	// Close stops an open provider. Without Open, or called again, it does nothing.
	Close()
}
