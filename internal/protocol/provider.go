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

type MarketData struct {
	Subscription Subscription
	Candle       Candle
	ReceivedAt   *int64
}

func (m MarketData) Timestamp() int64 {
	return m.Candle.CloseTs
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
	Subscription() Subscription
	Init(sub Subscription) error
	Streams() (<-chan MarketData, <-chan error)
	Start() error
	Close()
}
