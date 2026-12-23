package provider

import (
	"whatever/internal/logger"
	proto "whatever/internal/protocol"
)

// baseProvider holds what every provider shares: its ID, output channels and logger.
type baseProvider struct {
	id     string
	data   chan proto.MarketData
	errs   chan error
	logger *logger.Logger
}

func (b *baseProvider) ID() string {
	return b.id
}
