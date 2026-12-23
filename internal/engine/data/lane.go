package data

import (
	"context"
	"sync"

	"whatever/internal/logger"
	proto "whatever/internal/protocol"
)

/*
lane is one direct stream's chain of stages, built by New and run by Start: ingest (its provider),
normalise, then align, one goroutine each. The live lane (iteration 2) adds the deadline stage
between normalise and align.
*/
type lane struct {
	provider  proto.DataProvider // opened by run
	asset     proto.Asset        // the stream's, opened by its provider
	id        string             // the stream's ID
	log       *logger.Logger     // the layer's, with the stream
	normalise *normaliser
	align     *aligner
	closing   *sync.WaitGroup // the layer's: done once the provider is closed
}

// newLane builds direct stream s's lane over its provider; its align stage waits on g for ring
// capacity.
func newLane(
	buf *FrameBuffer,
	g *gate,
	s int,
	p proto.DataProvider,
	closing *sync.WaitGroup,
	log *logger.Logger,
) *lane {
	st := buf.streams.All[s]
	return &lane{
		provider:  p,
		asset:     proto.Asset{Symbol: st.Sub.Symbol, Timeframe: st.Sub.Timeframe},
		id:        st.Sub.ID(),
		log:       log.With("stream", st.Sub.ID()),
		normalise: newNormaliser(buf.streams, s, log),
		align:     newAligner(buf, g, s),
		closing:   closing,
	}
}

/*
run opens the lane's provider with its asset, then chains normalise and align over its data; it
returns the lane's evaluates and the provider's errors. Once ctx is done the provider is closed.
Nothing runs if the provider fails to open.
*/
func (ln *lane) run(ctx context.Context) (<-chan evaluate, <-chan error, error) {
	data, errs, err := ln.provider.Open(ln.asset)
	if err != nil {
		return nil, nil, err
	}

	// register ctx close callback that shutdowns running provider
	ln.closing.Add(1)
	context.AfterFunc(ctx, func() {
		defer ln.closing.Done()
		ln.provider.Close()
	})

	// ingestion -> normalise -> align
	composition := ln.align.run(ln.normalise.run(data))
	return composition, errs, nil
}
