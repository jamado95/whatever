package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"whatever/internal/config"
	"whatever/internal/engine/data"
	"whatever/internal/engine/features"
	"whatever/internal/flow/timing"
	"whatever/internal/idgen"
	"whatever/internal/logger"
	proto "whatever/internal/protocol"
	"whatever/internal/protocol/feature"
	"whatever/internal/protocol/frame"
	reg "whatever/internal/registry"
)

const DataLoggerID = "data_logger"

func init() {
	reg.Engines.Register(DataLoggerID, func(opts map[string]any) (reg.Runnable, error) {
		id := idgen.GenerateID(DataLoggerID)
		log := logger.NewLogger(logger.DefaultLoggerConfig()).
			With("engine", id)

		streams, err := config.Dep[*proto.Streams](opts, "_streams")
		if err != nil {
			return nil, err
		}

		providers, err := config.Dep[map[proto.Subscription]proto.DataProvider](opts, "_providers")
		if err != nil {
			return nil, err
		}

		specs, err := config.Dep[[]feature.Spec](opts, "_features")
		if err != nil {
			return nil, err
		}

		universes, err := config.Dep[map[string]proto.Universe](opts, "_universes")
		if err != nil {
			return nil, err
		}

		raw, err := config.Dep[json.RawMessage](opts, "_config")
		if err != nil {
			return nil, err
		}

		exporter, _, err := config.OptDep[proto.Exporter](opts, "_exporter")
		if err != nil {
			return nil, err
		}

		cfg, err := parseDataLoggerOptions(opts)
		if err != nil {
			return nil, err
		}

		// no I/O: expansion validates and binds the feature graph; its joined errors are returned
		// unwrapped, so each is reported on its own
		graph, err := features.Expand(streams, universes, specs)
		if err != nil {
			return nil, err
		}

		return &DataLogger{
			id:        id,
			config:    raw,
			streams:   streams,
			universes: universes,
			providers: providers,
			graph:     graph,
			exporter:  exporter,
			logger:    log,
			cfg:       cfg,
			stopped:   make(chan struct{}),
		}, nil
	})
}

/*
DataLogger runs the data layer in replay and exports every stream update as a row with its
features, pair results included. Its factory expands the feature graph. Run hands the exporter its
manifest (Describe) and initialises it, then each provider with its subscription, then builds the data layer and the feature engine and starts the former; each
frame is paced and stepped by the feature engine, every stream updated at its column is exported as a
row, and the frame is logged. The run ends with the data, at limit frames, or when ctx is done or Close is called; the data
layer is then closed, then the exporter. It runs once, as its graph does.
*/
type DataLogger struct {
	id        string
	config    json.RawMessage // the config file as loaded; kept for Describe
	streams   *proto.Streams
	universes map[string]proto.Universe // by name; kept for Describe
	providers map[proto.Subscription]proto.DataProvider
	graph     *features.Graph // validated and bound by the factory
	exporter  proto.Exporter  // nil: frames are logged only
	logger    *logger.Logger
	cfg       DataLoggerOptions

	mu      sync.Mutex
	cancel  context.CancelFunc // Run's; nil until Run
	closed  bool
	stopped chan struct{} // closed once Run returns
}

type DataLoggerOptions struct {
	// Limit caps frames; reaching it ends the run. 0 = unlimited.
	Limit int          `json:"limit"`
	Pacer *PacerConfig `json:"pacer"`
}

func (o *DataLoggerOptions) Validate() error {
	if o.Limit < 0 {
		return fmt.Errorf("limit must not be negative")
	}
	if o.Pacer != nil {
		return o.Pacer.Validate()
	}
	return nil
}

func parseDataLoggerOptions(opts map[string]any) (DataLoggerOptions, error) {
	cfg := DataLoggerOptions{}
	if err := config.DecodeOptions(opts, &cfg); err != nil {
		return cfg, err
	}
	return cfg, nil
}

func (e *DataLogger) Run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.cancel = cancel
	e.mu.Unlock()
	defer close(e.stopped)

	if e.exporter != nil {
		e.exporter.Manifest(e.Describe()) // written beside the rows on Close
		if err := e.exporter.Init(); err != nil {
			return fmt.Errorf("exporter: init: %w", err)
		}
		defer func() {
			if err := e.exporter.Close(); err != nil {
				e.logger.Error(err, "exporter close error")
			}
		}()
	}

	// in ID order, so the first failure reported is deterministic
	subs := slices.SortedFunc(maps.Keys(e.providers), func(a, b proto.Subscription) int {
		return strings.Compare(a.ID(), b.ID())
	})
	for _, sub := range subs {
		if err := e.providers[sub].Init(sub); err != nil {
			return fmt.Errorf("provider of %s: init: %w", sub.ID(), err)
		}
	}

	dp, err := data.New(e.streams, e.providers, e.graph.Lookback(), e.logger)
	if err != nil {
		return err
	}
	fe := features.New(e.graph, e.logger)

	// a failed Start has closed the pipeline
	if err := dp.Start(); err != nil {
		return err
	}
	defer dp.Close()

	pacer, err := newPacer(e.cfg.Pacer)
	if err != nil {
		return err
	}

	if err := e.consume(ctx, dp, fe, pacer); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

/*
consume takes frames until the data ends, limit frames are done or ctx is done. Each frame is paced
and stepped, exporter or not; then every stream updated at its column — a Fresh leg at age 0 — is
exported as a row with its results Fresh there, pair results included, and the frame is logged.
*/
func (e *DataLogger) consume(
	ctx context.Context,
	dp *data.DataPipeline,
	fe *features.Engine,
	pacer timing.Pacer,
) error {
	streams := dp.Streams().All
	ids := make([]string, len(streams))
	for s, st := range streams {
		ids[s] = st.Sub.ID()
	}
	updated := make([]string, 0, len(streams))
	row := proto.Row{Features: make(map[string]any)} // the exported stream's, refilled per export
	byPair := make(map[string]map[string]any)        // a row's pair results, by pair ID; refilled likewise

	count := 0
	for e.cfg.Limit == 0 || count < e.cfg.Limit {
		view, err := dp.Next(ctx)
		if errors.Is(err, data.ErrDone) {
			e.logger.With("count", count).Info("data logger stream complete")
			return nil
		}
		if err != nil {
			return err
		}
		if err := pacer.Wait(ctx, view.Boundary()); err != nil {
			return err
		}

		fv := fe.Step(view)
		updated = updated[:0]
		for s, st := range streams {
			c, state, age := view.Latest(s)
			// skip non-Fresh data
			if state != frame.Fresh || age != 0 {
				continue
			}

			updated = append(updated, ids[s])
			if e.exporter == nil {
				continue
			}

			row.Sub, row.Candle = st.Sub, c
			fillFeatures(row.Features, fv, s, ids, byPair)
			if err := e.exporter.Export(row); err != nil {
				e.logger.Error(err, "exporter error")
			}
		}
		e.logger.View(view.Boundary(), view.Col(), int(view.Status()), view.Complete(), updated, len(streams))
		count++
	}

	e.logger.With("count", count).Info("limit reached")
	return nil
}

/*
fillFeatures refills dst with stream s's results Fresh at fv's column, by composed ID, and with each
pair result Fresh there at one of s's pairs, as a map from the other stream's ID to its value. The maps
are byPair's, by pair ID, reused across calls.
*/
func fillFeatures(dst map[string]any, fv feature.FeaturesView, s int, ids []string,
	byPair map[string]map[string]any) {
	clear(dst)
	for _, id := range fv.StreamResults() {
		// a Gap carries an earlier value
		if x, state, age, _ := fv.LatestAny(id, s); state == frame.Fresh && age == 0 {
			dst[id] = x
		}
	}
	for _, id := range fv.PairResults() {
		m := byPair[id]
		if m == nil {
			m = make(map[string]any)
			byPair[id] = m
		}
		clear(m)
		for _, p := range fv.PairsOf(s) {
			if x, state, age, _ := fv.PairLatestAny(id, p.RingEntry); state == frame.Fresh && age == 0 {
				m[ids[p.Stream]] = x
			}
		}
		if len(m) > 0 {
			dst[id] = m
		}
	}
}

/*
Describe returns the manifest of what the factory built, with the config it was built from: the
options, the lookback and stride, the stream table in order, the universes by name and the feature
graph, streams by ID.
*/
func (e *DataLogger) Describe() proto.Manifest {
	ids := func(index []int) []string {
		out := make([]string, len(index))
		for i, s := range index {
			out[i] = e.streams.All[s].Sub.ID()
		}
		return out
	}

	streams := make([]proto.StreamDescription, len(e.streams.All))
	for i, s := range e.streams.All {
		var source string
		if s.Source >= 0 {
			source = e.streams.All[s.Source].Sub.ID()
		}
		streams[i] = proto.StreamDescription{
			ID:        s.Sub.ID(),
			Symbol:    s.Sub.Symbol,
			Timeframe: s.Sub.Timeframe,
			Provider:  e.streams.Provider(i),
			Kind:      s.Kind,
			Source:    source,
			Period:    s.Period,
			Window:    s.Window,
		}
	}

	universes := make(map[string]proto.UniverseDescription, len(e.universes))
	for name, u := range e.universes {
		pairs := make([][2]string, len(u.Pairs))
		for i, p := range u.Pairs {
			pairs[i] = [2]string(ids(p[:]))
		}
		universes[name] = proto.UniverseDescription{Name: name, Streams: ids(u.Index), Pairs: pairs}
	}

	return proto.Manifest{
		Version: proto.ManifestVersion,
		Config:  e.config,
		Engine: proto.EngineDescription{
			Type:      DataLoggerID,
			Options:   e.cfg,
			Lookback:  e.graph.Lookback(),
			StrideMs:  e.streams.Stride,
			Streams:   streams,
			Universes: universes,
			Features:  e.graph.Describe(e.streams),
		},
	}
}

// Close stops Run and waits for it to return; before Run, Run returns at once. Idempotent.
func (e *DataLogger) Close() {
	e.mu.Lock()
	e.closed = true
	cancel := e.cancel
	e.mu.Unlock()

	if cancel != nil {
		cancel()
		<-e.stopped
	}
}
