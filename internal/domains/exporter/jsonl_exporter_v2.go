package exporter

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"whatever/internal/config"
	proto "whatever/internal/protocol"
	reg "whatever/internal/registry"
)

func init() {
	reg.ExportersV2.Register(JSONLExporterID, func(opts map[string]any) (proto.ExporterV2, error) {
		cfg := JSONLExporterConfig{}
		if err := config.Decode(opts, &cfg); err != nil {
			return nil, err
		}

		// Runtime context injected by the composition root, not user config.
		engine, _ := config.Dep[string](opts, "_engine")

		return &JSONLExporterV2{outputDir: cfg.OutputDir, engine: engine}, nil
	})
}

/*
JSONLExporterV2 writes each row as one JSON line, to a temp file in outputDir renamed on Close to
<engine>_<first close>_<last close>.jsonl.
*/
type JSONLExporterV2 struct {
	outputDir string
	engine    string

	file     *os.File
	tempPath string
	encoder  *json.Encoder
	mu       sync.Mutex

	startTs int64
	endTs   int64
}

// rowRecord is a row as written: its fields in the record's order.
type rowRecord struct {
	Stream    string         `json:"stream"`
	Symbol    string         `json:"symbol"`
	Timeframe string         `json:"timeframe"`
	Timestamp int64          `json:"timestamp"`
	Open      float64        `json:"open"`
	High      float64        `json:"high"`
	Low       float64        `json:"low"`
	Close     float64        `json:"close"`
	Volume    float64        `json:"volume"`
	Features  map[string]any `json:"features"`
}

func (e *JSONLExporterV2) ID() string {
	return JSONLExporterID
}

func (e *JSONLExporterV2) Init() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.outputDir == "" {
		return fmt.Errorf("output_dir is required")
	}
	if err := os.MkdirAll(e.outputDir, 0755); err != nil {
		return fmt.Errorf("failed to create output directory: %w", err)
	}

	tempFile, err := os.CreateTemp(e.outputDir, "export_*.jsonl.tmp")
	if err != nil {
		return fmt.Errorf("failed to create temp file: %w", err)
	}

	e.file = tempFile
	e.tempPath = tempFile.Name()
	e.encoder = json.NewEncoder(tempFile)
	return nil
}

// Export writes row as one line; nil features are written {}.
func (e *JSONLExporterV2) Export(row proto.Row) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.encoder == nil {
		return fmt.Errorf("exporter not initialized")
	}

	c := row.Candle
	if e.startTs == 0 || c.CloseTs < e.startTs {
		e.startTs = c.CloseTs
	}
	if c.CloseTs > e.endTs {
		e.endTs = c.CloseTs
	}

	features := row.Features
	if features == nil {
		features = map[string]any{}
	}
	return e.encoder.Encode(rowRecord{
		Stream:    row.Sub.ID(),
		Symbol:    row.Sub.Symbol,
		Timeframe: string(row.Sub.Timeframe),
		Timestamp: c.CloseTs,
		Open:      c.Open,
		High:      c.High,
		Low:       c.Low,
		Close:     c.Close,
		Volume:    c.Volume,
		Features:  features,
	})
}

func (e *JSONLExporterV2) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.file == nil {
		return nil
	}
	if err := e.file.Close(); err != nil {
		return err
	}

	filename := fmt.Sprintf("%s_%d_%d.jsonl", e.engine, e.startTs, e.endTs)
	if err := os.Rename(e.tempPath, filepath.Join(e.outputDir, filename)); err != nil {
		return fmt.Errorf("failed to rename temp file: %w", err)
	}

	e.file = nil
	e.encoder = nil
	return nil
}
