package exporter

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"whatever/internal/config"
	proto "whatever/internal/protocol"
	reg "whatever/internal/registry"
)

const JSONLExporterID = "jsonl"

func init() {
	reg.Exporters.Register(JSONLExporterID, func(opts map[string]any) (proto.Exporter, error) {
		cfg := JSONLExporterConfig{}
		if err := config.Decode(opts, &cfg); err != nil {
			return nil, err
		}

		// Runtime context injected by the composition root, not user config.
		engine, _ := config.Dep[string](opts, "_engine")

		return &JSONLExporter{outputDir: cfg.OutputDir, engine: engine}, nil
	})
}

type JSONLExporterConfig struct {
	// Type and Disabled are read by the composition root when it decides
	// whether to build this exporter; they are declared here so that strict
	// decoding does not reject them.
	Type      string `json:"type"`
	Disabled  bool   `json:"disabled"`
	OutputDir string `json:"output_dir"`
}

func (c *JSONLExporterConfig) Validate() error {
	if c.OutputDir == "" {
		return fmt.Errorf("'output_dir' is required")
	}
	return nil
}

/*
JSONLExporter writes each row as one JSON line, to a temp file in outputDir renamed on Close to
<engine>_<first close>_<last close>.jsonl. With a manifest stored, Close then writes it beside the
rows, as <engine>_<first close>_<last close>.manifest.json. Without a row exported, Close removes the
temp file and writes nothing.
*/
type JSONLExporter struct {
	outputDir string
	engine    string

	file     *os.File
	tempPath string
	encoder  *json.Encoder
	mu       sync.Mutex

	rows     int
	startTs  int64
	endTs    int64
	manifest *proto.Manifest // nil: no manifest file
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

func (e *JSONLExporter) ID() string {
	return JSONLExporterID
}

// createIn is access(2)'s mode for creating files in a directory: W_OK and X_OK.
const createIn = 0x2 | 0x1

/*
Check returns an error if Init could not create its files: outputDir, or its nearest existing parent
while it does not exist, must be a directory open to creating files in it. It creates nothing.
*/
func (e *JSONLExporter) Check() error {
	dir := filepath.Clean(e.outputDir)
	info, err := os.Stat(dir)
	for errors.Is(err, fs.ErrNotExist) && dir != filepath.Dir(dir) {
		dir = filepath.Dir(dir)
		info, err = os.Stat(dir)
	}

	if err != nil {
		return fmt.Errorf("output_dir %s: %w", e.outputDir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("output_dir %s: %s is not a directory", e.outputDir, dir)
	}
	if err := syscall.Access(dir, createIn); err != nil {
		return fmt.Errorf("output_dir %s: %s is not writable: %w", e.outputDir, dir, err)
	}
	return nil
}

// Manifest stores m for Close to write beside the rows.
func (e *JSONLExporter) Manifest(m proto.Manifest) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.manifest = &m
}

func (e *JSONLExporter) Init() error {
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
func (e *JSONLExporter) Export(row proto.Row) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.encoder == nil {
		return fmt.Errorf("exporter not initialized")
	}

	e.rows++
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
		Stream:    row.Stream.ID(),
		Symbol:    row.Stream.Symbol,
		Timeframe: string(row.Stream.Timeframe),
		Timestamp: c.CloseTs,
		Open:      c.Open,
		High:      c.High,
		Low:       c.Low,
		Close:     c.Close,
		Volume:    c.Volume,
		Features:  features,
	})
}

func (e *JSONLExporter) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.file == nil {
		return nil
	}
	if err := e.file.Close(); err != nil {
		return err
	}

	// a run that exported nothing, as one failing before its first frame, leaves no files
	if e.rows == 0 {
		e.file = nil
		e.encoder = nil
		if err := os.Remove(e.tempPath); err != nil {
			return fmt.Errorf("failed to remove temp file: %w", err)
		}
		return nil
	}

	base := fmt.Sprintf("%s_%d_%d", e.engine, e.startTs, e.endTs)
	if err := os.Rename(e.tempPath, filepath.Join(e.outputDir, base+".jsonl")); err != nil {
		return fmt.Errorf("failed to rename temp file: %w", err)
	}

	e.file = nil
	e.encoder = nil

	if e.manifest == nil {
		return nil
	}
	b, err := e.manifest.Encode()
	if err == nil {
		// owner-only, as the rows: it embeds the config verbatim
		err = os.WriteFile(filepath.Join(e.outputDir, base+".manifest.json"), b, 0o600)
	}
	if err != nil {
		return fmt.Errorf("failed to write manifest: %w", err)
	}
	return nil
}
