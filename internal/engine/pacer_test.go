package engine

import (
	"context"
	"strings"
	"testing"
	"time"

	"whatever/internal/config"
)

func TestPacerTypeRejectsUnknownValue(t *testing.T) {
	// The original defect: "fixedinterval" did not match "fixed", so the
	// configured pacing was silently dropped.
	var opts DataLoggerOptions
	err := config.Decode(map[string]any{
		"pacer": map[string]any{"type": "fixedinterval", "interval": "100ms"},
	}, &opts)

	if err == nil {
		t.Fatal("expected an error for an unrecognised pacer type, got nil")
	}
	if !strings.Contains(err.Error(), "fixedinterval") {
		t.Errorf("error should name the offending value, got: %v", err)
	}
}

func TestPacerTypeAcceptsKnownValues(t *testing.T) {
	for _, tc := range []struct {
		token string
		want  PacerType
	}{
		{"fixed", Fixed},
		{"unpaced", Unpaced},
	} {
		var opts DataLoggerOptions
		in := map[string]any{"pacer": map[string]any{"type": tc.token, "interval": "100ms"}}
		if err := config.Decode(in, &opts); err != nil {
			t.Fatalf("%s: Decode: %v", tc.token, err)
		}
		if opts.Pacer.Type != tc.want {
			t.Errorf("%s: got %q, want %q", tc.token, opts.Pacer.Type, tc.want)
		}
	}
}

// TestTickerKeyRejected verifies the retired ticker block is an unknown field, not ignored.
func TestTickerKeyRejected(t *testing.T) {
	var opts DataLoggerOptions
	err := config.Decode(map[string]any{
		"ticker": map[string]any{"type": "fixed", "interval": "100ms"},
	}, &opts)
	if err == nil || !strings.Contains(err.Error(), `unknown field "ticker"`) {
		t.Fatalf("err = %v, want an unknown field \"ticker\" error", err)
	}
}

func TestPacerIntervalParsed(t *testing.T) {
	var opts DataLoggerOptions
	in := map[string]any{"pacer": map[string]any{"type": "fixed", "interval": "100ms"}}
	if err := config.Decode(in, &opts); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got := opts.Pacer.Interval.Duration(); got != 100*time.Millisecond {
		t.Errorf("interval = %v, want 100ms", got)
	}
}

func TestFixedPacerRequiresInterval(t *testing.T) {
	var opts DataLoggerOptions
	err := config.Decode(map[string]any{
		"pacer": map[string]any{"type": "fixed"},
	}, &opts)
	if err == nil {
		t.Fatal("expected an error when a fixed pacer has no interval, got nil")
	}
}

func TestPresentPacerRequiresType(t *testing.T) {
	// A pacer block that is present but has no type is a mistake, not a
	// request for the default.
	var opts DataLoggerOptions
	err := config.Decode(map[string]any{
		"pacer": map[string]any{"interval": "100ms"},
	}, &opts)
	if err == nil {
		t.Fatal("expected an error for a pacer block with no type, got nil")
	}
}

// TestAbsentPacerIsNil verifies an absent block decodes to nil, which newPacer runs unpaced.
func TestAbsentPacerIsNil(t *testing.T) {
	var opts DataLoggerOptions
	if err := config.Decode(map[string]any{"limit": float64(10)}, &opts); err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if opts.Pacer != nil {
		t.Fatalf("Pacer = %+v, want nil for an absent block", opts.Pacer)
	}
}

// TestNewPacer verifies an absent or unpaced block paces nothing and a fixed one waits its interval
// before the first frame.
func TestNewPacer(t *testing.T) {
	for _, c := range []*PacerConfig{nil, {Type: Unpaced}} {
		p, err := newPacer(c)
		if err != nil {
			t.Fatalf("newPacer(%+v): %v", c, err)
		}
		start := time.Now()
		if err := p.Wait(context.Background(), 0); err != nil {
			t.Fatalf("newPacer(%+v): Wait: %v", c, err)
		}
		if d := time.Since(start); d > 10*time.Millisecond {
			t.Errorf("newPacer(%+v) waited %v, want no wait", c, d)
		}
	}

	p, err := newPacer(&PacerConfig{Type: Fixed, Interval: config.Duration(20 * time.Millisecond)})
	if err != nil {
		t.Fatalf("newPacer(fixed): %v", err)
	}
	start := time.Now()
	if err := p.Wait(context.Background(), 0); err != nil {
		t.Fatalf("newPacer(fixed): Wait: %v", err)
	}
	if d := time.Since(start); d < 15*time.Millisecond {
		t.Errorf("fixed 20ms pacer waited %v before its first frame, want at least 15ms", d)
	}
}
