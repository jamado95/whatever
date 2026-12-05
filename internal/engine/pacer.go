package engine

import (
	"encoding/json"
	"fmt"

	"whatever/internal/config"
	"whatever/internal/flow/timing"
)

// PacerType is a string rather than an iota so that "absent" is
// distinguishable from every legal value. With an integer enum the zero value
// is a valid selection, which is what let a misspelled or unparsed type
// silently mean "unpaced".
type PacerType string

const (
	Unpaced PacerType = "unpaced"
	Fixed   PacerType = "fixed"
)

func (t PacerType) IsValid() bool {
	switch t {
	case Unpaced, Fixed:
		return true
	default:
		return false
	}
}

func ValidPacerTypes() []PacerType {
	return []PacerType{Unpaced, Fixed}
}

func (t *PacerType) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("pacer type must be a string: %w", err)
	}

	pt := PacerType(s)
	if !pt.IsValid() {
		return fmt.Errorf("invalid pacer type %q, want one of %v", s, ValidPacerTypes())
	}

	*t = pt
	return nil
}

type PacerConfig struct {
	Type     PacerType       `json:"type"`
	Interval config.Duration `json:"interval"`
}

func (c *PacerConfig) Validate() error {
	if c.Type == "" {
		return fmt.Errorf("pacer: missing required 'type' field, want one of %v", ValidPacerTypes())
	}
	if c.Type == Fixed && c.Interval.Duration() <= 0 {
		return fmt.Errorf("pacer: 'interval' is required and must be positive when type is %q", Fixed)
	}
	return nil
}

// newPacer builds the replay pacer for a pacer block. A nil block means unpaced.
func newPacer(c *PacerConfig) (timing.Pacer, error) {
	if c == nil {
		return timing.Unpaced(), nil
	}

	switch c.Type {
	case Fixed:
		return timing.Fixed(c.Interval.Duration()), nil
	case Unpaced:
		return timing.Unpaced(), nil
	default:
		return nil, fmt.Errorf("unsupported pacer type %q", c.Type)
	}
}
