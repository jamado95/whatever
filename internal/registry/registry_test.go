package reg

import (
	"testing"

	proto "whatever/internal/protocol"
)

// TestProvidersRegister covers a provider type's two factories: both required, each called on its own.
func TestProvidersRegister(t *testing.T) {
	var providers, indices int // factory calls
	provider := func(map[string]any) (proto.DataProvider, error) { providers++; return nil, nil }
	index := func(map[string]any) (proto.ProviderAssetIndex, error) { indices++; return nil, nil }

	missing := []struct {
		name     string
		provider Factory[proto.DataProvider]
		index    Factory[proto.ProviderAssetIndex]
	}{
		{"no provider", nil, index},
		{"no index", provider, nil},
	}
	for _, tc := range missing {
		t.Run(tc.name, func(t *testing.T) {
			r := newProviderRegistry()
			defer func() {
				if recover() == nil {
					t.Error("registered, want a panic")
				}
				if r.Has("p") {
					t.Error("the type was kept")
				}
			}()
			r.Register("p", tc.provider, tc.index)
		})
	}

	t.Run("created independently", func(t *testing.T) {
		r := newProviderRegistry()
		r.Register("p", provider, index)

		if _, err := r.CreateAssetIndex("p", nil); err != nil || providers != 0 || indices != 1 {
			t.Errorf("index: error %v, %d providers, %d indices; want 0 and 1", err, providers, indices)
		}
		if _, err := r.Create("p", nil); err != nil || providers != 1 || indices != 1 {
			t.Errorf("provider: error %v, %d providers, %d indices; want 1 each", err, providers, indices)
		}
	})
}
