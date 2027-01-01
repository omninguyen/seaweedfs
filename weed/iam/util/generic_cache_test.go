package util

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// valueStore answers every read with its current value.
type valueStore struct {
	value string
	reads int
}

func (s *valueStore) Get(context.Context, string, string) (string, error) {
	s.reads++
	return s.value, nil
}
func (s *valueStore) Store(context.Context, string, string, string) error { return nil }
func (s *valueStore) Delete(context.Context, string, string) error        { return nil }
func (s *valueStore) List(context.Context, string) ([]string, error) {
	s.reads++
	return []string{s.value}, nil
}

func TestCachedStoreReadsAgainAfterTheTTL(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name  string
		ttl   time.Duration
		want  string
		reads int
	}{
		{name: "within the TTL", ttl: time.Hour, want: "old", reads: 2},
		{name: "after the TTL", ttl: time.Nanosecond, want: "new", reads: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := &valueStore{value: "old"}
			cached := NewCachedStore(base, func(s string) string { return s }, CachedStoreConfig{TTL: tc.ttl, ListTTL: tc.ttl})
			_, err := cached.Get(ctx, "", "key")
			require.NoError(t, err)
			_, err = cached.List(ctx, "")
			require.NoError(t, err)

			base.value = "new"
			time.Sleep(time.Millisecond)
			value, err := cached.Get(ctx, "", "key")
			require.NoError(t, err)
			require.Equal(t, tc.want, value)
			list, err := cached.List(ctx, "")
			require.NoError(t, err)
			require.Equal(t, []string{tc.want}, list)
			require.Equal(t, tc.reads, base.reads)
		})
	}
}
