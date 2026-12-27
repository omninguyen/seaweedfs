package util

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errMissing = errors.New("missing")

// countingStore is a store that others can change, as the filer is, and that can fail.
type countingStore struct {
	values map[string]string
	err    error
	gets   int
	lists  int
}

func (s *countingStore) Get(_ context.Context, _ string, key string) (string, error) {
	s.gets++
	if s.err != nil {
		return "", s.err
	}
	value, ok := s.values[key]
	if !ok {
		return "", errMissing
	}
	return value, nil
}

func (s *countingStore) IsNotFound(err error) bool {
	return errors.Is(err, errMissing)
}

func (s *countingStore) Store(_ context.Context, _ string, key string, value string) error {
	s.values[key] = value
	return nil
}

func (s *countingStore) Delete(_ context.Context, _ string, key string) error {
	delete(s.values, key)
	return nil
}

func (s *countingStore) List(context.Context, string) ([]string, error) {
	s.lists++
	if s.err != nil {
		return nil, s.err
	}
	return slices.Sorted(maps.Keys(s.values)), nil
}

func newTestCache(ttl, listTTL time.Duration) (*CachedStore[string], *countingStore) {
	store := &countingStore{values: map[string]string{"a": "old"}}
	return NewCachedStore[string](store, func(v string) string { return v }, CachedStoreConfig{TTL: ttl, ListTTL: listTTL}), store
}

// A change made to the store by someone else is seen once the cached copy has expired.
func TestCachedStoreReadsAgainAfterTheTTL(t *testing.T) {
	const ttl = 30 * time.Millisecond
	cache, store := newTestCache(ttl, ttl)
	ctx := context.Background()
	value, err := cache.Get(ctx, "", "a")
	require.NoError(t, err)
	require.Equal(t, "old", value)
	names, err := cache.List(ctx, "")
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, names)

	store.values = map[string]string{"a": "new", "b": "added"}
	time.Sleep(2 * ttl)

	value, err = cache.Get(ctx, "", "a")
	require.NoError(t, err)
	assert.Equal(t, "new", value)
	names, err = cache.List(ctx, "")
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, names)

	delete(store.values, "a")
	time.Sleep(2 * ttl)
	_, err = cache.Get(ctx, "", "a")
	assert.ErrorIs(t, err, errMissing, "an item deleted from the store is still served")

	store.err = errors.New("store unavailable")
	_, err = cache.Get(ctx, "", "a")
	assert.ErrorIs(t, err, store.err, "an item deleted from the store came back once the store failed")
}

// A store that does not answer says nothing about the item, so its copy stays in use.
// The names do not: a list that misses a role would let a policy it attaches be deleted.
func TestCachedStoreKeepsTheCopyWhileTheStoreFails(t *testing.T) {
	const ttl = 30 * time.Millisecond
	cache, store := newTestCache(ttl, ttl)
	ctx := context.Background()
	_, err := cache.Get(ctx, "", "a")
	require.NoError(t, err)
	_, err = cache.List(ctx, "")
	require.NoError(t, err)

	store.values = map[string]string{"a": "new", "b": "added"}
	store.err = errors.New("store unavailable")
	time.Sleep(2 * ttl)
	for range 2 {
		value, err := cache.Get(ctx, "", "a")
		require.NoError(t, err)
		assert.Equal(t, "old", value)
	}
	_, err = cache.Get(ctx, "", "b")
	assert.ErrorIs(t, err, store.err, "an item never read has no copy to serve")
	_, err = cache.List(ctx, "")
	assert.ErrorIs(t, err, store.err)

	store.err = nil
	value, err := cache.Get(ctx, "", "a")
	require.NoError(t, err)
	assert.Equal(t, "new", value, "the store answers again, but the old copy is still served")
}

// Until then the store is not asked again, and a write through the cache shows at once.
func TestCachedStoreServesTheCopyWithinTheTTL(t *testing.T) {
	cache, store := newTestCache(time.Hour, time.Hour)
	ctx := context.Background()
	for range 3 {
		value, err := cache.Get(ctx, "", "a")
		require.NoError(t, err)
		assert.Equal(t, "old", value)
		names, err := cache.List(ctx, "")
		require.NoError(t, err)
		assert.Equal(t, []string{"a"}, names)
	}
	assert.Equal(t, 1, store.gets)
	assert.Equal(t, 1, store.lists)

	require.NoError(t, cache.Store(ctx, "", "a", "new"))
	value, err := cache.Get(ctx, "", "a")
	require.NoError(t, err)
	assert.Equal(t, "new", value)
	require.NoError(t, cache.Delete(ctx, "", "a"))
	_, err = cache.Get(ctx, "", "a")
	assert.Error(t, err)
}
