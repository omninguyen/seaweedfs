package util

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errMissing = errors.New("missing")

// countingStore is a store that others can change, as the filer is, and that can fail, or not
// answer until answer is closed.
type countingStore struct {
	values map[string]string
	err    error
	answer chan struct{}
	gets   int
	lists  int
}

func (s *countingStore) Get(ctx context.Context, _ string, key string) (string, error) {
	s.gets++
	if s.answer != nil {
		select {
		case <-s.answer:
		case <-ctx.Done():
		}
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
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
	time.Sleep(2 * ttl)
	value, err := cache.Get(ctx, "", "a")
	require.NoError(t, err)
	assert.Equal(t, "new", value, "the store answers again, but the old copy is still served")
}

// withExpiredCopy runs test, on a clock of its own, with a cache whose copy of "a" has expired
// since the store has the value "new" for it.
func withExpiredCopy(t *testing.T, test func(t *testing.T, cache *CachedStore[string], store *countingStore)) {
	synctest.Test(t, func(t *testing.T) {
		const ttl = 5 * time.Minute
		cache, store := newTestCache(ttl, ttl)
		defer cache.listCache.Stop()
		defer cache.cache.Stop()
		_, err := cache.Get(t.Context(), "", "a")
		require.NoError(t, err)
		store.values["a"] = "new"
		time.Sleep(ttl + 1)
		store.gets = 0
		test(t, cache, store)
	})
}

// Every request reads its role and policies. While the store fails, one read of an item in a
// while asks it; a change is seen that much later once it answers again.
func TestCachedStoreAsksAFailingStoreOnceInAWhile(t *testing.T) {
	withExpiredCopy(t, func(t *testing.T, cache *CachedStore[string], store *countingStore) {
		store.err = errors.New("store unavailable")
		for tries := 1; tries <= 3; tries++ {
			for range 10 {
				value, err := cache.Get(t.Context(), "", "a")
				require.NoError(t, err)
				require.Equal(t, "old", value)
			}
			require.Equal(t, tries, store.gets, "reads of the failing store")
			time.Sleep(refreshRetryInterval + 1)
		}

		store.err = nil
		value, err := cache.Get(t.Context(), "", "a")
		require.NoError(t, err)
		assert.Equal(t, "new", value, "the store answers again, but the old copy is still served")
	})
}

// The copy in use while the store fails goes when the item is changed or deleted through the cache.
func TestCachedStoreDropsTheCopyOfAFailingStore(t *testing.T) {
	withExpiredCopy(t, func(t *testing.T, cache *CachedStore[string], store *countingStore) {
		unavailable := errors.New("store unavailable")
		get := func(err error) (string, error) {
			store.err = err
			defer func() { store.err = nil }()
			return cache.Get(t.Context(), "", "a")
		}
		value, err := get(unavailable)
		require.NoError(t, err)
		require.Equal(t, "old", value)

		require.NoError(t, cache.Store(t.Context(), "", "a", "newer"))
		value, err = get(nil)
		require.NoError(t, err)
		require.Equal(t, "newer", value)

		// also when another request is just reading the item again
		time.Sleep(cache.ttl + 1)
		store.answer = make(chan struct{})
		read := make(chan struct{})
		go func() {
			defer close(read)
			_, _ = cache.Get(t.Context(), "", "a")
		}()
		synctest.Wait()
		require.NoError(t, cache.Delete(t.Context(), "", "a"))
		<-read
		store.answer = nil
		_, err = get(unavailable)
		require.ErrorIs(t, err, unavailable, "the deleted item came back")
	})
}

// One request at a time reads an expired item again, and the others use the copy. A store that
// does not answer holds that request for a limited time.
func TestCachedStoreHoldsOneRequestForALimitedTime(t *testing.T) {
	withExpiredCopy(t, func(t *testing.T, cache *CachedStore[string], store *countingStore) {
		store.answer = make(chan struct{})
		waitForCopy := func() time.Duration {
			start := time.Now()
			value, err := cache.Get(t.Context(), "", "a")
			assert.NoError(t, err)
			assert.Equal(t, "old", value)
			return time.Since(start)
		}
		first := make(chan time.Duration)
		go func() { first <- waitForCopy() }()
		synctest.Wait()
		for range 10 {
			require.Zero(t, waitForCopy(), "a request waited for the read of another")
		}
		require.Equal(t, refreshTimeout, <-first)
		time.Sleep(refreshRetryInterval / 2)
		require.Zero(t, waitForCopy(), "the next request waited for the store again")
		require.Equal(t, 1, store.gets)

		// an item without a copy is all a request has to go by: it waits as long as it can
		ctx, cancel := context.WithTimeout(t.Context(), 10*refreshTimeout)
		defer cancel()
		start := time.Now()
		_, err := cache.Get(ctx, "", "b")
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Equal(t, 10*refreshTimeout, time.Since(start))
	})
}

// A client that closes its connection early must not keep the old copy in use.
func TestCachedStoreRenewsTheCopyForARequestThatEnds(t *testing.T) {
	withExpiredCopy(t, func(t *testing.T, cache *CachedStore[string], store *countingStore) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		value, err := cache.Get(ctx, "", "a")
		require.NoError(t, err)
		require.Equal(t, "new", value)
	})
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
