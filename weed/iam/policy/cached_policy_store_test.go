package policy

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// newCachedPolicyTestEngine returns an engine that caches the policies of a test filer.
func newCachedPolicyTestEngine(t *testing.T, ttl time.Duration) (*PolicyEngine, *policyStoreTestFilerServer, string) {
	t.Helper()
	filerStore, server := newTestFilerPolicyStore(t)
	cached, err := NewGenericCachedPolicyStore(map[string]interface{}{"ttl": ttl.String()}, filerStore.filerAddressProvider)
	require.NoError(t, err)
	cached.adapter.store.(*FilerPolicyStore).grpcDialOption = filerStore.grpcDialOption
	engine := NewPolicyEngine()
	require.NoError(t, engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
	engine.store = cached
	return engine, server, filerStore.basePath
}

// The IAM API and the other S3 gateways write policies to the filer without telling the
// policy engine, which enforces such a change once its cached copy has expired.
func TestPolicyEngineAppliesPolicyChangedOnTheFiler(t *testing.T) {
	const ttl = 100 * time.Millisecond
	engine, server, dir := newCachedPolicyTestEngine(t, ttl)

	evaluate := func() Effect {
		result, err := engine.Evaluate(context.Background(), "", &EvaluationContext{
			Principal: "arn:aws:sts::000000000000:assumed-role/reader/session",
			Action:    "s3:GetObject",
			Resource:  "arn:aws:s3:::bucket/key",
		}, []string{"reader"})
		require.NoError(t, err)
		return result.Effect
	}

	server.putPolicyFile(t, dir, "reader.json", testPolicyDocument("s3:GetObject", "arn:aws:s3:::bucket/*"))
	require.Equal(t, EffectAllow, evaluate())

	server.putPolicyFile(t, dir, "reader.json", testPolicyDocument("s3:GetObject", "arn:aws:s3:::other/*"))
	require.Eventually(t, func() bool { return evaluate() == EffectDeny }, 20*ttl, ttl/2,
		"the policy no longer grants access, but the engine still allows it")
}

// The engine skips a policy it cannot read, so losing a Deny to a filer error would let
// the request through.
func TestPolicyEngineKeepsDenyWhileTheFilerFails(t *testing.T) {
	const ttl = 50 * time.Millisecond
	engine, server, dir := newCachedPolicyTestEngine(t, ttl)
	server.putPolicyFile(t, dir, "allow-all.json", testPolicyDocument("s3:GetObject", "arn:aws:s3:::*"))
	deny := testPolicyDocument("s3:GetObject", "arn:aws:s3:::secret/*")
	deny.Statement[0].Effect = "Deny"
	server.putPolicyFile(t, dir, "deny-secret.json", deny)

	evaluate := func(resource string) Effect {
		result, err := engine.Evaluate(context.Background(), "", &EvaluationContext{
			Principal: "arn:aws:sts::000000000000:assumed-role/reader/session",
			Action:    "s3:GetObject",
			Resource:  resource,
		}, []string{"allow-all", "deny-secret"})
		require.NoError(t, err)
		return result.Effect
	}
	require.Equal(t, EffectDeny, evaluate("arn:aws:s3:::secret/key"))
	require.Equal(t, EffectAllow, evaluate("arn:aws:s3:::public/key"))

	for _, failing := range []struct{ name, file string }{
		{"the read of the Deny", "deny-secret.json"},
		{"the read of the Allow", "allow-all.json"},
		{"every read", ""},
	} {
		server.failLookup(func(name string) error {
			if failing.file == "" || name == failing.file {
				return status.Error(codes.Unavailable, "filer store: connection refused")
			}
			return nil
		})
		time.Sleep(2 * ttl)
		require.Equal(t, EffectDeny, evaluate("arn:aws:s3:::secret/key"), "%s fails: the denied object is served", failing.name)
		require.Equal(t, EffectAllow, evaluate("arn:aws:s3:::public/key"), "%s fails: the allowed object is refused", failing.name)
	}
}

// A filer reports a missing policy as an unnamed error that carries only a text. It is an
// answer all the same: a deleted policy grants nothing, also once the filer fails.
func TestPolicyEngineDropsPolicyDeletedOnTheFiler(t *testing.T) {
	const ttl = 50 * time.Millisecond
	engine, server, dir := newCachedPolicyTestEngine(t, ttl)
	server.putPolicyFile(t, dir, "reader.json", testPolicyDocument("s3:GetObject", "arn:aws:s3:::bucket/*"))
	evaluate := func() Effect {
		result, err := engine.Evaluate(context.Background(), "", &EvaluationContext{
			Principal: "arn:aws:sts::000000000000:assumed-role/reader/session",
			Action:    "s3:GetObject",
			Resource:  "arn:aws:s3:::bucket/key",
		}, []string{"reader"})
		require.NoError(t, err)
		return result.Effect
	}
	require.Equal(t, EffectAllow, evaluate())

	server.failLookup(func(string) error { return filer_pb.ErrNotFound })
	time.Sleep(2 * ttl)
	require.Equal(t, EffectDeny, evaluate(), "the policy is deleted, but still grants access")

	server.failLookup(func(string) error { return status.Error(codes.Unavailable, "filer store: connection refused") })
	require.Equal(t, EffectDeny, evaluate(), "the filer failed, and the deleted policy grants access again")
}
