package policy

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The IAM API and the other S3 gateways write policies to the filer without telling the
// policy engine, which enforces such a change once its cached copy has expired.
func TestPolicyEngineAppliesPolicyChangedOnTheFiler(t *testing.T) {
	filerStore, server := newTestFilerPolicyStore(t)
	const ttl = 100 * time.Millisecond
	cached, err := NewGenericCachedPolicyStore(map[string]interface{}{"ttl": ttl.String()}, filerStore.filerAddressProvider)
	require.NoError(t, err)
	cached.adapter.store.(*FilerPolicyStore).grpcDialOption = filerStore.grpcDialOption
	engine := NewPolicyEngine()
	require.NoError(t, engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
	engine.store = cached

	evaluate := func() Effect {
		result, err := engine.Evaluate(context.Background(), "", &EvaluationContext{
			Principal: "arn:aws:sts::000000000000:assumed-role/reader/session",
			Action:    "s3:GetObject",
			Resource:  "arn:aws:s3:::bucket/key",
		}, []string{"reader"})
		require.NoError(t, err)
		return result.Effect
	}

	server.putPolicyFile(t, filerStore.basePath, "reader.json", testPolicyDocument("s3:GetObject", "arn:aws:s3:::bucket/*"))
	require.Equal(t, EffectAllow, evaluate())

	server.putPolicyFile(t, filerStore.basePath, "reader.json", testPolicyDocument("s3:GetObject", "arn:aws:s3:::other/*"))
	require.Eventually(t, func() bool { return evaluate() == EffectDeny }, 20*ttl, ttl/2,
		"the policy no longer grants access, but the engine still allows it")
}
