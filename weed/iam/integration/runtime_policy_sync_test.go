package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newRuntimePolicyManager(t *testing.T) *IAMManager {
	t.Helper()
	m := NewIAMManager()
	require.NoError(t, m.Initialize(&IAMConfig{
		STS: &sts.STSConfig{
			TokenDuration:    sts.FlexibleDuration{Duration: time.Hour},
			MaxSessionLength: sts.FlexibleDuration{Duration: 12 * time.Hour},
			Issuer:           "test",
			SigningKey:       []byte("test-signing-key-32-characters!!"),
		},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"},
		Roles:  &RoleStoreConfig{StoreType: "memory"},
	}, func() string { return "localhost:8888" }))
	return m
}

func runtimePolicy(name, effect, action, bucket string) *iam_pb.Policy {
	return &iam_pb.Policy{Name: name, Content: fmt.Sprintf(
		`{"Version":"2012-10-17","Statement":[{"Effect":"%s","Action":["%s"],"Resource":["arn:aws:s3:::%s/*"]}]}`, effect, action, bucket)}
}

func runtimePoliciesAllow(t *testing.T, m *IAMManager, action, bucket string, policyNames ...string) bool {
	t.Helper()
	allowed, err := m.IsActionAllowed(context.Background(), &ActionRequest{
		Principal:   "arn:aws:iam::111122223333:user/test",
		Action:      action,
		Resource:    "arn:aws:s3:::" + bucket + "/file.txt",
		PolicyNames: policyNames,
	})
	require.NoError(t, err)
	return allowed
}

// The policies are synced in map order, so one that ends the sync loses a
// different part of the others each time. With this many, all of them getting
// through ahead of it is out of the question.
const syncedPolicies = 200

// TestSyncRuntimePoliciesSkipsOnlyTheInvalidPolicy loads policies the way a
// starting gateway does, with one among them that the engine cannot take.
func TestSyncRuntimePoliciesSkipsOnlyTheInvalidPolicy(t *testing.T) {
	for name, content := range map[string]string{
		"not JSON":       `{`,
		"no statement":   `{"Version":"2012-10-17","Statement":[]}`,
		"unknown effect": `{"Version":"2012-10-17","Statement":[{"Effect":"Maybe","Action":["s3:*"],"Resource":["*"]}]}`,
		// Valid in AWS and stored by CreatePolicy, not supported by this engine.
		"NotResource": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],"NotResource":["arn:aws:s3:::other/*"]}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			m := newRuntimePolicyManager(t)
			policies := []*iam_pb.Policy{{Name: "invalid", Content: content}}
			for i := 0; i < syncedPolicies; i++ {
				bucket := fmt.Sprintf("bucket-%d", i)
				policies = append(policies,
					runtimePolicy("allow-"+bucket, "Allow", "s3:*", bucket),
					runtimePolicy("deny-"+bucket, "Deny", "s3:DeleteObject", bucket))
			}

			assert.NoError(t, m.SyncRuntimePolicies(context.Background(), policies))

			writeLost, denyLost := 0, 0
			for i := 0; i < syncedPolicies; i++ {
				bucket := fmt.Sprintf("bucket-%d", i)
				attached := []string{"allow-" + bucket, "deny-" + bucket}
				if !runtimePoliciesAllow(t, m, "s3:PutObject", bucket, attached...) {
					writeLost++
				}
				if runtimePoliciesAllow(t, m, "s3:DeleteObject", bucket, attached...) {
					denyLost++
				}
			}
			assert.Zero(t, writeLost, "users that lost what a valid policy allows")
			assert.Zero(t, denyLost, "users that may do what a valid policy denies")
			assert.False(t, runtimePoliciesAllow(t, m, "s3:PutObject", "bucket-0", "invalid"), "the invalid policy grants nothing")
		})
	}
}

// TestSyncRuntimePoliciesWithoutVersion covers a document without a Version,
// which AWS and CreatePolicy accept. CreatePolicy stores it as an empty one.
func TestSyncRuntimePoliciesWithoutVersion(t *testing.T) {
	for name, version := range map[string]string{"left out": ``, "stored empty": `"Version":"",`, "older": `"Version":"2008-10-17",`} {
		t.Run(name, func(t *testing.T) {
			m := newRuntimePolicyManager(t)
			require.NoError(t, m.SyncRuntimePolicies(context.Background(), []*iam_pb.Policy{
				{Name: "allow", Content: `{` + version + `"Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":["arn:aws:s3:::b/*"]}]}`},
				{Name: "guard", Content: `{` + version + `"Statement":[{"Effect":"Deny","Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::b/*"]}]}`},
			}))

			assert.True(t, runtimePoliciesAllow(t, m, "s3:PutObject", "b", "allow", "guard"))
			assert.False(t, runtimePoliciesAllow(t, m, "s3:DeleteObject", "b", "allow", "guard"))
			assert.False(t, runtimePoliciesAllow(t, m, "s3:PutObject", "other", "allow", "guard"))
		})
	}
}

// TestSyncRuntimePoliciesAppliesChangesNextToAnInvalidPolicy changes policies
// of a running gateway that also holds one the engine cannot take.
func TestSyncRuntimePoliciesAppliesChangesNextToAnInvalidPolicy(t *testing.T) {
	invalid := &iam_pb.Policy{Name: "invalid", Content: `{"Version":"2012-10-17","Statement":[]}`}
	all := func(action string) []*iam_pb.Policy {
		var policies []*iam_pb.Policy
		for i := 0; i < syncedPolicies; i++ {
			policies = append(policies, runtimePolicy(fmt.Sprintf("p-%d", i), "Allow", action, "b"))
		}
		return policies
	}
	mayWrite := func(m *IAMManager) (writers int) {
		for i := 0; i < syncedPolicies; i++ {
			if runtimePoliciesAllow(t, m, "s3:PutObject", "b", fmt.Sprintf("p-%d", i)) {
				writers++
			}
		}
		return writers
	}

	t.Run("narrowed", func(t *testing.T) {
		m := newRuntimePolicyManager(t)
		require.NoError(t, m.SyncRuntimePolicies(context.Background(), all("s3:*")))
		require.Equal(t, syncedPolicies, mayWrite(m))

		assert.NoError(t, m.SyncRuntimePolicies(context.Background(), append(all("s3:GetObject"), invalid)))
		assert.Zero(t, mayWrite(m), "policies still granting what the update took away")
	})

	t.Run("deleted", func(t *testing.T) {
		m := newRuntimePolicyManager(t)
		assert.NoError(t, m.SyncRuntimePolicies(context.Background(), append(all("s3:*"), invalid)))

		assert.NoError(t, m.SyncRuntimePolicies(context.Background(), []*iam_pb.Policy{invalid}))
		assert.Zero(t, mayWrite(m), "deleted policies still granting")
	})

	t.Run("turned invalid", func(t *testing.T) {
		m := newRuntimePolicyManager(t)
		require.NoError(t, m.SyncRuntimePolicies(context.Background(), []*iam_pb.Policy{runtimePolicy("invalid", "Allow", "s3:*", "b")}))
		require.True(t, runtimePoliciesAllow(t, m, "s3:PutObject", "b", "invalid"))

		assert.NoError(t, m.SyncRuntimePolicies(context.Background(), []*iam_pb.Policy{invalid}))
		assert.False(t, runtimePoliciesAllow(t, m, "s3:PutObject", "b", "invalid"), "the replaced document still grants")
	})
}
