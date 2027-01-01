package policy

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A policy that cannot be read may deny the request, unlike one that is not there.
func TestEvaluateWithAPolicyThatCannotBeRead(t *testing.T) {
	deny := testPolicyDocument("s3:DeleteObject", "arn:aws:s3:::b/*")
	deny.Statement[0].Effect = "Deny"

	for _, tc := range []struct {
		name      string
		lookupErr error
		content   string
		want      Effect // empty for an error
	}{
		{name: "readable", want: EffectDeny},
		{name: "filer is down", lookupErr: status.Error(codes.Unavailable, "connection refused")},
		{name: "filer store fails", lookupErr: status.Error(codes.Unknown, "disk I/O error")},
		{name: "not there", lookupErr: status.Error(codes.NotFound, "no such file"), want: EffectAllow},
		{name: "not there, said in the text only", lookupErr: filer_pb.ErrNotFound, want: EffectAllow},
		{name: "malformed", content: "{", want: EffectAllow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, server := newTestFilerPolicyStore(t)
			server.putPolicyFile(t, store.basePath, "allow.json", testPolicyDocument("s3:DeleteObject", "arn:aws:s3:::b/*"))
			server.putPolicyFile(t, store.basePath, "deny.json", deny)
			if tc.content != "" {
				server.entries[policyStoreTestEntryKey(store.basePath, "deny.json")].Content = []byte(tc.content)
			}
			server.lookupErrors = map[string]error{"deny.json": tc.lookupErr}

			engine := NewPolicyEngine()
			require.NoError(t, engine.Initialize(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"}))
			engine.store = store
			result, err := engine.Evaluate(context.Background(), "", &EvaluationContext{
				Principal: "arn:aws:iam::user/u",
				Action:    "s3:DeleteObject",
				Resource:  "arn:aws:s3:::b/k",
			}, []string{"allow", "deny", ""}, nil)
			if tc.want == "" {
				require.ErrorIs(t, err, ErrPolicyUnavailable)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, result.Effect)
		})
	}
}

// The store does not depend on a connection that another part of the server has open.
func TestFilerPolicyStoreOpensItsOwnConnection(t *testing.T) {
	store, server := newTestFilerPolicyStore(t)
	server.putPolicyFile(t, store.basePath, "p.json", testPolicyDocument("s3:GetObject", "arn:aws:s3:::b/*"))

	for _, noCache := range []bool{false, true} {
		engine := NewPolicyEngine()
		require.NoError(t, engine.InitializeWithProvider(&PolicyEngineConfig{
			DefaultEffect: "Deny",
			StoreType:     "filer",
			StoreConfig:   map[string]interface{}{"noCache": noCache},
		}, store.filerAddressProvider))
		_, err := engine.GetPolicy(context.Background(), "", "p")
		require.NoError(t, err)
	}
}
