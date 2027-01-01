package s3api

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A policy changed on the filer, through this server or another one, takes effect
// without waiting for the cached copy to expire.
func TestChangedPolicyTakesEffectWithTheFilerPolicyStore(t *testing.T) {
	const policies = filer.IamConfigDirectory + "/policies"
	address := startSTSKeyTestFiler(t, &stsKeyTestFiler{entries: map[string]*filer_pb.Entry{}})
	savePolicy := func(effect string) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: "p.json", Content: []byte(`{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Action":"s3:GetObject","Resource":"arn:aws:s3:::b/*"}]}`)}
		require.NoError(t, pb.WithGrpcFilerClient(false, 0, pb.ServerAddress(address), grpc.WithTransportCredentials(insecure.NewCredentials()), nil, func(client filer_pb.SeaweedFilerClient) error {
			return filer_pb.CreateEntry(context.Background(), client, &filer_pb.CreateEntryRequest{Directory: policies, Entry: entry})
		}))
		return entry
	}
	savePolicy("Allow")

	iamManager := integration.NewIAMManager()
	require.NoError(t, iamManager.Initialize(&integration.IAMConfig{
		STS:    &sts.STSConfig{TokenDuration: sts.FlexibleDuration{Duration: time.Hour}, MaxSessionLength: sts.FlexibleDuration{Duration: time.Hour}, Issuer: "test-sts", SigningKey: []byte("test-signing-key-32-characters-long")},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "filer"},
		Roles:  &integration.RoleStoreConfig{StoreType: "memory"},
	}, func() string { return address }))
	s3iam := NewS3IAMIntegration(iamManager, "")
	s3a := newTestS3ApiServerWithMemoryIAM(t, nil)
	s3a.iam.iamIntegration = s3iam
	read := func() s3err.ErrorCode {
		return s3iam.AuthorizeAction(context.Background(), &IAMIdentity{
			Name:        "u",
			Principal:   "arn:aws:iam::000000000000:user/u",
			PolicyNames: []string{"p"},
		}, s3_constants.ACTION_READ, "b", "k", httptest.NewRequest("GET", "http://s3/b/k", nil))
	}
	require.Equal(t, s3err.ErrNone, read())

	changed := savePolicy("Deny")
	require.NoError(t, s3a.onIamConfigChange(policies, changed, changed))
	require.Equal(t, s3err.ErrAccessDenied, read())
}
