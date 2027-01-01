package s3api

import (
	"context"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

// A client retries a 503, and takes a 403 as final.
func TestAuthorizeActionWhenThePoliciesCannotBeRead(t *testing.T) {
	iamManager := integration.NewIAMManager()
	require.NoError(t, iamManager.Initialize(&integration.IAMConfig{
		STS:    &sts.STSConfig{Issuer: "test-sts", SigningKey: []byte("test-signing-key-32-characters-long")},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "filer"},
		Roles:  &integration.RoleStoreConfig{StoreType: "memory"},
	}, func() string { return "127.0.0.1:1.1" })) // nothing listens there

	errCode := NewS3IAMIntegration(iamManager, "").AuthorizeAction(context.Background(), &IAMIdentity{
		Name:        "u",
		Principal:   "arn:aws:iam::000000000000:user/u",
		PolicyNames: []string{"p"},
	}, s3_constants.ACTION_WRITE, "b", "k", httptest.NewRequest("PUT", "http://s3/b/k", nil))
	require.Equal(t, s3err.ErrServiceUnavailable, errCode)
}
