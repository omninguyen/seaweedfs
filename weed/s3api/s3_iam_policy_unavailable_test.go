package s3api

import (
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
func TestAuthorizationWhenThePoliciesCannotBeRead(t *testing.T) {
	iamManager := integration.NewIAMManager()
	require.NoError(t, iamManager.Initialize(&integration.IAMConfig{
		STS:    &sts.STSConfig{Issuer: "test-sts", SigningKey: []byte("test-signing-key-32-characters-long")},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "filer"},
		Roles:  &integration.RoleStoreConfig{StoreType: "memory"},
	}, func() string { return "127.0.0.1:1.1" })) // nothing listens there
	iam := &IdentityAccessManagement{iamIntegration: NewS3IAMIntegration(iamManager, "")}

	for _, tc := range []struct {
		name               string
		actions            []Action
		bucketPolicyAllows bool
	}{
		{name: "by the user's policies"},
		{name: "by the Admin action", actions: []Action{s3_constants.ACTION_ADMIN}},
		{name: "by the bucket policy", bucketPolicyAllows: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			identity := &Identity{
				Name:         "u",
				Account:      &AccountAdmin,
				Actions:      tc.actions,
				PrincipalArn: "arn:aws:iam::000000000000:user/u",
				PolicyNames:  []string{"p"},
			}
			r := httptest.NewRequest("PUT", "http://s3/b/k", nil)
			require.Equal(t, s3err.ErrServiceUnavailable, iam.decideIdentity(r, identity, s3_constants.ACTION_WRITE, "b", "k", tc.bucketPolicyAllows))
		})
	}
}
