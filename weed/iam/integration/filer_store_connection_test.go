package integration

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/stretchr/testify/require"
)

// The role and OIDC provider stores do not depend on a connection that another
// part of the server has open.
func TestFilerStoresOpenTheirOwnConnection(t *testing.T) {
	ctx := context.Background()
	filer := map[string]interface{}{"noCache": true}

	for name, read := range map[string]func(*IAMManager) error{
		"roles": func(m *IAMManager) error {
			_, err := m.ListRoles(ctx)
			return err
		},
		"OIDC providers": func(m *IAMManager) error {
			_, err := m.ListOIDCProviders(ctx)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := NewIAMManager()
			require.NoError(t, m.Initialize(&IAMConfig{
				STS:           &sts.STSConfig{Issuer: "test-sts", SigningKey: []byte("test-signing-key-32-characters-long")},
				Policy:        &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"},
				Roles:         &RoleStoreConfig{StoreType: "filer", StoreConfig: filer},
				OIDCProviders: &OIDCProviderStoreConfig{StoreType: "filer"},
			}, startTestFiler(t, newMemFiler())))
			require.NoError(t, read(m))
		})
	}
}
