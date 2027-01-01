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

	// One filer store at a time: another one's connection would be reused.
	for _, tc := range []struct {
		name          string
		roles         string
		oidcProviders string
		read          func(*IAMManager) error
	}{
		{name: "roles", roles: "filer", oidcProviders: "memory", read: func(m *IAMManager) error {
			_, err := m.ListRoles(ctx)
			return err
		}},
		{name: "OIDC providers", roles: "memory", oidcProviders: "filer", read: func(m *IAMManager) error {
			_, err := m.ListOIDCProviders(ctx)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := NewIAMManager()
			require.NoError(t, m.Initialize(&IAMConfig{
				STS:           &sts.STSConfig{Issuer: "test-sts", SigningKey: []byte("test-signing-key-32-characters-long")},
				Policy:        &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"},
				Roles:         &RoleStoreConfig{StoreType: tc.roles},
				OIDCProviders: &OIDCProviderStoreConfig{StoreType: tc.oidcProviders},
			}, startTestFiler(t, newMemFiler())))
			require.NoError(t, tc.read(m))
		})
	}
}
