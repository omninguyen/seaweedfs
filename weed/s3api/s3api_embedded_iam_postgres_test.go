package s3api

import (
	"context"
	"net/url"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential/postgres"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A running S3 gateway wraps its credential store to tell the other gateways about changes.
// UpdateUser must rename a user in Postgres through that wrapper, inline policies included.
func TestUpdateUserRenamesPostgresUserWithInlinePolicy(t *testing.T) {
	db := store_test.NewPostgresTestDatabase(t)
	config := viper.New()
	for key, value := range map[string]any{
		"hostname": db.Hostname, "port": db.Port, "username": db.User, "password": db.Password,
		"database": db.Database, "schema": db.Schema, "sslmode": db.SSLMode,
	} {
		config.Set(key, value)
	}
	store := &postgres.PostgresStore{}
	require.NoError(t, store.Initialize(config, ""))
	t.Cleanup(store.Shutdown)

	api := NewEmbeddedIamApiForTest()
	api.credentialManager.Store = store
	api.credentialManager.SetMasterClient(nil, nil)
	api.mockConfig = &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "alice", Credentials: []*iam_pb.Credential{{AccessKey: "KEY1", SecretKey: "secret1"}}},
	}}
	ctx := context.Background()
	for _, action := range []url.Values{
		{"Action": {"CreateGroup"}, "GroupName": {"devs"}},
		{"Action": {"AddUserToGroup"}, "GroupName": {"devs"}, "UserName": {"alice"}},
		{"Action": {"PutUserPolicy"}, "UserName": {"alice"}, "PolicyName": {"read"},
			"PolicyDocument": {`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::data/*"}]}`}},
		{"Action": {"UpdateUser"}, "UserName": {"alice"}, "NewUserName": {"bob"}},
	} {
		_, iamErr := api.ExecuteAction(ctx, action, false, "")
		require.Nil(t, iamErr, "%s: %+v", action.Get("Action"), iamErr)
	}

	users, err := store.ListUsers(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"bob"}, users)
	bob, err := store.GetUserByAccessKey(ctx, "KEY1")
	require.NoError(t, err)
	assert.Equal(t, "bob", bob.Name)
	policies, err := store.ListUserInlinePolicies(ctx, "bob")
	require.NoError(t, err)
	assert.Equal(t, []string{"read"}, policies)
	devs, err := store.GetGroup(ctx, "devs")
	require.NoError(t, err)
	assert.Equal(t, []string{"bob"}, devs.Members)
}
