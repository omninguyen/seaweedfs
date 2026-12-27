package s3tables

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The evaluator does not read NotPrincipal, NotAction and NotResource, so a policy that uses
// one is refused, on the bucket and on the table, and nothing is stored.
func TestPutPolicyRejectsNotFields(t *testing.T) {
	fs, m := startConditionManager(t, "")
	bucketARN, ns, name := deniedTableReq(t)
	for field, statement := range map[string]string{
		"NotPrincipal": `{"Effect":"Deny","NotPrincipal":{"AWS":"alice"},"Action":"s3tables:*","Resource":"*"}`,
		"NotAction":    `{"Effect":"Deny","Principal":"*","NotAction":"s3tables:GetTable","Resource":"*"}`,
		"NotResource":  `{"Effect":"Allow","Principal":"*","Action":"s3tables:*","notResource":["` + bucketARN + `/table/*"]}`,
	} {
		for _, policy := range []string{`{"Statement":` + statement + `}`, `{"Statement":[{"Effect":"Allow","Principal":"alice","Action":"s3tables:GetTable","Resource":"*"},` + statement + `]}`} {
			err := runPolicyOp(t, m, fs, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{
				TableBucketARN: bucketARN, ResourcePolicy: policy,
			}, DefaultAccountID)
			assert.Contains(t, requireS3TablesError(t, err, ErrCodeInvalidRequest).Message, field+" is not supported")
			assert.NotContains(t, fs.Get(TablesPath, policyDenyBucket).Extended, ExtendedKeyPolicy)

			err = runPolicyOp(t, m, fs, "PutTablePolicy", &PutTablePolicyRequest{
				TableBucketARN: bucketARN, Namespace: []string{ns}, Name: name, ResourcePolicy: policy,
			}, DefaultAccountID)
			assert.Contains(t, requireS3TablesError(t, err, ErrCodeInvalidRequest).Message, field+" is not supported")
			assert.NotContains(t, fs.Get(GetNamespacePath(policyDenyBucket, ns), name).Extended, ExtendedKeyPolicy)
		}
	}
}

// The error names the same field every time, and a null field counts as one.
func TestValidatePolicyNamesTheFirstNotField(t *testing.T) {
	for i := 0; i < 20; i++ {
		require.EqualError(t, validatePolicyDocument(`{"Statement":[{"Effect":"Deny","NotResource":"c","NotAction":"b","NotPrincipal":"a"}]}`),
			"invalid policy document: NotPrincipal is not supported")
	}
	require.EqualError(t, validatePolicyDocument(`{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","NotResource":null}]}`),
		"invalid policy document: NotResource is not supported")
}

// storePolicy puts a policy on the bucket or on its table without the check of a Put, as
// an older version did.
func storePolicy(t *testing.T, onTable bool, statements string) (*s3tablestest.MemFiler, *Manager) {
	t.Helper()
	policy := `{"Statement":[` + statements + `]}`
	if !onTable {
		return startConditionManager(t, policy)
	}
	fs, m := startConditionManager(t, "")
	fs.Get(GetNamespacePath(policyDenyBucket, "ns"), "t").Extended[ExtendedKeyPolicy] = []byte(policy)
	return fs, m
}

func getPolicyTestTable(t *testing.T, fs *s3tablestest.MemFiler, m *Manager, identity string) error {
	t.Helper()
	bucketARN, ns, name := deniedTableReq(t)
	return runPolicyOp(t, m, fs, "GetTable", &GetTableRequest{TableBucketARN: bucketARN, Namespace: []string{ns}, Name: name}, identity)
}

// A stored Allow with a Not field grants nothing: read without the field, it would grant
// what the field excludes.
func TestStoredAllowWithNotFieldDoesNotGrant(t *testing.T) {
	const grant = `"Effect":"Allow","Principal":"*","Action":"s3tables:*"`
	for _, onTable := range []bool{false, true} {
		fs, m := storePolicy(t, onTable, `{`+grant+`,"Resource":"*"}`)
		require.NoError(t, getPolicyTestTable(t, fs, m, "outsider"), "without a Not field the statement grants")

		for name, statement := range map[string]string{
			"NotResource alone":              `{` + grant + `,"NotResource":"` + policyDenyBucketARN(t) + `/table/*"}`,
			"NotResource next to Resource":   `{` + grant + `,"Resource":"*","NotResource":"` + policyDenyBucketARN(t) + `/table/*"}`,
			"NotPrincipal next to Principal": `{` + grant + `,"Resource":"*","NotPrincipal":"outsider"}`,
			"NotAction next to Action":       `{` + grant + `,"Resource":"*","NotAction":"s3tables:GetTable"}`,
			"null NotResource":               `{` + grant + `,"NotResource":null}`,
		} {
			t.Run(fmt.Sprintf("%s, on the table %v", name, onTable), func(t *testing.T) {
				fs, m := storePolicy(t, onTable, statement)
				requireS3TablesError(t, getPolicyTestTable(t, fs, m, "outsider"), ErrCodeNoSuchTable)
				require.NoError(t, getPolicyTestTable(t, fs, m, DefaultAccountID), "the owner keeps access")

				fs, m = storePolicy(t, onTable, statement+`,{"Effect":"Allow","Principal":"outsider","Action":"s3tables:GetTable","Resource":"*"}`)
				require.NoError(t, getPolicyTestTable(t, fs, m, "outsider"), "another statement still grants")
			})
		}
	}
}

// A stored Deny with a Not field vetoes everyone, whoever the field spares, until the admin
// replaces the policy.
func TestStoredDenyWithNotFieldAppliesUntilRemoved(t *testing.T) {
	bucketARN := policyDenyBucketARN(t)
	for name, statement := range map[string]string{
		"NotPrincipal": `{"Effect":"Deny","NotPrincipal":{"AWS":"outsider"},"Action":"s3tables:*","Resource":"*"}`,
		"NotAction":    `{"Effect":"Deny","Principal":"*","NotAction":"s3tables:GetTable","Resource":"*"}`,
		"NotResource":  `{"Effect":"Deny","Principal":"*","Action":"s3tables:*","NotResource":"` + bucketARN + `"}`,
	} {
		t.Run(name, func(t *testing.T) {
			fs, m := storePolicy(t, false, `{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"},`+statement)
			for _, identity := range []string{"outsider", DefaultAccountID} {
				requireS3TablesError(t, getPolicyTestTable(t, fs, m, identity), ErrCodeNoSuchTable)
			}
			remove := &DeleteTableBucketPolicyRequest{TableBucketARN: bucketARN}
			requireS3TablesError(t, runPolicyOp(t, m, fs, "DeleteTableBucketPolicy", remove, DefaultAccountID), ErrCodeAccessDenied)
			require.NoError(t, runPolicyOp(t, m, fs, "DeleteTableBucketPolicy", remove, s3_constants.AccountAdminId))
			require.NoError(t, getPolicyTestTable(t, fs, m, DefaultAccountID), "the owner is let back in")
		})
	}
}

// What such a Deny says outside the Not field still limits it.
func TestStoredDenyWithNotFieldKeepsItsOtherLimits(t *testing.T) {
	for name, statement := range map[string]string{
		"another principal":     `{"Effect":"Deny","Principal":"bob","NotAction":"s3tables:DeleteTable","Resource":"*"}`,
		"another action":        `{"Effect":"Deny","NotPrincipal":"bob","Action":"s3tables:DeleteTable","Resource":"*"}`,
		"another resource":      `{"Effect":"Deny","NotPrincipal":"bob","Action":"s3tables:*","Resource":"` + policyDenyBucketARN(t) + `/table/other"}`,
		"a condition not met":   `{"Effect":"Deny","NotPrincipal":"bob","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"s3tables:namespace":"other"}}}`,
		"both principal fields": `{"Effect":"Deny","Principal":"bob","NotPrincipal":"alice","Action":"s3tables:*","Resource":"*"}`,
		"both action fields":    `{"Effect":"Deny","Principal":"*","Action":"s3tables:DeleteTable","NotAction":"s3tables:GetTable","Resource":"*"}`,
	} {
		t.Run(name, func(t *testing.T) {
			fs, m := storePolicy(t, false, statement)
			require.NoError(t, getPolicyTestTable(t, fs, m, DefaultAccountID))
		})
	}
}
