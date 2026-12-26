package s3tables

import (
	"fmt"
	"testing"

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

// A policy that allows everything except the tables must not open the tables.
func TestNotResourcePolicyDoesNotOpenTheExcludedTable(t *testing.T) {
	fs, m := startConditionManager(t, "")
	bucketARN, ns, name := deniedTableReq(t)
	_ = runPolicyOp(t, m, fs, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{
		TableBucketARN: bucketARN,
		ResourcePolicy: fmt.Sprintf(`{"Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","NotResource":"%s/table/*"}]}`, bucketARN),
	}, DefaultAccountID)

	err := runPolicyOp(t, m, fs, "GetTable", &GetTableRequest{TableBucketARN: bucketARN, Namespace: []string{ns}, Name: name}, "outsider")
	require.Error(t, err)
}
