package s3tables

import (
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// A write on a table bucket, or on a namespace in it, takes the bucket's
// owner, policy and tags from one lookup. The bucket is read again only where
// a step checks that it did not change since: the compare of a policy write,
// the claim of a delete, a create's checks of the bucket before and after it
// writes the namespace. A target that is not there is decided on one more
// lookup of its bucket, after the operation's own.
func TestBucketWritesLookUpTheBucketOnce(t *testing.T) {
	// A bucket policy makes the operations read the bucket tags too.
	const policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	arn := mustBucketARN(t)
	goneARN, err := BuildBucketARN(DefaultRegion, DefaultAccountID, "gonebkt")
	require.NoError(t, err)
	bucket := renameTestBucket
	for _, tc := range []struct {
		name      string
		operation string
		namespace bool // the bucket holds namespace ns
		input     interface{}
		wantCode  int
		want      map[string]int
	}{
		{"PutTableBucketPolicy", "PutTableBucketPolicy", false,
			&PutTableBucketPolicyRequest{TableBucketARN: arn, ResourcePolicy: policy}, 200,
			map[string]int{bucket: 2}},
		{"DeleteTableBucketPolicy", "DeleteTableBucketPolicy", false,
			&DeleteTableBucketPolicyRequest{TableBucketARN: arn}, 200,
			map[string]int{bucket: 2}},
		{"DeleteTableBucket", "DeleteTableBucket", false,
			&DeleteTableBucketRequest{TableBucketARN: arn}, 200,
			map[string]int{bucket: 2}},
		{"CreateNamespace", "CreateNamespace", false,
			&CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"fresh"}}, 200,
			map[string]int{bucket: 3, bucket + "/fresh": 2}},
		{"UpdateNamespace", "UpdateNamespace", true,
			&UpdateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Properties: map[string]string{"k": "v"}}, 200,
			map[string]int{bucket: 1, bucket + "/ns": 2}},
		{"DeleteNamespace", "DeleteNamespace", true,
			&DeleteNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns"}}, 200,
			map[string]int{bucket: 1, bucket + "/ns": 2}},
		{"ListTables, absent namespace", "ListTables", false,
			&ListTablesRequest{TableBucketARN: arn, Namespace: []string{"missing"}}, 200,
			map[string]int{bucket: 2, bucket + "/missing": 1}},
		{"CreateNamespace, absent bucket", "CreateNamespace", false,
			&CreateNamespaceRequest{TableBucketARN: goneARN, Namespace: []string{"fresh"}}, 404,
			map[string]int{"gonebkt": 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startEmptyBucket(t)
			if tc.namespace {
				requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
			}
			ext := fs.Get(TablesPath, bucket).Extended
			ext[ExtendedKeyPolicy] = []byte(policy)
			fs.Put(TablesPath, bucket, ext)

			var mu sync.Mutex
			got := map[string]int{}
			fs.OnLookup = func(dir, name string) {
				mu.Lock()
				got[strings.TrimPrefix(dir+"/"+name, TablesPath+"/")]++
				mu.Unlock()
			}
			if code, resp := runHandler(t, m, fs.Client, tc.operation, tc.input); code != tc.wantCode {
				t.Fatalf("%s = %d %+v, want %d", tc.operation, code, resp, tc.wantCode)
			}
			mu.Lock()
			defer mu.Unlock()
			for path, want := range tc.want {
				if got[path] != want {
					t.Errorf("%s looked up %d times, want %d", path, got[path], want)
				}
			}
			for path, n := range got {
				if _, ok := tc.want[path]; !ok {
					t.Errorf("unexpected lookup of %s (%d times)", path, n)
				}
			}
		})
	}
}
