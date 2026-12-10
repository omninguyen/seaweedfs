package s3tables

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// bucketLookupClient runs then[n] once the n-th lookup of the bucket entry has
// returned, so whatever the operation reads next finds the bucket changed.
type bucketLookupClient struct {
	filer_pb.SeaweedFilerClient
	then    map[int]func()
	lookups int
}

func (c *bucketLookupClient) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := c.SeaweedFilerClient.LookupDirectoryEntry(ctx, req, opts...)
	if req.Directory == TablesPath && req.Name == renameTestBucket {
		c.lookups++
		if then := c.then[c.lookups]; then != nil {
			then()
		}
	}
	return resp, err
}

// runBucketRequestAs runs operation as account and returns the status and
// the raw body.
func runBucketRequestAs(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, account, operation string, input interface{}) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(input)
	require.NoError(t, err)
	identity := &testIdentity{Name: account, Account: &testIdentityAccount{Id: account}}
	req, err := newManagerRequest(s3_constants.SetIdentityInContext(assignedCtx(), identity), operation, body, account)
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	m.handler.HandleRequest(recorder, req, NewManagerClient(client))
	return recorder.Code, recorder.Body.Bytes()
}

// A write on a table bucket, or on a namespace in it, decides on the bucket's
// owner, policy and tags as one lookup returned them. The bucket's policy
// lets a caller in only while the bucket carries env=open, and it carries
// env=closed. Between two lookups the policy is removed and the tag set to
// open, so at no instant is the caller allowed: an operation that took the
// policy from one lookup and the tags from the next would let it in.
//
// Only the owner may put a bucket policy, and a Deny in the policy still
// refuses it. There the policy refuses the owner while the bucket carries
// env=closed; between two lookups it is replaced by one refusing env=open
// and the tag set to open, then put back as it was.
func TestBucketWritesDecideOnOneBucketRead(t *testing.T) {
	const openPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"open"}}}]}`
	const denyClosed = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"closed"}}}]}`
	const denyOpen = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"open"}}}]}`
	const otherPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:GetTableBucket","Resource":"*"}]}`
	bucketPath := GetTableBucketPath(renameTestBucket)
	setBucket := func(fs *s3tablestest.MemFiler, policy, env string) {
		ext := maps.Clone(fs.Get(TablesPath, renameTestBucket).Extended)
		delete(ext, ExtendedKeyPolicy)
		if policy != "" {
			ext[ExtendedKeyPolicy] = []byte(policy)
		}
		tags, err := json.Marshal(map[string]string{"env": env})
		require.NoError(t, err)
		ext[ExtendedKeyTags] = tags
		fs.Put(TablesPath, renameTestBucket, ext)
	}
	// opened leaves the bucket with no policy and the tag the policy wanted.
	opened := func(fs *s3tablestest.MemFiler) func() {
		return func() { setBucket(fs, "", "open") }
	}
	// restored puts the policy and the tag back as they were.
	restored := func(fs *s3tablestest.MemFiler) func() {
		return func() { setBucket(fs, openPolicy, "closed") }
	}
	// deniedOpen and deniedClosed are the owner's two refusals.
	deniedOpen := func(fs *s3tablestest.MemFiler) func() {
		return func() { setBucket(fs, denyOpen, "open") }
	}
	deniedClosed := func(fs *s3tablestest.MemFiler) func() {
		return func() { setBucket(fs, denyClosed, "closed") }
	}
	namespaceProperties := func(fs *s3tablestest.MemFiler) map[string]string {
		var metadata namespaceMetadata
		require.NoError(t, json.Unmarshal(fs.Get(bucketPath, "ns").Extended[ExtendedKeyMetadata], &metadata))
		return metadata.Properties
	}

	for _, tc := range []struct {
		name      string
		operation string
		input     interface{}
		namespace bool   // the bucket holds namespace ns
		account   string // the caller; "" for one that owns nothing
		policy    string // the bucket's policy before the request; "" for openPolicy
		// then runs after the given lookup of the bucket; on master the
		// first change comes right after the lookup the policy is read from.
		then     func(fs *s3tablestest.MemFiler) map[int]func()
		wantCode int
		wantType string
		// unchanged checks that nothing was written.
		unchanged func(t *testing.T, fs *s3tablestest.MemFiler)
	}{
		// A caller refused a bucket delete is told there is no such bucket.
		{"DeleteTableBucket", "DeleteTableBucket", deleteTableBucketRequest(t), false, "", "",
			func(fs *s3tablestest.MemFiler) map[int]func() { return map[int]func(){2: opened(fs)} },
			http.StatusNotFound, ErrCodeNoSuchBucket,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.NotNil(t, fs.Get(TablesPath, renameTestBucket), "the bucket stays")
			}},
		{"CreateNamespace", "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"fresh"}}, false, "", "",
			func(fs *s3tablestest.MemFiler) map[int]func() { return map[int]func(){2: opened(fs)} },
			http.StatusForbidden, ErrCodeAccessDenied,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.Nil(t, fs.Get(bucketPath, "fresh"), "no namespace is created")
			}},
		{"UpdateNamespace", "UpdateNamespace", &UpdateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"},
			Properties: map[string]string{"k": "v"}}, true, "", "",
			func(fs *s3tablestest.MemFiler) map[int]func() { return map[int]func(){1: opened(fs)} },
			http.StatusNotFound, ErrCodeNoSuchNamespace,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.Empty(t, namespaceProperties(fs), "the properties stay as they were")
			}},
		{"DeleteNamespace", "DeleteNamespace", &DeleteNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}}, true, "", "",
			func(fs *s3tablestest.MemFiler) map[int]func() { return map[int]func(){1: opened(fs)} },
			http.StatusNotFound, ErrCodeNoSuchNamespace,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.NotNil(t, fs.Get(bucketPath, "ns"), "the namespace stays")
			}},
		// The write compares the policy, which is back by then.
		{"PutTableBucketPolicy", "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t), ResourcePolicy: otherPolicy}, false,
			DefaultAccountID, denyClosed,
			func(fs *s3tablestest.MemFiler) map[int]func() {
				return map[int]func(){2: deniedOpen(fs), 3: deniedClosed(fs)}
			},
			http.StatusForbidden, ErrCodeAccessDenied,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.Equal(t, denyClosed, string(fs.Get(TablesPath, renameTestBucket).Extended[ExtendedKeyPolicy]), "the policy stays")
			}},
		// The write compares the policy and the tags too, so on master it is
		// sent back as a conflict; it is refused before getting there.
		{"DeleteTableBucketPolicy", "DeleteTableBucketPolicy", &DeleteTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t)}, false, "", "",
			func(fs *s3tablestest.MemFiler) map[int]func() { return map[int]func(){2: opened(fs), 3: restored(fs)} },
			http.StatusForbidden, ErrCodeAccessDenied,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.Equal(t, openPolicy, string(fs.Get(TablesPath, renameTestBucket).Extended[ExtendedKeyPolicy]), "the policy stays")
			}},
		// A namespace that is not there is reported only to a caller the
		// bucket lets list it; the bucket is read once by the list itself and
		// once more to decide that.
		{"ListTables, absent namespace", "ListTables", &ListTablesRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"missing"}}, false, "", "",
			func(fs *s3tablestest.MemFiler) map[int]func() { return map[int]func(){3: opened(fs)} },
			http.StatusForbidden, ErrCodeAccessDenied,
			func(t *testing.T, fs *s3tablestest.MemFiler) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startEmptyBucket(t)
			if tc.namespace {
				requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
			}
			policy, account := tc.policy, tc.account
			if policy == "" {
				policy = openPolicy
			}
			if account == "" {
				account = "reader"
			}
			setBucket(fs, policy, "closed")
			m.SetTrusted(false)
			m.SetDefaultAllow(false)
			client := &bucketLookupClient{SeaweedFilerClient: fs.Client, then: tc.then(fs)}

			code, body := runBucketRequestAs(t, m, client, account, tc.operation, tc.input)
			var errResp S3TablesError
			if code != http.StatusOK {
				require.NoError(t, json.Unmarshal(body, &errResp), "%s", body)
			}
			if code != tc.wantCode || errResp.Type != tc.wantType {
				t.Errorf("%s = %d %q %q, want %d %q", tc.operation, code, errResp.Type, errResp.Message, tc.wantCode, tc.wantType)
			}
			tc.unchanged(t, fs)
		})
	}
}

// A bucket deleted right after the lookup an operation decides on, or right
// after the namespace an operation on a namespace reads first, is gone for the
// rest of it: the operation answers as for a missing bucket, or for a missing
// namespace when its target is a namespace in the bucket, and writes nothing.
// In particular nothing written brings the bucket's directory back, which the
// filer would create for any entry written under it.
func TestBucketWritesAnswerAsGoneWhenTheBucketGoes(t *testing.T) {
	const allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	for _, tc := range []struct {
		name      string
		operation string
		input     interface{}
		namespace bool   // the bucket holds namespace ns
		account   string // the caller; only the owner may put a bucket policy
		wantType  string
		// afterNamespace deletes the bucket after the lookup of namespace ns
		// instead of after the first lookup of the bucket.
		afterNamespace bool
	}{
		{"DeleteTableBucket", "DeleteTableBucket", deleteTableBucketRequest(t), false, "reader", ErrCodeNoSuchBucket, false},
		{"CreateNamespace", "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"fresh"}}, false, "reader", ErrCodeNoSuchBucket, false},
		{"UpdateNamespace", "UpdateNamespace", &UpdateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"},
			Properties: map[string]string{"k": "v"}}, true, "reader", ErrCodeNoSuchNamespace, false},
		{"UpdateNamespace, bucket gone before its lookup", "UpdateNamespace", &UpdateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"},
			Properties: map[string]string{"k": "v"}}, true, "reader", ErrCodeNoSuchNamespace, true},
		{"DeleteNamespace", "DeleteNamespace", &DeleteNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}}, true, "reader", ErrCodeNoSuchNamespace, false},
		{"DeleteNamespace, bucket gone before its lookup", "DeleteNamespace", &DeleteNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}}, true, "reader", ErrCodeNoSuchNamespace, true},
		{"PutTableBucketPolicy", "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t), ResourcePolicy: allowAll}, false, DefaultAccountID, ErrCodeNoSuchBucket, false},
		{"DeleteTableBucketPolicy", "DeleteTableBucketPolicy", &DeleteTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t)}, false, "reader", ErrCodeNoSuchBucket, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startEmptyBucket(t)
			if tc.namespace {
				requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
			}
			ext := fs.Get(TablesPath, renameTestBucket).Extended
			ext[ExtendedKeyPolicy] = []byte(allowAll)
			fs.Put(TablesPath, renameTestBucket, ext)
			m.SetTrusted(false)
			m.SetDefaultAllow(false)
			deleteBucket := func() {
				_, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: TablesPath, Name: renameTestBucket,
					IsRecursive: true, IsDeleteData: true})
				require.NoError(t, err)
			}
			var client filer_pb.SeaweedFilerClient = &bucketLookupClient{SeaweedFilerClient: fs.Client, then: map[int]func(){1: deleteBucket}}
			if tc.afterNamespace {
				client = &afterLookupClient{SeaweedFilerClient: fs.Client, dir: GetTableBucketPath(renameTestBucket), name: "ns", then: deleteBucket}
			}

			code, body := runBucketRequestAs(t, m, client, tc.account, tc.operation, tc.input)
			var errResp S3TablesError
			if code != http.StatusOK {
				require.NoError(t, json.Unmarshal(body, &errResp), "%s", body)
			}
			if code != http.StatusNotFound || errResp.Type != tc.wantType {
				t.Errorf("%s = %d %q %q, want %d %q", tc.operation, code, errResp.Type, errResp.Message, http.StatusNotFound, tc.wantType)
			}
			require.Nil(t, fs.Get(TablesPath, renameTestBucket), "the bucket stays gone")
		})
	}
}
