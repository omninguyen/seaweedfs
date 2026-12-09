package s3tables

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/require"
)

// An operation that read its target, and then finds no bucket when it reads
// the bucket, answers as it does for an absent target: a bucket or namespace is
// deleted only once it holds nothing, so the target is gone as well. It does
// not fail with 500, and ListViews does not list a namespace nothing lets the
// caller read, as ListTables already treats a bucket it cannot find.
// CreateTable, which would write, writes nothing and asks for a retry. When
// only the target goes, the operation goes on from the read it authorized
// (TestViewOperationsAnswerFromTheRecordTheyRead); the cases here where a later
// step finds it gone keep their answers.
func TestViewOperationsAnswerAsAbsentWhenTheirEntryGoes(t *testing.T) {
	const allowAll = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	namespaceDir, bucketDir := GetNamespacePath(renameTestBucket, "ns"), GetTableBucketPath(renameTestBucket)

	getView := func(*s3tablestest.MemFiler) interface{} {
		return &GetViewRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "v"}
	}
	updateView := func(fs *s3tablestest.MemFiler) interface{} {
		return &UpdateViewRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "v",
			VersionToken: versionTokenOf(t, fs, "v"), MetadataLocation: "s3://" + renameTestBucket + "/ns/v/metadata/v2.metadata.json"}
	}
	deleteView := func(fs *s3tablestest.MemFiler) interface{} {
		return deleteViewRequest(t, "v", versionTokenOf(t, fs, "v"))
	}
	createView := func(*s3tablestest.MemFiler) interface{} { return createViewRequest(t, "v2") }
	createExistingView := func(*s3tablestest.MemFiler) interface{} { return createViewRequest(t, "v") }
	listViews := func(*s3tablestest.MemFiler) interface{} {
		return &ListViewsRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}}
	}
	createTable := func(*s3tablestest.MemFiler) interface{} { return createTableRequest(t, "ns", "t") }

	type target struct{ dir, name string }
	view, namespace, table := target{namespaceDir, "v"}, target{bucketDir, "ns"}, target{namespaceDir, "t"}

	// What lets the caller in: nothing; the bucket's policy, which goes with
	// the bucket; or the caller's identity, which grants the operation.
	type letIn int
	const (
		byNothing letIn = iota
		byPolicy
		byIdentity
	)

	for _, tc := range []struct {
		name      string
		operation string
		input     func(*s3tablestest.MemFiler) interface{}
		target    target
		// bucketGone: the bucket goes, with all it holds, right after the
		// target is read; otherwise only the target goes.
		bucketGone bool
		allowedBy  letIn
		wantCode   int
		wantType   string
	}{
		{"GetView, bucket gone", "GetView", getView, view, true, byPolicy, http.StatusNotFound, ErrCodeNoSuchView},
		{"UpdateView, view gone", "UpdateView", updateView, view, false, byPolicy, http.StatusNotFound, ErrCodeNoSuchView},
		{"UpdateView, bucket gone", "UpdateView", updateView, view, true, byPolicy, http.StatusNotFound, ErrCodeNoSuchView},
		{"DeleteView, bucket gone", "DeleteView", deleteView, view, true, byPolicy, http.StatusNotFound, ErrCodeNoSuchView},
		{"CreateView, namespace gone", "CreateView", createView, namespace, false, byPolicy, http.StatusNotFound, ErrCodeNoSuchNamespace},
		{"CreateView, bucket gone", "CreateView", createView, namespace, true, byPolicy, http.StatusNotFound, ErrCodeNoSuchNamespace},
		{"CreateView of an existing view, bucket gone", "CreateView", createExistingView, namespace, true, byPolicy, http.StatusNotFound, ErrCodeNoSuchNamespace},
		// An absent namespace lists nothing to a caller its bucket lets in,
		// and is refused to one it does not. Once the bucket is gone too,
		// only the caller's identity can let it in.
		{"ListViews, namespace gone", "ListViews", listViews, namespace, false, byPolicy, http.StatusOK, ""},
		{"ListViews, namespace gone, caller not allowed", "ListViews", listViews, namespace, false, byNothing, http.StatusForbidden, ErrCodeAccessDenied},
		{"ListViews, bucket gone", "ListViews", listViews, namespace, true, byPolicy, http.StatusForbidden, ErrCodeAccessDenied},
		{"ListViews, bucket gone, caller not allowed", "ListViews", listViews, namespace, true, byNothing, http.StatusForbidden, ErrCodeAccessDenied},
		{"ListViews, bucket gone, caller granted ListViews", "ListViews", listViews, namespace, true, byIdentity, http.StatusOK, ""},
		// Creating instead could bring back a gone bucket's directory, which
		// the filer creates for any entry written under it.
		{"CreateTable, bucket gone", "CreateTable", createTable, table, true, byPolicy, http.StatusConflict, ErrCodeConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startEmptyBucket(t)
			requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
			if tc.target == table {
				requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t"))
			} else {
				requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
			}
			if tc.allowedBy == byPolicy {
				requireOK(t, m, fs, "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: mustBucketARN(t),
					ResourcePolicy: allowAll})
			}
			m.SetTrusted(false)
			m.SetDefaultAllow(false)

			input := tc.input(fs)
			client := &afterLookupClient{SeaweedFilerClient: fs.Client, dir: tc.target.dir, name: tc.target.name, then: func() {
				dir, name := tc.target.dir, tc.target.name
				if tc.bucketGone {
					dir, name = TablesPath, renameTestBucket
				}
				_, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: dir, Name: name, IsRecursive: true, IsDeleteData: true})
				require.NoError(t, err)
			}}

			var grants []string
			if tc.allowedBy == byIdentity {
				grants = []string{"s3tables:" + tc.operation}
			}
			code, body := runViewRequestAs(t, m, client, tc.operation, input, grants...)
			require.True(t, client.done, "the target was read")
			var errResp S3TablesError
			if code != http.StatusOK {
				require.NoError(t, json.Unmarshal(body, &errResp), "%s", body)
			}
			if code != tc.wantCode || errResp.Type != tc.wantType {
				t.Fatalf("%s = %d %q %q, want %d %q", tc.operation, code, errResp.Type, errResp.Message, tc.wantCode, tc.wantType)
			}
			if code == http.StatusOK && tc.operation == "ListViews" {
				var listed ListViewsResponse
				require.NoError(t, json.Unmarshal(body, &listed))
				require.Empty(t, listed.Views, "an absent namespace lists no view")
			}
			if tc.operation == "CreateTable" {
				require.Nil(t, fs.Get(namespaceDir, "t"), "the create sent back writes no table")
			}
		})
	}
}
