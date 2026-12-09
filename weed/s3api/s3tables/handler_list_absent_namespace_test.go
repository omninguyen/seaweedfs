package s3tables

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// errRequestDied answers every filer call of a request whose process died.
var errRequestDied = errors.New("the request's process died")

// publishWindowClient runs before ahead of the write that lifts a create's
// mark on target, the write that publishes the record, and after right behind
// it, before the create checks its namespace again. With dies, every call
// after that fails, as it would for a process that died there.
type publishWindowClient struct {
	filer_pb.SeaweedFilerClient
	target        string
	before, after func()
	dies, dead    bool
}

func (c *publishWindowClient) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	if c.dead {
		return nil, errRequestDied
	}
	publish := c.before != nil && req.Entry != nil && path.Join(req.Directory, req.Entry.Name) == c.target &&
		req.Entry.Extended[ExtendedKeyDeleting] == nil
	if !publish {
		return c.SeaweedFilerClient.UpdateEntry(ctx, req, opts...)
	}
	c.before()
	c.before = nil
	resp, err := c.SeaweedFilerClient.UpdateEntry(ctx, req, opts...)
	c.after()
	c.dead = c.dies
	return resp, err
}

func (c *publishWindowClient) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if c.dead {
		return nil, errRequestDied
	}
	return c.SeaweedFilerClient.LookupDirectoryEntry(ctx, req, opts...)
}

func (c *publishWindowClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	if c.dead {
		return nil, errRequestDied
	}
	return c.SeaweedFilerClient.ListEntries(ctx, req, opts...)
}

func (c *publishWindowClient) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest, opts ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	if c.dead {
		return nil, errRequestDied
	}
	return c.SeaweedFilerClient.CreateEntry(ctx, req, opts...)
}

func (c *publishWindowClient) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest, opts ...grpc.CallOption) (*filer_pb.DeleteEntryResponse, error) {
	if c.dead {
		return nil, errRequestDied
	}
	return c.SeaweedFilerClient.DeleteEntry(ctx, req, opts...)
}

// listsOf returns what ListTables across namespaces lists, and what ListTables
// and ListViews list on ns, each as "operation name".
func listsOf(t *testing.T, m *Manager, fs *s3tablestest.MemFiler) []string {
	t.Helper()
	client, arn := NewManagerClient(fs.Client), mustBucketARN(t)
	listed := []string{}
	all := &ListTablesResponse{}
	require.NoError(t, m.Execute(assignedCtx(), client, "ListTables", &ListTablesRequest{TableBucketARN: arn}, all, ""))
	for _, table := range all.Tables {
		listed = append(listed, "ListTables "+flattenNamespace(table.Namespace)+"/"+table.Name)
	}
	tables := &ListTablesResponse{}
	require.NoError(t, m.Execute(assignedCtx(), client, "ListTables",
		&ListTablesRequest{TableBucketARN: arn, Namespace: []string{"ns"}}, tables, ""))
	for _, table := range tables.Tables {
		listed = append(listed, "ListTables(ns) "+table.Name)
	}
	views := &ListViewsResponse{}
	require.NoError(t, m.Execute(assignedCtx(), client, "ListViews",
		&ListViewsRequest{TableBucketARN: arn, Namespace: []string{"ns"}}, views, ""))
	for _, view := range views.Views {
		listed = append(listed, "ListViews(ns) "+view.Name)
	}
	return listed
}

// A create publishes its table or view, then checks the namespace again and
// backs the record out if the namespace went meanwhile. A delete claiming the
// namespace before the publish skips the still-marked record and, when the
// namespace holds data a renamed-away table left, keeps the directory without
// the namespace record; a create of the namespace may take the directory back
// before it confirms it. Until the create backs out, or for good if it dies
// first, the record sits under a namespace GetNamespace and ListNamespaces call
// absent, and the lists do not show it either.
func TestListsShowNothingOfAnAbsentNamespace(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	for _, tc := range []struct {
		name      string
		operation string
		// recreating: a create of the namespace has written its record, and
		// not yet confirmed it, when the record is published.
		recreating bool
		// dies: the create dies right after publishing the record.
		dies bool
	}{
		{"CreateTable, namespace deleted", "CreateTable", false, false},
		{"CreateTable, namespace being created again", "CreateTable", true, false},
		{"CreateTable dies, namespace deleted", "CreateTable", false, true},
		{"CreateView, namespace deleted", "CreateView", false, false},
		{"CreateView, namespace being created again", "CreateView", true, false},
		{"CreateView dies, namespace deleted", "CreateView", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startEmptyBucket(t)
			requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
			// Another namespace's table stays listed throughout.
			requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns2"}})
			requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns2", "t2"))
			fs.Put(nsPath, "old", nil)
			fs.PutFile(path.Join(nsPath, "old"), keptDataFile, time.Now())

			var recreated <-chan handlerResult
			var release chan struct{}
			var inWindow []string
			client := &publishWindowClient{SeaweedFilerClient: fs.Client, target: GetTablePath(renameTestBucket, "ns", "c"), dies: tc.dies}
			client.before = func() {
				requireOK(t, m, fs, "DeleteNamespace", deleteNamespaceRequest(t))
				if tc.recreating {
					paused := newPausedAfterWriteClient(fs.Client, nsPath)
					release = paused.release
					recreated = startHandler(t, m, paused, "CreateNamespace", createNamespaceNsRequest(t))
					waitForPause(t, paused.reached, recreated)
				}
			}
			client.after = func() {
				record := fs.Get(nsPath, "c")
				require.NotNil(t, record, "the record is published")
				require.Nil(t, record.Extended[ExtendedKeyDeleting], "the record is published")
				code, _ := runHandler(t, m, fs.Client, "GetNamespace",
					&GetNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}})
				require.Equal(t, http.StatusNotFound, code, "the namespace is absent")
				inWindow = listsOf(t, m, fs)
			}
			var input interface{} = createTableRequest(t, "ns", "c")
			if tc.operation == "CreateView" {
				input = createViewRequest(t, "c")
			}
			code, resp := runHandler(t, m, client, tc.operation, input)
			require.Nil(t, client.before, "the record was published")
			assert.NotEqual(t, http.StatusOK, code, "%+v", resp)
			if release != nil {
				close(release)
				<-recreated
			}

			want := []string{"ListTables ns2/t2"}
			assert.Equal(t, want, inWindow, "listed while the create runs")
			if tc.dies {
				require.NotNil(t, fs.Get(nsPath, "c"), "nothing backs the record out")
			}
			assert.Equal(t, want, listsOf(t, m, fs), "listed once every call ended")
		})
	}
}

// ListTables and ListViews answer every caller for a namespace whose create
// has not confirmed it as they answer for a namespace that is not there,
// whatever it holds: GetNamespace and ListNamespaces call it absent.
func TestListsAnswerAnUnfinishedNamespaceAsAbsent(t *testing.T) {
	for _, operation := range []string{"ListTables", "ListViews"} {
		for _, caller := range []struct {
			name    string
			actions []string // none: the trusted admin
		}{
			{"admin", nil},
			{"granted", []string{"s3tables:ListTables", "s3tables:ListViews"}},
			{"outsider", []string{"s3tables:GetTableBucket"}},
		} {
			t.Run(operation+"/"+caller.name, func(t *testing.T) {
				fs, m := startEmptyBucket(t)
				requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
				requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t"))
				requireOK(t, m, fs, "CreateView", createViewRequest(t, "v"))
				plantCreateMark(fs, GetTableBucketPath(renameTestBucket), "ns")
				ctx, principal := assignedCtx(), "admin"
				if caller.actions != nil {
					m.SetTrusted(false)
					m.SetDefaultAllow(false)
					ctx = s3_constants.SetIdentityInContext(ctx, &testIdentity{Name: caller.name,
						Account: &testIdentityAccount{Id: caller.name}, Actions: caller.actions})
					principal = caller.name
				}

				answer := func(namespace string) string {
					var input interface{} = &ListTablesRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{namespace}}
					if operation == "ListViews" {
						input = &ListViewsRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{namespace}}
					}
					body, err := json.Marshal(input)
					require.NoError(t, err)
					req, err := newManagerRequest(ctx, operation, body, principal)
					require.NoError(t, err)
					recorder := httptest.NewRecorder()
					m.handler.HandleRequest(recorder, req, NewManagerClient(fs.Client))
					var listed struct {
						Type   string `json:"__type"`
						Tables []TableSummary
						Views  []ViewSummary
					}
					require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &listed), "%s", recorder.Body.String())
					return fmt.Sprintf("%d %s tables=%d views=%d", recorder.Code, listed.Type, len(listed.Tables), len(listed.Views))
				}
				assert.Equal(t, answer("absentns"), answer("ns"))
			})
		}
	}
}

// ListTables across namespaces walks the namespaces ListNamespaces lists: a
// table under a namespace whose create has not confirmed it, or under a
// directory that is no namespace, is not listed, and paging goes on past them.
func TestListTablesAcrossNamespacesListsOnlyNamespaces(t *testing.T) {
	fs, m := startEmptyBucket(t)
	bucketPath := GetTableBucketPath(renameTestBucket)
	for _, namespace := range []string{"a", "b", "c", "d"} {
		requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{namespace}})
		requireOK(t, m, fs, "CreateTable", createTableRequest(t, namespace, "t"))
	}
	plantCreateMark(fs, bucketPath, "b")
	fs.Put(bucketPath, "c", nil) // a directory a delete kept, without its record
	// More directories that are no namespace than one filer listing returns, so
	// a whole listing holds none.
	for i := 0; i < 100; i++ {
		fs.Put(bucketPath, fmt.Sprintf("c%03d", i), nil)
	}

	var listed []string
	token := ""
	for page := 0; page < 5; page++ {
		resp := &ListTablesResponse{}
		require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "ListTables",
			&ListTablesRequest{TableBucketARN: mustBucketARN(t), MaxTables: 1, ContinuationToken: token}, resp, ""))
		for _, table := range resp.Tables {
			listed = append(listed, flattenNamespace(table.Namespace)+"/"+table.Name)
		}
		if token = resp.ContinuationToken; token == "" {
			break
		}
	}
	assert.Equal(t, []string{"a/t", "d/t"}, listed)
}

// listBudgetClient fails the ListEntries calls past budget, so a listing that
// keeps asking the filer for the same entries ends instead of hanging.
type listBudgetClient struct {
	filer_pb.SeaweedFilerClient
	budget int
}

func (c *listBudgetClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	if c.budget--; c.budget < 0 {
		return nil, errors.New("listed the same entries again and again")
	}
	return c.SeaweedFilerClient.ListEntries(ctx, req, opts...)
}

// A page of ListTables across namespaces can end inside a namespace, and the
// next page resumes in it. When that namespace is no longer one by then, the
// next page goes on past it: to the namespaces after it, or to the end.
func TestListTablesAcrossNamespacesResumesPastAGoneNamespace(t *testing.T) {
	bucketPath := GetTableBucketPath(renameTestBucket)
	for _, gone := range []struct {
		name string
		make func(fs *s3tablestest.MemFiler) // nil: ns stays a namespace
	}{
		{"still a namespace", nil},
		{"unfinished", func(fs *s3tablestest.MemFiler) { plantCreateMark(fs, bucketPath, "ns") }},
		{"kept directory", func(fs *s3tablestest.MemFiler) { fs.Put(bucketPath, "ns", nil) }},
	} {
		for _, followed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, followed by a namespace %v", gone.name, followed), func(t *testing.T) {
				fs, m := startEmptyBucket(t)
				arn := mustBucketARN(t)
				requireOK(t, m, fs, "CreateNamespace", createNamespaceNsRequest(t))
				requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t1"))
				requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t2"))
				want := []string{}
				if followed {
					requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns2"}})
					requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns2", "t"))
					want = []string{"ns2/t"}
				}
				first := &ListTablesResponse{}
				require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "ListTables",
					&ListTablesRequest{TableBucketARN: arn, MaxTables: 1}, first, ""))
				require.Len(t, first.Tables, 1)
				require.Equal(t, "ns/t1", first.ContinuationToken, "the page ends inside ns")

				if gone.make == nil {
					want = []string{"ns/t2"}
				} else {
					gone.make(fs)
				}
				next := &ListTablesResponse{}
				client := &listBudgetClient{SeaweedFilerClient: fs.Client, budget: 20}
				require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(client), "ListTables",
					&ListTablesRequest{TableBucketARN: arn, MaxTables: 1, ContinuationToken: first.ContinuationToken}, next, ""))
				listed := []string{}
				for _, table := range next.Tables {
					listed = append(listed, flattenNamespace(table.Namespace)+"/"+table.Name)
				}
				assert.Equal(t, want, listed)
			})
		}
	}
}
