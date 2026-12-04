package iceberg

import (
	"context"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
)

// listCountingClient counts ListEntries calls by directory and passes every
// call on to the filer.
type listCountingClient struct {
	filer_pb.SeaweedFilerClient
	mu    sync.Mutex
	lists map[string]int
}

func newListCountingClient(client filer_pb.SeaweedFilerClient) *listCountingClient {
	return &listCountingClient{SeaweedFilerClient: client, lists: map[string]int{}}
}

func (c *listCountingClient) ListEntries(ctx context.Context, req *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	c.mu.Lock()
	c.lists[req.Directory]++
	c.mu.Unlock()
	return c.SeaweedFilerClient.ListEntries(ctx, req, opts...)
}

func (c *listCountingClient) count(dir string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lists[dir]
}

// The scan lists a bucket's namespaces and each namespace's tables, which is
// every catalog record the shared-location check needs. Listing them all again
// through CatalogRecordRoots, whose paging ends on an empty page, makes three
// listings of every catalog directory where one is enough. The staged-create
// directory is the one thing the scan does not list itself, and it must still
// be read: a live stage-create holds its location too.
func TestScanListsEachCatalogDirectoryOnce(t *testing.T) {
	fs, client := startFakeFiler(t)
	now := time.Now().UnixMilli()
	namespaces := []string{"analytics", "ops", "sales"}
	for _, ns := range namespaces {
		populateTable(t, fs, tableSetup{
			BucketName: "test-bucket",
			Namespace:  ns,
			TableName:  "events",
			Snapshots: []table.Snapshot{
				{SnapshotID: 1, TimestampMs: now, ManifestList: "metadata/snap-1.avro"},
				{SnapshotID: 2, TimestampMs: now + 1, ManifestList: "metadata/snap-2.avro"},
				{SnapshotID: 3, TimestampMs: now + 2, ManifestList: "metadata/snap-3.avro"},
			},
			Age: 200 * time.Hour,
		})
	}
	counting := newListCountingClient(client)
	config := Config{SnapshotRetentionMs: hoursToMs(0), MaxSnapshotsToKeep: 2, MaxCommitRetries: 3}

	tables, err := NewHandler(nil).scanTablesForMaintenance(context.Background(), counting, config, "", "", "", 0)
	if err != nil {
		t.Fatalf("scanTablesForMaintenance: %v", err)
	}
	if len(tables) != len(namespaces) {
		t.Fatalf("scheduled %d tables, want %d: %+v", len(tables), len(namespaces), tables)
	}

	bucketPath := path.Join(s3tables.TablesPath, "test-bucket")
	if n := counting.count(bucketPath); n != 1 {
		t.Errorf("bucket %s listed %d times, want 1", bucketPath, n)
	}
	for _, ns := range namespaces {
		if n := counting.count(path.Join(bucketPath, ns)); n != 1 {
			t.Errorf("namespace %s listed %d times, want 1", ns, n)
		}
	}
	stagedDir := path.Join(bucketPath, s3tables.StagedTablesDirName)
	if n := counting.count(stagedDir); n != 1 {
		t.Errorf("staged creates %s listed %d times, want 1: a live stage-create holds its location too", stagedDir, n)
	}
}
