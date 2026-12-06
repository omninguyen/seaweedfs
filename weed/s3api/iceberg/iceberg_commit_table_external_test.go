package iceberg_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"path"
	"strings"
	"testing"
	"time"

	icebergtypes "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

type filerClient struct{ client filer_pb.SeaweedFilerClient }

func (f filerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f.client)
}

// catalog is a table bucket "warehouse" with namespace "sales" on an in-memory
// filer, served by a catalog with no authenticator, as an in-process caller
// such as PutRows uses it.
func catalog(t *testing.T) (*iceberg.Server, *s3tablestest.MemFiler) {
	t.Helper()
	ctx := context.Background()
	fs := s3tablestest.Start(t)
	manager, client := s3tables.NewManager(), s3tables.NewManagerClient(fs.Client)
	var bucket s3tables.CreateTableBucketResponse
	if err := manager.Execute(ctx, client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "warehouse"}, &bucket, ""); err != nil {
		t.Fatalf("create table bucket: %v", err)
	}
	if err := manager.Execute(ctx, client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: bucket.ARN, Namespace: []string{"sales"}}, nil, ""); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	return iceberg.NewServer(filerClient{fs.Client}, nil), fs
}

func createOrders(t *testing.T, s *iceberg.Server) table.Metadata {
	t.Helper()
	schema := icebergtypes.NewSchema(0, icebergtypes.NestedField{ID: 1, Name: "id", Type: icebergtypes.PrimitiveTypes.Int64, Required: true})
	_, meta, err := s.CreateTable(context.Background(), "warehouse", []string{"sales"}, iceberg.CreateTableRequest{Name: "orders", Schema: schema}, "")
	if err != nil {
		t.Fatalf("create table: %v", err)
	}
	return meta
}

func appendTo(meta table.Metadata, snapshotID int64) *iceberg.TableCommit {
	var parent *int64
	if cur := meta.CurrentSnapshot(); cur != nil {
		parent = &cur.SnapshotID
	}
	snapshot := &table.Snapshot{
		SnapshotID:       snapshotID,
		ParentSnapshotID: parent,
		SequenceNumber:   meta.LastSequenceNumber() + 1,
		TimestampMs:      time.Now().UnixMilli(),
		ManifestList:     meta.Location() + "/metadata/snap-manifest-list.avro",
		Summary:          &table.Summary{Operation: table.OpAppend},
	}
	return &iceberg.TableCommit{
		Requirements: table.Requirements{
			table.AssertTableUUID(meta.TableUUID()),
			table.AssertRefSnapshotID(table.MainBranch, parent),
		},
		Updates: table.Updates{
			table.NewAddSnapshotUpdate(snapshot),
			table.NewSetSnapshotRefUpdate(table.MainBranch, snapshotID, table.BranchRef, 0, 0, 0),
		},
	}
}

func commitOrders(s *iceberg.Server, commit *iceberg.TableCommit) (*iceberg.CommitTableResponse, error) {
	return s.CommitTable(context.Background(), "warehouse", []string{"sales"}, "orders", "", commit)
}

func wantRequestError(t *testing.T, err error, status int, errType string) {
	t.Helper()
	var reqErr iceberg.RequestError
	if !errors.As(err, &reqErr) || reqErr.Status() != status || reqErr.Type() != errType {
		t.Fatalf("error %v, want %d %s", err, status, errType)
	}
}

// A caller outside the package gets a nil error on success, even through an
// error variable, and reads the status and Iceberg error type of a refusal.
func TestCommitTableFromAnotherPackage(t *testing.T) {
	s, _ := catalog(t)
	meta := createOrders(t, s)

	var err error
	var resp *iceberg.CommitTableResponse
	resp, err = commitOrders(s, appendTo(meta, 42))
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if cur := resp.Metadata.CurrentSnapshot(); cur == nil || cur.SnapshotID != 42 {
		t.Fatalf("current snapshot %v, want 42", cur)
	}

	_, err = commitOrders(s, appendTo(meta, 43)) // built on the table before snapshot 42
	wantRequestError(t, err, http.StatusConflict, "CommitFailedException")

	_, err = s.CommitTable(context.Background(), "warehouse", []string{"sales"}, "missing", "", appendTo(meta, 44))
	wantRequestError(t, err, http.StatusNotFound, "NoSuchTableException")

	_, err = commitOrders(s, nil)
	wantRequestError(t, err, http.StatusBadRequest, "BadRequestException")
}

// A commit that loses the version-token race to a commit that leaves main
// alone retries on the new metadata and lands, and the metadata file it staged
// for the lost attempt is removed.
func TestCommitTableRetriesLostVersionRace(t *testing.T) {
	s, fs := catalog(t)
	meta := createOrders(t, s)
	tableDir := s3tables.GetTablePath("warehouse", "sales", "orders")

	competed := false
	fs.OnUpdate = func(dir, name string) {
		if competed || path.Join(dir, name) != tableDir {
			return
		}
		competed = true
		if _, err := commitOrders(s, &iceberg.TableCommit{Updates: table.Updates{table.NewSetPropertiesUpdate(icebergtypes.Properties{"owner": "etl"})}}); err != nil {
			t.Errorf("competing commit: %v", err)
		}
	}
	resp, err := commitOrders(s, appendTo(meta, 42))
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if !competed {
		t.Fatal("the competing commit never ran")
	}
	if cur := resp.Metadata.CurrentSnapshot(); cur == nil || cur.SnapshotID != 42 || resp.Metadata.Properties()["owner"] != "etl" {
		t.Fatalf("metadata has snapshot %v and properties %v, want snapshot 42 on the competing commit", cur, resp.Metadata.Properties())
	}

	metadataDir := strings.TrimPrefix(resp.MetadataLocation, "s3://")
	metadataDir = path.Join(s3tables.TablesPath, path.Dir(metadataDir))
	stream, err := fs.Client.ListEntries(context.Background(), &filer_pb.ListEntriesRequest{Directory: metadataDir, Limit: 1000})
	if err != nil {
		t.Fatalf("list %s: %v", metadataDir, err)
	}
	var files []string
	for {
		entry, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("list %s: %v", metadataDir, err)
		}
		if strings.HasSuffix(entry.Entry.Name, ".metadata.json") {
			files = append(files, entry.Entry.Name)
		}
	}
	// the table's own, the competing commit's and the retry's: the lost
	// attempt's file is gone
	if len(files) != 3 {
		t.Fatalf("metadata files %v, want 3", files)
	}
}
