package putrows

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	icebergtypes "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"google.golang.org/grpc"
)

type filerClient struct{ client filer_pb.SeaweedFilerClient }

func (f filerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f.client)
}

func (f filerClient) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (f filerClient) GetDataCenter() string                          { return "" }

// serverCatalog is an *iceberg.Server as the writer's catalog: with no
// identity, which the in-memory catalog lets through.
type serverCatalog struct{ server *iceberg.Server }

func (c serverCatalog) LoadTable(ctx context.Context, bucket string, namespace []string, name string) (string, table.Metadata, error) {
	return c.server.LoadTable(ctx, bucket, namespace, name, "")
}

func (c serverCatalog) CommitTable(ctx context.Context, bucket string, namespace []string, name string, commit *iceberg.TableCommit) (*iceberg.CommitTableResponse, error) {
	return c.server.CommitTable(ctx, bucket, namespace, name, "", commit)
}

var events = Table{Bucket: "warehouse", Namespace: []string{"sales"}, Name: "events"}

// eventsTable is table warehouse/sales/events, partitioned by day(at), in a
// catalog on an in-memory filer that trusts its callers, as the one PutRows
// commits through after it authorized the request.
func eventsTable(t *testing.T) (serverCatalog, *s3tablestest.MemFiler, FilerFiles) {
	t.Helper()
	return eventsTableVersion(t, 2)
}

func eventsTableVersion(t *testing.T, version int) (serverCatalog, *s3tablestest.MemFiler, FilerFiles) {
	t.Helper()
	ctx := context.Background()
	fs := s3tablestest.Start(t)
	manager, client := s3tables.NewManager(), s3tables.NewManagerClient(fs.Client)
	var bucket s3tables.CreateTableBucketResponse
	if err := manager.Execute(ctx, client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: events.Bucket}, &bucket, ""); err != nil {
		t.Fatalf("create table bucket: %v", err)
	}
	if err := manager.Execute(ctx, client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: bucket.ARN, Namespace: events.Namespace}, nil, ""); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	var req iceberg.CreateTableRequest
	if err := json.Unmarshal([]byte(fmt.Sprintf(`{
		"name": "events",
		"schema": {"type":"struct","schema-id":0,"fields":[
			{"id":1,"name":"id","type":"long","required":true},
			{"id":2,"name":"at","type":"timestamptz","required":true},
			{"id":3,"name":"country","type":"string","required":false}]},
		"partition-spec": {"spec-id":0,"fields":[{"source-id":2,"field-id":1000,"name":"at_day","transform":"day"}]},
		"properties": {"format-version":"%d"}}`, version)), &req); err != nil {
		t.Fatalf("create table request: %v", err)
	}
	s := serverCatalog{iceberg.NewServer(filerClient{fs.Client}, nil)}
	if _, _, err := s.server.CreateTable(ctx, events.Bucket, events.Namespace, req, ""); err != nil {
		t.Fatalf("create table: %v", err)
	}
	return s, fs, FilerFiles{Filer: filerClient{fs.Client}, Bucket: events.Bucket}
}

func load(t *testing.T, s Catalog) table.Metadata {
	t.Helper()
	_, meta, err := s.LoadTable(context.Background(), events.Bucket, events.Namespace, events.Name)
	if err != nil {
		t.Fatalf("load table: %v", err)
	}
	return meta
}

// batchesFor reads payload against the table's current schema and spec.
func batchesFor(t *testing.T, meta table.Metadata, payload string) []Batch {
	t.Helper()
	v, err := NewValidator(meta.CurrentSchema(), meta.PartitionSpec())
	if err != nil {
		t.Fatalf("validator: %v", err)
	}
	batches, err := read(t, v, payload, Limits{})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	return batches
}

const twoDays = `{"id":1,"at":"2024-01-02T10:00:00Z","country":"VN"}
{"id":2,"at":"2024-01-03T10:00:00Z"}
{"id":3,"at":"2024-01-02T23:00:00Z","country":"US"}`

func newWriter(catalog Catalog, files Files) *Writer {
	return &Writer{Catalog: catalog, Files: files, Backoff: func(int) time.Duration { return 0 }}
}

// tableFiles lists the table's data files, in the day partitions the tests
// write to, and the manifests and manifest lists (Avro) of its metadata
// directory. The in-memory filer creates no parent directories, so the
// directories are named rather than walked.
func tableFiles(t *testing.T, fs *s3tablestest.MemFiler, meta table.Metadata) (data, avro []string) {
	t.Helper()
	root := path.Join(s3tables.TablesPath, strings.TrimPrefix(meta.Location(), "s3://"))
	list := func(dir, suffix string) (names []string) {
		stream, err := fs.Client.ListEntries(context.Background(), &filer_pb.ListEntriesRequest{Directory: path.Join(root, dir), Limit: 10000})
		if err != nil {
			t.Fatalf("list %s: %v", dir, err)
		}
		for {
			resp, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return names
			}
			if err != nil {
				t.Fatalf("list %s: %v", dir, err)
			}
			if strings.HasSuffix(resp.Entry.Name, suffix) {
				names = append(names, path.Join(dir, resp.Entry.Name))
			}
		}
	}
	for day := 1; day <= 9; day++ {
		data = append(data, list(fmt.Sprintf("data/at_day=2024-01-%02d", day), ".parquet")...)
	}
	avro = list("metadata", ".avro")
	slices.Sort(avro)
	return data, avro
}

// committedFiles reads the data files main's head holds, by path.
func committedFiles(t *testing.T, files Files, meta table.Metadata) map[string]int64 {
	t.Helper()
	out := map[string]int64{}
	snapshot := meta.CurrentSnapshot()
	if snapshot == nil {
		return out
	}
	ctx := context.Background()
	list, err := files.Read(ctx, snapshot.ManifestList)
	if err != nil {
		t.Fatalf("read manifest list: %v", err)
	}
	manifests, err := s3tables.ReadManifestList(list)
	if err != nil {
		t.Fatalf("parse manifest list: %v", err)
	}
	specs := map[int]icebergtypes.PartitionSpec{}
	for _, spec := range meta.PartitionSpecs() {
		specs[spec.ID()] = spec
	}
	for _, m := range manifests {
		data, err := files.Read(ctx, m.FilePath())
		if err != nil {
			t.Fatalf("read manifest: %v", err)
		}
		entries, err := s3tables.ReadManifest(m, data, true, specs, meta.CurrentSchema())
		if err != nil {
			t.Fatalf("parse manifest: %v", err)
		}
		for _, e := range entries {
			out[e.DataFile().FilePath()] = e.DataFile().Count()
		}
	}
	return out
}

func TestAppendCommitsRows(t *testing.T) {
	s, fs, files := eventsTable(t)
	ctx := context.Background()
	w := newWriter(s, files)

	meta := load(t, s)
	result, err := w.Append(ctx, events, meta, batchesFor(t, meta, twoDays))
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if result.Rows != 3 || result.DataFiles != 2 {
		t.Fatalf("result %+v, want 3 rows in 2 data files", result)
	}
	meta = load(t, s)
	head := meta.CurrentSnapshot()
	if head == nil || head.SnapshotID != result.SnapshotID || head.ParentSnapshotID != nil {
		t.Fatalf("head %v, want first snapshot %d", head, result.SnapshotID)
	}
	if head.Summary.Operation != table.OpAppend || head.Summary.Properties["added-records"] != "3" || head.Summary.Properties["added-data-files"] != "2" {
		t.Fatalf("summary %+v, want an append of 3 records in 2 files", head.Summary)
	}
	committed := committedFiles(t, files, meta)
	data, avro := tableFiles(t, fs, meta)
	if len(committed) != 2 || len(data) != 2 || len(avro) != 2 {
		t.Fatalf("committed %v, data %v, avro %v; want 2 data files, one manifest and one list", committed, data, avro)
	}
	for _, d := range data {
		if !strings.HasPrefix(d, "data/at_day=2024-01-0") {
			t.Errorf("data file %s is outside the partition directories", d)
		}
	}

	// the next payload's snapshot keeps the first one's manifest
	result, err = w.Append(ctx, events, meta, batchesFor(t, meta, `{"id":4,"at":"2024-01-04T00:00:00Z"}`))
	if err != nil {
		t.Fatalf("second append: %v", err)
	}
	meta = load(t, s)
	if head := meta.CurrentSnapshot(); head.SnapshotID != result.SnapshotID || head.ParentSnapshotID == nil {
		t.Fatalf("head %v, want snapshot %d on the first", head, result.SnapshotID)
	}
	if committed := committedFiles(t, files, meta); len(committed) != 3 {
		t.Fatalf("committed %v, want 3 data files", committed)
	}
	if got := meta.CurrentSnapshot().Summary.Properties["total-records"]; got != "4" {
		t.Fatalf("total-records %s, want 4", got)
	}
}

// competeOnce runs fn, once, when a commit first writes the events table's
// catalog record: in the window between reading the table and writing it.
func competeOnce(t *testing.T, fs *s3tablestest.MemFiler, fn func()) *bool {
	t.Helper()
	tableDir := s3tables.GetTablePath(events.Bucket, events.Namespace[0], events.Name)
	ran := false
	fs.OnUpdate = func(dir, name string) {
		if ran || path.Join(dir, name) != tableDir {
			return
		}
		ran = true
		fn()
	}
	return &ran
}

// A commit that loses main to another writer is built again on the new head
// with the same data files, and the manifests of the lost attempt are removed.
func TestAppendRebuildsAfterLostRace(t *testing.T) {
	s, fs, files := eventsTable(t)
	ctx := context.Background()
	meta := load(t, s)
	batches := batchesFor(t, meta, twoDays)

	var competitor *Result
	ran := competeOnce(t, fs, func() {
		var err error
		if competitor, err = newWriter(s, files).Append(ctx, events, meta, batchesFor(t, meta, `{"id":9,"at":"2024-01-05T00:00:00Z"}`)); err != nil {
			t.Errorf("competing append: %v", err)
		}
	})
	result, err := newWriter(s, files).Append(ctx, events, meta, batches)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	if !*ran || competitor == nil {
		t.Fatal("the competing append never ran")
	}
	meta = load(t, s)
	head := meta.CurrentSnapshot()
	if head.SnapshotID != result.SnapshotID || head.ParentSnapshotID == nil || *head.ParentSnapshotID != competitor.SnapshotID {
		t.Fatalf("head %v, want snapshot %d on the competitor's %d", head, result.SnapshotID, competitor.SnapshotID)
	}
	if got := head.Summary.Properties["total-records"]; got != "4" {
		t.Fatalf("total-records %s, want 4", got)
	}
	committed := committedFiles(t, files, meta)
	data, avro := tableFiles(t, fs, meta)
	if len(committed) != 3 || len(data) != 3 {
		t.Fatalf("committed %v, data %v; want the 3 data files of both appends", committed, data)
	}
	// each append's manifest and list: the lost attempt's are gone
	if len(avro) != 4 {
		t.Fatalf("avro files %v, want 4", avro)
	}
}

// A table that changed its schema while the rows were written is not one
// they can be appended to: nothing commits and the data files are removed.
func TestAppendRefusesChangedTable(t *testing.T) {
	s, fs, files := eventsTable(t)
	ctx := context.Background()
	meta := load(t, s)
	batches := batchesFor(t, meta, twoDays)

	competeOnce(t, fs, func() {
		schema := icebergtypes.NewSchema(1, append(meta.CurrentSchema().Fields(),
			icebergtypes.NestedField{ID: 4, Name: "note", Type: icebergtypes.PrimitiveTypes.String})...)
		if _, err := s.CommitTable(ctx, events.Bucket, events.Namespace, events.Name, &iceberg.TableCommit{Updates: table.Updates{
			table.NewAddSchemaUpdate(schema), table.NewSetCurrentSchemaUpdate(-1),
		}}); err != nil {
			t.Errorf("schema change: %v", err)
		}
		changed := load(t, s)
		if _, err := newWriter(s, files).Append(ctx, events, changed, batchesFor(t, changed, `{"id":9,"at":"2024-01-05T00:00:00Z","note":"x"}`)); err != nil {
			t.Errorf("append on the new schema: %v", err)
		}
	})
	_, err := newWriter(s, files).Append(ctx, events, meta, batches)
	if !errors.Is(err, ErrTableChanged) || !strings.Contains(err.Error(), "schema changed from 0 to 1") {
		t.Fatalf("error %v, want ErrTableChanged for the schema", err)
	}
	meta = load(t, s)
	data, avro := tableFiles(t, fs, meta)
	if len(data) != 1 || len(avro) != 2 {
		t.Fatalf("data %v, avro %v; want only the other append's files", data, avro)
	}
}

// requestError is a catalog refusal as iceberg.RequestError reads it.
type requestError struct {
	status int
	typ    string
}

func (e *requestError) Error() string { return fmt.Sprintf("%d %s", e.status, e.typ) }
func (e *requestError) Status() int   { return e.status }
func (e *requestError) Type() string  { return e.typ }

// faultyCatalog answers commits with err, after committing them when
// commitFirst is set.
type faultyCatalog struct {
	serverCatalog
	err         error
	commitFirst bool
	commits     int
}

func (c *faultyCatalog) CommitTable(ctx context.Context, bucket string, namespace []string, name string, commit *iceberg.TableCommit) (*iceberg.CommitTableResponse, error) {
	c.commits++
	if c.commitFirst {
		if _, err := c.serverCatalog.CommitTable(ctx, bucket, namespace, name, commit); err != nil {
			return nil, err
		}
	}
	return nil, c.err
}

func TestAppendCommitFailures(t *testing.T) {
	ctx := context.Background()
	for name, tc := range map[string]struct {
		err         error
		commitFirst bool
		attempts    int
		// want
		commits     int
		errIs       error
		status      int
		committed   bool
		filesRemain bool
	}{
		"conflicts until the attempts run out": {err: &requestError{http.StatusConflict, "CommitFailedException"}, attempts: 3, commits: 3, errIs: ErrTableChanged},
		"refused":                              {err: &requestError{http.StatusForbidden, "ForbiddenException"}, commits: 1, status: http.StatusForbidden},
		"table gone":                           {err: &requestError{http.StatusNotFound, "NoSuchTableException"}, commits: 1, status: http.StatusNotFound},
		"other conflict":                       {err: &requestError{http.StatusConflict, "AlreadyExistsException"}, commits: 1, status: http.StatusConflict},
		"fault after the commit landed":        {err: &requestError{http.StatusInternalServerError, "InternalServerError"}, commitFirst: true, commits: 1, committed: true, filesRemain: true},
		"fault, nothing landed":                {err: &requestError{http.StatusInternalServerError, "InternalServerError"}, commits: 1, status: http.StatusInternalServerError, filesRemain: true},
		"fault outside the catalog":            {err: errors.New("connection reset"), commits: 1, filesRemain: true},
	} {
		t.Run(name, func(t *testing.T) {
			s, fs, files := eventsTable(t)
			catalog := &faultyCatalog{serverCatalog: s, err: tc.err, commitFirst: tc.commitFirst}
			w := newWriter(catalog, files)
			w.Attempts = tc.attempts
			meta := load(t, s)

			result, err := w.Append(ctx, events, meta, batchesFor(t, meta, twoDays))
			if catalog.commits != tc.commits {
				t.Errorf("%d commits, want %d", catalog.commits, tc.commits)
			}
			switch {
			case tc.committed:
				if err != nil || load(t, s).CurrentSnapshot().SnapshotID != result.SnapshotID {
					t.Fatalf("append: %v, %+v; want the snapshot that landed", err, result)
				}
			case tc.errIs != nil:
				if !errors.Is(err, tc.errIs) {
					t.Fatalf("error %v, want %v", err, tc.errIs)
				}
			case tc.status != 0:
				var reqErr iceberg.RequestError
				if !errors.As(err, &reqErr) || reqErr.Status() != tc.status {
					t.Fatalf("error %v, want the catalog's %d", err, tc.status)
				}
			default:
				if err == nil {
					t.Fatal("append succeeded")
				}
			}
			data, avro := tableFiles(t, fs, meta)
			if remain := len(data) > 0 || len(avro) > 0; remain != tc.filesRemain {
				t.Fatalf("data %v, avro %v; want files kept: %v", data, avro, tc.filesRemain)
			}
			if tc.filesRemain && (len(data) != 2 || len(avro) != 2) {
				t.Fatalf("data %v, avro %v; want the 2 data files, the manifest and the list", data, avro)
			}
		})
	}
}

// failingFiles fails creating the file after n.
type failingFiles struct {
	FilerFiles
	n, created int
}

func (f *failingFiles) Create(ctx context.Context, location string, data []byte) error {
	if f.created == f.n {
		return errors.New("volume full")
	}
	f.created++
	return f.FilerFiles.Create(ctx, location, data)
}

// A file that cannot be stored stops the append, and what it stored before
// is removed.
func TestAppendRemovesFilesWhenStoringFails(t *testing.T) {
	ctx := context.Background()
	for _, n := range []int{1, 2, 3} { // the second data file, the manifest, the list
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			s, fs, files := eventsTable(t)
			meta := load(t, s)
			_, err := newWriter(s, &failingFiles{FilerFiles: files, n: n}).Append(ctx, events, meta, batchesFor(t, meta, twoDays))
			if err == nil || !strings.Contains(err.Error(), "volume full") {
				t.Fatalf("error %v, want the store failure", err)
			}
			if data, avro := tableFiles(t, fs, meta); len(data)+len(avro) != 0 {
				t.Fatalf("data %v, avro %v; want nothing left", data, avro)
			}
			if load(t, s).CurrentSnapshot() != nil {
				t.Fatal("a snapshot was committed")
			}
		})
	}
}

// A cancelled request between attempts still removes what it wrote.
func TestAppendCancelledBetweenAttempts(t *testing.T) {
	s, fs, files := eventsTable(t)
	ctx, cancel := context.WithCancel(context.Background())
	catalog := &faultyCatalog{serverCatalog: s, err: &requestError{http.StatusConflict, "CommitFailedException"}}
	w := newWriter(catalog, files)
	w.Backoff = func(int) time.Duration { cancel(); return time.Hour }
	meta := load(t, s)

	if _, err := w.Append(ctx, events, meta, batchesFor(t, meta, twoDays)); !errors.Is(err, context.Canceled) {
		t.Fatalf("error %v, want the cancellation", err)
	}
	if data, avro := tableFiles(t, fs, meta); len(data)+len(avro) != 0 {
		t.Fatalf("data %v, avro %v; want nothing left", data, avro)
	}
}

func TestFilerFilesLocations(t *testing.T) {
	_, _, files := eventsTable(t)
	ctx := context.Background()
	for _, location := range []string{
		"s3://other/sales/events/data/x.parquet",
		"s3://warehouse",
		"s3://warehouse/",
		"s3://warehouse/sales//events/x.parquet",
		"s3://warehouse/sales/../other/x.parquet",
		"s3://warehouse/sales/events/x.parquet/",
		"http://warehouse/sales/events/x.parquet",
		"/buckets/warehouse/sales/events/x.parquet",
		"s3://warehouse/sales/events\\x.parquet",
		"s3://warehouse/sales/events/x\x00.parquet",
	} {
		if err := files.Create(ctx, location, []byte("x")); err == nil {
			t.Errorf("created %s", location)
		}
	}

	location := "s3a://warehouse/sales/events/data/x.parquet"
	if err := files.Create(ctx, location, []byte("first")); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := files.Create(ctx, location, []byte("second")); !errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		t.Fatalf("second create: %v, want ErrEntryAlreadyExists", err)
	}
	if data, err := files.Read(ctx, "s3://warehouse/sales/events/data/x.parquet"); err != nil || string(data) != "first" {
		t.Fatalf("read %q, %v; want the first file", data, err)
	}
	if err := files.Delete(ctx, location); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := files.Read(ctx, location); err == nil {
		t.Fatal("read a deleted file")
	}
}

// A table upgraded to format v3 while the rows were written takes them in a
// snapshot rebuilt with row lineage, starting at the table's next-row-id.
func TestAppendRebuildsOnFormatUpgrade(t *testing.T) {
	s, fs, files := eventsTable(t)
	ctx := context.Background()
	meta := load(t, s)
	batches := batchesFor(t, meta, twoDays)

	competeOnce(t, fs, func() {
		if _, err := s.CommitTable(ctx, events.Bucket, events.Namespace, events.Name, &iceberg.TableCommit{Updates: table.Updates{table.NewUpgradeFormatVersionUpdate(3)}}); err != nil {
			t.Errorf("upgrade: %v", err)
		}
		upgraded := load(t, s)
		if _, err := newWriter(s, files).Append(ctx, events, upgraded, batchesFor(t, upgraded, `{"id":9,"at":"2024-01-05T00:00:00Z"}`)); err != nil {
			t.Errorf("append on v3: %v", err)
		}
	})
	result, err := newWriter(s, files).Append(ctx, events, meta, batches)
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	meta = load(t, s)
	head := meta.CurrentSnapshot()
	if meta.Version() != 3 || head.SnapshotID != result.SnapshotID || head.FirstRowID == nil || *head.FirstRowID != 1 || head.AddedRows == nil || *head.AddedRows != 3 {
		t.Fatalf("v%d head %+v, want a v3 snapshot of rows 1 to 3", meta.Version(), head)
	}
	if meta.NextRowID() != 4 {
		t.Fatalf("next-row-id %d, want 4", meta.NextRowID())
	}
}

// Appends to a v3 table carry row lineage from the first.
func TestAppendV3RowLineage(t *testing.T) {
	s, _, files := eventsTableVersion(t, 3)
	ctx := context.Background()
	w := newWriter(s, files)
	for i, want := range []int64{3, 4} {
		meta := load(t, s)
		payload := twoDays
		if i > 0 {
			payload = `{"id":4,"at":"2024-01-04T00:00:00Z"}`
		}
		if _, err := w.Append(ctx, events, meta, batchesFor(t, meta, payload)); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if got := load(t, s).NextRowID(); got != want {
			t.Fatalf("after append %d next-row-id %d, want %d", i, got, want)
		}
	}
}

// A schema or partition spec change that commits no snapshot moves nothing
// main, the sequence number or the row ids assert: the append still sees it
// and gives up rather than land files written for the table before it.
func TestAppendRefusesMetadataOnlyChange(t *testing.T) {
	ctx := context.Background()
	for name, change := range map[string]func(meta table.Metadata) table.Updates{
		"schema": func(meta table.Metadata) table.Updates {
			schema := icebergtypes.NewSchema(1, append(meta.CurrentSchema().Fields(),
				icebergtypes.NestedField{ID: 4, Name: "note", Type: icebergtypes.PrimitiveTypes.String})...)
			return table.Updates{table.NewAddSchemaUpdate(schema), table.NewSetCurrentSchemaUpdate(-1)}
		},
		"partition spec": func(meta table.Metadata) table.Updates {
			spec := icebergtypes.NewPartitionSpecID(1, icebergtypes.PartitionField{SourceIDs: []int{2}, FieldID: 1001, Name: "at_month", Transform: icebergtypes.MonthTransform{}})
			return table.Updates{table.NewAddPartitionSpecUpdate(&spec, false), table.NewSetDefaultSpecUpdate(-1)}
		},
	} {
		t.Run(name, func(t *testing.T) {
			s, fs, files := eventsTable(t)
			meta := load(t, s)
			batches := batchesFor(t, meta, twoDays)
			competeOnce(t, fs, func() {
				if _, err := s.CommitTable(ctx, events.Bucket, events.Namespace, events.Name, &iceberg.TableCommit{Updates: change(meta)}); err != nil {
					t.Errorf("change: %v", err)
				}
			})
			_, err := newWriter(s, files).Append(ctx, events, meta, batches)
			if !errors.Is(err, ErrTableChanged) {
				t.Fatalf("error %v, want ErrTableChanged", err)
			}
			if load(t, s).CurrentSnapshot() != nil {
				t.Fatal("files written for the old table were committed")
			}
			if data, avro := tableFiles(t, fs, meta); len(data)+len(avro) != 0 {
				t.Fatalf("data %v, avro %v; want nothing left", data, avro)
			}
		})
	}
}

// takenFiles finds every location taken by a file it did not write.
type takenFiles struct {
	FilerFiles
	deleted []string
}

func (f *takenFiles) Create(context.Context, string, []byte) error {
	return fmt.Errorf("create: %w", filer_pb.ErrEntryAlreadyExists)
}

func (f *takenFiles) Delete(ctx context.Context, location string) error {
	f.deleted = append(f.deleted, location)
	return f.FilerFiles.Delete(ctx, location)
}

// A create refused because a file is there already leaves that file alone.
func TestAppendKeepsFilesItDidNotWrite(t *testing.T) {
	s, _, files := eventsTable(t)
	meta := load(t, s)
	taken := &takenFiles{FilerFiles: files}
	if _, err := newWriter(s, taken).Append(context.Background(), events, meta, batchesFor(t, meta, twoDays)); !errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		t.Fatalf("error %v, want the taken location", err)
	}
	if len(taken.deleted) != 0 {
		t.Fatalf("deleted %v, want nothing", taken.deleted)
	}
}

// An upgrade to format v3 alone moves nothing the append asserts, yet its
// snapshot, built without row lineage, cannot land on v3: it is rebuilt.
func TestAppendRebuildsOnUpgradeAlone(t *testing.T) {
	s, fs, files := eventsTable(t)
	ctx := context.Background()
	meta := load(t, s)
	competeOnce(t, fs, func() {
		if _, err := s.CommitTable(ctx, events.Bucket, events.Namespace, events.Name, &iceberg.TableCommit{Updates: table.Updates{table.NewUpgradeFormatVersionUpdate(3)}}); err != nil {
			t.Errorf("upgrade: %v", err)
		}
	})
	result, err := newWriter(s, files).Append(ctx, events, meta, batchesFor(t, meta, twoDays))
	if err != nil {
		t.Fatalf("append: %v", err)
	}
	meta = load(t, s)
	head := meta.CurrentSnapshot()
	if meta.Version() != 3 || head.SnapshotID != result.SnapshotID || head.FirstRowID == nil || *head.FirstRowID != 0 || meta.NextRowID() != 3 {
		t.Fatalf("v%d head %+v next-row-id %d, want a v3 snapshot of rows 0 to 2", meta.Version(), head, meta.NextRowID())
	}
}

// With a root, files are created and deleted only under it, the table's
// location, while one anywhere in the bucket can still be read.
func TestFilerFilesRoot(t *testing.T) {
	_, _, files := eventsTable(t)
	ctx := context.Background()
	outside := "s3://warehouse/sales/other/metadata/snap.avro"
	if err := files.Create(ctx, outside, []byte("list")); err != nil {
		t.Fatalf("create without a root: %v", err)
	}
	files.Root = "s3://warehouse/sales/events/"
	if err := files.Create(ctx, "s3://warehouse/sales/events-other/x.parquet", []byte("x")); err == nil {
		t.Fatal("created outside the root, under a sibling sharing its prefix")
	}
	if err := files.Delete(ctx, outside); err == nil {
		t.Fatal("deleted outside the root")
	}
	if data, err := files.Read(ctx, outside); err != nil || string(data) != "list" {
		t.Fatalf("read %q, %v; want a file outside the root read", data, err)
	}
	if err := files.Create(ctx, "s3://warehouse/sales/events/data/x.parquet", []byte("x")); err != nil {
		t.Fatalf("create under the root: %v", err)
	}
}

// remoteFiler caches a remote-only entry as a remote mount's filer does.
type remoteFiler struct {
	filerClient
	cached  *filer_pb.Entry
	caching int
}

func (f *remoteFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(remoteClient{SeaweedFilerClient: f.client, filer: f})
}

type remoteClient struct {
	filer_pb.SeaweedFilerClient
	filer *remoteFiler
}

func (c remoteClient) CacheRemoteObjectToLocalCluster(_ context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest, _ ...grpc.CallOption) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	c.filer.caching++
	if req.MaxSize != maxReadSize {
		return nil, fmt.Errorf("max size %d, want %d", req.MaxSize, maxReadSize)
	}
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: c.filer.cached}, nil
}

// A manifest list a remote mount holds only remotely is cached, then read.
func TestFilerFilesReadsRemoteOnlyFiles(t *testing.T) {
	_, fs, files := eventsTable(t)
	location := "s3://warehouse/sales/events/metadata/snap.avro"
	dir := path.Join(s3tables.TablesPath, "warehouse/sales/events/metadata")
	if _, err := fs.Client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{
		Name: "snap.avro", Attributes: &filer_pb.FuseAttributes{FileSize: 4}, RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 4},
	}}); err != nil {
		t.Fatalf("seed remote-only entry: %v", err)
	}
	remote := &remoteFiler{filerClient: files.Filer.(filerClient), cached: &filer_pb.Entry{Name: "snap.avro", Content: []byte("list")}}
	files.Filer = remote
	data, err := files.Read(context.Background(), location)
	if err != nil || string(data) != "list" || remote.caching != 1 {
		t.Fatalf("read %q, %v after %d caching calls; want the cached file", data, err, remote.caching)
	}
}
