package iceberg

import (
	"context"
	"errors"
	"net/http"
	"path"
	"strings"
	"testing"
	"time"

	icebergtypes "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var ownedTableUUID = uuid.MustParse("00000000-0000-0000-0000-000000000001")

// addSnapshot adds snapshotID as the head of branch, with no requirement.
func addSnapshot(branch string, parent *int64, snapshotID, sequenceNumber int64, lineage ...int64) table.Updates {
	snapshot := &table.Snapshot{
		SnapshotID:       snapshotID,
		ParentSnapshotID: parent,
		SequenceNumber:   sequenceNumber,
		TimestampMs:      time.Now().UnixMilli(),
		ManifestList:     "s3://warehouse/finance/quarterly_reports/metadata/snap-" + uuid.NewString() + ".avro",
		Summary:          &table.Summary{Operation: table.OpAppend},
	}
	if len(lineage) == 2 {
		snapshot.FirstRowID, snapshot.AddedRows = &lineage[0], &lineage[1]
	}
	return table.Updates{
		table.NewAddSnapshotUpdate(snapshot),
		table.NewSetSnapshotRefUpdate(branch, snapshotID, table.BranchRef, 0, 0, 0),
	}
}

// appendCommit adds snapshotID as main's head, asserting the table and
// main's current head the way an in-process writer such as PutRows commits.
func appendCommit(parent *int64, snapshotID, sequenceNumber int64, lineage ...int64) *TableCommit {
	return &TableCommit{
		Requirements: table.Requirements{
			table.AssertTableUUID(ownedTableUUID),
			table.AssertRefSnapshotID(table.MainBranch, parent),
		},
		Updates: addSnapshot(table.MainBranch, parent, snapshotID, sequenceNumber, lineage...),
	}
}

func newOwnedTableServer(t *testing.T) (*Server, *writeLogFiler) {
	t.Helper()
	fc := &writeLogFiler{memFiler: newMemFiler()}
	seedNamespace(fc.memFiler, "warehouse", "finance", "alice")
	seedOwnedTable(fc.memFiler, "warehouse", "finance", "quarterly_reports", "alice")
	return NewServer(fc, nil), fc
}

func commitOwned(s *Server, ctx context.Context, identity string, commit *TableCommit) (*CommitTableResponse, error) {
	return s.CommitTable(ctx, "warehouse", []string{"finance"}, "quarterly_reports", identity, commit)
}

// wantRequestError checks that err is the RequestError the endpoint would
// answer with status and errType.
func wantRequestError(t *testing.T, err error, status int, errType string) {
	t.Helper()
	var reqErr RequestError
	if !errors.As(err, &reqErr) || reqErr.Status() != status || reqErr.Type() != errType {
		t.Fatalf("error %v, want %d %s", err, status, errType)
	}
}

// A writer inside the gateway commits through CommitTable with parsed
// requirements and updates, no HTTP request: the snapshot lands as main's
// head, and a second commit built on the old head is refused before it
// writes anything.
func TestCommitTableInProcessAppend(t *testing.T) {
	s, fc := newOwnedTableServer(t)
	ctx := context.Background()

	resp, err := commitOwned(s, ctx, "alice", appendCommit(nil, 42, 1))
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if cur := resp.Metadata.CurrentSnapshot(); cur == nil || cur.SnapshotID != 42 {
		t.Fatalf("current snapshot %v, want 42", cur)
	}
	if len(fc.created) != 1 || !strings.HasSuffix(resp.MetadataLocation, "/"+fc.created[0][strings.LastIndex(fc.created[0], "/")+1:]) {
		t.Fatalf("created %v for metadata %s, want the one metadata file the answer names", fc.created, resp.MetadataLocation)
	}

	_, err = commitOwned(s, ctx, "alice", appendCommit(nil, 43, 2)) // still asserts that main has no snapshot
	wantRequestError(t, err, http.StatusConflict, "CommitFailedException")
	if len(fc.created) != 1 {
		t.Fatalf("created %v, want nothing written by the refused commit", fc.created)
	}

	parent := int64(42)
	resp, err = commitOwned(s, ctx, "alice", appendCommit(&parent, 44, 2))
	if err != nil {
		t.Fatalf("commit on the new head: %v", err)
	}
	if cur := resp.Metadata.CurrentSnapshot(); cur == nil || cur.SnapshotID != 44 || cur.ParentSnapshotID == nil || *cur.ParentSnapshotID != 42 {
		t.Fatalf("current snapshot %v, want 44 on 42", cur)
	}
}

// The identity name passed in is the one the S3 Tables layer authorizes: a
// caller who may not read the table does not learn it exists, and nothing is
// written.
func TestCommitTableInProcessAuthorizesIdentity(t *testing.T) {
	s, fc := newOwnedTableServer(t)

	_, err := commitOwned(s, context.Background(), "mallory", appendCommit(nil, 42, 1))
	wantRequestError(t, err, http.StatusNotFound, "NoSuchTableException")
	if len(fc.created) != 0 {
		t.Fatalf("created %v, want nothing written", fc.created)
	}
}

// The actions of the identity ctx carries are what the policy evaluation
// reads: an identity allowed only GetTable is refused the commit before any
// file is written, and one also allowed UpdateTable commits.
func TestCommitTableIdentityFromContext(t *testing.T) {
	withIdentity := func(name string, actions ...string) context.Context {
		ctx := s3_constants.SetIdentityNameInContext(context.Background(), name)
		return s3_constants.SetIdentityInContext(ctx, &struct {
			Name    string
			Actions []string
		}{Name: name, Actions: actions})
	}

	s, fc := newOwnedTableServer(t)
	_, err := commitOwned(s, withIdentity("writer", "s3tables:GetTable"), "writer", appendCommit(nil, 42, 1))
	wantRequestError(t, err, http.StatusForbidden, "ForbiddenException")
	if len(fc.created) != 0 {
		t.Fatalf("created %v, want nothing written", fc.created)
	}

	resp, err := commitOwned(s, withIdentity("writer", "s3tables:GetTable", "s3tables:UpdateTable"), "writer", appendCommit(nil, 42, 1))
	if err != nil {
		t.Fatalf("commit with UpdateTable: %v", err)
	}
	if cur := resp.Metadata.CurrentSnapshot(); cur == nil || cur.SnapshotID != 42 {
		t.Fatalf("current snapshot %v, want 42", cur)
	}
}

// A snapshot built before another commit moved the table is a lost race:
// iceberg-go lets a first snapshot on main reuse a sequence number a commit to
// another branch already took, and refuses a stale first-row-id as a bad
// update. Both are refused with 409 before anything is written.
func TestCommitTableRefusesStaleSnapshots(t *testing.T) {
	ctx := context.Background()

	t.Run("sequence number taken by another branch", func(t *testing.T) {
		s, fc := newOwnedTableServer(t)
		if _, err := commitOwned(s, ctx, "alice", &TableCommit{Updates: addSnapshot("audit", nil, 41, 1)}); err != nil {
			t.Fatalf("commit to audit: %v", err)
		}
		written := len(fc.created)

		// built on the table before the audit commit: main is still empty, so
		// both requirements hold
		_, err := commitOwned(s, ctx, "alice", appendCommit(nil, 42, 1))
		wantRequestError(t, err, http.StatusConflict, "CommitFailedException")
		if len(fc.created) != written {
			t.Fatalf("created %v, want nothing written by the refused commit", fc.created[written:])
		}
	})

	t.Run("built before the upgrade to v3", func(t *testing.T) {
		s, fc := newOwnedTableServer(t)
		if _, err := commitOwned(s, ctx, "alice", &TableCommit{Updates: table.Updates{table.NewUpgradeFormatVersionUpdate(3)}}); err != nil {
			t.Fatalf("upgrade to v3: %v", err)
		}
		written := len(fc.created)
		// main is still empty, as the snapshot built on v2 asserts
		_, err := commitOwned(s, ctx, "alice", appendCommit(nil, 42, 1))
		wantRequestError(t, err, http.StatusConflict, "CommitFailedException")
		if len(fc.created) != written {
			t.Fatalf("created %v, want nothing written by the refused commit", fc.created[written:])
		}
	})

	t.Run("first-row-id behind next-row-id", func(t *testing.T) {
		s, _ := newOwnedTableServer(t)
		if _, err := commitOwned(s, ctx, "alice", &TableCommit{Updates: table.Updates{table.NewUpgradeFormatVersionUpdate(3)}}); err != nil {
			t.Fatalf("upgrade to v3: %v", err)
		}
		if _, err := commitOwned(s, ctx, "alice", &TableCommit{Updates: addSnapshot(table.MainBranch, nil, 42, 1, 0, 5)}); err != nil {
			t.Fatalf("first v3 snapshot: %v", err)
		}
		parent := int64(42)
		_, err := commitOwned(s, ctx, "alice", &TableCommit{Updates: addSnapshot(table.MainBranch, &parent, 43, 2, 0, 3)})
		wantRequestError(t, err, http.StatusConflict, "CommitFailedException")

		resp, err := commitOwned(s, ctx, "alice", &TableCommit{Updates: addSnapshot(table.MainBranch, &parent, 43, 2, 5, 3)})
		if err != nil {
			t.Fatalf("snapshot at next-row-id: %v", err)
		}
		if resp.Metadata.NextRowID() != 8 {
			t.Fatalf("next-row-id %d, want 8", resp.Metadata.NextRowID())
		}
	})
}

// CommitTable refuses what it cannot commit before it reads anything.
func TestCommitTableRefusesMissingArguments(t *testing.T) {
	s, fc := newOwnedTableServer(t)
	ctx := context.Background()
	commit := appendCommit(nil, 42, 1)
	for name, call := range map[string]func() error{
		"no commit": func() error {
			_, err := s.CommitTable(ctx, "warehouse", []string{"finance"}, "quarterly_reports", "alice", nil)
			return err
		},
		"no bucket": func() error {
			_, err := s.CommitTable(ctx, "", []string{"finance"}, "quarterly_reports", "alice", commit)
			return err
		},
		"no namespace": func() error {
			_, err := s.CommitTable(ctx, "warehouse", nil, "quarterly_reports", "alice", commit)
			return err
		},
		"no table": func() error {
			_, err := s.CommitTable(ctx, "warehouse", []string{"finance"}, "", "alice", commit)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			wantRequestError(t, call(), http.StatusBadRequest, "BadRequestException")
		})
	}
	if len(fc.created) != 0 {
		t.Fatalf("created %v, want nothing written", fc.created)
	}
}

func TestParseTableCommitRefusesMalformedBodies(t *testing.T) {
	for name, tc := range map[string]struct {
		body, message string
	}{
		"not json":            {`{"requirements":`, "Invalid request body"},
		"unknown requirement": {`{"requirements":[{"type":"assert-nothing"}],"updates":[]}`, "Invalid requirements"},
		"unknown update":      {`{"requirements":[],"updates":[{"action":"do-nothing"}]}`, "Invalid updates"},
	} {
		t.Run(name, func(t *testing.T) {
			_, reqErr := parseTableCommit(strings.NewReader(tc.body))
			if reqErr == nil || reqErr.status != http.StatusBadRequest || !strings.HasPrefix(reqErr.message, tc.message) {
				t.Fatalf("error %v, want 400 %s", reqErr, tc.message)
			}
		})
	}

	commit, reqErr := parseTableCommit(strings.NewReader(`{"requirements":[{"type":"assert-table-uuid","uuid":"00000000-0000-0000-0000-000000000001"}],"updates":[{"action":"set-properties","updates":{"k":"v"}}]}`))
	if reqErr != nil || len(commit.Requirements) != 1 || len(commit.Updates) != 1 || len(commit.rawUpdates) != 1 {
		t.Fatalf("parsed %+v, %v; want one requirement and one update kept with its raw form", commit, reqErr)
	}
}

// refuseStaleSnapshots answers a malformed snapshot as a bad request, a lost
// race as a conflict, and checks a snapshot against the format version the
// commit's own upgrade moves the table to.
func TestRefuseStaleSnapshotsMalformed(t *testing.T) {
	metadataOf := func(version string) table.Metadata {
		schema := icebergtypes.NewSchema(0, icebergtypes.NestedField{ID: 1, Name: "id", Type: icebergtypes.PrimitiveTypes.Int64, Required: true})
		meta, err := table.NewMetadata(schema, icebergtypes.UnpartitionedSpec, table.UnsortedSortOrder, "s3://warehouse/finance/t", icebergtypes.Properties{"format-version": version})
		if err != nil {
			t.Fatal(err)
		}
		return meta
	}
	negative, rows := int64(-1), int64(5)
	snapshot := func(seq int64, firstRowID, addedRows *int64) table.Update {
		return table.NewAddSnapshotUpdate(&table.Snapshot{SnapshotID: 42, SequenceNumber: seq, TimestampMs: time.Now().UnixMilli(),
			ManifestList: "s3://warehouse/finance/t/metadata/snap.avro", Summary: &table.Summary{Operation: table.OpAppend},
			FirstRowID: firstRowID, AddedRows: addedRows})
	}
	zero := int64(0)
	for name, tc := range map[string]struct {
		version string
		updates table.Updates
		status  int
	}{
		"negative sequence number":  {"2", table.Updates{snapshot(-1, nil, nil)}, http.StatusBadRequest},
		"negative first-row-id":     {"3", table.Updates{snapshot(1, &negative, &rows)}, http.StatusBadRequest},
		"negative added-rows":       {"3", table.Updates{snapshot(1, &zero, &negative)}, http.StatusBadRequest},
		"v1 snapshot":               {"1", table.Updates{snapshot(0, nil, nil)}, 0},
		"v1 upgraded in the commit": {"1", table.Updates{table.NewUpgradeFormatVersionUpdate(2), snapshot(0, nil, nil)}, http.StatusConflict},
		"v2 upgraded to v3":         {"2", table.Updates{table.NewUpgradeFormatVersionUpdate(3), snapshot(1, nil, nil)}, http.StatusConflict},
		"v3 lineage":                {"3", table.Updates{snapshot(1, &zero, &rows)}, 0},
		"added-rows without first":  {"3", table.Updates{snapshot(1, nil, &rows)}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			reqErr := refuseStaleSnapshots(metadataOf(tc.version), tc.updates)
			switch {
			case tc.status == 0 && reqErr != nil:
				t.Fatalf("refused: %v", reqErr)
			case tc.status != 0 && (reqErr == nil || reqErr.status != tc.status):
				t.Fatalf("answer %v, want %d", reqErr, tc.status)
			}
		})
	}
}

func TestCommitTableRefusesNilParts(t *testing.T) {
	s, fc := newOwnedTableServer(t)
	ctx := context.Background()
	for name, commit := range map[string]*TableCommit{
		"requirement": {Requirements: table.Requirements{nil}},
		"update":      {Updates: table.Updates{nil}},
	} {
		_, err := commitOwned(s, ctx, "alice", commit)
		if err == nil {
			t.Fatalf("nil %s committed", name)
		}
		wantRequestError(t, err, http.StatusBadRequest, "BadRequestException")
	}
	if len(fc.created) != 0 {
		t.Fatalf("created %v, want nothing written", fc.created)
	}
}

// lostReplyFiler applies the first update of the table's record and then
// answers it as a lost connection does.
type lostReplyFiler struct {
	*writeLogFiler
	lost bool
}

func (f *lostReplyFiler) WithFilerClient(_ bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}

func (f *lostReplyFiler) UpdateEntry(ctx context.Context, in *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	resp, err := f.writeLogFiler.UpdateEntry(ctx, in, opts...)
	if err == nil && !f.lost && in.Entry.Name == "quarterly_reports" {
		f.lost = true
		return nil, status.Error(codes.Unavailable, "connection reset")
	}
	return resp, err
}

// An update whose reply is lost may have landed: the metadata file it names
// stays, and the table loads at it.
func TestCommitTableKeepsMetadataOnUnknownOutcome(t *testing.T) {
	fc := &lostReplyFiler{writeLogFiler: &writeLogFiler{memFiler: newMemFiler()}}
	seedNamespace(fc.memFiler, "warehouse", "finance", "alice")
	seedOwnedTable(fc.memFiler, "warehouse", "finance", "quarterly_reports", "alice")
	s := NewServer(fc, nil)

	_, err := commitOwned(s, context.Background(), "alice", appendCommit(nil, 42, 1))
	if err == nil || !fc.lost {
		t.Fatalf("commit: %v (reply lost: %v), want the lost reply as an error", err, fc.lost)
	}
	location, meta, err := s.LoadTable(context.Background(), "warehouse", []string{"finance"}, "quarterly_reports", "alice")
	if err != nil {
		t.Fatalf("load the table the lost update moved: %v", err)
	}
	if cur := meta.CurrentSnapshot(); cur == nil || cur.SnapshotID != 42 {
		t.Fatalf("current snapshot %v, want 42", cur)
	}
	if len(fc.created) != 1 || !strings.HasSuffix(location, "/"+path.Base(fc.created[0])) {
		t.Fatalf("table at %s, created %v; want it at the one file the commit staged", location, fc.created)
	}
	if fc.memFiler.entries[fc.created[0]] == nil {
		t.Fatalf("%s, which the table names, was deleted", fc.created[0])
	}
}
