package iceberg

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// failingUpdateFiler fails the first update of the record at target with err,
// after storing it when applied is set, as a filer whose answer got lost does.
// With always set it fails the later ones too, so that retries do not help.
type failingUpdateFiler struct {
	*memFiler
	target  string
	applied bool
	always  bool
	err     error
	failed  bool
}

func (f *failingUpdateFiler) WithFilerClient(_ bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}

func (f *failingUpdateFiler) UpdateEntry(ctx context.Context, in *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	if (f.failed && !f.always) || path.Join(in.Directory, in.Entry.Name) != f.target {
		return f.memFiler.UpdateEntry(ctx, in, opts...)
	}
	f.failed = true
	if f.applied {
		if _, err := f.memFiler.UpdateEntry(ctx, in, opts...); err != nil {
			return nil, err
		}
	}
	return nil, f.err
}

// unknownUpdate commits a property change to one record, name, of the
// namespace finance.
type unknownUpdate struct {
	name   string
	commit func(s *Server, value string) *httptest.ResponseRecorder
}

func serveAsAlice(handle http.HandlerFunc, vars map[string]string, body string) *httptest.ResponseRecorder {
	r := mux.SetURLVars(httptest.NewRequest(http.MethodPost, "/", strings.NewReader(body)), vars)
	w := httptest.NewRecorder()
	handle(w, r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), "alice")))
	return w
}

func setK(value string) string {
	return `"requirements":[],"updates":[{"action":"set-properties","updates":{"k":"` + value + `"}}]`
}

var unknownUpdates = map[string]unknownUpdate{
	"commit table": {"orders", func(s *Server, value string) *httptest.ResponseRecorder {
		return serveAsAlice(s.handleUpdateTable, map[string]string{"prefix": "warehouse", "namespace": "finance", "table": "orders"}, `{`+setK(value)+`}`)
	}},
	"commit transaction": {"orders", func(s *Server, value string) *httptest.ResponseRecorder {
		return serveAsAlice(s.handleCommitTransaction, map[string]string{"prefix": "warehouse"},
			`{"table-changes":[{"identifier":{"namespace":["finance"],"name":"b"},`+setK(value)+`},`+
				`{"identifier":{"namespace":["finance"],"name":"orders"},`+setK(value)+`}]}`)
	}},
	"commit view": {"report", func(s *Server, value string) *httptest.ResponseRecorder {
		return serveAsAlice(s.handleUpdateView, map[string]string{"prefix": "warehouse", "namespace": "finance", "view": "report"}, `{`+setK(value)+`}`)
	}},
}

func newFailingUpdate(t *testing.T, name string, applied bool, err error) (*failingUpdateFiler, *Server) {
	t.Helper()
	mf := newMemFiler()
	seedNamespace(mf, "warehouse", "finance", "alice")
	seedOwnedTable(mf, "warehouse", "finance", "b", "alice")
	seedOwnedView(mf, "warehouse", "finance", "report", "alice", viewMetadataJSON(t, "s3://warehouse/finance/report"))
	seedRegisteredFile(mf, []byte(registeredMetadata), false)
	registerLocationOnly(t, mf, NewServer(mf, nil))
	fc := &failingUpdateFiler{memFiler: mf, target: s3tables.GetTablePath("warehouse", "finance", name), applied: applied, err: err}
	return fc, NewServer(fc, nil)
}

// metadataFilesOf lists the metadata files under a record of finance, apart
// from the one the record was registered with.
func metadataFilesOf(fc *memFiler, name string) []string {
	var files []string
	for p, entry := range fc.entries {
		if !entry.IsDirectory && path.Dir(p) == metadataDirPath("warehouse", "finance/"+name) && path.Base(p) != path.Base(registeredLocation) {
			files = append(files, path.Base(p))
		}
	}
	return files
}

// A filer that stores the record and then loses its answer fails the commit,
// but the record points at the metadata file the commit staged: the file stays.
func TestAnUpdateWithoutAnAnswerKeepsItsMetadataFile(t *testing.T) {
	for name, update := range unknownUpdates {
		t.Run(name, func(t *testing.T) {
			fc, s := newFailingUpdate(t, update.name, true, status.Error(codes.Unavailable, "answer lost"))
			if w := update.commit(s, "v"); w.Code < http.StatusInternalServerError {
				t.Fatalf("commit answered %d, want a server error (body: %s)", w.Code, w.Body.String())
			}
			location, _ := storedTableEntry(t, fc.memFiler, update.name)
			files := metadataFilesOf(fc.memFiler, update.name)
			if len(files) != 1 || files[0] != path.Base(location) {
				t.Errorf("metadata files = %v, want the one the record points at, %s", files, location)
			}
			// the other table of the transaction was rolled back, so its file went
			if files := metadataFilesOf(fc.memFiler, "b"); len(files) != 0 {
				t.Errorf("metadata files of b = %v, want none", files)
			}
		})
	}
}

// Metadata too large for the record is read from the file alone, so a table
// whose file went with the failed commit could not be loaded again.
func TestALargeCommitWithoutAnAnswerLeavesTheTableLoadable(t *testing.T) {
	_, s := newFailingUpdate(t, "orders", true, status.Error(codes.Unavailable, "answer lost"))
	value := strings.Repeat("v", s3tables.MaxRequestBodySize)
	if w := unknownUpdates["commit table"].commit(s, value); w.Code < http.StatusInternalServerError {
		t.Fatalf("commit answered %d, want a server error", w.Code)
	}
	code, md, body := loadTable(t, s)
	if code != http.StatusOK {
		t.Fatalf("load after the commit: %d (%.200s)", code, body)
	}
	if len(md.Properties()["k"]) != len(value) {
		t.Errorf("load after the commit lacks the stored change")
	}
}

// A commit that never reached the record leaves a file behind, which must not
// be in the way of the next commit.
func TestACommitAfterOneThatNeverLandedSucceeds(t *testing.T) {
	for name, update := range unknownUpdates {
		t.Run(name, func(t *testing.T) {
			fc, s := newFailingUpdate(t, update.name, false, status.Error(codes.Unavailable, "filer unavailable"))
			before, _ := storedTableEntry(t, fc.memFiler, update.name)
			if w := update.commit(s, "lost"); w.Code < http.StatusInternalServerError {
				t.Fatalf("first commit answered %d, want a server error (body: %s)", w.Code, w.Body.String())
			}
			if after, _ := storedTableEntry(t, fc.memFiler, update.name); after != before {
				t.Fatalf("record moved to %s by a commit that never landed", after)
			}
			if w := update.commit(s, "v"); w.Code >= http.StatusMultipleChoices {
				t.Fatalf("next commit answered %d (body: %s)", w.Code, w.Body.String())
			}
			location, _ := storedTableEntry(t, fc.memFiler, update.name)
			file := fc.entries[path.Join(metadataDirPath("warehouse", "finance/"+update.name), path.Base(location))]
			if location == before || file == nil || !strings.Contains(string(file.Content), `"k":"v"`) {
				t.Errorf("record points at %s, want the next commit's metadata", location)
			}
		})
	}
}

// A refused update wrote nothing, so its file goes.
func TestARefusedUpdateRemovesItsMetadataFile(t *testing.T) {
	refusals := map[string]error{
		"the record is gone":      filer_pb.ErrNotFound,
		"the record keeps moving": status.Error(codes.FailedPrecondition, "changed"),
	}
	for name, update := range unknownUpdates {
		for why, refusal := range refusals {
			t.Run(name+" "+why, func(t *testing.T) {
				fc, s := newFailingUpdate(t, update.name, false, refusal)
				fc.always = true
				before, _ := storedTableEntry(t, fc.memFiler, update.name)
				w := update.commit(s, "v")
				if w.Code < http.StatusBadRequest {
					t.Fatalf("commit answered %d, want an error (body: %s)", w.Code, w.Body.String())
				}
				if status.Code(refusal) == codes.FailedPrecondition && w.Code != http.StatusConflict {
					t.Errorf("commit answered %d, want a conflict (body: %s)", w.Code, w.Body.String())
				}
				if after, _ := storedTableEntry(t, fc.memFiler, update.name); after != before {
					t.Errorf("record moved from %s to %s by a refused commit", before, after)
				}
				for _, record := range []string{update.name, "b"} {
					if files := metadataFilesOf(fc.memFiler, record); len(files) != 0 {
						t.Errorf("refused commit left %v under %s", files, record)
					}
				}
			})
		}
	}
}
