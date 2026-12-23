package iceberg

import (
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// purgeRequested decides whether a drop deletes the table's files; the REST
// spec's default is that it does not.
func TestDropTableDeletesFilesOnlyWhenAPurgeIsRequested(t *testing.T) {
	const bucket = "warehouse"
	for _, tc := range []struct {
		query                string
		code                 int
		recordKept, dataKept bool
	}{
		{"", http.StatusNoContent, false, true},
		{"?purgeRequested=", http.StatusNoContent, false, true},
		{"?purgeRequested=false", http.StatusNoContent, false, true},
		{"?purgeRequested=False", http.StatusNoContent, false, true}, // as PyIceberg writes it
		{"?purgeRequested=true", http.StatusNoContent, false, false},
		{"?purgeRequested=True", http.StatusNoContent, false, false},
		{"?purgeRequested=yes", http.StatusBadRequest, true, true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			fc := newMemFiler()
			seedNamespace(fc, bucket, "finance", "alice")
			s := NewServer(fc, nil)
			create := func() createdResult {
				w := httptest.NewRecorder()
				s.handleCreateTable(w, newCreateTableRequest(t, bucket, "finance", `{"name":"orders"}`, "alice"))
				return decodeCreated(t, w)
			}
			created := create()
			metadataFile := path.Join(s3tables.TablesPath, strings.TrimPrefix(created.MetadataLocation, "s3://"))
			dataFile := path.Join(path.Dir(path.Dir(metadataFile)), "data", "f.parquet")
			fc.seed(path.Dir(dataFile), &filer_pb.Entry{Name: "data", IsDirectory: true})
			fc.seed(dataFile, &filer_pb.Entry{Name: "f.parquet", Content: []byte("x"),
				Attributes: &filer_pb.FuseAttributes{Crtime: time.Now().Add(time.Minute).Unix()}})

			r := httptest.NewRequest(http.MethodDelete, "/v1/"+bucket+"/namespaces/finance/tables/orders"+tc.query, nil)
			r = mux.SetURLVars(r, map[string]string{"prefix": bucket, "namespace": "finance", "table": "orders"})
			r = r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), "alice"))
			w := httptest.NewRecorder()
			s.handleDropTable(w, r)

			if w.Code != tc.code {
				t.Fatalf("status = %d, want %d (body: %s)", w.Code, tc.code, w.Body.String())
			}
			record := fc.entries[s3tables.GetTablePath(bucket, "finance", "orders")]
			if kept := len(record.GetExtended()[s3tables.ExtendedKeyMetadata]) > 0; kept != tc.recordKept {
				t.Errorf("catalog record kept = %v, want %v", kept, tc.recordKept)
			}
			for _, file := range []string{metadataFile, dataFile} {
				if _, kept := fc.entries[file]; kept != tc.dataKept {
					t.Errorf("%s kept = %v, want %v", file, kept, tc.dataKept)
				}
			}
			if tc.recordKept {
				return
			}
			// the name is free, and a new table does not touch what the old one left
			if again := create(); again.MetadataLocation == created.MetadataLocation {
				t.Errorf("the new table took over %s", again.MetadataLocation)
			}
			if _, kept := fc.entries[dataFile]; kept != tc.dataKept {
				t.Errorf("after creating the table again, %s kept = %v, want %v", dataFile, kept, tc.dataKept)
			}
		})
	}
}
