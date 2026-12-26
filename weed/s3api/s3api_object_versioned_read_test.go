package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// countingReadFiler records the paths a read looks up inside the bucket.
// afterLookup runs once the answer is decided, so what it changes is seen by
// the next lookup only.
type countingReadFiler struct {
	*anonymousReadFiler
	mu          sync.Mutex
	lookups     []string
	afterLookup func(looked string)
}

func (f *countingReadFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := f.anonymousReadFiler.LookupDirectoryEntry(ctx, req)
	f.mu.Lock()
	defer f.mu.Unlock()
	looked := path.Join(req.Directory, req.Name)
	if strings.HasPrefix(looked, "/buckets/b/") {
		f.lookups = append(f.lookups, looked)
	}
	if f.afterLookup != nil {
		f.afterLookup(looked)
	}
	return resp, err
}

const (
	readVersionsDir = "/buckets/b/o.versions"
	readOldVersion  = "672a75d526ef29c79fe6b5680cad4a0d"
	readNewVersion  = "672a75d526ef29c79fe6b5680cad4a0e"
)

func versionedReadEntry(versionId, body string) *filer_pb.Entry {
	entry := &filer_pb.Entry{
		Name:       "v_" + versionId,
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(body)), Mtime: 1700000000, Mime: "text/plain"},
		Content:    []byte(body),
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("etag-" + body)},
	}
	if versionId != "" {
		entry.Extended[s3_constants.ExtVersionIdKey] = []byte(versionId)
	}
	return entry
}

func versionedReadPointer(versionId string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:        "o.versions",
		IsDirectory: true,
		Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(versionId),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + versionId),
		},
	}
}

func newVersionedReadServer(t *testing.T, versioning string, entries map[string]*filer_pb.Entry) (*S3ApiServer, *countingReadFiler) {
	t.Helper()
	f := &countingReadFiler{anonymousReadFiler: &anonymousReadFiler{entries: entries}}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
	return s3a, f
}

func serveVersionedRead(s3a *S3ApiServer, method, query string, headers map[string]string) *httptest.ResponseRecorder {
	httpMethod, handler := method, s3a.GetObjectHandler
	switch method {
	case http.MethodHead:
		handler = s3a.HeadObjectHandler
	case "attributes":
		httpMethod, handler = http.MethodGet, s3a.GetObjectAttributesHandler
	}
	r := httptest.NewRequest(httpMethod, "/b/o?"+query, nil)
	if method == "attributes" {
		r.Header.Set(s3_constants.AmzObjectAttributes, "ETag")
	}
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
	w := httptest.NewRecorder()
	handler(w, r)
	return w
}

// A read resolves its version once: the .versions pointer, then the file it
// names, with or without conditions.
func TestVersionedReadLooksUpEachEntryOnce(t *testing.T) {
	oldFile, newFile := readVersionsDir+"/v_"+readOldVersion, readVersionsDir+"/v_"+readNewVersion
	versions := map[string]*filer_pb.Entry{
		readVersionsDir: versionedReadPointer(readNewVersion),
		oldFile:         versionedReadEntry(readOldVersion, "old"),
		newFile:         versionedReadEntry(readNewVersion, "new"),
	}
	null := map[string]*filer_pb.Entry{"/buckets/b/o": versionedReadEntry("", "null")}
	marker := versionedReadEntry(readNewVersion, "")
	marker.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
	deleted := map[string]*filer_pb.Entry{readVersionsDir: versionedReadPointer(readNewVersion), newFile: marker}
	ifMatch := func(body string) map[string]string {
		return map[string]string{s3_constants.IfMatch: `"etag-` + body + `"`}
	}
	ifNoneMatch := func(body string) map[string]string {
		return map[string]string{s3_constants.IfNoneMatch: `"etag-` + body + `"`}
	}
	reads, all := []string{http.MethodGet, http.MethodHead}, []string{http.MethodGet, http.MethodHead, "attributes"}

	for _, tc := range []struct {
		name      string
		methods   []string
		entries   map[string]*filer_pb.Entry
		query     string
		headers   map[string]string
		status    int
		versionId string
		body      string
		lookups   []string
	}{
		{"latest version", all, versions, "", nil, 200, readNewVersion, "new", []string{readVersionsDir, newFile}},
		{"latest version, if-match", reads, versions, "", ifMatch("new"), 200, readNewVersion, "new", []string{readVersionsDir, newFile}},
		{"latest version, if-none-match", reads, versions, "", ifNoneMatch("old"), 200, readNewVersion, "new", []string{readVersionsDir, newFile}},
		{"latest version, precondition fails", reads, versions, "", ifMatch("old"), 412, "", "", []string{readVersionsDir, newFile}},
		{"latest version, not modified", reads, versions, "", ifNoneMatch("new"), 304, "", "", []string{readVersionsDir, newFile}},
		{"named version", all, versions, "versionId=" + readOldVersion, nil, 200, readOldVersion, "old", []string{oldFile}},
		{"named version, if-match", reads, versions, "versionId=" + readOldVersion, ifMatch("old"), 200, readOldVersion, "old", []string{oldFile}},
		{"null version", all, null, "", nil, 200, "null", "null", []string{readVersionsDir, "/buckets/b/o"}},
		{"null version, if-match", reads, null, "", ifMatch("null"), 200, "null", "null", []string{readVersionsDir, "/buckets/b/o"}},
		{"delete marker", reads, deleted, "", nil, 404, readNewVersion, "", []string{readVersionsDir, newFile}},
		{"missing key", all, nil, "", nil, 404, "", "", []string{readVersionsDir, "/buckets/b/o"}},
	} {
		for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
			for _, method := range tc.methods {
				t.Run(tc.name+"/"+versioning+"/"+method, func(t *testing.T) {
					s3a, f := newVersionedReadServer(t, versioning, tc.entries)
					w := serveVersionedRead(s3a, method, tc.query, tc.headers)
					require.Equal(t, tc.status, w.Code, w.Body.String())
					require.Equal(t, tc.versionId, w.Header().Get("x-amz-version-id"))
					if tc.status == http.StatusOK && method == http.MethodGet {
						require.Equal(t, tc.body, w.Body.String())
					}
					require.Equal(t, tc.name == "delete marker", w.Header().Get(s3_constants.AmzDeleteMarker) == "true")
					require.Equal(t, tc.lookups, f.lookups)
				})
			}
		}
	}
}

// A version that lands after the condition was checked is not the one the
// client asked for: If-Match on the old ETag must never answer the new body.
func TestConditionalVersionedReadAnswersTheCheckedVersion(t *testing.T) {
	oldFile, newFile := readVersionsDir+"/v_"+readOldVersion, readVersionsDir+"/v_"+readNewVersion
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		t.Run(method, func(t *testing.T) {
			s3a, f := newVersionedReadServer(t, s3_constants.VersioningEnabled, map[string]*filer_pb.Entry{
				readVersionsDir: versionedReadPointer(readOldVersion),
				oldFile:         versionedReadEntry(readOldVersion, "old"),
				newFile:         versionedReadEntry(readNewVersion, "new"),
			})
			f.afterLookup = func(looked string) {
				if looked == oldFile {
					f.entries[readVersionsDir] = versionedReadPointer(readNewVersion)
				}
			}
			w := serveVersionedRead(s3a, method, "", map[string]string{s3_constants.IfMatch: `"etag-old"`})
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Equal(t, readOldVersion, w.Header().Get("x-amz-version-id"))
			require.Equal(t, `"etag-old"`, w.Header().Get("ETag"))
			if method == http.MethodGet {
				require.Equal(t, "old", w.Body.String())
			}
		})
	}
}
