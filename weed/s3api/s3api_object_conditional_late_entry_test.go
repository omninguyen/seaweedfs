package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

const (
	lateObject   = "/buckets/b/o"
	lateVersions = "/buckets/b/o.versions"
	lateVersion  = "672a75d526ef29c79fe6b5680cad4a0d"
)

var lateModified = time.Unix(1700000000, 0).UTC()

// lateEntryFiler has no entries until first, the path a read looks up first, is
// looked up again, as if a PUT finished between the two lookups.
type lateEntryFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entries map[string]*filer_pb.Entry
	first   string

	mu    sync.Mutex
	asked int // how often first was looked up
}

func (f *lateEntryFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := path.Join(req.Directory, req.Name)
	if name == f.first {
		f.asked++
	}
	if entry := f.entries[name]; entry != nil && f.asked > 1 {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
	}
	return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
}

func lateEntry(name, versionId, class string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       name,
		Attributes: &filer_pb.FuseAttributes{FileSize: 4, Mtime: lateModified.Unix()},
		Content:    []byte("body"),
		Extended: map[string][]byte{
			s3_constants.ExtETagKey:                       []byte("etag"),
			s3_constants.ExtVersionIdKey:                  []byte(versionId),
			s3_constants.AmzObjectTaggingPrefix + "class": []byte(class),
		},
	}
}

func serveLateEntry(t *testing.T, f *lateEntryFiler, versioning, policy, method, query, header, value string) *httptest.ResponseRecorder {
	t.Helper()
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = &IdentityAccessManagement{isAuthEnabled: true}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.iam.policyEngine = s3a.policyEngine
	if policy != "" {
		require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", policy))
	}
	r := httptest.NewRequest(method, "/b/o?"+query, nil)
	r.Header.Set(header, value)
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
	r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), &Identity{Name: "reader", Account: &AccountAdmin}))
	w := httptest.NewRecorder()
	if method == http.MethodHead {
		s3a.HeadObjectHandler(w, r)
	} else {
		s3a.GetObjectHandler(w, r)
	}
	return w
}

// A key that is absent when a read's conditions are checked can be there when
// the read looks it up to serve it. The conditions apply to what is served.
func TestConditionalReadOfAKeyThatAppears(t *testing.T) {
	plain := map[string]*filer_pb.Entry{lateObject: lateEntry("o", "", "")}
	versioned := map[string]*filer_pb.Entry{
		lateVersions: {Name: "o.versions", IsDirectory: true, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(lateVersion),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + lateVersion),
		}},
		lateVersions + "/v_" + lateVersion: lateEntry("v_"+lateVersion, lateVersion, ""),
	}
	at, before := lateModified.Format(http.TimeFormat), lateModified.Add(-time.Hour).Format(http.TimeFormat)

	for _, bucket := range []struct {
		name, versioning, query, first string
		entries                        map[string]*filer_pb.Entry
	}{
		{"unversioned", "", "", lateObject, plain},
		{"versioned", s3_constants.VersioningEnabled, "", lateVersions, versioned},
		{"suspended", s3_constants.VersioningSuspended, "", lateVersions, plain},
		{"null version", s3_constants.VersioningSuspended, "versionId=null", lateObject, plain},
	} {
		for _, condition := range []struct {
			header, value string
			want          int
		}{
			{s3_constants.IfNoneMatch, `"etag"`, http.StatusNotModified},
			{s3_constants.IfNoneMatch, "*", http.StatusNotModified},
			{s3_constants.IfNoneMatch, `"other"`, http.StatusOK},
			{s3_constants.IfModifiedSince, at, http.StatusNotModified},
			{s3_constants.IfModifiedSince, before, http.StatusOK},
			{s3_constants.IfMatch, `"other"`, http.StatusPreconditionFailed},
			{s3_constants.IfUnmodifiedSince, before, http.StatusPreconditionFailed},
		} {
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				name := bucket.name + "/" + method + "/" + condition.header + " " + condition.value
				t.Run(name, func(t *testing.T) {
					want, lookups := condition.want, 2
					if want == http.StatusPreconditionFailed && bucket.query == "" {
						// these conditions fail on an absent key, so it is not looked up again
						want, lookups = http.StatusNotFound, 1
					}
					f := &lateEntryFiler{entries: bucket.entries, first: bucket.first}
					w := serveLateEntry(t, f, bucket.versioning, "", method, bucket.query, condition.header, condition.value)
					require.Equal(t, lookups, f.asked, "lookups of the key")
					assert.Equal(t, want, w.Code)
					switch {
					case want == http.StatusNotModified:
						assert.Equal(t, `"etag"`, w.Header().Get("ETag"))
						assert.Empty(t, w.Body.String())
					case want == http.StatusOK && method == http.MethodGet:
						assert.Equal(t, "body", w.Body.String())
					}
				})
				t.Run(name+"/stays absent", func(t *testing.T) {
					w := serveLateEntry(t, &lateEntryFiler{first: bucket.first}, bucket.versioning, "", method, bucket.query, condition.header, condition.value)
					assert.Equal(t, http.StatusNotFound, w.Code)
				})
			}
		}
	}
}

// 304 and 412 tell about the entry, so the read is authorized on it first.
func TestConditionalReadOfAKeyThatAppearsIsAuthorized(t *testing.T) {
	const publicOnly = `{"Version":"2012-10-17","Statement":[{
		"Effect":"Allow","Principal":"*","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::b/*",
		"Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"public"}}}]}`
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		for _, tc := range []struct {
			class, header, value string
			want                 int
		}{
			{"public", s3_constants.IfNoneMatch, `"etag"`, http.StatusNotModified},
			{"public", s3_constants.IfMatch, `"other"`, http.StatusPreconditionFailed},
			{"secret", s3_constants.IfNoneMatch, `"etag"`, http.StatusForbidden},
			{"secret", s3_constants.IfMatch, `"other"`, http.StatusForbidden},
		} {
			t.Run(method+"/"+tc.class+"/"+tc.header, func(t *testing.T) {
				f := &lateEntryFiler{entries: map[string]*filer_pb.Entry{lateObject: lateEntry("o", "", tc.class)}, first: lateObject}
				w := serveLateEntry(t, f, s3_constants.VersioningSuspended, publicOnly, method, "versionId=null", tc.header, tc.value)
				require.Equal(t, 2, f.asked, "lookups of the key")
				assert.Equal(t, tc.want, w.Code)
				if tc.want == http.StatusForbidden {
					assert.Empty(t, w.Header().Get("ETag"))
				}
			})
		}
	}
}
