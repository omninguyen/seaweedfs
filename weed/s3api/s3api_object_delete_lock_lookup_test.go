package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// lockLookupFiler counts the lookups of each entry and fails those in lookupErrs.
type lockLookupFiler struct {
	*memCompleteFiler
	lookups    map[string]int
	lookupErrs map[string]error
}

func (f *lockLookupFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	key := req.Directory + "/" + req.Name
	f.mu.Lock()
	f.lookups[key]++
	err := f.lookupErrs[key]
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return f.memCompleteFiler.LookupDirectoryEntry(ctx, req)
}

// newLockLookupServer serves key o of a versioned bucket b, whose version
// versionId carries extended; the null version is the regular entry unless it is
// a delete marker.
func newLockLookupServer(t *testing.T, versionId string, extended map[string]string, locked bool) (*lockLookupFiler, *S3ApiServer, string) {
	t.Helper()
	f := &lockLookupFiler{memCompleteFiler: &memCompleteFiler{entries: map[string]map[string]*filer_pb.Entry{}}, lookups: map[string]int{}, lookupErrs: map[string]error{}}
	entry := &filer_pb.Entry{Name: "v_" + versionId, Attributes: &filer_pb.FuseAttributes{Mtime: 784111777}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}}
	for key, value := range extended {
		entry.Extended[key] = []byte(value)
	}
	dir := "/buckets/b/o.versions"
	if versionId == "null" && !isDeleteMarkerEntry(entry) {
		dir, entry.Name = "/buckets/b", "o"
	} else {
		f.put("/buckets/b", &filer_pb.Entry{Name: "o.versions", IsDirectory: true, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(versionId),
			s3_constants.ExtLatestVersionFileNameKey: []byte(entry.Name),
		}})
	}
	f.put(dir, entry)
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	config := &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled}
	if locked {
		config.ObjectLockConfig = &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled}
	}
	s3a.bucketConfigCache.Set("b", config)
	s3a.iam = &IdentityAccessManagement{}
	return f, s3a, dir + "/" + entry.Name
}

// A version delete decides the version's lock on the entry it already read, and
// answers what a second read of the same version would.
func TestVersionDeleteReadsTheVersionOnceForItsLock(t *testing.T) {
	const version = "672a75d526ef29c79fe6b5680cad4a0d"
	retained := func(mode string, until time.Duration) map[string]string {
		return map[string]string{
			s3_constants.ExtObjectLockModeKey:     mode,
			s3_constants.ExtRetentionUntilDateKey: strconv.FormatInt(time.Now().Add(until).Unix(), 10),
		}
	}
	marked := func(extended map[string]string) map[string]string {
		extended[s3_constants.ExtDeleteMarkerKey] = "true"
		return extended
	}
	held := map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}
	for _, tc := range []struct {
		name      string
		versionId string
		extended  map[string]string
		unlocked  bool // the bucket has no Object Lock
		bypass    bool
		want      s3err.ErrorCode
		lookups   int // of the version's entry
	}{
		{"no lock", version, nil, false, false, s3err.ErrNone, 1},
		{"legal hold", version, held, false, false, s3err.ErrAccessDenied, 1},
		{"legal hold with bypass", version, held, false, true, s3err.ErrAccessDenied, 1},
		{"compliance", version, retained(s3_constants.RetentionModeCompliance, time.Hour), false, false, s3err.ErrAccessDenied, 1},
		{"compliance with bypass", version, retained(s3_constants.RetentionModeCompliance, time.Hour), false, true, s3err.ErrAccessDenied, 1},
		{"governance", version, retained(s3_constants.RetentionModeGovernance, time.Hour), false, false, s3err.ErrAccessDenied, 1},
		{"governance with bypass", version, retained(s3_constants.RetentionModeGovernance, time.Hour), false, true, s3err.ErrNone, 1},
		{"expired retention", version, retained(s3_constants.RetentionModeCompliance, -time.Hour), false, false, s3err.ErrNone, 1},
		{"locked delete marker", version, marked(retained(s3_constants.RetentionModeCompliance, time.Hour)), false, false, s3err.ErrNone, 1},
		{"hold in a bucket without Object Lock", version, held, true, false, s3err.ErrNone, 1},
		// The delete looks the null version up once more.
		{"null version", "null", nil, false, false, s3err.ErrNone, 2},
		{"null version, compliance", "null", retained(s3_constants.RetentionModeCompliance, time.Hour), false, false, s3err.ErrAccessDenied, 1},
		{"null version, legal hold", "null", held, false, false, s3err.ErrAccessDenied, 1},
		{"locked null delete marker", "null", marked(retained(s3_constants.RetentionModeCompliance, time.Hour)), false, false, s3err.ErrNone, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, s3a, path := newLockLookupServer(t, tc.versionId, tc.extended, !tc.unlocked)
			r := httptest.NewRequest(http.MethodDelete, "/b/o?versionId="+tc.versionId, nil)
			if tc.bypass {
				r.Header.Set(s3_constants.AmzBypassGovernanceRetention, "true")
				r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), &Identity{Name: "admin", Actions: []Action{s3_constants.ACTION_ADMIN}}))
			}
			result, code := s3a.deleteVersionedObject(r, "b", "o", tc.versionId, s3_constants.VersioningEnabled, "")
			require.Equal(t, tc.want, code)
			require.Equal(t, tc.extended[s3_constants.ExtDeleteMarkerKey] == "true", result.deleteMarker)
			require.Equal(t, tc.lookups, f.lookups[path], "lookups of %s", path)
			at := strings.LastIndex(path, "/")
			_, kept := f.entries[path[:at]][path[at+1:]]
			require.Equal(t, tc.want != s3err.ErrNone, kept)
		})
	}
}

// A version whose lock cannot be read is not deleted; one that is gone is.
func TestVersionDeleteWithoutTheVersionInHand(t *testing.T) {
	const version = "672a75d526ef29c79fe6b5680cad4a0d"
	r := httptest.NewRequest(http.MethodDelete, "/b/o", nil)

	t.Run("filer failure", func(t *testing.T) {
		for _, versionId := range []string{version, "null"} {
			f, s3a, path := newLockLookupServer(t, versionId, nil, true)
			f.lookupErrs[path] = status.Error(codes.Unavailable, "filer restarting")
			_, code := s3a.deleteVersionedObject(r, "b", "o", versionId, s3_constants.VersioningEnabled, "")
			require.Equal(t, s3err.ErrAccessDenied, code)
			at := strings.LastIndex(path, "/")
			require.Contains(t, f.entries[path[:at]], path[at+1:])
		}
	})
	t.Run("missing version", func(t *testing.T) {
		for _, versionId := range []string{"5f2a75d526ef29c79fe6b5680cad4a0d", "null"} {
			_, s3a, _ := newLockLookupServer(t, version, nil, true)
			_, code := s3a.deleteVersionedObject(r, "b", "o", versionId, s3_constants.VersioningEnabled, "")
			require.Equal(t, s3err.ErrNone, code)
		}
	})
	t.Run("bucket configuration failure", func(t *testing.T) {
		f, s3a, path := newLockLookupServer(t, version, nil, true)
		s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
		f.lookupErrs["/buckets/b"] = status.Error(codes.Unavailable, "filer restarting")
		_, code := s3a.deleteVersionedObject(r, "b", "o", version, s3_constants.VersioningEnabled, "")
		require.Equal(t, s3err.ErrAccessDenied, code)
		at := strings.LastIndex(path, "/")
		require.Contains(t, f.entries[path[:at]], path[at+1:])
	})
}

// DeleteObjects goes through the same check for each key it names a version of.
func TestDeleteObjectsReadsEachVersionOnceForItsLock(t *testing.T) {
	const version = "672a75d526ef29c79fe6b5680cad4a0d"
	for _, tc := range []struct {
		name     string
		extended map[string]string
		answer   string
	}{
		{"no lock", nil, "<Deleted>"},
		{"legal hold", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}, "<Code>AccessDenied</Code>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, s3a, path := newLockLookupServer(t, version, tc.extended, true)
			body := "<Delete><Object><Key>o</Key><VersionId>" + version + "</VersionId></Object></Delete>"
			r := httptest.NewRequest(http.MethodPost, "/b?delete", strings.NewReader(body))
			w := httptest.NewRecorder()
			s3a.DeleteMultipleObjectsHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b"}))
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Contains(t, w.Body.String(), tc.answer)
			require.Equal(t, 1, f.lookups[path])
		})
	}
}
