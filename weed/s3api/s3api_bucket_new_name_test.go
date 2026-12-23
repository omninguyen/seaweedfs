package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var nonASCIIBucketNames = []string{"bücket", "b²cket", "ab٣"}

func putBucketAsAdmin(t *testing.T, entries map[string]*filer_pb.Entry, bucket string) *httptest.ResponseRecorder {
	t.Helper()
	s3a := newPutTestServer(t, startFakeFiler(t, &ambiguousPutFiler{entries: entries, apply: true}))
	s3a.iam = &IdentityAccessManagement{}
	r := newBucketRequest(http.MethodPut, bucket, "", "")
	r = r.WithContext(recordIdentityInContext(r, &Identity{Name: "admin", Actions: []Action{s3_constants.ACTION_ADMIN}}))
	rec := httptest.NewRecorder()
	s3a.PutBucketHandler(rec, r)
	return rec
}

func TestCreateBucketRefusesNonASCIINames(t *testing.T) {
	for _, bucket := range nonASCIIBucketNames {
		entries := map[string]*filer_pb.Entry{}
		rec := putBucketAsAdmin(t, entries, bucket)
		assert.Equal(t, http.StatusBadRequest, rec.Code, "%s: %s", bucket, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "InvalidBucketName")
		assert.NotContains(t, entries, "/buckets/"+bucket)
	}
	entries := map[string]*filer_pb.Entry{}
	rec := putBucketAsAdmin(t, entries, "plain-bucket")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Contains(t, entries, "/buckets/plain-bucket")
}

// A bucket created with such a name before the check answers a repeated create
// as any other bucket does.
func TestAnExistingNonASCIIBucketStaysUsable(t *testing.T) {
	for _, bucket := range append([]string{"plain-bucket"}, nonASCIIBucketNames...) {
		rec := putBucketAsAdmin(t, map[string]*filer_pb.Entry{"/buckets/" + bucket: {
			Name: bucket, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{},
			Extended: map[string][]byte{s3_constants.AmzIdentityId: []byte("admin")},
		}}, bucket)
		assert.Equal(t, http.StatusConflict, rec.Code, "%s: %s", bucket, rec.Body.String())
		assert.Contains(t, rec.Body.String(), "BucketAlreadyOwnedByYou", bucket)
	}
}

func TestAutoCreateBucketRefusesNonASCIINames(t *testing.T) {
	for _, bucket := range nonASCIIBucketNames {
		filer := &autoCreateBucketFiler{}
		s3a := newHeadBucketTestServer(t, filer)
		s3a.option.AutoCreateBucket = true
		r := newBucketRequest(http.MethodPut, bucket, "", "")
		r = r.WithContext(recordIdentityInContext(r, &Identity{Name: "admin", Actions: []Action{s3_constants.ACTION_ADMIN}}))
		assert.ErrorIs(t, s3a.autoCreateBucket(r, bucket), ErrInvalidBucketName, bucket)
		assert.Empty(t, filer.created, bucket)
	}
}
