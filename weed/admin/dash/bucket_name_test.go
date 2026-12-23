package dash

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCreateBucketRefusesInvalidNames(t *testing.T) {
	for _, name := range []string{"bücket", "My_Bucket", "a/b", "ab"} {
		r := httptest.NewRequest(http.MethodPost, "/api/s3/buckets", strings.NewReader(`{"name":"`+name+`"}`))
		r.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		(&AdminServer{}).CreateBucket(rec, r)
		assert.Equal(t, http.StatusBadRequest, rec.Code, "%s: %s", name, rec.Body.String())
	}
}
