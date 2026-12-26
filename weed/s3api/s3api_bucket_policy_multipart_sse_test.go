package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// A part takes the encryption of its upload into the bucket policy, so the
// upload is looked up for a bucket that has a policy and for no other.
func TestMultipartSSELookupOnlyWithABucketPolicy(t *testing.T) {
	const requireKMS = `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*"},
		{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*",
		 "Condition":{"StringNotEquals":{"s3:x-amz-server-side-encryption":"aws:kms"}}}]}`
	for _, tc := range []struct {
		name       string
		policy     string
		target     string
		copySource string
		uploadSSE  string
		allowed    bool
		evaluated  bool
		lookups    int
	}{
		{"part, no policy", "", "/b/o?partNumber=1&uploadId=u", "", "aws:kms", false, false, 0},
		{"part copy, no policy", "", "/b/o?partNumber=1&uploadId=u", "/b/src", "aws:kms", false, false, 0},
		{"part of a KMS upload", requireKMS, "/b/o?partNumber=1&uploadId=u", "", "aws:kms", true, true, 1},
		{"part copy into a KMS upload", requireKMS, "/b/o?partNumber=1&uploadId=u", "/b/src", "aws:kms", true, true, 1},
		{"part of another upload", requireKMS, "/b/o?partNumber=1&uploadId=u", "", "AES256", false, true, 1},
		{"plain put", requireKMS, "/b/o", "", "aws:kms", false, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := NewBucketPolicyEngine()
			if tc.policy != "" {
				require.NoError(t, engine.engine.SetBucketPolicy("b", tc.policy))
			}
			lookups := 0
			engine.MultipartSSELookup = func(bucket, object, uploadID string) string {
				lookups++
				require.Equal(t, []string{"b", "o", "u"}, []string{bucket, object, uploadID})
				return tc.uploadSSE
			}
			r := httptest.NewRequest(http.MethodPut, tc.target, nil)
			if tc.copySource != "" {
				r.Header.Set("X-Amz-Copy-Source", tc.copySource)
			}
			allowed, evaluated, err := engine.EvaluatePolicy("b", "o", string(s3_constants.ACTION_WRITE), "arn:aws:iam::1:user/alice", r, nil, nil)
			require.NoError(t, err)
			require.Equal(t, tc.allowed, allowed)
			require.Equal(t, tc.evaluated, evaluated)
			require.Equal(t, tc.lookups, lookups)
		})
	}
}
