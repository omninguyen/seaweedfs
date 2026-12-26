package s3api

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

const (
	recheckAllow     = `{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":["arn:aws:s3:::b","arn:aws:s3:::b/*"]}`
	recheckDeny      = `{"Effect":"Deny","Principal":"*","Action":["s3:PutObject","s3:DeleteObject"],"Resource":"arn:aws:s3:::b/*"}`
	recheckDenyOther = `{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/locked/*"}`
	recheckTagDeny   = `{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"s3:existingobjecttag/class":"secret"}}}`
	recheckTagAllow  = `{"Effect":"Allow","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::b/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"public"}}}`
)

func recheckPolicy(statements ...string) string {
	return `{"Version":"2012-10-17","Statement":[` + strings.Join(statements, ",") + `]}`
}

// recordObjectLookups returns the entries looked up inside bucket b. Set it up
// before the server takes requests.
func recordObjectLookups(f *ambiguousPutFiler) *[]string {
	lookups := &[]string{}
	f.beforeLookup = func(key string) {
		if strings.HasPrefix(key, "/buckets/b/") {
			*lookups = append(*lookups, key)
		}
	}
	return lookups
}

// The recheck reads the object when its tags, or whether it exists, can change
// the answer, and answers the same as if it always did.
func TestPolicyRecheckReadsTheObjectOnlyWhenItMatters(t *testing.T) {
	tagged := func(class string) map[string]*filer_pb.Entry {
		return map[string]*filer_pb.Entry{"/buckets/b/o": {Name: "o", Extended: map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "class": []byte(class)}}}
	}
	const versionId = "672a75d526ef29c79fe6b5680cad4a0d"
	const versionFile = "o.versions/v_" + versionId
	version := map[string]*filer_pb.Entry{"/buckets/b/" + versionFile: {Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}}}
	for _, tc := range []struct {
		name    string
		policy  string
		object  string
		entries map[string]*filer_pb.Entry
		failing bool
		want    s3err.ErrorCode
		read    bool
	}{
		{"no policy", "", "o", tagged("secret"), false, s3err.ErrNone, false},
		{"allowed without tags", recheckPolicy(recheckAllow, recheckDenyOther), "o", tagged("secret"), false, s3err.ErrNone, false},
		{"allowed without tags, filer failing", recheckPolicy(recheckAllow), "o", nil, true, s3err.ErrNone, false},
		{"no statement matches", recheckPolicy(recheckDenyOther), "o", tagged("secret"), false, s3err.ErrNone, false},
		{"denied, object exists", recheckPolicy(recheckAllow, recheckDeny), "o", tagged("public"), false, s3err.ErrAccessDenied, true},
		{"denied, object missing", recheckPolicy(recheckAllow, recheckDeny), "o", nil, false, s3err.ErrNone, true},
		{"denied, filer failing", recheckPolicy(recheckAllow, recheckDeny), "o", nil, true, s3err.ErrInternalError, true},
		{"tag deny matches", recheckPolicy(recheckAllow, recheckTagDeny), "o", tagged("secret"), false, s3err.ErrAccessDenied, true},
		{"tag deny does not match", recheckPolicy(recheckAllow, recheckTagDeny), "o", tagged("public"), false, s3err.ErrNone, true},
		{"tag deny, filer failing", recheckPolicy(recheckAllow, recheckTagDeny), "o", nil, true, s3err.ErrInternalError, true},
		{"tag allow", recheckPolicy(recheckTagAllow), "o", tagged("secret"), false, s3err.ErrNone, true},
		{"version file, no policy", "", versionFile, version, false, s3err.ErrAccessDenied, true},
		{"version file, allowed without tags", recheckPolicy(recheckAllow), versionFile, version, false, s3err.ErrAccessDenied, true},
	} {
		for _, method := range []string{http.MethodPut, http.MethodDelete, "complete"} {
			t.Run(tc.name+"/"+method, func(t *testing.T) {
				f := &ambiguousPutFiler{entries: tc.entries}
				if tc.failing {
					f.lookupErr, f.lookupFailKey = status.Error(codes.Unavailable, "filer restarting"), "/buckets/b/"+tc.object
				}
				lookups := recordObjectLookups(f)
				s3a := newPutTestServer(t, startFakeFiler(t, f))
				s3a.policyEngine = NewBucketPolicyEngine()
				if tc.policy != "" {
					require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", tc.policy))
				}

				httpMethod, target := method, "/b/"+tc.object
				if method == "complete" {
					httpMethod, target = http.MethodPost, target+"?uploadId=u"
				}
				r := httptest.NewRequest(httpMethod, target, nil)
				r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), &Identity{Name: "writer", PrincipalArn: "arn:aws:iam::123456789012:user/writer"}))
				var got s3err.ErrorCode
				if method == "complete" {
					got = s3a.recheckCompletionTarget(r, "b", tc.object, "/buckets/b", tc.object)
				} else {
					got = s3a.recheckTagConditionedPolicyWithLookup(r, "b", tc.object, "", string(s3_constants.ACTION_WRITE), "test")
				}
				require.Equal(t, tc.want, got)
				if tc.read {
					require.Equal(t, []string{"/buckets/b/" + tc.object}, *lookups)
				} else {
					require.Empty(t, *lookups)
				}
			})
		}
	}
}

// The caller's own policies are decided again on the tags the object has now,
// under a bucket policy that names no tag too.
func TestPolicyRecheckReadsTheObjectForTagsInTheCallersPolicies(t *testing.T) {
	const allow = `{"Effect":"Allow","Action":"s3:*","Resource":"arn:aws:s3:::tag-bucket/*"}`
	const tagDeny = `{"Effect":"Deny","Action":"s3:DeleteObjectTagging","Resource":"arn:aws:s3:::tag-bucket/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/status":"private"}}}`
	for _, tc := range []struct {
		name, statements string
		want             s3err.ErrorCode
		lookups          []string
	}{
		{"a deny on a tag", allow + "," + tagDeny, s3err.ErrAccessDenied, []string{"/buckets/tag-bucket/public.txt"}},
		{"no tag", allow, s3err.ErrNone, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// tagged private since the request was let in
			f := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{"/buckets/tag-bucket/public.txt": {Name: "public.txt", Extended: statusTags("private")}}}
			var lookups []string
			f.beforeLookup = func(key string) {
				if strings.HasPrefix(key, "/buckets/tag-bucket/") {
					lookups = append(lookups, key)
				}
			}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.bucketConfigCache.Set(identityTagBucket, &BucketConfig{Name: identityTagBucket})
			s3a.policyEngine = NewBucketPolicyEngine()
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy(identityTagBucket, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::tag-bucket/never/*"}]}`))
			s3a.iam = newIdentityTagIAM(t, tc.statements)
			s3a.iam.policyEngine = s3a.policyEngine

			r := identityTagRequest(t, http.MethodDelete, "public.txt?tagging")
			r = mux.SetURLVars(r, map[string]string{"bucket": identityTagBucket, "object": "public.txt"})
			ctx, _ := policy_engine.WithObjectTagUse(r.Context())
			r = r.WithContext(ctx)
			identity, errCode := s3a.iam.authRequest(r, s3_constants.ACTION_TAGGING)
			require.Equal(t, s3err.ErrNone, errCode)
			r = r.WithContext(s3_constants.SetIdentityInContext(r.Context(), identity))

			got := s3a.recheckTagConditionedPolicyWithLookup(r, identityTagBucket, "public.txt", "", s3_constants.S3_ACTION_DELETE_OBJECT_TAGGING, "test")
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.lookups, lookups)
		})
	}
}

// Under a policy that names no tag, a refusal still answers for an object that
// exists and leaves a missing one to the handler, for every request rechecked.
func TestTagFreePolicyRecheckAnswers(t *testing.T) {
	const write = string(s3_constants.ACTION_WRITE)
	for _, tc := range []struct {
		name, method, query, versionId, action, deny, grant string
		refused                                             s3err.ErrorCode
	}{
		{"delete a version", http.MethodDelete, "versionId=null", "null", write, "s3:DeleteObjectVersion", "", s3err.ErrAccessDenied},
		{"put tagging", http.MethodPut, "tagging", "", s3_constants.S3_ACTION_PUT_OBJECT_TAGGING, "s3:PutObjectTagging", "", s3err.ErrAccessDenied},
		{"delete tagging", http.MethodDelete, "tagging", "", s3_constants.S3_ACTION_DELETE_OBJECT_TAGGING, "s3:DeleteObjectTagging", "", s3err.ErrAccessDenied},
		{"put retention", http.MethodPut, "retention", "", s3_constants.ACTION_PUT_OBJECT_RETENTION, "s3:PutObjectRetention", "", s3err.ErrAccessDenied},
		{"get retention", http.MethodGet, "retention", "", s3_constants.ACTION_GET_OBJECT_RETENTION, "s3:GetObjectRetention", "", s3err.ErrAccessDenied},
		{"put legal hold", http.MethodPut, "legal-hold", "", s3_constants.ACTION_PUT_OBJECT_LEGAL_HOLD, "s3:PutObjectLegalHold", "", s3err.ErrAccessDenied},
		{"get legal hold", http.MethodGet, "legal-hold", "", s3_constants.ACTION_GET_OBJECT_LEGAL_HOLD, "s3:GetObjectLegalHold", "", s3err.ErrAccessDenied},
		{"put with a malformed grant", http.MethodPut, "", "", write, "", "nonsense", s3err.ErrInvalidRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{"/buckets/b/o": {Name: "o"}}}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})
			s3a.policyEngine = NewBucketPolicyEngine()
			recheck := func(object string, statements ...string) s3err.ErrorCode {
				require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", recheckPolicy(statements...)))
				r := httptest.NewRequest(tc.method, "/b/"+object+"?"+tc.query, nil)
				if tc.grant != "" {
					r.Header.Set(s3_constants.AmzAclRead, tc.grant)
				}
				return s3a.recheckTagConditionedPolicyWithLookup(r, "b", object, tc.versionId, tc.action, "test")
			}
			refusing := []string{recheckAllow}
			if tc.deny != "" {
				require.Equal(t, s3err.ErrNone, recheck("o", recheckAllow), "allowed")
				refusing = append(refusing, `{"Effect":"Deny","Principal":"*","Action":"`+tc.deny+`","Resource":"arn:aws:s3:::b/*"}`)
			}
			require.Equal(t, tc.refused, recheck("o", refusing...), "refused, object exists")
			require.Equal(t, s3err.ErrNone, recheck("missing", refusing...), "refused, object missing")
		})
	}
}

// A policy that starts to name a tag while a write runs is decided on the
// object's tags, though the write itself did not read them.
func TestWriteInFlightIsJudgedOnTheObjectsTags(t *testing.T) {
	const denyNotPublic = `{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/*","Condition":{"StringNotEquals":{"s3:ExistingObjectTag/status":"public"}}}`
	for _, tc := range []struct {
		status  string
		aborted bool
	}{{"public", false}, {"private", true}} {
		t.Run(tc.status, func(t *testing.T) {
			f := &ambiguousPutFiler{entries: map[string]*filer_pb.Entry{"/buckets/b/o": {Name: "o", Extended: statusTags(tc.status)}}}
			s3a := newPutTestServer(t, startFakeFiler(t, f))
			iam := newRevokeIAM(t, revokeIdentity("bob", revokeKeyB, revokeSecretB, "Write"))
			s3a.iam, s3a.policyEngine = iam, NewBucketPolicyEngine()
			iam.policyEngine = s3a.policyEngine
			iam.objectEntryForPolicy = func(r *http.Request, bucket, object string) (map[string][]byte, bool) {
				entry, err := s3a.resolveObjectEntry(bucket, object, "")
				return entry.GetExtended(), err == nil || errors.Is(err, filer_pb.ErrNotFound)
			}
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", recheckPolicy(recheckAllow)))

			r, err := newTestRequest(http.MethodPut, "http://127.0.0.1:9000/b/o", 0, nil)
			require.NoError(t, err)
			require.NoError(t, signRequestV4(r, revokeKeyB, revokeSecretB))
			r = s3_constants.EnsureIdentityHolder(mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"}))
			served := false
			iam.Auth(func(w http.ResponseWriter, r *http.Request) {
				served = true
				require.Equal(t, s3err.ErrNone, s3a.recheckTagConditionedPolicyWithLookup(r, "b", "o", "", string(s3_constants.ACTION_WRITE), "test"))
				require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", recheckPolicy(recheckAllow, denyNotPublic)))
				iam.revalidateBucketInFlight("b")
				// The re-check takes the bucket and holds reloadMu until it is done.
				require.Eventually(t, func() bool {
					iam.inFlight.mu.Lock()
					defer iam.inFlight.mu.Unlock()
					return len(iam.inFlight.buckets) == 0
				}, 5*time.Second, time.Millisecond)
				iam.reloadMu.Lock()
				defer iam.reloadMu.Unlock()
				require.Equal(t, tc.aborted, r.Context().Err() != nil)
			}, s3_constants.ACTION_WRITE)(httptest.NewRecorder(), r)
			require.True(t, served)
		})
	}
}

// A policy that names no object tag adds no lookup to a write or a delete.
func TestTagFreePolicyAddsNoObjectLookups(t *testing.T) {
	util_http.InitGlobalHttpClient()
	run := func(t *testing.T, versioning, policy string) map[string][]string {
		f := &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}
		lookups := recordObjectLookups(f)
		addr := startFakeFiler(t, f)
		s3a := newPutTestServer(t, addr)
		s3a.iam = &IdentityAccessManagement{}
		s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
		s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
		s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
		s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
		s3a.policyEngine = NewBucketPolicyEngine()
		if policy != "" {
			require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", policy))
		}

		seen := map[string][]string{}
		for _, step := range []struct {
			name, method, object, source string
			handler                      http.HandlerFunc
			status                       int
		}{
			{"put", http.MethodPut, "o", "", s3a.PutObjectHandler, http.StatusOK},
			{"overwrite", http.MethodPut, "o", "", s3a.PutObjectHandler, http.StatusOK},
			{"copy", http.MethodPut, "copied", "/b/o", s3a.CopyObjectHandler, http.StatusOK},
			{"delete", http.MethodDelete, "o", "", s3a.DeleteObjectHandler, http.StatusNoContent},
		} {
			f.mu.Lock()
			*lookups = nil
			f.mu.Unlock()
			r := mux.SetURLVars(httptest.NewRequest(step.method, "/b/"+step.object, nil), map[string]string{"bucket": "b", "object": step.object})
			if step.source != "" {
				r.Header.Set("X-Amz-Copy-Source", step.source)
			}
			w := httptest.NewRecorder()
			step.handler(w, r)
			require.Equal(t, step.status, w.Code, "%s: %s", step.name, w.Body.String())
			f.mu.Lock()
			for _, key := range *lookups {
				// Version ids differ from run to run
				if dir, _, ok := strings.Cut(key, ".versions/"); ok {
					key = dir + ".versions/v"
				}
				seen[step.name] = append(seen[step.name], key)
			}
			f.mu.Unlock()
		}
		return seen
	}
	for _, versioning := range []string{"", s3_constants.VersioningEnabled} {
		t.Run("versioning="+versioning, func(t *testing.T) {
			require.Equal(t, run(t, versioning, ""), run(t, versioning, recheckPolicy(recheckAllow, recheckDenyOther)))
		})
	}
}
