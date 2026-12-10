package s3tables

import (
	"encoding/json"
	"maps"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/require"
)

// A rename takes the source's metadata, policy, tags and maintenance
// attributes, the bucket's owner, policy and tags, and the destination
// namespace's owner and policy from one lookup of each. The entries are read
// again only where a step checks that they did not change since: the claim and
// the clear of the source, the checks of the destination namespace and name
// around the write.
func TestRenameLooksUpEachEntryOnce(t *testing.T) {
	// Policies make the rename read the tags too.
	const policy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	bucket := renameTestBucket
	for _, tc := range []struct{ operation, name string }{{"RenameTable", "t"}, {"RenameView", "v"}} {
		t.Run(tc.operation, func(t *testing.T) {
			fs, m := startRenameManager(t)
			if tc.name == "v" {
				seedView(t, fs, "v")
			}
			requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns2"}})
			for _, entry := range [][2]string{{TablesPath, bucket}, {GetNamespacePath(bucket, "ns"), tc.name}, {GetTableBucketPath(bucket), "ns2"}} {
				ext := fs.Get(entry[0], entry[1]).Extended
				ext[ExtendedKeyPolicy] = []byte(policy)
				fs.Put(entry[0], entry[1], ext)
			}

			var mu sync.Mutex
			got := map[string]int{}
			fs.OnLookup = func(dir, name string) {
				mu.Lock()
				got[strings.TrimPrefix(dir+"/"+name, TablesPath+"/")]++
				mu.Unlock()
			}
			if code, resp := runHandler(t, m, fs.Client, tc.operation, &RenameTableRequest{TableBucketARN: mustBucketARN(t),
				SourceNamespace: []string{"ns"}, SourceName: tc.name, DestNamespace: []string{"ns2"}, DestName: tc.name}); code != http.StatusOK {
				t.Fatalf("%s = %d %+v", tc.operation, code, resp)
			}
			mu.Lock()
			defer mu.Unlock()
			want := map[string]int{bucket: 1, bucket + "/ns/" + tc.name: 4, bucket + "/ns2": 4, bucket + "/ns2/" + tc.name: 4}
			for path, n := range want {
				if got[path] != n {
					t.Errorf("%s looked up %d times, want %d", path, got[path], n)
				}
			}
			for path, n := range got {
				if _, ok := want[path]; !ok {
					t.Errorf("unexpected lookup of %s (%d times)", path, n)
				}
			}
		})
	}
}

// A rename decides on the source's and the bucket's owner, policy and tags as
// one lookup of each returned them. Between two lookups of one of them, the
// policy that lets the caller in while the entry is tagged env=open is removed
// and the tag set to open, so at no instant is the caller allowed. A rename
// that took the policy from one lookup and the tags from the next would let
// it in through the bucket, or answer 409 for a source it may not even see;
// it is told there is no such entry, and nothing moves.
func TestRenameDecidesOnOneRead(t *testing.T) {
	const bucketGrant = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"s3tables:TableBucketTag/env":"open"}}}]}`
	const sourceGrant = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"open"}}}]}`
	// createOnly is the bucket's policy where the source's decides: it lets
	// the caller create in the destination, and nothing else.
	const createOnly = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":["s3tables:CreateTable","s3tables:CreateView"],"Resource":"*"}]}`
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	set := func(fs *s3tablestest.MemFiler, dir, name, policy, env string) {
		ext := maps.Clone(fs.Get(dir, name).Extended)
		delete(ext, ExtendedKeyPolicy)
		if policy != "" {
			ext[ExtendedKeyPolicy] = []byte(policy)
		}
		tags, err := json.Marshal(map[string]string{"env": env})
		require.NoError(t, err)
		ext[ExtendedKeyTags] = tags
		fs.Put(dir, name, ext)
	}

	for _, tc := range []struct {
		name      string
		operation string
		entry     string // the source's name
		// The entry whose lookups are watched and its policy; the change
		// lands as its lookup number change starts, right after the lookup
		// its policy is read from on master.
		dir, watched string
		policy       string
		change       int
		// bucketPolicy is the bucket's when the source is watched.
		bucketPolicy string
		wantType     string
	}{
		{"RenameTable, bucket", "RenameTable", "t", TablesPath, renameTestBucket, bucketGrant, 3, "", ErrCodeNoSuchTable},
		{"RenameView, bucket", "RenameView", "v", TablesPath, renameTestBucket, bucketGrant, 3, "", ErrCodeNoSuchView},
		{"RenameTable, source", "RenameTable", "t", nsPath, "t", sourceGrant, 4, createOnly, ErrCodeNoSuchTable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			if tc.entry == "v" {
				seedView(t, fs, "v")
			}
			requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns2"}})
			set(fs, TablesPath, renameTestBucket, tc.bucketPolicy, "closed")
			set(fs, nsPath, tc.entry, "", "closed")
			set(fs, tc.dir, tc.watched, tc.policy, "closed")
			m.SetTrusted(false)
			m.SetDefaultAllow(false)
			lookups := 0
			fs.OnLookup = func(dir, name string) {
				if dir != tc.dir || name != tc.watched {
					return
				}
				if lookups++; lookups == tc.change {
					set(fs, tc.dir, tc.watched, "", "open")
				}
			}

			code, body := runViewRequestAs(t, m, fs.Client, tc.operation, &RenameTableRequest{TableBucketARN: mustBucketARN(t),
				SourceNamespace: []string{"ns"}, SourceName: tc.entry, DestNamespace: []string{"ns2"}, DestName: tc.entry})
			fs.OnLookup = nil
			var errResp S3TablesError
			if code != http.StatusOK {
				require.NoError(t, json.Unmarshal(body, &errResp), "%s", body)
			}
			if code != http.StatusNotFound || errResp.Type != tc.wantType {
				t.Errorf("%s = %d %q %q, want %d %q", tc.operation, code, errResp.Type, errResp.Message, http.StatusNotFound, tc.wantType)
			}
			require.Contains(t, fs.Get(nsPath, tc.entry).Extended, ExtendedKeyMetadata, "the source stays")
			require.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns2"), tc.entry), "nothing is renamed")
		})
	}
}
