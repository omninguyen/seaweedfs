package s3api

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// newEmptyFolderListingServer serves entriesByDir from a fake filer, with the bucket
// "test" carrying the given extended attributes.
func newEmptyFolderListingServer(t *testing.T, bucketExtended map[string][]byte, entriesByDir map[string][]*filer_pb.Entry) *S3ApiServer {
	t.Helper()
	bucket := newDir("test")
	bucket.Extended = bucketExtended
	entriesByDir["/buckets"] = []*filer_pb.Entry{bucket}
	s3a := newFailoverTestServer(t, startFakeFiler(t, &fakeBucketDeleteFiler{entriesByDir: entriesByDir}))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	return s3a
}

func newFile(name string) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: 1, FileSize: 1}}
}

// listFolder returns the keys and common prefixes of one delimited page.
func listFolder(t *testing.T, s3a *S3ApiServer, prefix, marker string, maxKeys uint16) (keys, prefixes []string, page ListBucketResult) {
	t.Helper()
	page, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{
		bucket: "test", prefix: prefix, marker: marker, delimiter: "/", maxKeys: maxKeys,
	})
	require.NoError(t, err)
	for _, c := range page.Contents {
		keys = append(keys, c.Key)
	}
	for _, p := range page.CommonPrefixes {
		prefixes = append(prefixes, p.Prefix)
	}
	return keys, prefixes, page
}

// leftoverTree is what a Spark job leaves for the empty-folder cleaner to remove: every
// object under job/ is deleted, so only the folders that held them remain.
func leftoverTree() map[string][]*filer_pb.Entry {
	return map[string][]*filer_pb.Entry{
		"/buckets/test":                {newDir("job"), newDir("keep")},
		"/buckets/test/job":            {newDir("task_1")},
		"/buckets/test/job/task_1":     {newDir("p=0"), newDir("p=1")},
		"/buckets/test/job/task_1/p=0": {},
		"/buckets/test/job/task_1/p=1": {},
		"/buckets/test/keep":           {newFile("a")},
	}
}

// TestFolderWithoutKeysIsNotACommonPrefix covers a bucket without versioning: S3 derives
// CommonPrefixes from the keys, so a folder that holds none, at any depth, is not one.
// hadoop-aws lists each prefix a listing names and fails the job when it finds nothing.
func TestFolderWithoutKeysIsNotACommonPrefix(t *testing.T) {
	s3a := newEmptyFolderListingServer(t, nil, leftoverTree())

	_, prefixes, _ := listFolder(t, s3a, "", "", 1000)
	assert.Equal(t, []string{"keep/"}, prefixes)
	for _, prefix := range []string{"job/", "job/task_1/", "job/task_1/p=0/"} {
		keys, prefixes, _ := listFolder(t, s3a, prefix, "", 1000)
		assert.Empty(t, keys, "keys under %s", prefix)
		assert.Empty(t, prefixes, "common prefixes under %s", prefix)
	}
}

// TestListedPrefixAlwaysHoldsSomething walks the bucket the way a client walks folders:
// a prefix its parent reports must have something to list.
func TestListedPrefixAlwaysHoldsSomething(t *testing.T) {
	s3a := newEmptyFolderListingServer(t, nil, leftoverTree())

	var walk func(prefix string)
	walk = func(prefix string) {
		keys, prefixes, _ := listFolder(t, s3a, prefix, "", 1000)
		if prefix != "" {
			assert.NotEmpty(t, append(keys, prefixes...), "%s is reported by its parent but holds nothing", prefix)
		}
		for _, p := range prefixes {
			walk(p)
		}
	}
	walk("")
}

// TestFolderWithoutKeysTakesNoPageSlot checks paging: a folder that is not listed must
// neither use up max-keys nor make a complete page look truncated.
func TestFolderWithoutKeysTakesNoPageSlot(t *testing.T) {
	s3a := newEmptyFolderListingServer(t, nil, map[string][]*filer_pb.Entry{
		"/buckets/test":   {newDir("a"), newDir("b"), newDir("c"), newDir("d"), newDir("e")},
		"/buckets/test/a": {},
		"/buckets/test/b": {newFile("x")},
		"/buckets/test/c": {},
		"/buckets/test/d": {newFile("x")},
		"/buckets/test/e": {},
	})

	_, prefixes, page := listFolder(t, s3a, "", "", 1)
	assert.Equal(t, []string{"b/"}, prefixes)
	require.True(t, page.IsTruncated, "d/ is still to come")

	_, prefixes, page = listFolder(t, s3a, "", page.NextMarker, 1)
	assert.Equal(t, []string{"d/"}, prefixes)
	if page.IsTruncated {
		_, prefixes, page = listFolder(t, s3a, "", page.NextMarker, 1)
		assert.Empty(t, prefixes)
		assert.False(t, page.IsTruncated)
	}
}

// TestFolderWithKeysStaysACommonPrefix guards the prefixes that do name something: a key
// at any depth below them, or a folder object written with PutObject "dir/".
func TestFolderWithKeysStaysACommonPrefix(t *testing.T) {
	folderObject := newDir("made")
	folderObject.Attributes.Mime = s3_constants.FolderMimeType
	s3a := newEmptyFolderListingServer(t, nil, map[string][]*filer_pb.Entry{
		"/buckets/test":            {newDir("deep"), newDir("direct"), folderObject, newDir("outer")},
		"/buckets/test/deep":       {newDir("empty"), newDir("sub")},
		"/buckets/test/deep/empty": {},
		"/buckets/test/deep/sub":   {newFile("x")},
		"/buckets/test/direct":     {newFile("x")},
		"/buckets/test/made":       {},
		"/buckets/test/outer":      {folderObject},
		"/buckets/test/outer/made": {},
	})

	_, prefixes, _ := listFolder(t, s3a, "", "", 1000)
	assert.Equal(t, []string{"deep/", "direct/", "made/", "outer/"}, prefixes)
	keys, _, _ := listFolder(t, s3a, "made/", "", 1000)
	assert.Equal(t, []string{"made/"}, keys, "a folder object is a key under its own prefix")
}

// TestEmptyFoldersThatStayAreListed guards the folders that are empty on purpose, or only
// look empty: a bucket that keeps them, as mounting it or s3.bucket.allowEmptyFolders
// sets, a table catalog's records, a remote mount, which the filer may only list on the
// remote once it is asked, and a versioned bucket, where ListObjectVersions has them too.
func TestEmptyFoldersThatStayAreListed(t *testing.T) {
	mountedAt := func(dir string) map[string][]*filer_pb.Entry {
		content, err := proto.Marshal(&remote_pb.RemoteStorageMapping{
			Mappings: map[string]*remote_pb.RemoteStorageLocation{dir: {Name: "cloud"}},
		})
		require.NoError(t, err)
		return map[string][]*filer_pb.Entry{filer.DirectoryEtcRemote: {{
			Name: filer.REMOTE_STORAGE_MOUNT_FILE, Attributes: &filer_pb.FuseAttributes{}, Content: content,
		}}}
	}
	for name, test := range map[string]struct {
		bucketExtended map[string][]byte
		filerEntries   map[string][]*filer_pb.Entry
		listed         bool
	}{
		"empty folders allowed":     {bucketExtended: map[string][]byte{s3_constants.ExtAllowEmptyFolders: []byte("true")}, listed: true},
		"empty folders not allowed": {bucketExtended: map[string][]byte{s3_constants.ExtAllowEmptyFolders: []byte("false")}},
		"table bucket":              {bucketExtended: map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")}, listed: true},
		"versioned bucket":          {bucketExtended: map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningEnabled)}, listed: true},
		"versioning suspended":      {bucketExtended: map[string][]byte{s3_constants.ExtVersioningKey: []byte(s3_constants.VersioningSuspended)}, listed: true},
		"bucket mounted":            {filerEntries: mountedAt("/buckets/test"), listed: true},
		"folder mounted below":      {filerEntries: mountedAt("/buckets/test/job/task_1"), listed: true},
		"other bucket mounted":      {filerEntries: mountedAt("/buckets/test2")},
	} {
		t.Run(name, func(t *testing.T) {
			entries := leftoverTree()
			maps.Copy(entries, test.filerEntries)
			s3a := newEmptyFolderListingServer(t, test.bucketExtended, entries)

			_, prefixes, _ := listFolder(t, s3a, "", "", 1000)
			if test.listed {
				assert.Equal(t, []string{"job/", "keep/"}, prefixes)
			} else {
				assert.Equal(t, []string{"keep/"}, prefixes)
			}
		})
	}
}
