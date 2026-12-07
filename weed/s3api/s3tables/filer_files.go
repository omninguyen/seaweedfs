package s3tables

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

const (
	// InlineFileLimit is the most SaveFile keeps in Entry.Content. Manifests
	// and metadata JSON are small and stay inline; a data file runs to
	// hundreds of MB, and inlining that stores the Parquet bytes verbatim in
	// the filer store and ships them again through the metadata change log as
	// one oversized event.
	InlineFileLimit = 256 * 1024
	// FileChunkSize is the size of the volume chunks a larger file is
	// uploaded in.
	FileChunkSize = 8 * 1024 * 1024
)

// SaveFile saves content as the file name in dir: inline when it is small,
// as volume chunks assigned through the filer, so the path's storage rules
// apply, when it is not. With exclusive set it fails with
// filer_pb.ErrEntryAlreadyExists rather than replace a file already there.
func SaveFile(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, name string, content []byte, exclusive bool) error {
	now := time.Now().Unix()
	entry := &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    now,
			Crtime:   now,
			FileMode: uint32(0644),
			FileSize: uint64(len(content)),
		},
	}
	fullPath := path.Join(dir, name)
	if len(content) <= InlineFileLimit {
		entry.Content = content
	} else {
		chunks, err := uploadChunks(ctx, client, fullPath, content)
		if err != nil {
			return fmt.Errorf("upload %s: %w", fullPath, err)
		}
		entry.Chunks = chunks
	}

	resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
		Directory: dir,
		Entry:     entry,
		OExcl:     exclusive,
	})
	if err == nil && (resp.ErrorCode != filer_pb.FilerError_OK || resp.Error != "") {
		err = fmt.Errorf("code=%v %s", resp.ErrorCode, resp.Error)
		if sentinel := filer_pb.FilerErrorToSentinel(resp.ErrorCode); sentinel != nil {
			err = sentinel
		}
	}
	if err != nil {
		warnOrphanChunks(entry.Chunks, fullPath)
		return fmt.Errorf("create entry %s: %w", fullPath, err)
	}
	return nil
}

// uploadChunks writes content to volume servers, assigning through the filer
// so the entry's storage rules apply.
func uploadChunks(ctx context.Context, client filer_pb.SeaweedFilerClient, fullPath string, content []byte) ([]*filer_pb.FileChunk, error) {
	assignFn := func(ctx context.Context, count int, expectedDataSize uint64) (*operation.VolumeAssignRequest, *operation.AssignResult, error) {
		resp, err := client.AssignVolume(ctx, &filer_pb.AssignVolumeRequest{
			Count:            int32(count),
			Path:             fullPath,
			ExpectedDataSize: expectedDataSize,
		})
		if err != nil {
			return nil, nil, err
		}
		if err := filer_pb.AssignVolumeResponseError(resp); err != nil {
			return nil, nil, err
		}
		if resp.Location == nil || resp.FileId == "" {
			return nil, nil, fmt.Errorf("assign volume returned no location")
		}
		return nil, &operation.AssignResult{
			Fid:       resp.FileId,
			Url:       resp.Location.Url,
			PublicUrl: resp.Location.PublicUrl,
			Count:     uint64(count),
			Auth:      security.EncodedJwt(resp.Auth),
			Fsync:     resp.Fsync,
		}, nil
	}

	// the digest the chunks are checked with, and whether the cluster encrypts
	// what it stores on volumes (-encryptVolumeData)
	conf, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		return nil, fmt.Errorf("read filer configuration: %w", err)
	}
	if err := util.CheckDigest(conf.Digest); err != nil {
		return nil, fmt.Errorf("filer digest: %w", err)
	}

	util_http.InitGlobalHttpClient()
	result, err := operation.UploadReaderInChunks(ctx, util.NewBytesReader(content), &operation.ChunkedUploadOption{
		ChunkSize:  FileChunkSize,
		AssignFunc: assignFn,
		Digest:     conf.Digest,
		Cipher:     conf.Cipher,
	})
	if err != nil {
		if result != nil {
			warnOrphanChunks(result.FileChunks, fullPath)
		}
		return nil, err
	}
	return result.FileChunks, nil
}

// warnOrphanChunks names, for fsck, chunks a failed save uploaded and no
// entry references.
func warnOrphanChunks(chunks []*filer_pb.FileChunk, fullPath string) {
	for _, chunk := range chunks {
		glog.Warningf("s3tables: orphan chunk %s from failed save of %s", chunk.GetFileIdString(), fullPath)
	}
}

// ReadEntry returns the bytes of a file entry: its inline content, or its
// chunks read through the volume servers filerClient resolves, as long as ctx
// lasts. name is for errors; maxSize, when positive, bounds what is read. A
// table's files are never empty, so an entry with neither is an error, as is
// one only a remote mount holds: CacheRemoteOnly brings it in first.
func ReadEntry(ctx context.Context, filerClient filer_pb.FilerClient, entry *filer_pb.Entry, name string, maxSize int64) ([]byte, error) {
	if len(entry.Content) > 0 {
		if maxSize > 0 && int64(len(entry.Content)) > maxSize {
			return nil, fmt.Errorf("file %s is %d bytes, more than the %d read", name, len(entry.Content), maxSize)
		}
		return entry.Content, nil
	}
	if len(entry.GetChunks()) == 0 {
		return nil, fmt.Errorf("file %s is empty (%d bytes in its attributes, no content or chunks)", name, entry.GetAttributes().GetFileSize())
	}
	size := int64(filer.FileSize(entry))
	if maxSize > 0 && size > maxSize {
		return nil, fmt.Errorf("file %s is %d bytes, more than the %d read", name, size, maxSize)
	}

	util_http.InitGlobalHttpClient()
	stream, err := filer.PrepareStreamContentWithThrottler(ctx, lookupFileID(filer.LookupFn(filerClient)), noVolumeJwt, entry.GetChunks(), 0, size, 0)
	if err != nil {
		return nil, fmt.Errorf("read chunked file %s: %w", name, err)
	}
	var buf bytes.Buffer
	buf.Grow(int(size))
	if err := stream(&buf); err != nil {
		return nil, fmt.Errorf("read chunked file %s: %w", name, err)
	}
	return buf.Bytes(), nil
}

// lookupFileID resolves the volume servers of a chunk for a stream reader.
type lookupFileID wdclient.LookupFileIdFunctionType

func (fn lookupFileID) GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType {
	return wdclient.LookupFileIdFunctionType(fn)
}

func noVolumeJwt(string) string { return "" }

// CacheRemoteOnly returns entry ready to read: as it is, or, for a file of a
// remote-mounted bucket the local cluster does not hold, as the filer caches
// it from the remote, which maxSize, when positive, bounds. The entry it
// caches can differ from the one checked here, so the filer is told the
// bound; one retry covers caching that races an uncache, and an entry still
// remote-only after caching is an error.
func CacheRemoteOnly(ctx context.Context, client filer_pb.SeaweedFilerClient, fullPath string, entry *filer_pb.Entry, maxSize int64) (*filer_pb.Entry, error) {
	if !IsRemoteOnly(entry) {
		return entry, nil
	}
	dir, name := path.Dir(fullPath), path.Base(fullPath)
	var err error
	for attempt := 0; attempt < 2 && IsRemoteOnly(entry); attempt++ {
		var resp *filer_pb.CacheRemoteObjectToLocalClusterResponse
		resp, err = client.CacheRemoteObjectToLocalCluster(ctx, &filer_pb.CacheRemoteObjectToLocalClusterRequest{
			Directory: dir,
			Name:      name,
			MaxSize:   maxSize,
		})
		switch {
		case err != nil:
		case resp == nil || resp.Entry == nil:
			err = errors.New("no entry returned")
		default:
			entry = resp.Entry
		}
	}
	if err != nil {
		return nil, fmt.Errorf("cache remote file %s: %w", fullPath, err)
	}
	if IsRemoteOnly(entry) {
		return nil, fmt.Errorf("cache remote file %s: still remote-only after caching", fullPath)
	}
	return entry, nil
}

// IsRemoteOnly reports whether an entry of a remote-mounted bucket holds no
// bytes locally: no chunks and no inline content, only its RemoteEntry.
func IsRemoteOnly(entry *filer_pb.Entry) bool {
	return entry.IsInRemoteOnly() && len(entry.Content) == 0
}
