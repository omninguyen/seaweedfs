package s3tables

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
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
		if resp.Error != "" {
			return nil, nil, errors.New(resp.Error)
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

	digest, err := filer_pb.ReadFilerDigest(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("read filer digest: %w", err)
	}
	if err := util.CheckDigest(digest); err != nil {
		return nil, fmt.Errorf("filer digest: %w", err)
	}

	util_http.InitGlobalHttpClient()
	result, err := operation.UploadReaderInChunks(ctx, util.NewBytesReader(content), &operation.ChunkedUploadOption{
		ChunkSize:  FileChunkSize,
		AssignFunc: assignFn,
		Digest:     digest,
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
// chunks read through the volume servers. name is for errors. A table's files
// are never empty, so an entry with neither is an error.
func ReadEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, entry *filer_pb.Entry, name string) ([]byte, error) {
	if len(entry.Content) > 0 {
		return entry.Content, nil
	}
	if len(entry.Chunks) == 0 {
		return nil, fmt.Errorf("file %s is empty (%d bytes in its attributes, no content or chunks)", name, entry.GetAttributes().GetFileSize())
	}

	util_http.InitGlobalHttpClient()
	reader := filer.NewFileReader(chunkReaderClient{client}, entry)
	if closer, ok := reader.(io.Closer); ok {
		defer closer.Close()
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read chunked file %s: %w", name, err)
	}
	return data, nil
}

// chunkReaderClient is the filer client a chunk reader resolves volumes
// through.
type chunkReaderClient struct {
	client filer_pb.SeaweedFilerClient
}

func (c chunkReaderClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c.client)
}

func (c chunkReaderClient) AdjustedUrl(location *filer_pb.Location) string {
	if location == nil {
		return ""
	}
	if location.PublicUrl != "" {
		return location.PublicUrl
	}
	return location.Url
}

func (c chunkReaderClient) GetDataCenter() string { return "" }
