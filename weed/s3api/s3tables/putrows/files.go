package putrows

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// maxReadSize bounds a file PutRows reads, the manifest list of the table's
// current snapshot, as the catalog bounds the metadata files it reads.
const maxReadSize = 64 << 20

// FilerFiles holds the files of a table of one table bucket on the filer:
// location s3://<bucket>/<path> is <TablesPath>/<bucket>/<path>. It reads a
// file anywhere in the bucket, where the table's metadata may point, and
// creates and deletes files only under Root, the table's location, when Root
// is set. A location outside them, or not in canonical form, is refused, so
// a table's metadata cannot point a write anywhere else.
type FilerFiles struct {
	Filer  filer_pb.FilerClient
	Bucket string
	Root   string
}

// filerPath is the directory and name of the file at location.
func (f FilerFiles) filerPath(location string) (dir, name string, err error) {
	if f.Bucket == "" || strings.ContainsAny(f.Bucket, "/\\\x00") {
		return "", "", fmt.Errorf("table bucket %q is not a bucket name", f.Bucket)
	}
	rest, ok := "", false
	for _, scheme := range []string{"s3://", "s3a://", "s3n://"} {
		if rest, ok = strings.CutPrefix(location, scheme); ok {
			break
		}
	}
	if !ok {
		return "", "", fmt.Errorf("location %s is not an s3:// location", location)
	}
	bucket, p, _ := strings.Cut(rest, "/")
	if bucket != f.Bucket {
		return "", "", fmt.Errorf("location %s is outside table bucket %s", location, f.Bucket)
	}
	if p == "" || strings.ContainsAny(p, "\\\x00") || path.Clean("/"+p) != "/"+p {
		return "", "", fmt.Errorf("location %s is not the canonical path of a file", location)
	}
	full := path.Join(s3tables.TablesPath, bucket, p)
	return path.Dir(full), path.Base(full), nil
}

// writablePath is filerPath for a file the writer creates or deletes: under
// Root.
func (f FilerFiles) writablePath(location string) (dir, name string, err error) {
	if root := strings.TrimRight(f.Root, "/"); root != "" && !strings.HasPrefix(location, root+"/") {
		return "", "", fmt.Errorf("location %s is outside the table's location %s", location, root)
	}
	return f.filerPath(location)
}

func (f FilerFiles) Read(ctx context.Context, location string) ([]byte, error) {
	dir, name, err := f.filerPath(location)
	if err != nil {
		return nil, err
	}
	var data []byte
	err = f.Filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			return err
		}
		if resp.Entry.IsDirectory {
			return fmt.Errorf("%s is a directory", location)
		}
		entry, err := s3tables.CacheRemoteOnly(ctx, client, path.Join(dir, name), resp.Entry, maxReadSize)
		if err != nil {
			return err
		}
		data, err = s3tables.ReadEntry(ctx, f.Filer, entry, location, maxReadSize)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", location, err)
	}
	return data, nil
}

func (f FilerFiles) Create(ctx context.Context, location string, data []byte) error {
	dir, name, err := f.writablePath(location)
	if err != nil {
		return err
	}
	return f.Filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return s3tables.SaveFile(ctx, client, dir, name, data, true)
	})
}

func (f FilerFiles) Delete(ctx context.Context, location string) error {
	dir, name, err := f.writablePath(location)
	if err != nil {
		return err
	}
	return f.Filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer_pb.DoRemove(ctx, client, dir, name, true, false, true, false, nil)
	})
}
