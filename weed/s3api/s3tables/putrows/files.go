package putrows

import (
	"context"
	"fmt"
	"path"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// FilerFiles holds the files of the tables of one table bucket on the filer:
// location s3://<bucket>/<path> is <TablesPath>/<bucket>/<path>. A location in
// another bucket, or one that is not in canonical form, is refused, so a
// table's metadata cannot point a write anywhere else.
type FilerFiles struct {
	Filer  s3tables.FilerClient
	Bucket string
}

// filerPath is the directory and name of the file at location.
func (f FilerFiles) filerPath(location string) (dir, name string, err error) {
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
	if bucket != f.Bucket || f.Bucket == "" {
		return "", "", fmt.Errorf("location %s is outside table bucket %s", location, f.Bucket)
	}
	if p == "" || path.Clean("/"+p) != "/"+p {
		return "", "", fmt.Errorf("location %s is not the canonical path of a file", location)
	}
	full := path.Join(s3tables.TablesPath, bucket, p)
	return path.Dir(full), path.Base(full), nil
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
		data, err = s3tables.ReadEntry(ctx, client, resp.Entry, location)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", location, err)
	}
	return data, nil
}

func (f FilerFiles) Create(ctx context.Context, location string, data []byte) error {
	dir, name, err := f.filerPath(location)
	if err != nil {
		return err
	}
	return f.Filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return s3tables.SaveFile(ctx, client, dir, name, data, true)
	})
}

func (f FilerFiles) Delete(ctx context.Context, location string) error {
	dir, name, err := f.filerPath(location)
	if err != nil {
		return err
	}
	return f.Filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer_pb.DoRemove(ctx, client, dir, name, true, false, true, false, nil)
	})
}
