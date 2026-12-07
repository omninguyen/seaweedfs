package s3tables

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// ReadEntry refuses a file larger than the caller reads, before reading it,
// and one neither inline nor chunked.
func TestReadEntryBounds(t *testing.T) {
	ctx := context.Background()
	inline := &filer_pb.Entry{Content: []byte("0123456789")}
	if data, err := ReadEntry(ctx, nil, inline, "f", 10); err != nil || string(data) != "0123456789" {
		t.Fatalf("read %q, %v; want the inline file", data, err)
	}
	if _, err := ReadEntry(ctx, nil, inline, "f", 9); err == nil || !strings.Contains(err.Error(), "more than the 9 read") {
		t.Fatalf("error %v, want the bound", err)
	}
	chunked := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{FileId: "1,ab", Size: 100}}, Attributes: &filer_pb.FuseAttributes{FileSize: 100}}
	if _, err := ReadEntry(ctx, nil, chunked, "f", 50); err == nil || !strings.Contains(err.Error(), "100 bytes") {
		t.Fatalf("error %v, want the bound checked before any chunk is read", err)
	}
	if _, err := ReadEntry(ctx, nil, &filer_pb.Entry{}, "f", 0); err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("error %v, want an empty file refused", err)
	}
}

func TestErrUnsupportedTableMarksTableRefusals(t *testing.T) {
	if _, err := parquetCodec(map[string]string{parquetCompressionProperty: "lz4"}); !errors.Is(err, ErrUnsupportedTable) {
		t.Fatalf("codec error %v, want ErrUnsupportedTable", err)
	}
}
