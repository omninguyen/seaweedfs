package iceberg

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// These tests check what saveFilerFile leaves behind when a large file
// (over inlineContentLimit, so written as volume chunks) cannot be saved.
// Chunks on a volume server that no entry names are freed only by
// volume.fsck, so each uploaded chunk must either be deleted or at least be
// named in the log, where an operator can find it.

// chunkVolumeServer is a fake volume server that records every chunk written
// to it and every delete asked of it. With failAfter > 0, writes past the
// first failAfter answer 500.
type chunkVolumeServer struct {
	mu        sync.Mutex
	server    *httptest.Server
	failAfter int
	written   []string // fids whose upload succeeded
	deleted   []string // fids a DELETE named
}

func startChunkVolumeServer(t *testing.T, failAfter int) *chunkVolumeServer {
	t.Helper()
	initGlobalHTTPClientOnce.Do(util_http.InitGlobalHttpClient)

	v := &chunkVolumeServer{failAfter: failAfter}
	v.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fid := strings.TrimPrefix(r.URL.Path, "/")
		if r.Method == http.MethodDelete {
			v.mu.Lock()
			v.deleted = append(v.deleted, fid)
			v.mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			return
		}
		reader, err := r.MultipartReader()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		part, err := reader.NextPart()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data, err := io.ReadAll(part)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		v.mu.Lock()
		if v.failAfter > 0 && len(v.written) >= v.failAfter {
			v.mu.Unlock()
			http.Error(w, "volume full", http.StatusInternalServerError)
			return
		}
		v.written = append(v.written, fid)
		v.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"name": fid, "size": len(data)})
	}))
	t.Cleanup(v.server.Close)
	return v
}

func (v *chunkVolumeServer) hostPort(t *testing.T) string {
	t.Helper()
	u, err := url.Parse(v.server.URL)
	if err != nil {
		t.Fatalf("parse fake volume url: %v", err)
	}
	return u.Host
}

func (v *chunkVolumeServer) snapshot() (written, deleted []string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	return slices.Clone(v.written), slices.Clone(v.deleted)
}

// createFailingClient passes every call to the fake filer except CreateEntry,
// which it answers with err, or with resp when err is nil.
type createFailingClient struct {
	filer_pb.SeaweedFilerClient
	resp  *filer_pb.CreateEntryResponse
	err   error
	calls int
}

func (c *createFailingClient) CreateEntry(context.Context, *filer_pb.CreateEntryRequest, ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	c.calls++
	return c.resp, c.err
}

// captureStderr returns what fn wrote to standard error, where glog sends its
// warnings in tests.
func captureStderr(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	read := make(chan string)
	go func() {
		data, _ := io.ReadAll(r)
		read <- string(data)
	}()
	stderr := os.Stderr
	os.Stderr = w
	defer func() { os.Stderr = stderr }()
	fn()
	glog.Flush()
	os.Stderr = stderr
	w.Close()
	return <-read
}

// The reported bug: once uploadFilerChunks has written the chunks, a failed
// CreateEntry makes saveFilerFile return at once, and the chunks are neither
// deleted nor logged. No entry names them, so they stay on the volume servers
// until volume.fsck. This test fails while that is so.
func TestSaveFilerFileCreateEntryFailureLeavesNoUnnamedChunks(t *testing.T) {
	cases := []struct {
		name string
		resp *filer_pb.CreateEntryResponse
		err  error
	}{
		{name: "rpc error", err: status.Error(codes.Unavailable, "filer store unavailable")},
		{name: "filer refusal", resp: &filer_pb.CreateEntryResponse{Error: "read only"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fakeServer, realClient := startFakeFiler(t)
			volumeServer := startChunkVolumeServer(t, 0)
			fakeServer.enableAssign(volumeServer.hostPort(t))
			client := &createFailingClient{SeaweedFilerClient: realClient, resp: tc.resp, err: tc.err}

			// Two chunks: one full and one byte.
			content := make([]byte, filerFileChunkSize+1)
			var saveErr error
			logged := captureStderr(t, func() {
				saveErr = saveFilerFile(context.Background(), client, "/buckets/lake/ns/tbl/data", "compact-leak.parquet", content)
			})

			if saveErr == nil {
				t.Fatal("saveFilerFile succeeded although CreateEntry failed")
			}
			if client.calls != 1 {
				t.Fatalf("CreateEntry called %d times, want 1", client.calls)
			}
			written, deleted := volumeServer.snapshot()
			if len(written) != 2 {
				t.Fatalf("volume server holds %d chunks, want 2 uploaded before CreateEntry", len(written))
			}
			for _, fid := range written {
				if !slices.Contains(deleted, fid) && !strings.Contains(logged, fid) {
					t.Errorf("chunk %s is neither deleted nor logged after CreateEntry failed (%v): nothing names it, so it leaks until volume.fsck", fid, saveErr)
				}
			}
		})
	}
}

// The behavior the code graph records for filer_io.go: when the upload itself
// fails part-way, the chunks written before the failure are not deleted but
// are each named in a Warning ("orphan chunk ... from failed upload"), and no
// entry is created. This is a different path from the one above.
func TestSaveFilerFileUploadFailureLogsWrittenChunks(t *testing.T) {
	fakeServer, realClient := startFakeFiler(t)
	volumeServer := startChunkVolumeServer(t, 1)
	fakeServer.enableAssign(volumeServer.hostPort(t))
	client := &createFailingClient{SeaweedFilerClient: realClient}

	// Three chunks; the volume server takes only the first write.
	content := make([]byte, 2*filerFileChunkSize+1)
	var saveErr error
	logged := captureStderr(t, func() {
		saveErr = saveFilerFile(context.Background(), client, "/buckets/lake/ns/tbl/data", "compact-partial.parquet", content)
	})

	if saveErr == nil {
		t.Fatal("saveFilerFile succeeded although the upload failed")
	}
	if client.calls != 0 {
		t.Fatalf("CreateEntry called %d times after a failed upload, want 0", client.calls)
	}
	written, deleted := volumeServer.snapshot()
	if len(written) != 1 {
		t.Fatalf("volume server holds %d chunks, want 1", len(written))
	}
	for _, fid := range written {
		if !strings.Contains(logged, "orphan chunk "+fid) {
			t.Errorf("chunk %s written before the failure is not named in an orphan chunk warning", fid)
		}
	}
	t.Logf("written %v, deleted %v", written, deleted)
}
