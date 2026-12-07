package putrows

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	icebergtypes "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// ErrTableChanged is a table that changed in a way the rows cannot follow
// while they were written: replaced, moved, given a new schema or partition
// spec, or committed to by others so often that every snapshot built on it
// lost the race. Nothing was committed; the client sends the rows again.
var ErrTableChanged = errors.New("the table changed while the rows were written")

// Catalog is the Iceberg catalog PutRows loads and commits a table through,
// for a caller already authorized to write rows to it: who the catalog acts
// as is the implementation's to decide, as the HTTP handler's adapter over
// *iceberg.Server does. Its refusals are iceberg.RequestError or
// *s3tables.S3TablesError.
type Catalog interface {
	LoadTable(ctx context.Context, bucket string, namespace []string, name string) (string, table.Metadata, error)
	CommitTable(ctx context.Context, bucket string, namespace []string, name string, commit *iceberg.TableCommit) (*iceberg.CommitTableResponse, error)
}

// Files holds a table's files by the location its metadata records them at.
type Files interface {
	Read(ctx context.Context, location string) ([]byte, error)
	// Create stores a new file, and fails if one is at location already.
	Create(ctx context.Context, location string, data []byte) error
	Delete(ctx context.Context, location string) error
}

// Table names the table a payload goes to.
type Table struct {
	Bucket    string
	Namespace []string
	Name      string
}

// Writer writes the batches of a payload as data files of a table and
// commits them as one snapshot appended to the table's main branch.
type Writer struct {
	Catalog Catalog
	Files   Files
	// Attempts is how many snapshots the writer builds and commits before it
	// gives up on a table other writers keep moving; 0 is 5.
	Attempts int
	// Backoff is the wait before attempt n (from 2); nil waits a random time
	// that doubles from 50ms up to 1s.
	Backoff func(attempt int) time.Duration
}

// Result is what a payload committed.
type Result struct {
	Rows             int64
	DataFiles        int
	SnapshotID       int64
	MetadataLocation string
}

// cleanupTimeout bounds removing the files of a commit that failed, which
// runs even when the request's context is done.
const cleanupTimeout = 30 * time.Second

// Append writes batches, read by a validator built on meta, to the table meta
// describes: one Parquet data file per batch, then a snapshot that appends
// them, committed with the table's UUID and main's head as requirements.
//
// A commit that loses the race to another writer is built again on the
// table's new metadata, with the same data files, as long as the table keeps
// its UUID, location, schema and partition spec; otherwise, or once the
// attempts run out, Append returns ErrTableChanged. A refusal the catalog
// answers with, an iceberg.RequestError, comes back as it is. On any of these
// nothing was committed and Append removes the files it wrote. A commit whose
// outcome is unknown, a catalog fault, is checked by loading the table again:
// a snapshot that landed is success, and one that did not keep its files,
// which orphan removal deletes if nothing ever references them.
func (w *Writer) Append(ctx context.Context, target Table, meta table.Metadata, batches []Batch) (*Result, error) {
	if w.Catalog == nil || w.Files == nil {
		return nil, errors.New("a writer needs a catalog and a place to store files")
	}
	if meta == nil || len(batches) == 0 {
		return nil, errors.New("an append needs table metadata and rows")
	}

	result := &Result{}
	var written []string // locations of the data files, removed when nothing commits
	var dataFiles []icebergtypes.DataFile
	for _, batch := range batches {
		if err := ctx.Err(); err != nil {
			w.remove(ctx, written)
			return nil, err
		}
		file, err := s3tables.WriteDataFile(meta, batch.Partition, batch.Record)
		if err != nil {
			w.remove(ctx, written)
			return nil, fmt.Errorf("write data file: %w", err)
		}
		if err := w.Files.Create(ctx, file.Path, file.Data); err != nil {
			w.remove(ctx, append(written, ownPath(file.Path, err)...))
			return nil, fmt.Errorf("store data file %s: %w", file.Path, err)
		}
		written = append(written, file.Path)
		dataFiles = append(dataFiles, file.File)
		result.Rows += batch.Record.NumRows()
	}
	result.DataFiles = len(dataFiles)

	base := meta
	attempts := w.Attempts
	if attempts <= 0 {
		attempts = 5
	}
	readFile := func(location string) ([]byte, error) { return w.Files.Read(ctx, location) }
	for attempt := 1; ; attempt++ {
		pending, err := s3tables.BuildAppend(meta, readFile, dataFiles)
		if err != nil {
			w.remove(ctx, written)
			return nil, fmt.Errorf("build snapshot: %w", err)
		}
		var staged []string
		for _, file := range pending.Files {
			if err := w.Files.Create(ctx, file.Path, file.Data); err != nil {
				w.remove(ctx, append(append(written, staged...), ownPath(file.Path, err)...))
				return nil, fmt.Errorf("store %s: %w", file.Path, err)
			}
			staged = append(staged, file.Path)
		}

		resp, err := w.Catalog.CommitTable(ctx, target.Bucket, target.Namespace, target.Name, &iceberg.TableCommit{
			Requirements: pending.Requirements,
			Updates:      pending.Updates,
		})
		if err == nil {
			result.SnapshotID, result.MetadataLocation = pending.Snapshot.SnapshotID, resp.MetadataLocation
			return result, nil
		}

		var reqErr iceberg.RequestError
		refused := errors.As(err, &reqErr) && reqErr.Status() < http.StatusInternalServerError
		if !refused {
			location, fresh, loadErr := w.Catalog.LoadTable(ctx, target.Bucket, target.Namespace, target.Name)
			if loadErr == nil && fresh.SnapshotByID(pending.Snapshot.SnapshotID) != nil {
				result.SnapshotID, result.MetadataLocation = pending.Snapshot.SnapshotID, location
				return result, nil
			}
			glog.Warningf("putrows: commit of snapshot %d to %s has an unknown outcome, keeping its files: %v", pending.Snapshot.SnapshotID, target, err)
			return nil, fmt.Errorf("commit snapshot %d: %w", pending.Snapshot.SnapshotID, err)
		}
		if reqErr.Status() != http.StatusConflict || reqErr.Type() != "CommitFailedException" {
			w.remove(ctx, append(written, staged...))
			return nil, err
		}

		// another commit moved the table first
		w.remove(ctx, staged)
		if attempt >= attempts {
			w.remove(ctx, written)
			return nil, fmt.Errorf("%w: %d snapshots in a row lost the race to other commits", ErrTableChanged, attempts)
		}
		_, fresh, err := w.Catalog.LoadTable(ctx, target.Bucket, target.Namespace, target.Name)
		if err != nil {
			w.remove(ctx, written)
			return nil, err
		}
		if why := tableChange(base, fresh); why != "" {
			w.remove(ctx, written)
			return nil, fmt.Errorf("%w: %s", ErrTableChanged, why)
		}
		meta = fresh
		if err := w.wait(ctx, attempt+1); err != nil {
			w.remove(ctx, written)
			return nil, err
		}
	}
}

// ownPath is the file a failed create leaves for the writer to remove: the
// file at location, which the create may have stored before it failed,
// unless the failure is that another file was there already.
func ownPath(location string, err error) []string {
	if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		return nil
	}
	return []string{location}
}

func (t Table) String() string {
	return t.Bucket + "/" + strings.Join(t.Namespace, ".") + "/" + t.Name
}

// tableChange says how fresh differs from base in a way data files written
// for base cannot be appended to fresh, "" if it does not.
func tableChange(base, fresh table.Metadata) string {
	switch {
	case fresh.TableUUID() != base.TableUUID():
		return "it was replaced by another table of the same name"
	case strings.TrimRight(fresh.Location(), "/") != strings.TrimRight(base.Location(), "/"):
		return "it moved to another location"
	case fresh.CurrentSchema().ID != base.CurrentSchema().ID:
		return fmt.Sprintf("its schema changed from %d to %d", base.CurrentSchema().ID, fresh.CurrentSchema().ID)
	case fresh.DefaultPartitionSpec() != base.DefaultPartitionSpec():
		return fmt.Sprintf("its partition spec changed from %d to %d", base.DefaultPartitionSpec(), fresh.DefaultPartitionSpec())
	}
	return ""
}

// wait sleeps before attempt, or returns the context's error once it is done.
func (w *Writer) wait(ctx context.Context, attempt int) error {
	var d time.Duration
	if w.Backoff != nil {
		d = w.Backoff(attempt)
	} else {
		ceiling := min(50*time.Millisecond<<min(max(attempt-2, 0), 5), time.Second)
		d = ceiling/2 + rand.N(ceiling/2+1)
	}
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// remove deletes files nothing committed, even after the request's context
// is done. A file it cannot delete is left to orphan removal.
func (w *Writer) remove(ctx context.Context, locations []string) {
	if len(locations) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	for _, location := range locations {
		if err := w.Files.Delete(ctx, location); err != nil {
			glog.Warningf("putrows: remove %s, which no commit references: %v", location, err)
		}
	}
}
