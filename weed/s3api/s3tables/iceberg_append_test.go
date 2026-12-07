package s3tables

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

const appendTestLocation = "s3://bucket/sales/orders"

func appendTable(t *testing.T, formatVersion string) table.Metadata {
	t.Helper()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, appendTestLocation,
		iceberg.Properties{"format-version": formatVersion})
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

func appendDataFile(t *testing.T, meta table.Metadata, name string, rows int64) iceberg.DataFile {
	t.Helper()
	b, err := iceberg.NewDataFileBuilder(meta.PartitionSpec(), iceberg.EntryContentData, appendTestLocation+"/data/"+name,
		iceberg.ParquetFile, map[int]any{}, nil, nil, rows, 100*rows)
	if err != nil {
		t.Fatal(err)
	}
	return b.Build()
}

// commitAppend applies the append's updates the way a catalog commit does,
// after checking its requirements against the metadata it commits onto.
func commitAppend(t *testing.T, meta table.Metadata, pa *PendingAppend) table.Metadata {
	t.Helper()
	for _, r := range pa.Requirements {
		if err := r.Validate(meta); err != nil {
			t.Fatalf("requirement %s: %v", r.GetType(), err)
		}
	}
	b, err := table.MetadataBuilderFromBase(meta, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range pa.Updates {
		if err := u.Apply(b); err != nil {
			t.Fatalf("update %s: %v", u.Action(), err)
		}
	}
	next, err := b.Build()
	if err != nil {
		t.Fatal(err)
	}
	return next
}

// tableFiles holds the table's files a test has written, by location.
type tableFiles map[string][]byte

func (f tableFiles) read(location string) ([]byte, error) {
	data, ok := f[location]
	if !ok {
		return nil, fmt.Errorf("no file %s", location)
	}
	return data, nil
}

// build runs BuildAppend on meta and keeps the files it writes, as the caller
// stores them before committing.
func (f tableFiles) build(t *testing.T, meta table.Metadata, files ...iceberg.DataFile) *PendingAppend {
	t.Helper()
	pa, err := BuildAppend(meta, f.read, files)
	if err != nil {
		t.Fatal(err)
	}
	for _, file := range pa.Files {
		f[file.Path] = file.Data
	}
	return pa
}

func pendingFile(t *testing.T, pa *PendingAppend, location string) []byte {
	t.Helper()
	for _, f := range pa.Files {
		if f.Path == location {
			return f.Data
		}
	}
	t.Fatalf("no pending file %s", location)
	return nil
}

// listedManifests reads back the manifest list of the append's snapshot.
func listedManifests(t *testing.T, pa *PendingAppend) []iceberg.ManifestFile {
	t.Helper()
	manifests, err := ReadManifestList(pendingFile(t, pa, pa.Snapshot.ManifestList))
	if err != nil {
		t.Fatal(err)
	}
	return manifests
}

func manifestPaths(t *testing.T, meta table.Metadata, pa *PendingAppend, mf iceberg.ManifestFile) []string {
	t.Helper()
	specs := map[int]iceberg.PartitionSpec{}
	for _, spec := range meta.PartitionSpecs() {
		specs[spec.ID()] = spec
	}
	entries, err := ReadManifest(mf, pendingFile(t, pa, mf.FilePath()), true, specs, meta.CurrentSchema())
	if err != nil {
		t.Fatal(err)
	}
	var paths []string
	for _, e := range entries {
		if e.Status() != iceberg.EntryStatusADDED || e.SnapshotID() != pa.Snapshot.SnapshotID {
			t.Errorf("entry %s: status %v of snapshot %d, want added by %d", e.DataFile().FilePath(), e.Status(), e.SnapshotID(), pa.Snapshot.SnapshotID)
		}
		paths = append(paths, e.DataFile().FilePath())
	}
	return paths
}

func summaryOf(pa *PendingAppend, keys ...string) string {
	var parts []string
	for _, k := range keys {
		parts = append(parts, k+"="+pa.Snapshot.Summary.Properties[k])
	}
	return strings.Join(parts, " ")
}

func TestBuildAppendOnEmptyTable(t *testing.T) {
	meta := appendTable(t, "2")
	pa := tableFiles{}.build(t, meta, appendDataFile(t, meta, "a.parquet", 3), appendDataFile(t, meta, "b.parquet", 2))
	s := pa.Snapshot
	if s.ParentSnapshotID != nil || s.SequenceNumber != 1 || s.Summary.Operation != table.OpAppend {
		t.Errorf("snapshot parent %v, sequence %d, operation %s; want no parent, 1, append", s.ParentSnapshotID, s.SequenceNumber, s.Summary.Operation)
	}
	if s.SchemaID == nil || *s.SchemaID != meta.CurrentSchema().ID {
		t.Errorf("snapshot schema %v, want %d", s.SchemaID, meta.CurrentSchema().ID)
	}
	want := "added-data-files=2 added-records=5 total-data-files=2 total-records=5 total-delete-files=0"
	if got := summaryOf(pa, "added-data-files", "added-records", "total-data-files", "total-records", "total-delete-files"); got != want {
		t.Errorf("summary %s, want %s", got, want)
	}
	if len(pa.Files) != 2 || pa.Files[1].Path != s.ManifestList {
		t.Fatalf("pending files %v, want one manifest then the manifest list", pa.Files)
	}
	for _, f := range pa.Files {
		if !strings.HasPrefix(f.Path, appendTestLocation+"/metadata/") || !strings.HasSuffix(f.Path, ".avro") {
			t.Errorf("metadata file %s, want an avro file under %s/metadata", f.Path, appendTestLocation)
		}
	}

	manifests := listedManifests(t, pa)
	if len(manifests) != 1 || manifests[0].AddedDataFiles() != 2 || manifests[0].SequenceNum() != 1 {
		t.Fatalf("manifest list %v, want one manifest adding 2 files at sequence 1", manifests)
	}
	if got := manifestPaths(t, meta, pa, manifests[0]); len(got) != 2 || got[0] != appendTestLocation+"/data/a.parquet" || got[1] != appendTestLocation+"/data/b.parquet" {
		t.Errorf("manifest adds %v", got)
	}

	next := commitAppend(t, meta, pa)
	if cur := next.CurrentSnapshot(); cur == nil || cur.SnapshotID != s.SnapshotID {
		t.Fatalf("current snapshot %v, want %d", cur, s.SnapshotID)
	}
	if next.LastSequenceNumber() != 1 {
		t.Errorf("last sequence number %d, want 1", next.LastSequenceNumber())
	}
}

func TestBuildAppendOnParent(t *testing.T) {
	meta := appendTable(t, "2")
	store := tableFiles{}
	first := store.build(t, meta, appendDataFile(t, meta, "a.parquet", 3))
	meta = commitAppend(t, meta, first)

	second := store.build(t, meta, appendDataFile(t, meta, "b.parquet", 4))
	s := second.Snapshot
	if s.TimestampMs <= meta.LastUpdatedMillis() {
		t.Errorf("snapshot timestamp %d, want it after the table's last update %d", s.TimestampMs, meta.LastUpdatedMillis())
	}
	if s.ParentSnapshotID == nil || *s.ParentSnapshotID != first.Snapshot.SnapshotID || s.SequenceNumber != 2 {
		t.Errorf("snapshot parent %v, sequence %d; want %d, 2", s.ParentSnapshotID, s.SequenceNumber, first.Snapshot.SnapshotID)
	}
	if got, want := summaryOf(second, "added-records", "total-data-files", "total-records"), "added-records=4 total-data-files=2 total-records=7"; got != want {
		t.Errorf("summary %s, want %s", got, want)
	}
	manifests := listedManifests(t, second)
	if len(manifests) != 2 || manifests[0].SequenceNum() != 2 || manifests[1].FilePath() != listedManifests(t, first)[0].FilePath() {
		t.Fatalf("manifest list %v, want the new manifest then the parent's", manifests)
	}

	// the first append, built on the table before it, no longer matches main
	for _, r := range first.Requirements {
		if r.GetType() == "assert-ref-snapshot-id" && r.Validate(meta) == nil {
			t.Error("a stale append still asserts main")
		}
	}
	meta = commitAppend(t, meta, second)
	if cur := meta.CurrentSnapshot(); cur.SnapshotID != s.SnapshotID {
		t.Errorf("current snapshot %d, want %d", cur.SnapshotID, s.SnapshotID)
	}
}

func TestBuildAppendAssertsTheTable(t *testing.T) {
	meta := appendTable(t, "2")
	pa := tableFiles{}.build(t, meta, appendDataFile(t, meta, "a.parquet", 1))
	recreated := appendTable(t, "2") // same name, new table UUID
	failed := false
	for _, r := range pa.Requirements {
		if r.Validate(recreated) != nil {
			failed = true
		}
	}
	if !failed {
		t.Error("an append built for one table passes the requirements of another")
	}
}

// A change to the schema or the default partition spec alone moves no ref, no
// sequence number and no row id, so only asserting them refuses an append
// whose files were written for the table before it.
func TestBuildAppendAssertsSchemaAndSpec(t *testing.T) {
	meta := appendTable(t, "2")
	pa := tableFiles{}.build(t, meta, appendDataFile(t, meta, "a.parquet", 1))
	evolve := func(updates ...table.Update) table.Metadata {
		b, err := table.MetadataBuilderFromBase(meta, "")
		if err != nil {
			t.Fatal(err)
		}
		for _, u := range updates {
			if err := u.Apply(b); err != nil {
				t.Fatalf("update %s: %v", u.Action(), err)
			}
		}
		next, err := b.Build()
		if err != nil {
			t.Fatal(err)
		}
		return next
	}
	schema := iceberg.NewSchema(1, append(meta.CurrentSchema().Fields(), iceberg.NestedField{ID: 3, Name: "note", Type: iceberg.PrimitiveTypes.String})...)
	spec := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}})
	for name, changed := range map[string]table.Metadata{
		"schema": evolve(table.NewAddSchemaUpdate(schema), table.NewSetCurrentSchemaUpdate(-1)),
		"spec":   evolve(table.NewAddPartitionSpecUpdate(&spec, false), table.NewSetDefaultSpecUpdate(-1)),
	} {
		t.Run(name, func(t *testing.T) {
			var failed []string
			for _, r := range pa.Requirements {
				if r.Validate(changed) != nil {
					failed = append(failed, r.GetType())
				}
			}
			want := map[string]string{"schema": "assert-current-schema-id", "spec": "assert-default-spec-id"}[name]
			if len(failed) != 1 || failed[0] != want {
				t.Fatalf("failed requirements %v, want only %s", failed, want)
			}
		})
	}
}

func TestBuildAppendRowLineage(t *testing.T) {
	meta := appendTable(t, "3")
	store := tableFiles{}
	first := store.build(t, meta, appendDataFile(t, meta, "a.parquet", 3), appendDataFile(t, meta, "b.parquet", 2))
	if s := first.Snapshot; s.FirstRowID == nil || *s.FirstRowID != 0 || s.AddedRows == nil || *s.AddedRows != 5 {
		t.Fatalf("first snapshot row lineage %v + %v, want 0 + 5", s.FirstRowID, s.AddedRows)
	}
	meta = commitAppend(t, meta, first)
	if meta.NextRowID() != 5 {
		t.Fatalf("next-row-id %d, want 5", meta.NextRowID())
	}

	second := store.build(t, meta, appendDataFile(t, meta, "c.parquet", 4))
	if s := second.Snapshot; s.FirstRowID == nil || *s.FirstRowID != 5 || s.AddedRows == nil || *s.AddedRows != 4 {
		t.Fatalf("second snapshot row lineage %v + %v, want 5 + 4", second.Snapshot.FirstRowID, second.Snapshot.AddedRows)
	}
	if first := listedManifests(t, second)[0].FirstRowID(); first == nil || *first != 5 {
		t.Errorf("new manifest first_row_id %v, want 5", first)
	}
	meta = commitAppend(t, meta, second)
	if meta.NextRowID() != 9 {
		t.Errorf("next-row-id %d, want 9", meta.NextRowID())
	}
}

func TestBuildAppendKeepsMainRetention(t *testing.T) {
	meta := appendTable(t, "2")
	store := tableFiles{}
	first := store.build(t, meta, appendDataFile(t, meta, "a.parquet", 1))
	meta = commitAppend(t, meta, first)
	b, err := table.MetadataBuilderFromBase(meta, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := table.NewSetSnapshotRefUpdate(table.MainBranch, first.Snapshot.SnapshotID, table.BranchRef, 0, 3_600_000, 5).Apply(b); err != nil {
		t.Fatal(err)
	}
	if meta, err = b.Build(); err != nil {
		t.Fatal(err)
	}

	second := store.build(t, meta, appendDataFile(t, meta, "b.parquet", 1))
	meta = commitAppend(t, meta, second)
	found := false
	for name, ref := range meta.Refs() {
		if name != table.MainBranch {
			continue
		}
		found = true
		got := fmt.Sprintf("%d %v %v", ref.SnapshotID, deref(ref.MaxSnapshotAgeMs), deref(ref.MinSnapshotsToKeep))
		if want := fmt.Sprintf("%d 3600000 5", second.Snapshot.SnapshotID); got != want {
			t.Errorf("main is %s, want %s", got, want)
		}
	}
	if !found {
		t.Error("the table has no main branch")
	}
}

func deref[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

func TestBuildAppendOneManifestPerSpec(t *testing.T) {
	meta := appendTable(t, "2")
	b, err := table.MetadataBuilderFromBase(meta, "")
	if err != nil {
		t.Fatal(err)
	}
	bySource := iceberg.NewPartitionSpecID(1,
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}})
	if err := b.AddPartitionSpec(&bySource, false); err != nil {
		t.Fatal(err)
	}
	if meta, err = b.Build(); err != nil {
		t.Fatal(err)
	}
	spec := meta.PartitionSpecByID(1)
	if spec == nil {
		t.Fatal("spec 1 was not added")
	}
	partitioned, err := iceberg.NewDataFileBuilder(*spec, iceberg.EntryContentData, appendTestLocation+"/data/region=eu/c.parquet",
		iceberg.ParquetFile, map[int]any{1000: "eu"}, nil, nil, 2, 200)
	if err != nil {
		t.Fatal(err)
	}

	pa := tableFiles{}.build(t, meta, partitioned.Build(), appendDataFile(t, meta, "a.parquet", 1))
	manifests := listedManifests(t, pa)
	if len(manifests) != 2 || manifests[0].PartitionSpecID() != 0 || manifests[1].PartitionSpecID() != 1 {
		t.Fatalf("manifest list %v, want one manifest for spec 0 then one for spec 1", manifests)
	}
	if got := manifestPaths(t, meta, pa, manifests[1]); len(got) != 1 || got[0] != appendTestLocation+"/data/region=eu/c.parquet" {
		t.Errorf("spec 1 manifest adds %v", got)
	}
}

func TestBuildAppendRefusals(t *testing.T) {
	v2 := appendTable(t, "2")
	v1 := appendTable(t, "1")
	deletes, err := iceberg.NewDataFileBuilder(v2.PartitionSpec(), iceberg.EntryContentPosDeletes, appendTestLocation+"/data/d.parquet",
		iceberg.ParquetFile, map[int]any{}, nil, nil, 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	eqDeletes, err := iceberg.NewDataFileBuilder(v2.PartitionSpec(), iceberg.EntryContentEqDeletes, appendTestLocation+"/data/e.parquet",
		iceberg.ParquetFile, map[int]any{}, nil, nil, 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	eqDeletes.EqualityFieldIDs([]int{1})
	unknownSpec := iceberg.NewPartitionSpecID(7)
	foreign, err := iceberg.NewDataFileBuilder(unknownSpec, iceberg.EntryContentData, appendTestLocation+"/data/f.parquet",
		iceberg.ParquetFile, map[int]any{}, nil, nil, 1, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name  string
		meta  table.Metadata
		files []iceberg.DataFile
		want  string
	}{
		{"no metadata", nil, []iceberg.DataFile{appendDataFile(t, v2, "a.parquet", 1)}, "needs table metadata"},
		{"format v1", v1, []iceberg.DataFile{appendDataFile(t, v1, "a.parquet", 1)}, "format v1"},
		{"no files", v2, nil, "at least one data file"},
		{"nil file", v2, []iceberg.DataFile{appendDataFile(t, v2, "a.parquet", 1), nil}, "data file 1 is nil"},
		{"position delete file", v2, []iceberg.DataFile{deletes.Build()}, "not a data file"},
		{"equality delete file", v2, []iceberg.DataFile{eqDeletes.Build()}, "not a data file"},
		{"unknown spec", v2, []iceberg.DataFile{foreign.Build()}, "partition spec 7"},
	} {
		if _, err := BuildAppend(tc.meta, nil, tc.files); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error %v, want one containing %q", tc.name, err, tc.want)
		}
	}
}

// The parent's manifests come from its own manifest list: without a way to
// read it, or when it cannot be read, nothing is built, rather than a snapshot
// that drops every file the table holds.
func TestBuildAppendReadsTheParentManifestList(t *testing.T) {
	meta := appendTable(t, "2")
	store := tableFiles{}
	meta = commitAppend(t, meta, store.build(t, meta, appendDataFile(t, meta, "a.parquet", 3)))

	files := []iceberg.DataFile{appendDataFile(t, meta, "b.parquet", 1)}
	if _, err := BuildAppend(meta, nil, files); err == nil || !strings.Contains(err.Error(), "nothing was given to read them") {
		t.Errorf("no reader: error %v, want it refused", err)
	}
	if _, err := BuildAppend(meta, tableFiles{}.read, files); err == nil || !strings.Contains(err.Error(), "read manifest list") {
		t.Errorf("missing manifest list: error %v, want it refused", err)
	}
}

// On a v3 table the manifest list numbers the rows of each new manifest from
// the snapshot's first-row-id, one spec after another, and a reader gives
// every data file the first row id it inherits.
func TestBuildAppendRowLineageAcrossSpecs(t *testing.T) {
	meta := appendTable(t, "3")
	b, err := table.MetadataBuilderFromBase(meta, "")
	if err != nil {
		t.Fatal(err)
	}
	byRegion := iceberg.NewPartitionSpecID(1, iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "region", Transform: iceberg.IdentityTransform{}})
	if err := b.AddPartitionSpec(&byRegion, false); err != nil {
		t.Fatal(err)
	}
	if meta, err = b.Build(); err != nil {
		t.Fatal(err)
	}
	partitioned, err := iceberg.NewDataFileBuilder(*meta.PartitionSpecByID(1), iceberg.EntryContentData, appendTestLocation+"/data/region=eu/c.parquet",
		iceberg.ParquetFile, map[int]any{1000: "eu"}, nil, nil, 4, 400)
	if err != nil {
		t.Fatal(err)
	}
	store := tableFiles{}
	pa := store.build(t, meta, appendDataFile(t, meta, "a.parquet", 3), partitioned.Build(), appendDataFile(t, meta, "b.parquet", 2))
	if s := pa.Snapshot; s.FirstRowID == nil || *s.FirstRowID != 0 || s.AddedRows == nil || *s.AddedRows != 9 {
		t.Fatalf("snapshot row lineage %v + %v, want 0 + 9", s.FirstRowID, s.AddedRows)
	}

	specs := map[int]iceberg.PartitionSpec{}
	for _, spec := range meta.PartitionSpecs() {
		specs[spec.ID()] = spec
	}
	want := map[string]int64{"a.parquet": 0, "b.parquet": 3, "c.parquet": 5}
	for _, mf := range listedManifests(t, pa) {
		entries, err := ReadManifest(mf, store[mf.FilePath()], true, specs, meta.CurrentSchema())
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			name := e.DataFile().FilePath()[strings.LastIndex(e.DataFile().FilePath(), "/")+1:]
			if got := e.DataFile().FirstRowID(); got == nil || *got != want[name] {
				t.Errorf("%s first row id %v, want %d", name, got, want[name])
			}
		}
	}
	if meta = commitAppend(t, meta, pa); meta.NextRowID() != 9 {
		t.Errorf("next-row-id %d, want 9", meta.NextRowID())
	}
}

// A parent whose manifests include deletes keeps them in the new manifest
// list, and its delete totals carry on into the new summary.
func TestBuildAppendKeepsTheParentsDeletes(t *testing.T) {
	meta := appendTable(t, "2")
	spec, schema := meta.PartitionSpec(), meta.CurrentSchema()
	parentID, seq := int64(5), int64(1)
	store := tableFiles{}

	var dataBuf bytes.Buffer
	dataManifest, err := iceberg.WriteManifest(appendTestLocation+"/metadata/parent-m0.avro", &dataBuf, 2, spec, schema, parentID,
		[]iceberg.ManifestEntry{iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &parentID, nil, nil, appendDataFile(t, meta, "a.parquet", 5))})
	if err != nil {
		t.Fatal(err)
	}
	store[dataManifest.FilePath()] = dataBuf.Bytes()
	deleteFile, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentPosDeletes, appendTestLocation+"/data/d.parquet", iceberg.ParquetFile, map[int]any{}, nil, nil, 2, 100)
	if err != nil {
		t.Fatal(err)
	}
	var deleteBuf bytes.Buffer
	w, err := iceberg.NewManifestWriter(2, &deleteBuf, spec, schema, parentID, iceberg.WithManifestWriterContent(iceberg.ManifestContentDeletes))
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Add(iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &parentID, nil, nil, deleteFile.Build())); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	deleteManifest, err := w.ToManifestFile(appendTestLocation+"/metadata/parent-m1.avro", int64(deleteBuf.Len()))
	if err != nil {
		t.Fatal(err)
	}
	store[deleteManifest.FilePath()] = deleteBuf.Bytes()

	var listBuf bytes.Buffer
	if _, err := WriteManifestList(2, &listBuf, parentID, nil, &seq, 0, []iceberg.ManifestFile{dataManifest, deleteManifest}); err != nil {
		t.Fatal(err)
	}
	listPath := appendTestLocation + "/metadata/snap-5-1-parent.avro"
	store[listPath] = listBuf.Bytes()
	var parentSummary SnapshotSummary
	parentSummary.AddFile(appendDataFile(t, meta, "a.parquet", 5))
	parentSummary.AddFile(deleteFile.Build())
	b, err := table.MetadataBuilderFromBase(meta, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.AddSnapshot(&table.Snapshot{SnapshotID: parentID, SequenceNumber: seq, TimestampMs: time.Now().UnixMilli(), ManifestList: listPath,
		Summary: parentSummary.Build(table.OpAppend, nil, nil), SchemaID: &schema.ID}); err != nil {
		t.Fatal(err)
	}
	if err := b.SetSnapshotRef(table.MainBranch, parentID, table.BranchRef); err != nil {
		t.Fatal(err)
	}
	if meta, err = b.Build(); err != nil {
		t.Fatal(err)
	}

	pa := store.build(t, meta, appendDataFile(t, meta, "b.parquet", 4))
	manifests := listedManifests(t, pa)
	if len(manifests) != 3 || manifests[1].FilePath() != dataManifest.FilePath() || manifests[2].FilePath() != deleteManifest.FilePath() {
		t.Fatalf("manifest list %v, want the new manifest then the parent's data and delete manifests", manifests)
	}
	want := "total-data-files=2 total-records=9 total-delete-files=1 total-position-deletes=2"
	if got := summaryOf(pa, "total-data-files", "total-records", "total-delete-files", "total-position-deletes"); got != want {
		t.Errorf("summary %s, want %s", got, want)
	}
	commitAppend(t, meta, pa)
}

// A gateway whose clock runs behind the table's last commit still builds a
// snapshot the catalog takes, one millisecond after that commit.
func TestBuildAppendClockBehindTheTable(t *testing.T) {
	meta := appendTable(t, "2")
	store := tableFiles{}
	first := store.build(t, meta, appendDataFile(t, meta, "a.parquet", 1))
	first.Snapshot.TimestampMs = time.Now().Add(10 * time.Minute).UnixMilli() // committed by a writer whose clock runs ahead
	meta = commitAppend(t, meta, first)

	second := store.build(t, meta, appendDataFile(t, meta, "b.parquet", 1))
	if second.Snapshot.TimestampMs != meta.LastUpdatedMillis()+1 {
		t.Errorf("snapshot timestamp %d, want %d", second.Snapshot.TimestampMs, meta.LastUpdatedMillis()+1)
	}
	commitAppend(t, meta, second)
}

// After a v2 table is upgraded to v3, the first append's manifest list gives
// row ids to the manifests the table already had as well as its own, and the
// table's next-row-id covers them all.
func TestBuildAppendAfterUpgradeToV3(t *testing.T) {
	meta := appendTable(t, "2")
	store := tableFiles{}
	meta = commitAppend(t, meta, store.build(t, meta, appendDataFile(t, meta, "a.parquet", 3), appendDataFile(t, meta, "b.parquet", 2)))
	b, err := table.MetadataBuilderFromBase(meta, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := b.SetFormatVersion(3); err != nil {
		t.Fatal(err)
	}
	if meta, err = b.Build(); err != nil {
		t.Fatal(err)
	}

	pa := store.build(t, meta, appendDataFile(t, meta, "c.parquet", 4))
	if s := pa.Snapshot; s.FirstRowID == nil || *s.FirstRowID != 0 || s.AddedRows == nil || *s.AddedRows != 9 {
		t.Fatalf("snapshot row lineage %v + %v, want 0 + 9", s.FirstRowID, s.AddedRows)
	}
	for _, mf := range listedManifests(t, pa) {
		if mf.FirstRowID() == nil {
			t.Errorf("manifest %s has no first_row_id", mf.FilePath())
		}
	}
	if meta = commitAppend(t, meta, pa); meta.NextRowID() != 9 {
		t.Errorf("next-row-id %d, want 9", meta.NextRowID())
	}
}

// The requirements and updates survive the JSON of a REST commit: decoded the
// way the catalog decodes a request, they still validate and land the same
// snapshot, row lineage included.
func TestBuildAppendCommitSurvivesJSON(t *testing.T) {
	meta := appendTable(t, "3")
	store := tableFiles{}
	meta = commitAppend(t, meta, store.build(t, meta, appendDataFile(t, meta, "a.parquet", 3)))
	pa := store.build(t, meta, appendDataFile(t, meta, "b.parquet", 2))

	body, err := json.Marshal(struct {
		Requirements table.Requirements `json:"requirements"`
		Updates      table.Updates      `json:"updates"`
	}{pa.Requirements, pa.Updates})
	if err != nil {
		t.Fatal(err)
	}
	var decoded struct {
		Requirements table.Requirements `json:"requirements"`
		Updates      table.Updates      `json:"updates"`
	}
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	next := commitAppend(t, meta, &PendingAppend{Requirements: decoded.Requirements, Updates: decoded.Updates})
	cur := next.CurrentSnapshot()
	if cur == nil || cur.SnapshotID != pa.Snapshot.SnapshotID || cur.FirstRowID == nil || *cur.FirstRowID != 3 || next.NextRowID() != 5 {
		t.Fatalf("current snapshot %+v with next-row-id %d, want %d at first-row-id 3 and next-row-id 5", cur, next.NextRowID(), pa.Snapshot.SnapshotID)
	}
}
