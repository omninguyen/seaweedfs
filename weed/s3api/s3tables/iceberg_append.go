package s3tables

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
)

// PendingAppend is a snapshot that appends data files to the main branch of a
// table, built on one version of the table's metadata and not yet stored or
// committed: the metadata files to save first, then the requirements and
// updates of the commit that adds the snapshot.
type PendingAppend struct {
	Snapshot     *table.Snapshot
	Files        []PendingMetadataFile // the new manifests, then the manifest list
	Requirements table.Requirements
	Updates      table.Updates
}

// PendingMetadataFile is a manifest or manifest list to save at Path before
// the commit that references it.
type PendingMetadataFile struct {
	Path string
	Data []byte
}

// BuildAppend builds the snapshot that appends files to the main branch of the
// table meta describes. readFile reads a file of the table by the location its
// metadata records: BuildAppend reads the manifest list of main's current
// snapshot with it, so the new manifest list keeps every manifest the table
// holds, after the manifests of files, one per partition spec.
//
// The commit asserts the table's UUID, that main still points at the parent
// snapshot, and the current schema and default partition spec the files were
// written for, so a commit that moves main in between, from Spark or another
// PutRows, fails it, as does one that only changes the schema or the spec. A commit to another branch or a format upgrade leaves main
// alone but moves the table's sequence number or row ids, and the catalog
// refuses the snapshot as stale. Either way the caller builds again on the new
// metadata. The snapshot carries a full summary, and on a v3 table the row
// lineage that starts at the table's next-row-id.
func BuildAppend(meta table.Metadata, readFile func(location string) ([]byte, error), files []iceberg.DataFile) (*PendingAppend, error) {
	if meta == nil {
		return nil, errors.New("an append needs table metadata")
	}
	version := meta.Version()
	if version < 2 {
		return nil, fmt.Errorf("%w: appending to a format v%d table is not supported", ErrUnsupportedTable, version)
	}
	location := strings.TrimRight(meta.Location(), "/")
	if location == "" {
		return nil, errors.New("the table has no location")
	}
	if len(files) == 0 {
		return nil, errors.New("an append needs at least one data file")
	}
	schema := meta.CurrentSchema()
	if schema == nil {
		return nil, errors.New("the table has no current schema")
	}
	bySpec := map[int][]iceberg.DataFile{}
	var summary SnapshotSummary
	for i, f := range files {
		if f == nil {
			return nil, fmt.Errorf("data file %d is nil", i)
		}
		if f.ContentType() != iceberg.EntryContentData {
			return nil, fmt.Errorf("%s is not a data file", f.FilePath())
		}
		id := int(f.SpecID())
		if meta.PartitionSpecByID(id) == nil {
			return nil, fmt.Errorf("%s has partition spec %d, which the table does not have", f.FilePath(), id)
		}
		bySpec[id] = append(bySpec[id], f)
		summary.AddFile(f)
	}

	parent := meta.SnapshotByName(table.MainBranch)
	var parentID *int64
	var parentManifests []iceberg.ManifestFile
	if parent != nil {
		id := parent.SnapshotID
		parentID = &id
		var err error
		if parentManifests, err = snapshotManifests(parent, readFile); err != nil {
			return nil, err
		}
	}
	snapshotID := newSnapshotID(meta)
	sequenceNumber := meta.LastSequenceNumber() + 1
	commitID := uuid.NewString()
	metadataDir := location + "/metadata/"

	var pending []PendingMetadataFile
	var manifests []iceberg.ManifestFile
	specIDs := make([]int, 0, len(bySpec))
	for id := range bySpec {
		specIDs = append(specIDs, id)
	}
	slices.Sort(specIDs)
	for i, id := range specIDs {
		entries := make([]iceberg.ManifestEntry, 0, len(bySpec[id]))
		for _, f := range bySpec[id] {
			entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, f))
		}
		manifestPath := fmt.Sprintf("%s%s-m%d.avro", metadataDir, commitID, i)
		var buf bytes.Buffer
		manifest, err := iceberg.WriteManifest(manifestPath, &buf, version, *meta.PartitionSpecByID(id), schema, snapshotID, entries)
		if err != nil {
			return nil, fmt.Errorf("write manifest: %w", err)
		}
		pending = append(pending, PendingMetadataFile{Path: manifestPath, Data: buf.Bytes()})
		manifests = append(manifests, manifest)
	}
	manifests = append(manifests, parentManifests...)

	firstRowID := RowLineageFirstRowID(meta)
	listPath := fmt.Sprintf("%ssnap-%d-1-%s.avro", metadataDir, snapshotID, commitID)
	var buf bytes.Buffer
	addedRows, err := WriteManifestList(version, &buf, snapshotID, parentID, &sequenceNumber, firstRowID, manifests)
	if err != nil {
		return nil, fmt.Errorf("write manifest list: %w", err)
	}
	pending = append(pending, PendingMetadataFile{Path: listPath, Data: buf.Bytes()})

	schemaID := schema.ID
	snapshot := &table.Snapshot{
		SnapshotID:       snapshotID,
		ParentSnapshotID: parentID,
		SequenceNumber:   sequenceNumber,
		// a writer whose clock runs behind the table's last commit still lands
		// after it, in a millisecond of its own so time travel tells them apart
		TimestampMs:  max(time.Now().UnixMilli(), meta.LastUpdatedMillis()+1),
		ManifestList: listPath,
		Summary:      summary.Build(table.OpAppend, parent, nil),
		SchemaID:     &schemaID,
	}
	SetRowLineage(snapshot, version, firstRowID, addedRows)

	return &PendingAppend{
		Snapshot: snapshot,
		Files:    pending,
		Requirements: table.Requirements{
			table.AssertTableUUID(meta.TableUUID()),
			table.AssertRefSnapshotID(table.MainBranch, parentID),
			table.AssertCurrentSchemaID(schema.ID),
			table.AssertDefaultSpecID(meta.DefaultPartitionSpec()),
		},
		Updates: table.Updates{
			table.NewAddSnapshotUpdate(snapshot),
			mainBranchUpdate(meta, snapshotID),
		},
	}, nil
}

// mainBranchUpdate points main at snapshotID. Setting a ref replaces it whole,
// so the retention an engine configured on main is set again with it.
func mainBranchUpdate(meta table.Metadata, snapshotID int64) table.Update {
	var maxRefAgeMs, maxSnapshotAgeMs int64
	var minSnapshotsToKeep int
	for name, ref := range meta.Refs() {
		if name != table.MainBranch {
			continue
		}
		if ref.MaxRefAgeMs != nil {
			maxRefAgeMs = *ref.MaxRefAgeMs
		}
		if ref.MaxSnapshotAgeMs != nil {
			maxSnapshotAgeMs = *ref.MaxSnapshotAgeMs
		}
		if ref.MinSnapshotsToKeep != nil {
			minSnapshotsToKeep = *ref.MinSnapshotsToKeep
		}
		break
	}
	return table.NewSetSnapshotRefUpdate(table.MainBranch, snapshotID, table.BranchRef, maxRefAgeMs, maxSnapshotAgeMs, minSnapshotsToKeep)
}

// snapshotManifests reads the manifests of snapshot from its manifest list.
func snapshotManifests(snapshot *table.Snapshot, readFile func(location string) ([]byte, error)) ([]iceberg.ManifestFile, error) {
	if snapshot.ManifestList == "" {
		return nil, fmt.Errorf("snapshot %d has no manifest list", snapshot.SnapshotID)
	}
	if readFile == nil {
		return nil, fmt.Errorf("snapshot %d has manifests and nothing was given to read them", snapshot.SnapshotID)
	}
	data, err := readFile(snapshot.ManifestList)
	if err != nil {
		return nil, fmt.Errorf("read manifest list of snapshot %d: %w", snapshot.SnapshotID, err)
	}
	manifests, err := ReadManifestList(data)
	if err != nil {
		return nil, fmt.Errorf("parse manifest list of snapshot %d: %w", snapshot.SnapshotID, err)
	}
	return manifests, nil
}

// newSnapshotID picks a positive snapshot id the table does not hold yet.
func newSnapshotID(meta table.Metadata) int64 {
	for {
		if id := rand.Int64(); id > 0 && meta.SnapshotByID(id) == nil {
			return id
		}
	}
}
