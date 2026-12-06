package s3tables

import (
	"bytes"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
)

// The v3 manifest list assigns first_row_id to manifests that have
// none, starting at the snapshot's first-row-id, and reports the range
// it assigned as the snapshot's added-rows.
func TestWriteManifestListV3RowIDs(t *testing.T) {
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Type: iceberg.PrimitiveTypes.Int64, Name: "id", Required: true},
		iceberg.NestedField{ID: 2, Type: iceberg.PrimitiveTypes.String, Name: "name", Required: false},
	)
	spec := *iceberg.UnpartitionedSpec
	snapID := int64(12)
	dataSeq := int64(3)

	dfb, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, "data/a.parquet", iceberg.ParquetFile,
		map[int]any{}, nil, nil, 4, 1024)
	if err != nil {
		t.Fatalf("build data file: %v", err)
	}
	entry := iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapID, &dataSeq, nil, dfb.Build())
	var manifestBuf bytes.Buffer
	mf, err := iceberg.WriteManifest("metadata/m0.avro", &manifestBuf, 3, spec, schema, snapID,
		[]iceberg.ManifestEntry{entry})
	if err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	var listBuf bytes.Buffer
	parent := int64(10)
	seqNum := int64(3)
	addedRows, err := WriteManifestList(3, &listBuf, snapID, &parent, &seqNum, 500, []iceberg.ManifestFile{mf})
	if err != nil {
		t.Fatalf("WriteManifestList: %v", err)
	}
	if addedRows == nil || *addedRows != 4 {
		t.Fatalf("addedRows = %v, want 4", addedRows)
	}

	readBack, err := iceberg.ReadManifestList(&listBuf)
	if err != nil {
		t.Fatalf("read manifest list: %v", err)
	}
	if len(readBack) != 1 || readBack[0].FirstRowID() == nil || *readBack[0].FirstRowID() != 500 {
		t.Fatalf("manifest first_row_id = %v, want 500", readBack)
	}
}

func TestWriteManifestListRefusesUnknownVersions(t *testing.T) {
	seq := int64(1)
	for _, version := range []int{0, 4} {
		var buf bytes.Buffer
		if _, err := WriteManifestList(version, &buf, 1, nil, &seq, 0, nil); err == nil || !strings.Contains(err.Error(), "not supported") {
			t.Errorf("version %d: error %v, want it refused", version, err)
		}
	}
}
