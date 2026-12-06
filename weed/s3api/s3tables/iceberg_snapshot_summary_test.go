package s3tables

import (
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func TestSummaryCarriesOnlyNamedProperties(t *testing.T) {
	parent := &table.Snapshot{Summary: &table.Summary{Operation: table.OpAppend,
		Properties: iceberg.Properties{"kept": "1", "dropped": "2"}}}

	got := SnapshotSummary{}.Build(table.OpReplace, parent, nil, "kept").Properties
	if got["kept"] != "1" {
		t.Fatalf("a carried property was dropped: %v", got)
	}
	if _, ok := got["dropped"]; ok {
		t.Fatalf("a property not named in carry rode along: %v", got)
	}

	got = SnapshotSummary{}.Build(table.OpAppend, parent, map[string]string{"kept": "3"}, "kept").Properties
	if got["kept"] != "3" {
		t.Fatalf("the operation's own value was replaced by its parent's: %v", got)
	}
}

func TestFirstSnapshotStartsTotalsAtZero(t *testing.T) {
	var s SnapshotSummary
	s.addedDataFiles, s.addedRecords, s.addedFilesSize = 2, 10, 300
	got := s.Build(table.OpAppend, nil, nil).Properties
	if got[summaryTotalDataFiles] != "2" || got[summaryTotalRecords] != "10" || got[summaryTotalFilesSize] != "300" || got[summaryTotalDeleteFiles] != "0" {
		t.Fatalf("first snapshot totals %v", got)
	}
}
