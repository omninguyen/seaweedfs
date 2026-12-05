package iceberg

import (
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// buildSummary renders the summary of a snapshot replacing parent. A topic
// table's offset map rides along unless the operation sets its own: a rewrite
// keeps the rows, so the offsets the table holds stay the same.
func buildSummary(s s3tables.SnapshotSummary, operation table.Operation, parent *table.Snapshot, labels map[string]string) *table.Summary {
	return s.Build(operation, parent, labels, topictable.OffsetsProperty)
}
