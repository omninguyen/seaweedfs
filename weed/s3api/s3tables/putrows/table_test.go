package putrows

import (
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
)

func TestCheckTable(t *testing.T) {
	if topicProperty != topictable.TopicProperty {
		t.Fatalf("topicProperty %q is not topictable.TopicProperty %q", topicProperty, topictable.TopicProperty)
	}
	schema := iceberg.NewSchema(0, iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true})
	for name, tc := range map[string]struct {
		props  iceberg.Properties
		reason string
	}{
		"v2":             {iceberg.Properties{"format-version": "2"}, ""},
		"v3":             {iceberg.Properties{"format-version": "3"}, ""},
		"v1":             {iceberg.Properties{"format-version": "1"}, "format v1"},
		"encrypted":      {iceberg.Properties{"format-version": "2", "encryption.key-id": "k"}, "encryption"},
		"a topic's copy": {iceberg.Properties{"format-version": "2", "seaweedfs.mq.topic": "/topics/ns/t"}, "topic /topics/ns/t"},
	} {
		t.Run(name, func(t *testing.T) {
			meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://warehouse/sales/t", tc.props)
			if err != nil {
				t.Fatalf("metadata: %v", err)
			}
			err = CheckTable(meta)
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("check: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("error %v, want one about %q", err, tc.reason)
			}
		})
	}
	if err := CheckTable(nil); err == nil {
		t.Fatal("no metadata passed")
	}
}
