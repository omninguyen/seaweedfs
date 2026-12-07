package putrows

import (
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// The records Read returns are what s3tables.WriteDataFile takes: the table's
// columns of every type PutRows writes, nested ones included, and partition
// values of the Go types the manifest writer encodes.
func TestBatchesWriteDataFiles(t *testing.T) {
	schema := schemaOf(t, `
		{"id":1,"name":"id","type":"long","required":true},
		{"id":2,"name":"at","type":"timestamptz","required":true},
		{"id":3,"name":"ok","type":"boolean","required":false},
		{"id":4,"name":"n","type":"int","required":false,"write-default":3},
		{"id":5,"name":"f","type":"float","required":false},
		{"id":6,"name":"x","type":"double","required":false},
		{"id":7,"name":"amount","type":"decimal(9, 2)","required":false},
		{"id":8,"name":"big","type":"decimal(38, 0)","required":false},
		{"id":9,"name":"day","type":"date","required":false},
		{"id":10,"name":"clock","type":"time","required":false},
		{"id":11,"name":"local","type":"timestamp","required":false},
		{"id":12,"name":"name","type":"string","required":false},
		{"id":13,"name":"ref","type":"uuid","required":false},
		{"id":14,"name":"blob","type":"binary","required":false},
		{"id":15,"name":"hash","type":"fixed[4]","required":false},
		{"id":16,"name":"loc","type":{"type":"struct","fields":[
			{"id":17,"name":"country","type":"string","required":true},
			{"id":18,"name":"tags","type":{"type":"list","element-id":19,"element":"string","element-required":false},"required":false}
		]},"required":false},
		{"id":20,"name":"attrs","type":{"type":"map","key-id":21,"key":"string","value-id":22,"value":"long","value-required":false},"required":false}`)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "at_day", Transform: iceberg.DayTransform{}},
		iceberg.PartitionField{SourceIDs: []int{17}, FieldID: 1001, Name: "country", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{12}, FieldID: 1002, Name: "name_trunc", Transform: iceberg.TruncateTransform{Width: 2}},
		iceberg.PartitionField{SourceIDs: []int{13}, FieldID: 1003, Name: "ref_bucket", Transform: iceberg.BucketTransform{NumBuckets: 8}},
	)
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://warehouse/sales/orders", iceberg.Properties{"format-version": "3"}) // write-defaults need v3
	if err != nil {
		t.Fatalf("metadata: %v", err)
	}
	v, err := NewValidator(meta.CurrentSchema(), meta.PartitionSpec())
	if err != nil {
		t.Fatalf("validator: %v", err)
	}

	batches, err := read(t, v, strings.Join([]string{
		`{"id":1,"at":"2024-01-02T10:00:00Z","ok":true,"f":"NaN","x":1.5,"amount":"12.30","big":"12345678901234567890123456789012345678","day":"2024-01-02","clock":"10:00:00.5","local":"2024-01-02T10:00:00","name":"alpha","ref":"f79c3e09-677c-4bbd-a479-3f349cb785e7","blob":"AQID","hash":"AQIDBA==","loc":{"country":"VN","tags":["a",null]},"attrs":{"k":1,"v":null}}`,
		`{"id":2,"at":"2024-01-02T11:00:00+07:00","loc":{"country":"VN"},"name":"alps","ref":"f79c3e09-677c-4bbd-a479-3f349cb785e7"}`,
		`{"id":3,"at":"2024-01-03T00:00:00Z","loc":null,"n":null}`,
	}, "\n"), Limits{})
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(batches) != 2 {
		t.Fatalf("%d batches, want 2", len(batches))
	}
	for i, want := range []struct {
		rows int64
		dir  string
	}{
		{2, "/data/at_day=2024-01-02/country=VN/name_trunc=al/ref_bucket="},
		{1, "/data/at_day=2024-01-03/country=null/name_trunc=null/ref_bucket=null/"},
	} {
		file, err := s3tables.WriteDataFile(meta, batches[i].Partition, batches[i].Record)
		if err != nil {
			t.Fatalf("batch %d: write data file: %v", i, err)
		}
		if !strings.Contains(file.Path, want.dir) {
			t.Errorf("batch %d at %s, want it under %s", i, file.Path, want.dir)
		}
		if file.File.Count() != want.rows {
			t.Errorf("batch %d has %d rows, want %d", i, file.File.Count(), want.rows)
		}
	}
	if got := batches[1].Record.Column(3).String(); got != "[(null)]" {
		t.Errorf("n is %s in the row that sets it to null, want null rather than the default", got)
	}
	if got := batches[0].Record.Column(3).String(); got != "[3 3]" {
		t.Errorf("n is %s in the rows that leave it out, want the default 3", got)
	}
}

// A validator holds no state between payloads.
func TestValidatorIsReusable(t *testing.T) {
	v := validatorOf(t, eventColumns, eventPartition...)
	for range 2 {
		batches, err := read(t, v, `{"id":1,"loc":{"country":"VN"}}`, Limits{})
		if err != nil || len(batches) != 1 || batches[0].Record.NumRows() != 1 {
			t.Fatalf("read: %v, %v", batches, err)
		}
	}
	if _, err := read(t, v, `{"id":"x"}`, Limits{}); err == nil {
		t.Fatal("a refused payload read")
	}
	batches, err := v.Read(strings.NewReader(`{"id":1}`), nil, Limits{})
	if err != nil {
		t.Fatalf("read with the default allocator: %v", err)
	}
	for _, b := range batches {
		b.Record.Release()
	}
}
