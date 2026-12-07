package putrows

import (
	"bytes"
	"context"
	"fmt"
	"math/rand/v2"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	icebergtypes "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
)

// A payload shape of the memory benchmark: the table's columns and spec, and
// row i of the payload.
type memoryShape struct {
	name    string
	columns string
	spec    []icebergtypes.PartitionField
	row     func(r *rand.Rand, i int) string
}

func randomText(r *rand.Rand, n int) string {
	const letters = "abcdefghijklmnopqrstuvwxyz0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = letters[r.IntN(len(letters))]
	}
	return string(b)
}

var memoryShapes = []memoryShape{
	{
		name:    "one long",
		columns: `{"id":1,"name":"id","type":"long","required":true}`,
		row:     func(r *rand.Rand, i int) string { return fmt.Sprintf(`{"id":%d}`, r.Int64()) },
	},
	{
		name: "five columns",
		columns: `{"id":1,"name":"order_id","type":"long","required":true},
			{"id":2,"name":"customer","type":"string","required":false},
			{"id":3,"name":"amount","type":"decimal(10, 2)","required":false},
			{"id":4,"name":"ts","type":"timestamptz","required":false},
			{"id":5,"name":"status","type":"string","required":false}`,
		row: func(r *rand.Rand, i int) string {
			return fmt.Sprintf(`{"order_id":%d,"customer":"%s","amount":%d.%02d,"ts":"2026-01-%02dT%02d:%02d:%02dZ","status":"%s"}`,
				i, randomText(r, 12), r.IntN(100000), r.IntN(100), 1+r.IntN(28), r.IntN(24), r.IntN(60), r.IntN(60),
				[]string{"placed", "paid", "shipped", "delivered"}[r.IntN(4)])
		},
	},
	{
		name: "long strings",
		columns: `{"id":1,"name":"id","type":"long","required":true},
			{"id":2,"name":"note","type":"string","required":false}`,
		row: func(r *rand.Rand, i int) string { return fmt.Sprintf(`{"id":%d,"note":"%s"}`, i, randomText(r, 1024)) },
	},
	{
		name:    "wide",
		columns: wideColumns(),
		row: func(r *rand.Rand, i int) string {
			var b strings.Builder
			b.WriteString(`{`)
			for c := 0; c < 30; c++ {
				if c > 0 {
					b.WriteString(",")
				}
				switch c % 5 {
				case 0:
					fmt.Fprintf(&b, `"c%d":%d`, c, r.Int64())
				case 1:
					fmt.Fprintf(&b, `"c%d":%g`, c, r.Float64())
				case 2:
					fmt.Fprintf(&b, `"c%d":"%s"`, c, randomText(r, 8))
				case 3:
					fmt.Fprintf(&b, `"c%d":%t`, c, r.IntN(2) == 0)
				case 4:
					fmt.Fprintf(&b, `"c%d":"2026-01-%02d"`, c, 1+r.IntN(28))
				}
			}
			b.WriteString(`}`)
			return b.String()
		},
	},
	{
		name: "nested",
		columns: `{"id":1,"name":"id","type":"long","required":true},
			{"id":2,"name":"user","type":{"type":"struct","fields":[
				{"id":3,"name":"name","type":"string","required":false},
				{"id":4,"name":"age","type":"int","required":false}]},"required":false},
			{"id":5,"name":"tags","type":{"type":"list","element-id":6,"element":"string","element-required":false},"required":false},
			{"id":7,"name":"attrs","type":{"type":"map","key-id":8,"key":"string","value-id":9,"value":"long","value-required":false},"required":false}`,
		row: func(r *rand.Rand, i int) string {
			return fmt.Sprintf(`{"id":%d,"user":{"name":"%s","age":%d},"tags":["%s","%s","%s"],"attrs":{"a":%d,"b":%d}}`,
				i, randomText(r, 10), r.IntN(100), randomText(r, 6), randomText(r, 6), randomText(r, 6), r.Int64(), r.Int64())
		},
	},
	{
		name: "five columns, 1000 partitions",
		columns: `{"id":1,"name":"order_id","type":"long","required":true},
			{"id":2,"name":"customer","type":"string","required":false},
			{"id":3,"name":"amount","type":"decimal(10, 2)","required":false},
			{"id":4,"name":"ts","type":"timestamptz","required":false},
			{"id":5,"name":"status","type":"string","required":false}`,
		spec: []icebergtypes.PartitionField{{SourceIDs: []int{1}, FieldID: 1000, Name: "order_bucket", Transform: icebergtypes.BucketTransform{NumBuckets: 1000}}},
		row: func(r *rand.Rand, i int) string {
			return fmt.Sprintf(`{"order_id":%d,"customer":"%s","amount":%d.%02d,"ts":"2026-01-%02dT10:00:00Z","status":"paid"}`,
				i, randomText(r, 12), r.IntN(100000), r.IntN(100), 1+r.IntN(28))
		},
	},
}

func wideColumns() string {
	types := []string{"long", "double", "string", "boolean", "date"}
	var cols []string
	for c := 0; c < 30; c++ {
		cols = append(cols, fmt.Sprintf(`{"id":%d,"name":"c%d","type":"%s","required":false}`, c+1, c, types[c%5]))
	}
	return strings.Join(cols, ",")
}

// payloadOf is rows of shape up to size bytes.
func payloadOf(shape memoryShape, size int) string {
	r := rand.New(rand.NewPCG(1, 2))
	var b strings.Builder
	b.Grow(size + 4096)
	for i := 0; b.Len() < size; i++ {
		b.WriteString(shape.row(r, i))
		b.WriteByte('\n')
	}
	return b.String()
}

// heapSampler records the most heap the process holds while it runs: the
// bytes of live objects and of dead ones the collector has not yet freed.
type heapSampler struct {
	stop chan struct{}
	done sync.WaitGroup
	peak uint64
}

const heapObjects = "/memory/classes/heap/objects:bytes"

func heapNow() uint64 {
	s := []metrics.Sample{{Name: heapObjects}}
	metrics.Read(s)
	return s[0].Value.Uint64()
}

func startHeapSampler() *heapSampler {
	h := &heapSampler{stop: make(chan struct{})}
	h.done.Add(1)
	go func() {
		defer h.done.Done()
		ticker := time.NewTicker(500 * time.Microsecond)
		defer ticker.Stop()
		for {
			h.peak = max(h.peak, heapNow())
			select {
			case <-h.stop:
				return
			case <-ticker.C:
			}
		}
	}()
	return h
}

func (h *heapSampler) Stop() uint64 {
	close(h.stop)
	h.done.Wait()
	return max(h.peak, heapNow())
}

// discardFiles stores nothing: the benchmark measures what a request holds,
// not what the filer keeps.
type discardFiles struct{}

func (discardFiles) Read(context.Context, string) ([]byte, error) {
	return nil, fmt.Errorf("no file to read")
}
func (discardFiles) Create(context.Context, string, []byte) error { return nil }
func (discardFiles) Delete(context.Context, string) error         { return nil }

// acceptingCatalog accepts every commit.
type acceptingCatalog struct{ meta table.Metadata }

func (c acceptingCatalog) LoadTable(context.Context, string, []string, string) (string, table.Metadata, error) {
	return "", c.meta, nil
}

func (c acceptingCatalog) CommitTable(context.Context, string, []string, string, *iceberg.TableCommit) (*iceberg.CommitTableResponse, error) {
	return &iceberg.CommitTableResponse{MetadataLocation: "s3://warehouse/t/metadata/v2.metadata.json"}, nil
}

// BenchmarkPutRowsMemory measures the heap a payload takes from its rows to
// its commit: the Arrow records Read builds, then each Parquet data file and
// its statistics, and the snapshot. It reports the peak over the heap before
// the payload, in bytes per byte of payload. Under gc=1 the collector runs
// almost continuously, so the peak is what the request holds live
// (peak/payload there is what the gateway charges a PutRows request against
// its in-flight budget, as an upload is charged the buffers it holds); under
// gc=100, the default, it adds the garbage the collector lets accumulate.
// The avro runs send the same rows as an Avro file with codec null, whose
// size is then the data decoded from it, the measure of the charge. Run it
// with
//
//	go test -run '^$' -bench PutRowsMemory -benchtime 2x ./weed/s3api/s3tables/putrows/
func BenchmarkPutRowsMemory(b *testing.B) {
	for _, format := range []string{"json", "avro"} {
		for _, gc := range []int{1, 100} {
			for _, size := range []int{8 << 20, 48 << 20} {
				for _, shape := range memoryShapes {
					b.Run(fmt.Sprintf("%s/gc=%d/%s/%dMiB", format, gc, shape.name, size>>20), func(b *testing.B) {
						defer debug.SetGCPercent(debug.SetGCPercent(gc))
						benchmarkPutRowsMemory(b, shape, size, format == "avro")
					})
				}
			}
		}
	}
}

func benchmarkPutRowsMemory(b *testing.B, shape memoryShape, size int, avro bool) {
	schema := schemaOf(b, shape.columns)
	spec := icebergtypes.NewPartitionSpec(shape.spec...)
	meta, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, "s3://warehouse/t", icebergtypes.Properties{"format-version": "2"})
	if err != nil {
		b.Fatal(err)
	}
	v, err := NewValidator(meta.CurrentSchema(), meta.PartitionSpec())
	if err != nil {
		b.Fatal(err)
	}
	payload := []byte(payloadOf(shape, size))
	read := func() ([]Batch, error) {
		return v.Read(bytes.NewReader(payload), memory.DefaultAllocator, Limits{MaxPartitions: 1000})
	}
	if avro {
		// Avro takes fewer bytes than JSON for the same rows
		payload = jsonToAvro(b, v, payloadOf(shape, 3*size), 4096, size)
		read = func() ([]Batch, error) {
			return v.ReadAvro(bytes.NewReader(payload), memory.DefaultAllocator, Limits{MaxPartitions: 1000}, AvroOptions{})
		}
	}
	w := &Writer{Catalog: acceptingCatalog{meta}, Files: discardFiles{}}
	var worst float64
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for range b.N {
		runtime.GC()
		before := heapNow()
		sampler := startHeapSampler()
		batches, err := read()
		if err != nil {
			b.Fatal(err)
		}
		if _, err := w.Append(context.Background(), Table{Bucket: "warehouse", Namespace: []string{"sales"}, Name: "t"}, meta, batches); err != nil {
			b.Fatal(err)
		}
		peak := sampler.Stop()
		for _, batch := range batches {
			batch.Record.Release()
		}
		worst = max(worst, float64(peak-min(before, peak))/float64(len(payload)))
	}
	b.ReportMetric(worst, "peak/payload")
}
