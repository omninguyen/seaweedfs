package s3tables

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet/file"
	icebergtypes "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	awss3tables "github.com/aws/aws-sdk-go-v2/service/s3tables"
	awstypes "github.com/aws/aws-sdk-go-v2/service/s3tables/types"
	"github.com/aws/smithy-go"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// putRowsTable is a table created through the Iceberg REST catalog, as an
// engine creates one, for PutRows to write to.
type putRowsTable struct {
	bucket    string
	namespace string
	name      string
	arn       string
}

// newPutRowsTable creates table <bucket>/sales/<name> of format version, with
// columns id, at and note, partitioned by day(at).
func newPutRowsTable(t *testing.T, tables *S3TablesClient, bucket, name string, version int) putRowsTable {
	t.Helper()
	status, body := icebergRequest(t, http.MethodPost, "/v1/"+bucket+"/namespaces/sales/tables", map[string]any{
		"name": name,
		"schema": map[string]any{"type": "struct", "schema-id": 0, "fields": []map[string]any{
			{"id": 1, "name": "id", "type": "long", "required": true},
			{"id": 2, "name": "at", "type": "timestamptz", "required": true},
			{"id": 3, "name": "note", "type": "string", "required": false},
		}},
		"partition-spec": map[string]any{"spec-id": 0, "fields": []map[string]any{
			{"source-id": 2, "field-id": 1000, "name": "at_day", "transform": "day"},
		}},
		"properties": map[string]string{"format-version": fmt.Sprint(version)},
	})
	require.Equal(t, http.StatusOK, status, "create table: %s", body)
	got, err := tables.GetTable("arn:aws:s3tables:"+testRegion+":"+testAccountID+":bucket/"+bucket, []string{"sales"}, name)
	require.NoError(t, err)
	return putRowsTable{bucket: bucket, namespace: "sales", name: name, arn: got.TableARN}
}

// icebergRequest sends a signed request to the Iceberg REST catalog.
func icebergRequest(t *testing.T, method, path string, payload any) (int, []byte) {
	t.Helper()
	var body []byte
	if payload != nil {
		var err error
		body, err = json.Marshal(payload)
		require.NoError(t, err)
	}
	req, err := http.NewRequest(method, sharedCluster.icebergEndpoint+path, bytes.NewReader(body))
	require.NoError(t, err)
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	// signed as the S3 Tables client signs, which carries no payload hash
	// header: the gateway hashes the body itself
	req.Header.Set("Host", req.URL.Host)
	sum := sha256.Sum256(body)
	require.NoError(t, v4.NewSigner().SignHTTP(context.Background(), aws.Credentials{AccessKeyID: testAccessKey, SecretAccessKey: testSecretKey},
		req, hex.EncodeToString(sum[:]), "s3tables", testRegion, time.Now()))
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, data
}

// load reads the table's current metadata from the catalog.
func (tb putRowsTable) load(t *testing.T) table.Metadata {
	t.Helper()
	status, body := icebergRequest(t, http.MethodGet, "/v1/"+tb.bucket+"/namespaces/"+tb.namespace+"/tables/"+tb.name, nil)
	require.Equal(t, http.StatusOK, status, "load table: %s", body)
	var loaded struct {
		Metadata json.RawMessage `json:"metadata"`
	}
	require.NoError(t, json.Unmarshal(body, &loaded))
	meta, err := table.ParseMetadataBytes(loaded.Metadata)
	require.NoError(t, err)
	return meta
}

func (tb putRowsTable) totalRecords(t *testing.T) string {
	t.Helper()
	head := tb.load(t).CurrentSnapshot()
	if head == nil {
		return "0"
	}
	return head.Summary.Properties["total-records"]
}

// readObject reads a file of the table through the S3 API, as an engine does.
func readObject(t *testing.T, objects *awss3.Client, location string) []byte {
	t.Helper()
	bucket, key, ok := strings.Cut(strings.TrimPrefix(location, "s3://"), "/")
	require.True(t, ok, "location %s", location)
	out, err := objects.GetObject(context.Background(), &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	require.NoError(t, err, "get %s", location)
	defer out.Body.Close()
	data, err := io.ReadAll(out.Body)
	require.NoError(t, err)
	return data
}

// committedDataFiles reads, through S3, the data files main's head holds:
// each file's location and record count.
func (tb putRowsTable) committedDataFiles(t *testing.T, objects *awss3.Client) map[string]int64 {
	t.Helper()
	meta := tb.load(t)
	files := map[string]int64{}
	head := meta.CurrentSnapshot()
	if head == nil {
		return files
	}
	manifests, err := s3tables.ReadManifestList(readObject(t, objects, head.ManifestList))
	require.NoError(t, err)
	specs := map[int]icebergtypes.PartitionSpec{}
	for _, spec := range meta.PartitionSpecs() {
		specs[spec.ID()] = spec
	}
	for _, m := range manifests {
		entries, err := s3tables.ReadManifest(m, readObject(t, objects, m.FilePath()), true, specs, meta.CurrentSchema())
		require.NoError(t, err)
		for _, e := range entries {
			files[e.DataFile().FilePath()] = e.DataFile().Count()
		}
	}
	return files
}

func putRowsClient() *awss3tables.Client {
	return awss3tables.New(awss3tables.Options{
		Region:       testRegion,
		BaseEndpoint: aws.String(sharedCluster.s3Endpoint),
		Credentials:  credentials.NewStaticCredentialsProvider(testAccessKey, testSecretKey, ""),
	})
}

func putRows(client *awss3tables.Client, arn string, payload []byte, optFns ...func(*awss3tables.Options)) (int64, error) {
	out, err := client.PutRows(context.Background(), &awss3tables.PutRowsInput{
		TableARN:      aws.String(arn),
		PayloadFormat: awstypes.PayloadFormatJson,
		Payload:       payload,
	}, optFns...)
	if err != nil {
		return 0, err
	}
	return aws.ToInt64(out.AcceptedRows), nil
}

// rows is n rows starting at id first, on two days, with a note of noteBytes
// random hex characters.
func rows(first, n, noteBytes int) []byte {
	var b strings.Builder
	for i := first; i < first+n; i++ {
		day := 2 + i%2
		fmt.Fprintf(&b, `{"id":%d,"at":"2024-01-0%dT10:00:00Z","note":"%s"}`+"\n", i, day, randomString(noteBytes))
	}
	return []byte(b.String())
}

// avroRows is rows(first, n, 8) as an Avro object container file whose
// codec is deflate, in blocks of 100 rows.
func avroRows(t *testing.T, first, n int) []byte {
	t.Helper()
	str := func(b []byte, s string) []byte { return append(binary.AppendVarint(b, int64(len(s))), s...) }
	sync := []byte(randomString(16))
	file := binary.AppendVarint([]byte("Obj\x01"), 2)
	file = str(file, "avro.schema")
	file = str(file, `{"type":"record","name":"event","fields":[{"name":"id","type":"long"},`+
		`{"name":"at","type":{"type":"long","logicalType":"timestamp-micros"}},{"name":"note","type":["null","string"]}]}`)
	file = str(str(file, "avro.codec"), "deflate")
	file = append(binary.AppendVarint(file, 0), sync...)
	for start := first; start < first+n; start += 100 {
		count := min(100, first+n-start)
		var block []byte
		for i := start; i < start+count; i++ {
			block = binary.AppendVarint(block, int64(i))
			block = binary.AppendVarint(block, time.Date(2024, 1, 2+i%2, 10, 0, 0, 0, time.UTC).UnixMicro())
			block = str(binary.AppendVarint(block, 1), randomString(8))
		}
		var deflated bytes.Buffer
		fw, err := flate.NewWriter(&deflated, flate.DefaultCompression)
		require.NoError(t, err)
		_, err = fw.Write(block)
		require.NoError(t, err)
		require.NoError(t, fw.Close())
		file = binary.AppendVarint(file, int64(count))
		file = binary.AppendVarint(file, int64(deflated.Len()))
		file = append(append(file, deflated.Bytes()...), sync...)
	}
	return file
}

func putAvroRows(client *awss3tables.Client, arn string, payload []byte) (int64, error) {
	out, err := client.PutRows(context.Background(), &awss3tables.PutRowsInput{
		TableARN:      aws.String(arn),
		PayloadFormat: awstypes.PayloadFormatAvro,
		Payload:       payload,
	})
	if err != nil {
		return 0, err
	}
	return aws.ToInt64(out.AcceptedRows), nil
}

func errorCode(err error) string {
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		return apiErr.ErrorCode()
	}
	return ""
}

// PutRows through the AWS SDK on a weed mini cluster: the rows land in the
// table as an Iceberg snapshot whose manifests and Parquet data files an
// engine reads back through S3.
func TestPutRows(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	tables := NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey)
	bucketName := "putrows-" + randomString(8)
	bucket, err := tables.CreateTableBucket(bucketName, nil)
	require.NoError(t, err)
	_, err = tables.CreateNamespace(bucket.ARN, []string{"sales"})
	require.NoError(t, err)
	client := putRowsClient()
	objects := newObjectClient(t)

	t.Run("rows land as a snapshot engines read", func(t *testing.T) {
		tb := newPutRowsTable(t, tables, bucketName, "events", 2)
		accepted, err := putRows(client, tb.arn, rows(0, 3, 8))
		require.NoError(t, err)
		assert.EqualValues(t, 3, accepted)

		head := tb.load(t).CurrentSnapshot()
		require.NotNil(t, head)
		assert.Equal(t, "3", head.Summary.Properties["added-records"])
		assert.Equal(t, "2", head.Summary.Properties["added-data-files"])
		files := tb.committedDataFiles(t, objects)
		require.Len(t, files, 2)
		var total int64
		for location, count := range files {
			assert.Contains(t, location, "/data/at_day=2024-01-0")
			reader, err := file.NewParquetReader(bytes.NewReader(readObject(t, objects, location)))
			require.NoError(t, err)
			assert.Equal(t, count, reader.NumRows(), "rows of %s", location)
			reader.Close()
			total += count
		}
		assert.EqualValues(t, 3, total)
	})

	t.Run("a payload past the signature's default body limit", func(t *testing.T) {
		// over 10 MiB, which the signature check would refuse without the
		// limit PutRows raises; the data files run to chunks on the volumes
		tb := newPutRowsTable(t, tables, bucketName, "large", 2)
		payload := rows(0, 110_000, 64)
		require.Greater(t, len(payload), 10<<20)
		accepted, err := putRows(client, tb.arn, payload)
		require.NoError(t, err)
		assert.EqualValues(t, 110_000, accepted)

		var total int64
		for location, count := range tb.committedDataFiles(t, objects) {
			data := readObject(t, objects, location)
			assert.Greater(t, len(data), s3tables.InlineFileLimit, "%s is small enough to stay inline", location)
			reader, err := file.NewParquetReader(bytes.NewReader(data))
			require.NoError(t, err)
			assert.Equal(t, count, reader.NumRows())
			reader.Close()
			total += count
		}
		assert.EqualValues(t, 110_000, total)
	})

	t.Run("gzip", func(t *testing.T) {
		tb := newPutRowsTable(t, tables, bucketName, "zipped", 2)
		var zipped bytes.Buffer
		zw := gzip.NewWriter(&zipped)
		_, err := zw.Write(rows(0, 50, 8))
		require.NoError(t, err)
		require.NoError(t, zw.Close())
		accepted, err := putRows(client, tb.arn, zipped.Bytes(), func(o *awss3tables.Options) {
			o.APIOptions = append(o.APIOptions, func(stack *smithymiddleware.Stack) error {
				return smithyhttp.AddHeaderValue("Content-Encoding", "gzip")(stack)
			})
		})
		require.NoError(t, err)
		assert.EqualValues(t, 50, accepted)
		assert.Equal(t, "50", tb.totalRecords(t))
	})

	t.Run("an Avro file lands as JSON rows do", func(t *testing.T) {
		tb := newPutRowsTable(t, tables, bucketName, "avro", 2)
		accepted, err := putAvroRows(client, tb.arn, avroRows(t, 0, 1000))
		require.NoError(t, err)
		assert.EqualValues(t, 1000, accepted)
		assert.Equal(t, "1000", tb.totalRecords(t))
		files := tb.committedDataFiles(t, objects)
		require.Len(t, files, 2)
		for location, count := range files {
			reader, err := file.NewParquetReader(bytes.NewReader(readObject(t, objects, location)))
			require.NoError(t, err)
			assert.EqualValues(t, 500, reader.NumRows(), "rows of %s", location)
			assert.EqualValues(t, 500, count, "rows of %s in the manifest", location)
			reader.Close()
		}
	})

	t.Run("a bad row commits nothing", func(t *testing.T) {
		tb := newPutRowsTable(t, tables, bucketName, "refused", 2)
		_, err := putRows(client, tb.arn, append(rows(0, 2, 8), []byte(`{"id":"three","at":"2024-01-02T10:00:00Z"}`)...))
		require.Error(t, err)
		assert.Equal(t, "SchemaValidationException", errorCode(err))
		assert.Contains(t, err.Error(), "row 3, column id")
		assert.Nil(t, tb.load(t).CurrentSnapshot())
	})

	t.Run("a wrong checksum is refused", func(t *testing.T) {
		tb := newPutRowsTable(t, tables, bucketName, "checksum", 2)
		payload := rows(0, 2, 8)
		req, err := http.NewRequest(http.MethodPost, sharedCluster.s3Endpoint+"/tables/rows?tableArn="+url.QueryEscape(tb.arn), bytes.NewReader(payload))
		require.NoError(t, err)
		req.Header.Set("x-amz-payload-format", "JSON")
		req.Header.Set("x-amz-sdk-checksum-algorithm", "CRC32")
		req.Header.Set("x-amz-checksum-crc32", "AAAAAA==")
		sum := sha256.Sum256(payload)
		require.NoError(t, v4.NewSigner().SignHTTP(context.Background(), aws.Credentials{AccessKeyID: testAccessKey, SecretAccessKey: testSecretKey},
			req, hex.EncodeToString(sum[:]), "s3tables", testRegion, time.Now()))
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		assert.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s", body)
		assert.Contains(t, string(body), "BadRequestException")
		assert.Contains(t, string(body), "checksum does not match")
		assert.Nil(t, tb.load(t).CurrentSnapshot())
	})

	t.Run("concurrent writers all land", func(t *testing.T) {
		tb := newPutRowsTable(t, tables, bucketName, "concurrent", 2)
		const writers, each = 4, 25
		var wg sync.WaitGroup
		errs := make([]error, writers)
		for w := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, errs[w] = putRows(client, tb.arn, rows(w*each, each, 8))
			}()
		}
		wg.Wait()
		for w, err := range errs {
			require.NoError(t, err, "writer %d", w)
		}
		assert.Equal(t, fmt.Sprint(writers*each), tb.totalRecords(t))
		var total int64
		for _, count := range tb.committedDataFiles(t, objects) {
			total += count
		}
		assert.EqualValues(t, writers*each, total)
	})

	t.Run("a v3 table gets row lineage", func(t *testing.T) {
		tb := newPutRowsTable(t, tables, bucketName, "lineage", 3)
		var next int64
		for i, n := range []int{3, 2} {
			_, err := putRows(client, tb.arn, rows(i*10, n, 8))
			require.NoError(t, err)
			next += int64(n)
			assert.Equal(t, next, tb.load(t).NextRowID())
		}
	})

	t.Run("a v3 table of the new types", func(t *testing.T) {
		status, body := icebergRequest(t, http.MethodPost, "/v1/"+bucketName+"/namespaces/sales/tables", map[string]any{
			"name": "v3types",
			"schema": map[string]any{"type": "struct", "schema-id": 0, "fields": []map[string]any{
				{"id": 1, "name": "id", "type": "long", "required": true},
				{"id": 2, "name": "u", "type": "unknown", "required": false},
				{"id": 3, "name": "v", "type": "variant", "required": false},
				{"id": 4, "name": "g", "type": "geometry", "required": false},
				{"id": 5, "name": "tn", "type": "timestamp_ns", "required": false},
			}},
			"properties": map[string]string{"format-version": "3"},
		})
		require.Equal(t, http.StatusOK, status, "create table: %s", body)
		got, err := tables.GetTable("arn:aws:s3tables:"+testRegion+":"+testAccountID+":bucket/"+bucketName, []string{"sales"}, "v3types")
		require.NoError(t, err)
		tb := putRowsTable{bucket: bucketName, namespace: "sales", name: "v3types", arn: got.TableARN}

		accepted, err := putRows(client, tb.arn, []byte(`{"id":1,"u":null,"v":{"metadata":"AQAA","value":"DCo="},"g":"0101000000000000000000f03f000000000000f03f","tn":"2026-01-15T13:45:30.123456789"}`+"\n"+`{"id":2}`))
		require.NoError(t, err)
		assert.EqualValues(t, 2, accepted)

		// the same columns in Avro: unknown left out, the variant a record
		str := func(b []byte, s string) []byte { return append(binary.AppendVarint(b, int64(len(s))), s...) }
		sync := []byte(randomString(16))
		avro := binary.AppendVarint([]byte("Obj\x01"), 1)
		avro = str(avro, "avro.schema")
		avro = str(avro, `{"type":"record","name":"row","fields":[{"name":"id","type":"long"},`+
			`{"name":"v","type":{"type":"record","name":"var","fields":[{"name":"metadata","type":"bytes"},{"name":"value","type":"bytes"}]}},`+
			`{"name":"tn","type":{"type":"long","logicalType":"local-timestamp-nanos"}}]}`)
		avro = append(binary.AppendVarint(avro, 0), sync...)
		row := binary.AppendVarint(nil, 3)
		row = str(row, "\x01\x00\x00")
		row = str(row, "\x0c\x2a")
		row = binary.AppendVarint(row, 1768484730123456789)
		avro = binary.AppendVarint(avro, 1)
		avro = binary.AppendVarint(avro, int64(len(row)))
		avro = append(append(avro, row...), sync...)
		accepted, err = putAvroRows(client, tb.arn, avro)
		require.NoError(t, err)
		assert.EqualValues(t, 1, accepted)
		assert.Equal(t, "3", tb.totalRecords(t))

		for location := range tb.committedDataFiles(t, objects) {
			reader, err := file.NewParquetReader(bytes.NewReader(readObject(t, objects, location)))
			require.NoError(t, err)
			for i := 0; i < reader.MetaData().Schema.NumColumns(); i++ {
				assert.NotEqual(t, "u", reader.MetaData().Schema.Column(i).Path(), "the unknown column is in %s", location)
			}
			reader.Close()
		}
	})

	t.Run("refusals", func(t *testing.T) {
		v1 := newPutRowsTable(t, tables, bucketName, "legacy", 1)
		_, err := putRows(client, v1.arn, rows(0, 1, 8))
		assert.Equal(t, "BadRequestException", errorCode(err), "v1 table: %v", err)

		missing := strings.Replace(v1.arn, "/legacy", "/missing", 1)
		_, err = putRows(client, missing, rows(0, 1, 8))
		assert.Equal(t, "NotFoundException", errorCode(err), "missing table: %v", err)

		v2 := newPutRowsTable(t, tables, bucketName, "avro-refused", 2)
		_, err = putAvroRows(client, v2.arn, []byte("Obj"))
		assert.Equal(t, "BadRequestException", errorCode(err), "cut Avro file: %v", err)
		_, err = putAvroRows(client, v2.arn, rows(0, 1, 8))
		assert.Equal(t, "BadRequestException", errorCode(err), "JSON sent as AVRO: %v", err)
		assert.Equal(t, "0", v2.totalRecords(t))
	})
}
