package s3api

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3tables "github.com/aws/aws-sdk-go-v2/service/s3tables"
	awstypes "github.com/aws/aws-sdk-go-v2/service/s3tables/types"
	"github.com/aws/smithy-go"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/putrows"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

type putRowsTestFiler struct{ client filer_pb.SeaweedFilerClient }

func (f putRowsTestFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f.client)
}

func (f putRowsTestFiler) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (f putRowsTestFiler) GetDataCenter() string                          { return "" }

const putRowsTestARN = "arn:aws:s3tables:us-east-1:000000000000:bucket/warehouse/table/sales/events"

// putRowsTestTable creates warehouse/sales/events, partitioned by day(at), in
// the given format version, on an in-memory filer, and a PutRows handler over
// it whose S3 Tables handler allows nothing by default.
func putRowsTestTable(t *testing.T, version string) (*putRowsHandler, putRowsTestFiler) {
	t.Helper()
	ctx := context.Background()
	fs := s3tablestest.Start(t)
	filer := putRowsTestFiler{fs.Client}
	manager, client := s3tables.NewManager(), s3tables.NewManagerClient(fs.Client)
	var bucket s3tables.CreateTableBucketResponse
	if err := manager.Execute(ctx, client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "warehouse"}, &bucket, ""); err != nil {
		t.Fatalf("create table bucket: %v", err)
	}
	if err := manager.Execute(ctx, client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: bucket.ARN, Namespace: []string{"sales"}}, nil, ""); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	var req iceberg.CreateTableRequest
	if err := json.Unmarshal([]byte(`{"name":"events",
		"schema":{"type":"struct","schema-id":0,"fields":[
			{"id":1,"name":"id","type":"long","required":true},
			{"id":2,"name":"at","type":"timestamptz","required":true},
			{"id":3,"name":"note","type":"string","required":false}]},
		"partition-spec":{"spec-id":0,"fields":[{"source-id":2,"field-id":1000,"name":"at_day","transform":"day"}]},
		"properties":{"format-version":"`+version+`"}}`), &req); err != nil {
		t.Fatalf("create table request: %v", err)
	}
	if _, _, err := iceberg.NewServer(filer, nil).CreateTable(ctx, "warehouse", []string{"sales"}, req, ""); err != nil {
		t.Fatalf("create table: %v", err)
	}
	handler := s3tables.NewS3TablesHandler()
	handler.SetDefaultAllow(false)
	return newPutRowsHandlerOn(handler, filer), filer
}

func loadEvents(t *testing.T, filer putRowsTestFiler) table.Metadata {
	t.Helper()
	_, meta, err := iceberg.NewServer(filer, nil).LoadTable(context.Background(), "warehouse", []string{"sales"}, "events", "")
	if err != nil {
		t.Fatalf("load table: %v", err)
	}
	return meta
}

const threeRows = `{"id":1,"at":"2024-01-02T10:00:00Z","note":"a"}
{"id":2,"at":"2024-01-03T10:00:00Z"}
{"id":3,"at":"2024-01-02T23:00:00Z"}
`

// putRowsSDKClient is the AWS SDK's S3 Tables client of a gateway serving
// PutRows with signature checks, signed as the routing test user.
func putRowsSDKClient(t *testing.T, h *putRowsHandler) *awss3tables.Client {
	t.Helper()
	s3a := setupRoutingTestServer(t)
	router := mux.NewRouter()
	router.Methods(http.MethodPost).Path("/tables/rows").MatcherFunc(func(r *http.Request, _ *mux.RouteMatch) bool { return isS3TablesSignedRequest(r) }).
		HandlerFunc(s3a.admitPutRows(withPutRowsBodyLimit(s3a.authenticateS3Tables(h.ServeHTTP))))
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	return awss3tables.New(awss3tables.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(server.URL),
		Credentials:  credentials.NewStaticCredentialsProvider(routingTestAccessKey, routingTestSecretKey, ""),
		HTTPClient:   server.Client(),
	})
}

func withHeader(name, value string) func(*awss3tables.Options) {
	return func(o *awss3tables.Options) {
		o.APIOptions = append(o.APIOptions, func(stack *smithymiddleware.Stack) error {
			return smithyhttp.AddHeaderValue(name, value)(stack)
		})
	}
}

// The AWS SDK's PutRows lands rows in the table, plain or gzip-compressed,
// and reads a refusal's error code.
func TestPutRowsWithSDK(t *testing.T) {
	h, filer := putRowsTestTable(t, "2")
	client := putRowsSDKClient(t, h)
	ctx := context.Background()

	out, err := client.PutRows(ctx, &awss3tables.PutRowsInput{
		TableARN:      aws.String(putRowsTestARN),
		PayloadFormat: awstypes.PayloadFormatJson,
		Payload:       []byte(threeRows),
	})
	if err != nil {
		t.Fatalf("put rows: %v", err)
	}
	if out.AcceptedRows == nil || *out.AcceptedRows != 3 {
		t.Fatalf("accepted %v, want 3", out.AcceptedRows)
	}
	head := loadEvents(t, filer).CurrentSnapshot()
	if head == nil || head.Summary.Properties["added-records"] != "3" || head.Summary.Properties["added-data-files"] != "2" {
		t.Fatalf("head %v, want an append of 3 rows in 2 files", head)
	}

	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	zw.Write([]byte(`{"id":4,"at":"2024-01-04T00:00:00Z"}`))
	zw.Close()
	out, err = client.PutRows(ctx, &awss3tables.PutRowsInput{
		TableARN:          aws.String(putRowsTestARN),
		PayloadFormat:     awstypes.PayloadFormatJson,
		Payload:           zipped.Bytes(),
		ChecksumAlgorithm: awstypes.ChecksumAlgorithmCrc64nvme,
	}, withHeader("Content-Encoding", "gzip"))
	if err != nil {
		t.Fatalf("put gzip rows: %v", err)
	}
	if *out.AcceptedRows != 1 || loadEvents(t, filer).CurrentSnapshot().Summary.Properties["total-records"] != "4" {
		t.Fatalf("accepted %d, want 1 more row for 4 in all", *out.AcceptedRows)
	}

	_, err = client.PutRows(ctx, &awss3tables.PutRowsInput{
		TableARN:      aws.String(putRowsTestARN),
		PayloadFormat: awstypes.PayloadFormatJson,
		Payload:       []byte(`{"id":5,"at":"2024-01-04T00:00:00Z"}` + "\n" + `{"id":"six","at":"2024-01-04T00:00:00Z"}`),
	})
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != putRowsBadRow || !strings.Contains(apiErr.ErrorMessage(), "row 2, column id") {
		t.Fatalf("error %v, want %s at row 2, column id", err, putRowsBadRow)
	}
	if got := loadEvents(t, filer).CurrentSnapshot().Summary.Properties["total-records"]; got != "4" {
		t.Fatalf("total-records %s after a refused payload, want 4", got)
	}

	out, err = client.PutRows(ctx, &awss3tables.PutRowsInput{
		TableARN:      aws.String(putRowsTestARN),
		PayloadFormat: awstypes.PayloadFormatAvro,
		Payload:       avroEvents(t, "deflate", avroEvent{5, "2024-01-05T00:00:00Z", "five"}, avroEvent{6, "2024-01-05T12:00:00Z", ""}),
	})
	if err != nil {
		t.Fatalf("put Avro rows: %v", err)
	}
	if *out.AcceptedRows != 2 || loadEvents(t, filer).CurrentSnapshot().Summary.Properties["total-records"] != "6" {
		t.Fatalf("accepted %d, want 2 more rows for 6 in all", *out.AcceptedRows)
	}
}

type avroEvent struct {
	id   int64
	at   string
	note string // "" for null
}

// avroEvents is an Avro object container file of events in one block, its
// codec null or deflate.
func avroEvents(t *testing.T, codec string, events ...avroEvent) []byte {
	t.Helper()
	str := func(b []byte, s string) []byte { return append(binary.AppendVarint(b, int64(len(s))), s...) }
	var rows []byte
	for _, e := range events {
		at, err := time.Parse(time.RFC3339, e.at)
		if err != nil {
			t.Fatal(err)
		}
		rows = binary.AppendVarint(rows, e.id)
		rows = binary.AppendVarint(rows, at.UnixMicro())
		if e.note == "" {
			rows = binary.AppendVarint(rows, 0)
		} else {
			rows = str(binary.AppendVarint(rows, 1), e.note)
		}
	}
	if codec == "deflate" {
		var buf bytes.Buffer
		fw, err := flate.NewWriter(&buf, flate.DefaultCompression)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fw.Write(rows); err != nil {
			t.Fatal(err)
		}
		if err := fw.Close(); err != nil {
			t.Fatal(err)
		}
		rows = buf.Bytes()
	}
	sync := bytes.Repeat([]byte{0x5a}, 16)
	file := []byte("Obj\x01")
	file = binary.AppendVarint(file, 2)
	file = str(file, "avro.schema")
	file = str(file, `{"type":"record","name":"event","fields":[{"name":"id","type":"long"},`+
		`{"name":"at","type":{"type":"long","logicalType":"timestamp-micros"}},{"name":"note","type":["null","string"]}]}`)
	file = str(str(file, "avro.codec"), codec)
	file = append(binary.AppendVarint(file, 0), sync...)
	file = binary.AppendVarint(file, int64(len(events)))
	file = binary.AppendVarint(file, int64(len(rows)))
	return append(append(file, rows...), sync...)
}

// putRowsRequest is a PutRows request for body, with a CRC32 checksum and
// JSON payload format; edit adjusts it before it is sent.
func putRowsRequest(body []byte, edit func(r *http.Request)) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/tables/rows?tableArn="+url.QueryEscape(putRowsTestARN), bytes.NewReader(body))
	r.Header.Set("x-amz-payload-format", "JSON")
	r.Header.Set("x-amz-sdk-checksum-algorithm", "CRC32")
	sum := crc32.ChecksumIEEE(body)
	r.Header.Set("x-amz-checksum-crc32", base64.StdEncoding.EncodeToString([]byte{byte(sum >> 24), byte(sum >> 16), byte(sum >> 8), byte(sum)}))
	if edit != nil {
		edit(r)
	}
	return r
}

func gzipped(s string) []byte {
	var b bytes.Buffer
	zw := gzip.NewWriter(&b)
	zw.Write([]byte(s))
	zw.Close()
	return b.Bytes()
}

func serve(h *putRowsHandler, r *http.Request) (int, string, string) {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	var body struct {
		Type    string `json:"__type"`
		Message string `json:"message"`
	}
	json.Unmarshal(w.Body.Bytes(), &body)
	return w.Code, body.Type, body.Message
}

// The owner's requests below pass authorization: what refuses them is the
// request, the payload or the table.
func ownerRequest(r *http.Request) *http.Request {
	return requestAsIdentity(r, s3tables.DefaultAccountID)
}

func requestAsIdentity(r *http.Request, name string, actions ...string) *http.Request {
	return r.WithContext(withTestIdentity(r.Context(), name, actions...))
}

func TestPutRowsRefusals(t *testing.T) {
	h, filer := putRowsTestTable(t, "2")
	h.maxPayload = 4096
	avro := func(r *http.Request) { r.Header.Set("x-amz-payload-format", "AVRO") }
	avroWith := func(fields string) []byte {
		schema := `{"type":"record","name":"r","fields":[` + fields + `]}`
		file := binary.AppendVarint([]byte("Obj\x01"), 1)
		file = binary.AppendVarint(file, int64(len("avro.schema")))
		file = append(file, "avro.schema"...)
		file = binary.AppendVarint(file, int64(len(schema)))
		file = append(file, schema...)
		file = append(binary.AppendVarint(file, 0), make([]byte, 16)...)
		return append(append(file, 2, 2, 'x'), make([]byte, 16)...)
	}
	big := strings.Repeat(`{"id":1,"at":"2024-01-02T10:00:00Z","note":"`+strings.Repeat("x", 100)+`"}`+"\n", 40)

	for name, tc := range map[string]struct {
		body   []byte
		edit   func(r *http.Request)
		status int
		code   string
		reason string
	}{
		"no table ARN":      {[]byte(threeRows), func(r *http.Request) { r.URL.RawQuery = "" }, 400, putRowsBadRequest, "tableArn is required"},
		"long table ARN":    {[]byte(threeRows), func(r *http.Request) { r.URL.RawQuery = "tableArn=" + strings.Repeat("a", 2049) }, 400, putRowsBadRequest, "longer than"},
		"another channel":   {[]byte(threeRows), func(r *http.Request) { r.URL.RawQuery += "&channelId=fast" }, 400, putRowsBadRequest, "only the default channel"},
		"no payload format": {[]byte(threeRows), func(r *http.Request) { r.Header.Del("x-amz-payload-format") }, 400, putRowsBadRequest, "x-amz-payload-format is required"},
		"JSON sent as AVRO": {[]byte(threeRows), avro, 400, putRowsBadRequest, "not an Avro object container file"},
		"AVRO sent as JSON": {avroEvents(t, "null", avroEvent{1, "2024-01-02T10:00:00Z", ""}), nil, 400, putRowsBadRequest, "row 1"},
		"AVRO gzip codec": {gzipped(string(avroEvents(t, "deflate", avroEvent{1, "2024-01-02T10:00:00Z", ""}))), func(r *http.Request) {
			avro(r)
			r.Header.Set("Content-Encoding", "gzip")
		}, 400, putRowsBadRequest, "compress a payload once"},
		"AVRO off the schema": {avroWith(`{"name":"id","type":"string"}`), avro, 400, putRowsBadRow, "column id has type long"},
		"AVRO cut short":      {avroEvents(t, "null", avroEvent{1, "0001-01-01T00:00:00Z", ""})[:60], avro, 400, putRowsBadRequest, "cut short"},
		"aws-chunked":         {[]byte(threeRows), func(r *http.Request) { r.Header.Set("X-Amz-Content-Sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER") }, 400, putRowsBadRequest, "aws-chunked"},
		"brotli":              {[]byte(threeRows), func(r *http.Request) { r.Header.Set("Content-Encoding", "br") }, 400, putRowsBadRequest, "Content-Encoding \"br\""},
		"encoded twice":       {[]byte(threeRows), func(r *http.Request) { r.Header.Set("Content-Encoding", "gzip, gzip") }, 400, putRowsBadRequest, "encoded once"},
		"no checksum": {[]byte(threeRows), func(r *http.Request) {
			r.Header.Del("x-amz-sdk-checksum-algorithm")
			r.Header.Del("x-amz-checksum-crc32")
		}, 400, putRowsBadRequest, "checksum of the payload is required"},
		"unknown checksum":      {[]byte(threeRows), func(r *http.Request) { r.Header.Set("x-amz-sdk-checksum-algorithm", "MD5") }, 400, putRowsBadRequest, "\"MD5\" is not supported"},
		"checksum missing":      {[]byte(threeRows), func(r *http.Request) { r.Header.Set("x-amz-sdk-checksum-algorithm", "SHA256") }, 400, putRowsBadRequest, "x-amz-checksum-sha256 is required"},
		"checksum not base64":   {[]byte(threeRows), func(r *http.Request) { r.Header.Set("x-amz-checksum-crc32", "!!") }, 400, putRowsBadRequest, "not a base64 CRC32"},
		"wrong checksum":        {[]byte(threeRows), func(r *http.Request) { r.Header.Set("x-amz-checksum-crc32", "AAAAAA==") }, 400, putRowsBadRequest, "checksum does not match"},
		"loose base64 checksum": {[]byte(threeRows), func(r *http.Request) { r.Header.Set("x-amz-checksum-crc32", "AAAAAB==") }, 400, putRowsBadRequest, "not a base64 CRC32"},
		"a second checksum":     {[]byte(threeRows), func(r *http.Request) { r.Header.Set("x-amz-checksum-crc32c", "AAAAAA==") }, 400, putRowsBadRequest, "more than one checksum header"},
		"a cut identity body": {[]byte(threeRows), func(r *http.Request) {
			r.Body = io.NopCloser(io.MultiReader(strings.NewReader(threeRows[:20]), iotest.ErrReader(io.ErrUnexpectedEOF)))
		}, 400, putRowsBadRequest, "could not be read"},
		"bad row with a wrong checksum": {[]byte(`{"id":"x"}`), func(r *http.Request) { r.Header.Set("x-amz-checksum-crc32", "AAAAAA==") }, 400, putRowsBadRequest, "checksum does not match"},
		"body over the limit":           {[]byte(big), nil, 400, putRowsBadRequest, "larger than 50 MiB"},
		"unzipped over the limit":       {gzipped(big), func(r *http.Request) { r.Header.Set("Content-Encoding", "gzip") }, 400, putRowsBadRequest, "unzipped"},
		"not gzip":                      {[]byte(threeRows), func(r *http.Request) { r.Header.Set("Content-Encoding", "gzip") }, 400, putRowsBadRequest, "not valid gzip"},
		"no rows":                       {nil, nil, 400, putRowsBadRequest, "no rows"},
		"carriage returns":              {[]byte(strings.ReplaceAll(threeRows, "\n", "\r\n")), nil, 400, putRowsBadRequest, "carriage return"},
		"a row off the schema":          {[]byte(`{"id":1,"at":"2024-01-02T10:00:00Z","extra":1}`), nil, 400, putRowsBadRow, "row 1, column extra"},
		"another table": {[]byte(threeRows), func(r *http.Request) {
			r.URL.RawQuery = "tableArn=" + url.QueryEscape(strings.Replace(putRowsTestARN, "events", "missing", 1))
		}, 404, putRowsNotFound, "not found"},
	} {
		t.Run(name, func(t *testing.T) {
			status, code, message := serve(h, ownerRequest(putRowsRequest(tc.body, tc.edit)))
			if status != tc.status || code != tc.code || !strings.Contains(message, tc.reason) {
				t.Fatalf("%d %s %q, want %d %s about %q", status, code, message, tc.status, tc.code, tc.reason)
			}
		})
	}
	if head := loadEvents(t, filer).CurrentSnapshot(); head != nil {
		t.Fatalf("snapshot %d committed by a refused request", head.SnapshotID)
	}

	h.limits.MaxRows = 2
	status, code, message := serve(h, ownerRequest(putRowsRequest([]byte(threeRows), nil)))
	if status != 400 || code != putRowsBadRequest || !strings.Contains(message, "more than 2 rows") {
		t.Fatalf("%d %s %q, want the row limit", status, code, message)
	}
}

func TestPutRowsAuthorization(t *testing.T) {
	h, filer := putRowsTestTable(t, "2")

	status, code, _ := serve(h, requestAsIdentity(putRowsRequest([]byte(threeRows), nil), "reader", "s3tables:GetTable", "s3tables:GetTableData"))
	if status != http.StatusForbidden || code != putRowsAccessDenied {
		t.Fatalf("%d %s, want 403 %s", status, code, putRowsAccessDenied)
	}
	status, code, _ = serve(h, requestAsIdentity(putRowsRequest([]byte(threeRows), nil), "stranger"))
	if status != http.StatusNotFound || code != putRowsNotFound {
		t.Fatalf("%d %s, want 404 %s", status, code, putRowsNotFound)
	}
	if loadEvents(t, filer).CurrentSnapshot() != nil {
		t.Fatal("a refused caller committed")
	}

	// the four permissions are enough, without UpdateTable or a policy
	status, code, message := serve(h, requestAsIdentity(putRowsRequest([]byte(threeRows), nil), "writer",
		"s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation"))
	if status != http.StatusOK {
		t.Fatalf("%d %s %q, want the rows accepted", status, code, message)
	}

	// a table replaced since it was authorized takes no rows
	authorize := h.authorize
	h.authorize = func(r *http.Request, tableARN string) (*s3tables.PutRowsTable, error) {
		target, err := authorize(r, tableARN)
		if target != nil {
			target.TableUUID = "00000000-0000-0000-0000-00000000ffff"
		}
		return target, err
	}
	status, code, _ = serve(h, ownerRequest(putRowsRequest([]byte(threeRows), nil)))
	if status != http.StatusConflict || code != putRowsInvalidState {
		t.Fatalf("%d %s, want 409 %s", status, code, putRowsInvalidState)
	}
}

func TestPutRowsRefusesTables(t *testing.T) {
	h, _ := putRowsTestTable(t, "1")
	status, code, message := serve(h, ownerRequest(putRowsRequest([]byte(threeRows), nil)))
	if status != 400 || code != putRowsBadRequest || !strings.Contains(message, "format v1") {
		t.Fatalf("%d %s %q, want the v1 table refused", status, code, message)
	}
}

func TestPutRowsCatalogErrors(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{putrows.ErrTableChanged, 409, putRowsInvalidState},
		{&s3tables.S3TablesError{Type: s3tables.ErrCodeNoSuchNamespace}, 404, putRowsNotFound},
		{&s3tables.S3TablesError{Type: s3tables.ErrCodeAccessDenied}, 403, putRowsAccessDenied},
		{&s3tables.S3TablesError{Type: s3tables.ErrCodeInvalidRequest}, 400, putRowsBadRequest},
		{&s3tables.S3TablesError{Type: s3tables.ErrCodeConflict}, 409, putRowsInvalidState},
		{&s3tables.S3TablesError{Type: s3tables.ErrCodeInternalError}, 500, putRowsInternal},
		{errors.New("filer unreachable"), 500, putRowsInternal},
		{fmt.Errorf("write data file: %w", s3tables.ErrUnsupportedTable), 400, putRowsBadRequest},
	} {
		if got := putRowsCatalogError(tc.err); got.status != tc.status || got.code != tc.code {
			t.Errorf("%v: %d %s, want %d %s", tc.err, got.status, got.code, tc.status, tc.code)
		}
	}
}

func TestPutRowsCharge(t *testing.T) {
	request := func(length int64, encoding string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/tables/rows", nil)
		r.ContentLength = length
		if encoding != "" {
			r.Header.Set("Content-Encoding", encoding)
		}
		return r
	}
	// an Avro file's codec can inflate its blocks to the limit
	avroRequest := func(length int64) *http.Request {
		r := request(length, "")
		r.Header.Set("x-amz-payload-format", "AVRO")
		return r
	}
	for _, tc := range []struct {
		r     *http.Request
		limit int64
		want  int64
	}{
		{request(1000, ""), 0, putRowsBaseCharge + 5000},
		{request(1000, "gzip"), 0, putRowsBaseCharge + 1000 + 4*putRowsMaxPayload},
		{avroRequest(1000), 0, putRowsBaseCharge + 1000 + 4*putRowsMaxPayload},
		{request(-1, ""), 0, putRowsBaseCharge + 5*putRowsMaxPayload},
		{request(1<<30, ""), 0, putRowsBaseCharge + 5*putRowsMaxPayload},
		{request(1000, ""), 6000, 3000},
		{request(0, ""), 0, putRowsBaseCharge},
		{request(0, ""), 1, 1},
	} {
		if got := putRowsCharge(tc.r, tc.limit); got != tc.want {
			t.Errorf("charge of %d bytes %q under %d: %d, want %d", tc.r.ContentLength, tc.r.Header.Get("Content-Encoding"), tc.limit, got, tc.want)
		}
	}
}

// A request that finds the in-flight budget taken waits for it, then is
// refused with TooManyRequestsException, before its signature is checked.
func TestPutRowsAdmission(t *testing.T) {
	s3a := setupRoutingTestServer(t)
	s3a.option.ConcurrentUploadLimit = 1 << 20
	s3a.option.InflightUploadDataTimeout = 50 * time.Millisecond
	s3a.cb = &CircuitBreaker{s3a: s3a}
	s3a.inFlightDataLimitCond = sync.NewCond(new(sync.Mutex))
	s3a.inFlightDataSize.Store(1 << 20)
	t.Cleanup(func() { s3a.inFlightDataSize.Store(0) })

	reached := false
	w := httptest.NewRecorder()
	s3a.admitPutRows(func(http.ResponseWriter, *http.Request) { reached = true })(w, putRowsRequest([]byte(threeRows), nil))
	if reached || w.Code != http.StatusTooManyRequests || !strings.Contains(w.Body.String(), putRowsTooMany) {
		t.Fatalf("reached %v, %d %s; want 429 %s", reached, w.Code, w.Body.String(), putRowsTooMany)
	}

	s3a.inFlightDataSize.Store(0)
	w = httptest.NewRecorder()
	s3a.admitPutRows(func(w http.ResponseWriter, _ *http.Request) {
		reached = true
		if s3a.inFlightDataSize.Load() == 0 {
			t.Error("nothing reserved while the request runs")
		}
	})(w, putRowsRequest([]byte(threeRows), nil))
	if !reached || s3a.inFlightDataSize.Load() != 0 {
		t.Fatalf("reached %v, %d bytes still reserved; want the reservation released", reached, s3a.inFlightDataSize.Load())
	}
}

func withTestIdentity(ctx context.Context, name string, actions ...string) context.Context {
	ctx = s3_constants.SetIdentityNameInContext(ctx, name)
	return s3_constants.SetIdentityInContext(ctx, &struct {
		Name    string
		Actions []string
	}{Name: name, Actions: actions})
}

// POST /tables/rows signed for s3tables is PutRows on the gateway's router,
// not an unknown operation nor an S3 request on a bucket named tables.
func TestPutRowsRoute(t *testing.T) {
	router := mux.NewRouter()
	s3a := setupRoutingTestServer(t)
	s3a.registerRouter(router)

	body := threeRows
	req, _ := http.NewRequest(http.MethodPost, "http://localhost/tables/rows?tableArn="+url.QueryEscape(putRowsTestARN), strings.NewReader(body))
	signRoutingTestRequest(t, req, body, "s3tables")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "x-amz-payload-format is required") {
		t.Fatalf("%d %s, want PutRows refusing the request for its missing payload format", w.Code, w.Body.String())
	}
}

// Signature verification reads a signed payload under PutRows' own limit,
// not the 10 MiB other S3 Tables requests get.
func TestPutRowsBodyLimitForSignature(t *testing.T) {
	var limit int64
	withPutRowsBodyLimit(func(_ http.ResponseWriter, r *http.Request) {
		limit = s3_constants.GetRequestBodyLimitFromContext(r, iamRequestBodyLimit)
	})(httptest.NewRecorder(), putRowsRequest([]byte(threeRows), nil))
	if limit != putRowsMaxPayload {
		t.Fatalf("limit %d, want %d", limit, putRowsMaxPayload)
	}
}

// With no upload budget set, PutRows requests share a budget of their own.
func TestPutRowsDefaultBudget(t *testing.T) {
	s3a := setupRoutingTestServer(t)
	s3a.option.ConcurrentUploadLimit, s3a.option.ConcurrentFileUploadLimit = 0, 0
	s3a.option.InflightUploadDataTimeout = 50 * time.Millisecond
	a := s3a.newPutRowsAdmission()
	if a.cb != nil || a.own == nil || a.limit != putRowsDefaultBudget {
		t.Fatalf("admission %+v, want a budget of %d of its own", a, putRowsDefaultBudget)
	}

	a.own.inFlight = putRowsDefaultBudget
	reached := false
	w := httptest.NewRecorder()
	a.admit(func(http.ResponseWriter, *http.Request) { reached = true })(w, putRowsRequest([]byte(threeRows), nil))
	if reached || w.Code != http.StatusTooManyRequests || !strings.Contains(w.Body.String(), putRowsTooMany) {
		t.Fatalf("reached %v, %d %s; want 429 %s", reached, w.Code, w.Body.String(), putRowsTooMany)
	}

	a.own.inFlight = 0
	w = httptest.NewRecorder()
	a.admit(func(w http.ResponseWriter, r *http.Request) {
		reached = true
		if a.own.inFlight == 0 || putRowsReservationOf(r.Context()) == nil {
			t.Error("nothing reserved while the request runs")
		}
	})(w, putRowsRequest([]byte(threeRows), nil))
	if !reached || a.own.inFlight != 0 {
		t.Fatalf("reached %v, %d bytes still reserved; want the reservation released", reached, a.own.inFlight)
	}
}

// Records that outgrow what a request was charged hold more of the budget,
// putRowsMemoryFactor times what they add, as far as half the budget.
func TestPutRowsGrowsItsCharge(t *testing.T) {
	const limit = 100 << 20
	for name, a := range map[string]*putRowsAdmission{
		"own budget": {own: &putRowsLimiter{cond: sync.NewCond(new(sync.Mutex)), limit: limit}, limit: limit, timeout: 50 * time.Millisecond},
		"upload budget": func() *putRowsAdmission {
			s3a := setupRoutingTestServer(t)
			s3a.option.ConcurrentUploadLimit = limit
			s3a.option.InflightUploadDataTimeout = 50 * time.Millisecond
			s3a.cb = &CircuitBreaker{s3a: s3a}
			s3a.inFlightDataLimitCond = sync.NewCond(new(sync.Mutex))
			return s3a.newPutRowsAdmission()
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			inFlight := func() int64 {
				if a.cb != nil {
					return a.cb.s3a.inFlightDataSize.Load()
				}
				return a.own.inFlight
			}
			w := httptest.NewRecorder()
			a.admit(func(w http.ResponseWriter, r *http.Request) {
				held := putRowsReservationOf(r.Context())
				charged := held.held
				if err := held.growTo(held.decoded + (1 << 20)); err != nil {
					t.Fatal(err)
				}
				if held.held != charged+putRowsMemoryFactor<<20 || inFlight() != held.held {
					t.Errorf("held %d, %d in flight after growing by 1 MiB from %d", held.held, inFlight(), charged)
				}
				if err := held.growTo(putRowsMaxPayload); err != nil {
					t.Fatal(err)
				}
				if held.held != limit/2 {
					t.Errorf("held %d, want at most half the budget, %d", held.held, limit/2)
				}
			})(w, putRowsRequest([]byte(threeRows), nil))
			if inFlight() != 0 {
				t.Fatalf("%d bytes still reserved after the request", inFlight())
			}
		})
	}
}

// A request whose records need more memory than the budget has room for is
// answered TooManyRequestsException.
func TestPutRowsRefusedMoreMemory(t *testing.T) {
	h, filer := putRowsTestTable(t, "2")
	a := &putRowsAdmission{own: &putRowsLimiter{cond: sync.NewCond(new(sync.Mutex)), limit: 1 << 20, inFlight: 1 << 20}, limit: 1 << 20, timeout: 20 * time.Millisecond}
	r := ownerRequest(putRowsRequest([]byte(threeRows), nil))
	r = r.WithContext(context.WithValue(r.Context(), putRowsReservationKey{}, &putRowsReservation{admission: a, ctx: r.Context()}))
	status, code, message := serve(h, r)
	if status != http.StatusTooManyRequests || code != putRowsTooMany {
		t.Fatalf("%d %s %q, want 429 %s", status, code, message, putRowsTooMany)
	}
	if head := loadEvents(t, filer).CurrentSnapshot(); head != nil {
		t.Fatalf("snapshot %d committed by a refused request", head.SnapshotID)
	}
}
