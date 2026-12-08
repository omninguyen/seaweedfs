package s3api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	icebergtypes "github.com/apache/iceberg-go"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awss3tables "github.com/aws/aws-sdk-go-v2/service/s3tables"
	awstypes "github.com/aws/aws-sdk-go-v2/service/s3tables/types"
	"github.com/aws/smithy-go"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// sdkFixtures holds what boto3 and the AWS CLI sent for PutRows and
// GetChannel, and the responses they were answered with
// (test/s3tables/sdk_fixtures/README.md).
const sdkFixtures = "../../test/s3tables/sdk_fixtures"

type rowsFixture struct {
	name      string
	Client    string `json:"client"`
	Operation string `json:"operation"`
	Request   struct {
		Method       string            `json:"method"`
		Host         string            `json:"host"`
		Path         string            `json:"path"`
		Query        string            `json:"query"`
		Headers      map[string]string `json:"headers"`
		Body         string            `json:"body"`
		BodyEncoding string            `json:"bodyEncoding"`
	} `json:"request"`
	Response string          `json:"response"`
	Parsed   json.RawMessage `json:"parsed"`
}

type responseFixture struct {
	Status  int               `json:"status"`
	Headers map[string]string `json:"headers"`
	Body    json.RawMessage   `json:"body"`
}

func loadRequestFixtures(t *testing.T) []rowsFixture {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(sdkFixtures, "requests", "*.json"))
	if err != nil || len(paths) == 0 {
		t.Fatalf("no request fixtures in %s: %v", sdkFixtures, err)
	}
	sort.Strings(paths)
	var fixtures []rowsFixture
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		f := rowsFixture{name: strings.TrimSuffix(filepath.Base(path), ".json")}
		if err := json.Unmarshal(data, &f); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		fixtures = append(fixtures, f)
	}
	return fixtures
}

func loadResponseFixture(t *testing.T, name string) responseFixture {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(sdkFixtures, "responses", name+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var f responseFixture
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return f
}

func (f rowsFixture) body(t *testing.T) []byte {
	t.Helper()
	if f.Request.BodyEncoding == "base64" {
		data, err := base64.StdEncoding.DecodeString(f.Request.Body)
		if err != nil {
			t.Fatalf("%s: %v", f.name, err)
		}
		return data
	}
	return []byte(f.Request.Body)
}

// httpRequest is the request f records, as it reaches the gateway: the
// placeholders of its signing time and signature left in, which routing does
// not read.
func (f rowsFixture) httpRequest(t *testing.T) *http.Request {
	t.Helper()
	host := strings.ReplaceAll(f.Request.Host, "<port>", "8333")
	target := "http://" + host + f.Request.Path
	if f.Request.Query != "" {
		target += "?" + f.Request.Query
	}
	r, err := http.NewRequest(f.Request.Method, target, bytes.NewReader(f.body(t)))
	if err != nil {
		t.Fatalf("%s: %v", f.name, err)
	}
	for k, v := range f.Request.Headers {
		if k == "host" || k == "content-length" {
			continue
		}
		r.Header.Set(k, v)
	}
	return r
}

// Every request boto3 and the AWS CLI send for PutRows and GetChannel reaches
// its operation, whatever the client's endpoint: an override as the user gave
// it, or with the table's account prefixed, as the SDK's endpoint rules do to
// an override whose host starts with "putrows.", even where that host is a
// virtual-hosted bucket domain of the gateway.
func TestRowsRoutesTakeSDKRequests(t *testing.T) {
	for _, domain := range []string{"", "seaweedfs.internal", "putrows.seaweedfs.internal"} {
		router := mux.NewRouter()
		s3a := setupRoutingTestServer(t)
		s3a.option.DomainName = domain
		s3a.registerRouter(router)
		for _, f := range loadRequestFixtures(t) {
			var match mux.RouteMatch
			if !router.Match(f.httpRequest(t), &match) || match.Route == nil {
				t.Errorf("domain %q: %s matches no route", domain, f.name)
				continue
			}
			if got, want := match.Route.GetName(), "S3Tables-"+f.Operation; got != want {
				t.Errorf("domain %q: %s routes to %q, want %q", domain, f.name, got, want)
			}
		}
	}
}

// An S3 request on a bucket named "tables", for objects named "rows" and
// "channel", is an S3 request: only one signed for s3tables reaches the data
// plane.
func TestRowsRoutesLeaveS3ObjectsAlone(t *testing.T) {
	router := mux.NewRouter()
	s3a := setupRoutingTestServer(t)
	s3a.registerRouter(router)
	arn := "tableArn=arn%3Aaws%3As3tables%3Aus-east-1%3A111122223333%3Abucket%2Ffixtures%2Ftable%2Fns%2Fevents"
	for _, tc := range []struct {
		method, target, service string
	}{
		{http.MethodGet, "/tables/channel", "s3"},
		{http.MethodGet, "/tables/channel?" + arn, "s3"},
		{http.MethodGet, "/tables/channel", ""},
		{http.MethodPost, "/tables/rows?uploads", "s3"},
		{http.MethodPost, "/tables/rows?" + arn, "s3"},
		{http.MethodPost, "/tables/rows?" + arn, ""},
		{http.MethodPut, "/tables/rows", "s3"},
		{http.MethodHead, "/tables/channel", "s3"},
	} {
		r := httptest.NewRequest(tc.method, "http://127.0.0.1:8333"+tc.target, nil)
		if tc.service != "" {
			signRoutingTestRequest(t, r, "", tc.service)
		}
		var match mux.RouteMatch
		router.Match(r, &match)
		if match.Route != nil && strings.HasPrefix(match.Route.GetName(), "S3Tables-") {
			t.Errorf("%s %s signed for %q routes to %s", tc.method, tc.target, tc.service, match.Route.GetName())
		}
	}
}

// rowsTestHandler checks requests as an authorized caller of a table that
// exists, or as authorize decides when it is given.
func rowsTestHandler(authorize func(r *http.Request, tableARN string) (*s3tables.PutRowsTable, error)) *rowsHandler {
	if authorize == nil {
		authorize = func(*http.Request, string) (*s3tables.PutRowsTable, error) {
			return &s3tables.PutRowsTable{BucketName: "fixtures", Namespace: []string{"ns"}, Name: "events"}, nil
		}
	}
	iam := &IdentityAccessManagement{}
	return &rowsHandler{authorizePutRows: authorize, authorizeGetChannel: authorize, chunkedReader: iam.newChunkedReader}
}

type rowsAnswer struct {
	status  int
	code    string
	message string
}

func serveRows(h *rowsHandler, r *http.Request) rowsAnswer {
	w := httptest.NewRecorder()
	if r.Method == http.MethodGet {
		h.getChannel(w, r)
	} else {
		h.putRows(w, r)
	}
	var envelope struct {
		Type    string `json:"__type"`
		Message string `json:"message"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &envelope)
	return rowsAnswer{w.Code, envelope.Type, envelope.Message}
}

// What boto3 and the AWS CLI send passes every check, the payload's checksum
// of each algorithm included, and reaches the point where rows would be
// admitted; the same request with a byte of its payload changed does not.
func TestPutRowsChecksSDKPayloads(t *testing.T) {
	h := rowsTestHandler(nil)
	algorithms := map[string]bool{}
	for _, f := range loadRequestFixtures(t) {
		if f.Operation != "PutRows" {
			continue
		}
		got := serveRows(h, f.httpRequest(t))
		if got.status != http.StatusNotImplemented || got.code != rowsNotImplemented {
			t.Errorf("%s: %+v, want 501 %s", f.name, got, rowsNotImplemented)
		}
		algorithms[f.Request.Headers["x-amz-sdk-checksum-algorithm"]] = true

		r := f.httpRequest(t)
		body := f.body(t)
		body[0] ^= 1
		r.Body = httpBody(body)
		if got := serveRows(h, r); got.status != http.StatusBadRequest || !strings.Contains(got.message, "does not match its") {
			t.Errorf("%s with a changed payload: %+v, want a checksum mismatch", f.name, got)
		}
	}
	for _, algorithm := range []string{"CRC32", "CRC32C", "CRC64NVME", "SHA1", "SHA256"} {
		if !algorithms[algorithm] {
			t.Errorf("no fixture carries a %s checksum", algorithm)
		}
	}
}

func httpBody(data []byte) *bytesReadCloser { return &bytesReadCloser{bytes.NewReader(data)} }

type bytesReadCloser struct{ *bytes.Reader }

func (bytesReadCloser) Close() error { return nil }

// putRowsRequest is a PutRows request for rows with a CRC32 checksum in a
// header, before any change a test makes.
func putRowsRequest(rows string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/tables/rows?tableArn=arn%3Aaws%3As3tables%3Aus-east-1%3A000000000000%3Abucket%2Fwarehouse%2Ftable%2Fsales%2Fevents", strings.NewReader(rows))
	r.Header.Set("x-amz-payload-format", "JSON")
	r.Header.Set("x-amz-sdk-checksum-algorithm", "CRC32")
	r.Header.Set("x-amz-checksum-crc32", crc32Base64(rows))
	return r
}

func crc32Base64(data string) string {
	sum := crc32.ChecksumIEEE([]byte(data))
	return base64.StdEncoding.EncodeToString([]byte{byte(sum >> 24), byte(sum >> 16), byte(sum >> 8), byte(sum)})
}

// awsChunked is rows framed as an unsigned aws-chunked body, its CRC32 in
// the trailer.
func awsChunked(rows, trailerChecksum string) *http.Request {
	body := fmt.Sprintf("%x\r\n%s\r\n0\r\nx-amz-checksum-crc32:%s\r\n\r\n", len(rows), rows, trailerChecksum)
	r := putRowsRequest(body)
	r.Header.Del("x-amz-checksum-crc32")
	r.Header.Set("Content-Encoding", "aws-chunked")
	r.Header.Set("X-Amz-Content-Sha256", streamingUnsignedPayload)
	r.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
	r.Header.Set("X-Amz-Decoded-Content-Length", fmt.Sprint(len(rows)))
	return r
}

func TestPutRowsRefusals(t *testing.T) {
	const rows = "{\"id\":1}\n"
	h := rowsTestHandler(nil)
	for name, tc := range map[string]struct {
		request func() *http.Request
		status  int
		code    string
		message string
	}{
		"a checksum in an aws-chunked trailer": {func() *http.Request { return awsChunked(rows, crc32Base64(rows)) },
			http.StatusNotImplemented, rowsNotImplemented, "does not admit rows yet"},
		"a wrong checksum in an aws-chunked trailer": {func() *http.Request { return awsChunked(rows, crc32Base64("other")) },
			http.StatusBadRequest, rowsBadRequest, "could not be read"},
		"an aws-chunked body with no trailer": {func() *http.Request {
			r := awsChunked(rows, crc32Base64(rows))
			r.Header.Del("X-Amz-Trailer")
			return r
		}, http.StatusBadRequest, rowsBadRequest, "x-amz-trailer names none"},
		"an aws-chunked body with a checksum header too": {func() *http.Request {
			r := awsChunked(rows, crc32Base64(rows))
			r.Header.Set("x-amz-checksum-crc32", crc32Base64(rows))
			return r
		}, http.StatusBadRequest, rowsBadRequest, "more than one checksum"},
		"a gzip payload": {func() *http.Request {
			r := putRowsRequest(rows)
			r.Header.Set("Content-Encoding", "gzip")
			return r
		}, http.StatusNotImplemented, rowsNotImplemented, ""},
		"no checksum": {func() *http.Request {
			r := putRowsRequest(rows)
			r.Header.Del("x-amz-checksum-crc32")
			r.Header.Del("x-amz-sdk-checksum-algorithm")
			return r
		}, http.StatusBadRequest, rowsBadRequest, "checksum of the payload is required"},
		"a declared algorithm without its checksum": {func() *http.Request {
			r := putRowsRequest(rows)
			r.Header.Set("x-amz-sdk-checksum-algorithm", "SHA256")
			return r
		}, http.StatusBadRequest, rowsBadRequest, "checksum headers are invalid"},
		"two checksums": {func() *http.Request {
			r := putRowsRequest(rows)
			r.Header.Del("x-amz-sdk-checksum-algorithm")
			r.Header.Set("x-amz-checksum-crc32c", "AAAAAA==")
			return r
		}, http.StatusBadRequest, rowsBadRequest, "checksum headers are invalid"},
		"a checksum of the wrong length": {func() *http.Request {
			r := putRowsRequest(rows)
			r.Header.Set("x-amz-checksum-crc32", "AAAA")
			return r
		}, http.StatusBadRequest, rowsBadRequest, "checksum headers are invalid"},
		"an empty payload": {func() *http.Request { return putRowsRequest("") },
			http.StatusBadRequest, rowsBadRequest, "payload is empty"},
		"a payload over 50 MiB": {func() *http.Request {
			big := strings.Repeat("x", rowsMaxPayload+1)
			r := putRowsRequest(big)
			return r
		}, http.StatusBadRequest, rowsBadRequest, "larger than 50 MiB"},
		"an encoding other than gzip": {func() *http.Request {
			r := putRowsRequest(rows)
			r.Header.Set("Content-Encoding", "br")
			return r
		}, http.StatusBadRequest, rowsBadRequest, `"br" is not supported`},
		"gzip twice": {func() *http.Request {
			r := putRowsRequest(rows)
			r.Header.Set("Content-Encoding", "gzip, gzip")
			return r
		}, http.StatusBadRequest, rowsBadRequest, "encoded more than once"},
		"no payload format": {func() *http.Request {
			r := putRowsRequest(rows)
			r.Header.Del("x-amz-payload-format")
			return r
		}, http.StatusBadRequest, rowsBadRequest, "x-amz-payload-format is required"},
		"another payload format": {func() *http.Request {
			r := putRowsRequest(rows)
			r.Header.Set("x-amz-payload-format", "CSV")
			return r
		}, http.StatusBadRequest, rowsBadRequest, `"CSV" is not JSON or AVRO`},
	} {
		t.Run(name, func(t *testing.T) {
			got := serveRows(h, tc.request())
			if got.status != tc.status || got.code != tc.code || !strings.Contains(got.message, tc.message) {
				t.Fatalf("%+v, want %d %s about %q", got, tc.status, tc.code, tc.message)
			}
		})
	}
}

// Both operations take the table in tableArn, and only the default channel.
func TestRowsTargetRefusals(t *testing.T) {
	h := rowsTestHandler(nil)
	arn := "arn%3Aaws%3As3tables%3Aus-east-1%3A000000000000%3Abucket%2Fwarehouse%2Ftable%2Fsales%2Fevents"
	for _, method := range []string{http.MethodPost, http.MethodGet} {
		for query, message := range map[string]string{
			"":                                      "tableArn is required",
			"tableArn=":                             "tableArn is required",
			"tableArn=" + arn + "&tableArn=" + arn:  "more than once",
			"tableArn=" + strings.Repeat("a", 2049): "longer than 2048",
			"tableArn=" + arn + "&channelId=other":  `channel "other" is not supported`,
			"tableArn=" + arn + "&channelId=default&channelId=default":  "more than once",
			"tableArn=" + arn + "&channelId=" + strings.Repeat("a", 65): "longer than 64",
		} {
			r := putRowsRequest("{}\n")
			r.Method = method
			r.URL.RawQuery = query
			if got := serveRows(h, r); got.status != http.StatusBadRequest || got.code != rowsBadRequest || !strings.Contains(got.message, message) {
				t.Errorf("%s ?%.40s: %+v, want BadRequestException about %q", method, query, got, message)
			}
		}
	}
}

// A refusal of the S3 Tables handler is answered in the codes of the SDK
// model, and GetChannel finds no channel on a table it may read.
func TestRowsAccessAnswers(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{&s3tables.S3TablesError{Type: s3tables.ErrCodeAccessDenied, Message: "needs s3tables:PutTableData"}, http.StatusForbidden, rowsAccessDenied},
		{&s3tables.S3TablesError{Type: s3tables.ErrCodeNoSuchTable, Message: "table not found"}, http.StatusNotFound, rowsNotFound},
		{&s3tables.S3TablesError{Type: s3tables.ErrCodeInvalidRequest, Message: "invalid table ARN"}, http.StatusBadRequest, rowsBadRequest},
		{&s3tables.S3TablesError{Type: s3tables.ErrCodeInternalError, Message: "filer down"}, http.StatusInternalServerError, rowsInternal},
		{errors.New("filer down"), http.StatusInternalServerError, rowsInternal},
	} {
		h := rowsTestHandler(func(*http.Request, string) (*s3tables.PutRowsTable, error) { return nil, tc.err })
		for _, method := range []string{http.MethodPost, http.MethodGet} {
			r := putRowsRequest("{}\n")
			r.Method = method
			if got := serveRows(h, r); got.status != tc.status || got.code != tc.code {
				t.Errorf("%s refused with %v: %+v, want %d %s", method, tc.err, got, tc.status, tc.code)
			}
		}
	}
	r := putRowsRequest("{}\n")
	r.Method = http.MethodGet
	if got := serveRows(rowsTestHandler(nil), r); got.status != http.StatusNotFound || got.code != rowsNotFound {
		t.Errorf("GetChannel: %+v, want 404 %s", got, rowsNotFound)
	}
}

type rowsTestFiler struct{ client filer_pb.SeaweedFilerClient }

func (f rowsTestFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f.client)
}

// The AWS SDK for Go, signing with SigV4, reaches both operations through
// the gateway's authentication: PutRows is checked as far as admission and
// GetChannel finds no channel.
func TestRowsWithSDK(t *testing.T) {
	ctx := context.Background()
	fs := s3tablestest.Start(t)
	filer := rowsTestFiler{fs.Client}
	manager, client := s3tables.NewManager(), s3tables.NewManagerClient(fs.Client)
	var bucket s3tables.CreateTableBucketResponse
	if err := manager.Execute(ctx, client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "warehouse"}, &bucket, ""); err != nil {
		t.Fatalf("create table bucket: %v", err)
	}
	if err := manager.Execute(ctx, client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: bucket.ARN, Namespace: []string{"sales"}}, nil, ""); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	schema := icebergtypes.NewSchema(0, icebergtypes.NestedField{ID: 1, Name: "id", Type: icebergtypes.PrimitiveTypes.Int64, Required: true})
	if _, _, err := iceberg.NewServer(filer, nil).CreateTable(ctx, "warehouse", []string{"sales"}, iceberg.CreateTableRequest{Name: "events", Schema: schema}, ""); err != nil {
		t.Fatalf("create table: %v", err)
	}
	handler := s3tables.NewS3TablesHandler()
	handler.SetDefaultAllow(false)

	s3a := setupRoutingTestServer(t)
	h := newRowsHandlerOn(handler, filer, s3a.iam)
	signed := func(r *http.Request, _ *mux.RouteMatch) bool { return isS3TablesSignedRequest(r) }
	router := mux.NewRouter()
	router.Methods(http.MethodPost).Path("/tables/rows").MatcherFunc(signed).HandlerFunc(withRowsBodyLimit(s3a.authenticateS3Tables(h.putRows)))
	router.Methods(http.MethodGet).Path("/tables/channel").MatcherFunc(signed).HandlerFunc(s3a.authenticateS3Tables(h.getChannel))
	server := httptest.NewServer(router)
	t.Cleanup(server.Close)
	sdk := awss3tables.New(awss3tables.Options{
		Region:       "us-east-1",
		BaseEndpoint: aws.String(server.URL),
		Credentials:  credentials.NewStaticCredentialsProvider(routingTestAccessKey, routingTestSecretKey, ""),
		HTTPClient:   server.Client(),
	})
	arn := "arn:aws:s3tables:us-east-1:000000000000:bucket/warehouse/table/sales/events"

	_, err := sdk.PutRows(ctx, &awss3tables.PutRowsInput{TableARN: aws.String(arn), Payload: []byte("{\"id\":1}\n"), PayloadFormat: awstypes.PayloadFormatJson})
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != rowsNotImplemented {
		t.Fatalf("PutRows: %v, want %s", err, rowsNotImplemented)
	}
	_, err = sdk.GetChannel(ctx, &awss3tables.GetChannelInput{TableARN: aws.String(arn)})
	var notFound *awstypes.NotFoundException
	if !errors.As(err, &notFound) {
		t.Fatalf("GetChannel: %v, want NotFoundException", err)
	}
	_, err = sdk.GetChannel(ctx, &awss3tables.GetChannelInput{TableARN: aws.String(strings.Replace(arn, "events", "missing", 1))})
	if !errors.As(err, &notFound) || !strings.Contains(notFound.ErrorMessage(), "table not found") {
		t.Fatalf("GetChannel of a missing table: %v, want NotFoundException", err)
	}
}

// The responses of the fixtures are what the gateway writes, and what boto3,
// the AWS CLI and the AWS SDK for Go read from them: each client's reading,
// recorded when the requests were captured, and the Go SDK's, read here.
func TestRowsResponsesReadBySDKs(t *testing.T) {
	type parsed struct {
		Result map[string]any `json:"result"`
		Error  string         `json:"error"`
	}
	for _, f := range loadRequestFixtures(t) {
		response := loadResponseFixture(t, f.Response)
		var got parsed
		if err := json.Unmarshal(f.Parsed, &got); err != nil {
			t.Fatalf("%s: %v", f.name, err)
		}
		var body map[string]any
		if err := json.Unmarshal(response.Body, &body); err != nil {
			t.Fatalf("%s: %v", f.Response, err)
		}
		if response.Status == http.StatusOK {
			if !reflect.DeepEqual(got.Result, body) {
				t.Errorf("%s read %v from %s, want %v", f.name, got.Result, f.Response, body)
			}
		} else if got.Error != body["__type"] {
			t.Errorf("%s read error %q from %s, want %q", f.name, got.Error, f.Response, body["__type"])
		}
	}

	// the gateway writes errors as the fixtures have them
	w := httptest.NewRecorder()
	writeS3TablesError(w, http.StatusNotFound, rowsNotFound, "The channel default does not exist")
	notFound := loadResponseFixture(t, "not-found")
	if w.Code != notFound.Status || w.Header().Get("Content-Type") != notFound.Headers["Content-Type"] {
		t.Errorf("error written as %d %s, the fixture has %d %s", w.Code, w.Header().Get("Content-Type"), notFound.Status, notFound.Headers["Content-Type"])
	}
	var written, fixture map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &written)
	_ = json.Unmarshal(notFound.Body, &fixture)
	if !reflect.DeepEqual(written, fixture) {
		t.Errorf("error written as %v, the fixture has %v", written, fixture)
	}

	var serving string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f := loadResponseFixture(t, serving)
		for k, v := range f.Headers {
			w.Header().Set(k, v)
		}
		w.WriteHeader(f.Status)
		_, _ = w.Write(f.Body)
	}))
	t.Cleanup(server.Close)
	sdk := awss3tables.New(awss3tables.Options{
		Region:           "us-east-1",
		BaseEndpoint:     aws.String(server.URL),
		Credentials:      credentials.NewStaticCredentialsProvider("AKIAIOSFODNN7EXAMPLE", "secret", ""),
		HTTPClient:       server.Client(),
		RetryMaxAttempts: 1,
	})
	ctx := context.Background()
	arn := aws.String("arn:aws:s3tables:us-east-1:111122223333:bucket/fixtures/table/ns/events")
	putRows := func() error {
		_, err := sdk.PutRows(ctx, &awss3tables.PutRowsInput{TableARN: arn, Payload: []byte("{}\n"), PayloadFormat: awstypes.PayloadFormatJson})
		return err
	}
	getChannel := func() error {
		_, err := sdk.GetChannel(ctx, &awss3tables.GetChannelInput{TableARN: arn})
		return err
	}

	serving = "put-rows-accepted"
	if out, err := sdk.PutRows(ctx, &awss3tables.PutRowsInput{TableARN: arn, Payload: []byte("{}\n"), PayloadFormat: awstypes.PayloadFormatJson}); err != nil || aws.ToInt64(out.AcceptedRows) != 2 {
		t.Errorf("PutRows: %+v %v, want 2 rows accepted", out, err)
	}
	serving = "get-channel-active"
	if out, err := sdk.GetChannel(ctx, &awss3tables.GetChannelInput{TableARN: arn}); err != nil || out.State != awstypes.ChannelStateActive || aws.ToInt64(out.ApproximateNumberOfBufferedRows) != 2 {
		t.Errorf("GetChannel: %+v %v, want active with 2 rows", out, err)
	}
	serving = "get-channel-failing"
	if out, err := sdk.GetChannel(ctx, &awss3tables.GetChannelInput{TableARN: arn}); err != nil || out.State != awstypes.ChannelStateFailing || out.ErrorCode != awstypes.ChannelErrorCodeKmsKeyDisabled {
		t.Errorf("GetChannel: %+v %v, want failing with kms_key_disabled", out, err)
	}
	for name, tc := range map[string]struct {
		call func() error
		want any
	}{
		"bad-request":       {putRows, new(*awstypes.BadRequestException)},
		"access-denied":     {putRows, new(*awstypes.AccessDeniedException)},
		"not-found":         {getChannel, new(*awstypes.NotFoundException)},
		"forbidden":         {getChannel, new(*awstypes.ForbiddenException)},
		"too-many-requests": {putRows, new(*awstypes.TooManyRequestsException)},
	} {
		serving = name
		if err := tc.call(); !errors.As(err, tc.want) {
			t.Errorf("%s: %v, want %T", name, err, tc.want)
		}
	}
	serving = "invalid-state"
	var apiErr smithy.APIError
	if err := putRows(); !errors.As(err, &apiErr) || apiErr.ErrorCode() != "InvalidStateException" {
		t.Errorf("invalid-state: %v, want InvalidStateException", err)
	}
}
