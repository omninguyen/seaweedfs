package s3api

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go/table"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/putrows"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	// putRowsMaxPayload bounds, each on its own, the request body, the body
	// unzipped, and the data decoded from it: 50 MiB, as AWS does.
	putRowsMaxPayload = 50 << 20
	putRowsMaxRows    = 500_000
	// putRowsMaxPartitions is how many partitions the rows of one request may
	// fall in: each is a data file written within the request.
	putRowsMaxPartitions = 1_000
	putRowsMaxTableARN   = 2048
	// putRowsBaseCharge and putRowsMemoryFactor are the memory a request
	// holds live at its peak beside its body: a part of its own (the Parquet
	// writer and its codec) and a part that grows with the data decoded from
	// the payload (the Arrow records, then each data file). They cover what
	// BenchmarkPutRowsMemory in weed/s3api/s3tables/putrows measured with the
	// collector running continuously: for JSON about 16 to 52 MiB plus 0.3 to
	// 3.2 times the payload, strings costing the most, at most 60 MiB for an
	// 8 MiB payload and 185 MiB for a 48 MiB one; for Avro, whose binary
	// values are denser, about 14 to 50 MiB plus 2.7 to 3.9 times the data
	// decoded, at most 77 MiB for 8 MiB and 230 MiB for 48 MiB, about
	// 238 MiB at the limit. With the default GOGC the heap also carries
	// garbage, up to twice that, which the upload budget leaves out for
	// uploads too.
	putRowsBaseCharge   = 40 << 20
	putRowsMemoryFactor = 4
)

// The error codes PutRows answers with, as AWS names them.
const (
	putRowsBadRequest   = "BadRequestException"
	putRowsBadRow       = "SchemaValidationException"
	putRowsAccessDenied = "AccessDeniedException"
	putRowsNotFound     = "NotFoundException"
	putRowsInvalidState = "InvalidStateException"
	putRowsTooMany      = "TooManyRequestsException"
	putRowsInternal     = "InternalServerErrorException"
)

// putRowsChecksums are the checksums a PutRows payload may carry, by the name
// x-amz-sdk-checksum-algorithm gives them.
var putRowsChecksums = map[string]ChecksumAlgorithm{
	"CRC32":     ChecksumAlgorithmCRC32,
	"CRC32C":    ChecksumAlgorithmCRC32C,
	"CRC64NVME": ChecksumAlgorithmCRC64NVMe,
	"SHA1":      ChecksumAlgorithmSHA1,
	"SHA256":    ChecksumAlgorithmSHA256,
}

// putRowsError is a PutRows refusal: the status, AWS's error code and the
// message.
type putRowsError struct {
	status  int
	code    string
	message string
}

func (e *putRowsError) Error() string { return e.code + ": " + e.message }

func badPutRows(format string, args ...any) *putRowsError {
	return &putRowsError{http.StatusBadRequest, putRowsBadRequest, fmt.Sprintf(format, args...)}
}

var (
	errPayloadTooLarge  = errors.New("the request body is larger than 50 MiB")
	errUnzippedTooLarge = errors.New("the request body is larger than 50 MiB unzipped")
)

// putRowsHandler serves PutRows: POST /tables/rows?tableArn=..., a body of
// rows in JSON or in an Avro object container file, written to the table as
// one snapshot before it answers.
type putRowsHandler struct {
	// authorize checks the caller of r may write rows to the table tableARN
	// names.
	authorize  func(r *http.Request, tableARN string) (*s3tables.PutRowsTable, error)
	filer      filer_pb.FilerClient
	catalog    putrows.Catalog
	maxPayload int64
	limits     putrows.Limits
}

func newPutRowsHandler(tables *S3TablesApiServer) *putRowsHandler {
	return newPutRowsHandlerOn(tables.handler, tables)
}

// newPutRowsHandlerOn serves PutRows with the S3 Tables handler authorizing
// requests and a catalog of its own over filer.
func newPutRowsHandlerOn(handler *s3tables.S3TablesHandler, filer filer_pb.FilerClient) *putRowsHandler {
	return &putRowsHandler{
		authorize: func(r *http.Request, tableARN string) (*s3tables.PutRowsTable, error) {
			return handler.AuthorizePutRows(r, filer, tableARN)
		},
		filer:      filer,
		catalog:    adminCatalog{iceberg.NewServer(filer, nil)},
		maxPayload: putRowsMaxPayload,
		limits:     putrows.Limits{MaxRows: putRowsMaxRows, MaxPartitions: putRowsMaxPartitions, MaxBytes: putRowsMaxPayload},
	}
}

// registerPutRowsRoute serves PutRows on the S3 port. Before the signature
// is checked, which may read the whole body, the request reserves the memory
// it can use from the gateway's in-flight upload budget, and the body limit
// the check reads under is raised to PutRows' own.
func (s3a *S3ApiServer) registerPutRowsRoute(router *mux.Router, serviceMatcher mux.MatcherFunc, tables *S3TablesApiServer) {
	handler := newPutRowsHandler(tables)
	router.Methods(http.MethodPost).Path("/tables/rows").MatcherFunc(serviceMatcher).HandlerFunc(
		track(s3a.admitPutRows(withPutRowsBodyLimit(s3a.authenticateS3Tables(handler.ServeHTTP))), "S3Tables-PutRows"))
}

// withPutRowsBodyLimit lets signature verification, which reads the body of
// a request whose payload hash is signed, read a whole PutRows payload.
func withPutRowsBodyLimit(f http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		f(w, r.WithContext(s3_constants.SetRequestBodyLimitInContext(r.Context(), putRowsMaxPayload)))
	}
}

// putRowsDefaultBudget is the memory PutRows requests share when the gateway
// sets no upload budget (-concurrentUploadLimitMB, -concurrentFileUploadLimit):
// unlike an upload, which streams, a PutRows request holds what it reads.
const putRowsDefaultBudget = 1 << 30

// errPutRowsBusy is a request the gateway has no memory for.
var errPutRowsBusy = errors.New("the gateway is busy, retry the request")

// admitPutRows holds a request until the memory it can use fits the budget,
// and refuses it with TooManyRequestsException when it does not fit in time.
// The budget is the gateway's in-flight upload budget when it has one, else
// putRowsDefaultBudget of PutRows' own.
func (s3a *S3ApiServer) admitPutRows(f http.HandlerFunc) http.HandlerFunc {
	return s3a.newPutRowsAdmission().admit(f)
}

// putRowsAdmission admits PutRows requests against a memory budget.
type putRowsAdmission struct {
	cb      *CircuitBreaker // the upload budget, or nil for own
	own     *putRowsLimiter
	limit   int64 // the budget's bytes, 0 for no limit
	timeout time.Duration
}

func (s3a *S3ApiServer) newPutRowsAdmission() *putRowsAdmission {
	a := &putRowsAdmission{timeout: s3a.option.InflightUploadDataTimeout}
	if s3a.cb != nil && (s3a.option.ConcurrentUploadLimit != 0 || s3a.option.ConcurrentFileUploadLimit != 0) {
		a.cb, a.limit = s3a.cb, s3a.option.ConcurrentUploadLimit
	} else {
		a.limit = putRowsDefaultBudget
		a.own = &putRowsLimiter{cond: sync.NewCond(&sync.Mutex{}), limit: a.limit}
	}
	return a
}

func (a *putRowsAdmission) admit(f http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		charge := putRowsCharge(r, a.limit)
		var err error
		if a.cb != nil {
			err = a.cb.reserveUploadSlot(r.Context(), charge)
		} else {
			err = a.own.reserve(r.Context(), a.timeout, charge)
		}
		if err != nil {
			// Refused without reading the body, as an upload is.
			if r.ProtoMajor == 1 {
				w.Header().Set("Connection", "close")
			}
			glog.V(1).Infof("PutRows from %s: no room for %d bytes within %v: %v", r.RemoteAddr, charge, a.timeout, err)
			writePutRowsError(w, &putRowsError{http.StatusTooManyRequests, putRowsTooMany, errPutRowsBusy.Error()})
			return
		}
		held := &putRowsReservation{admission: a, ctx: r.Context(), held: charge, decoded: putRowsDecodedCharge(r)}
		defer func() {
			if a.cb != nil {
				a.cb.releaseUploadSlot(charge)
				a.cb.releaseUploadBytes(held.held - charge)
			} else {
				a.own.release(held.held)
			}
		}()
		f(w, r.WithContext(context.WithValue(r.Context(), putRowsReservationKey{}, held)))
	}
}

// putRowsReservation is the memory an admitted request holds of the budget,
// for decoded bytes of data, which grows as the request's records outgrow
// it. It is the request's own, not shared between goroutines.
type putRowsReservation struct {
	admission *putRowsAdmission
	ctx       context.Context
	held      int64
	decoded   int64
}

type putRowsReservationKey struct{}

func putRowsReservationOf(ctx context.Context) *putRowsReservation {
	held, _ := ctx.Value(putRowsReservationKey{}).(*putRowsReservation)
	return held
}

// growTo holds memory for records of size bytes, putRowsMemoryFactor times
// what they add to the data decoded, as far as half the budget, the most a
// request is charged.
func (h *putRowsReservation) growTo(size int64) error {
	if size <= h.decoded {
		return nil
	}
	extra := putRowsMemoryFactor * (size - h.decoded)
	if limit := h.admission.limit; limit > 0 {
		extra = min(extra, max(limit/2, 1)-h.held)
	}
	h.decoded = size
	if extra <= 0 {
		return nil
	}
	var err error
	if a := h.admission; a.cb != nil {
		err = a.cb.reserveUploadBytes(h.ctx, extra)
	} else {
		err = a.own.reserve(h.ctx, a.timeout, extra)
	}
	if err != nil {
		glog.V(1).Infof("PutRows: no room for %d more bytes within %v: %v", extra, h.admission.timeout, err)
		return errPutRowsBusy
	}
	h.held += extra
	return nil
}

// putRowsLimiter is a memory budget of PutRows' own.
type putRowsLimiter struct {
	cond     *sync.Cond
	inFlight int64
	limit    int64
}

// reserve takes n bytes, waiting up to timeout, when positive, for room.
func (l *putRowsLimiter) reserve(ctx context.Context, timeout time.Duration, n int64) error {
	l.cond.L.Lock()
	defer l.cond.L.Unlock()
	if err := util.WaitUntil(ctx, l.cond, timeout, func() bool { return util.UploadAdmits(l.inFlight, n, l.limit) }); err != nil {
		return err
	}
	l.inFlight += n
	return nil
}

func (l *putRowsLimiter) release(n int64) {
	l.cond.L.Lock()
	defer l.cond.L.Unlock()
	l.inFlight -= n
	l.cond.Broadcast()
}

// putRowsCharge is the memory a PutRows request may hold: its body, which
// checking the signature may read whole, putRowsBaseCharge, and
// putRowsMemoryFactor times the data decoded from the body, which a gzip
// body unzips, and an Avro file's codec decompresses, to up to the limit
// whatever the body's own length. Like an upload's, the charge is capped at
// half the budget.
func putRowsCharge(r *http.Request, limit int64) int64 {
	body := r.ContentLength
	if body < 0 || body > putRowsMaxPayload {
		body = putRowsMaxPayload
	}
	charge := body + putRowsBaseCharge + putRowsMemoryFactor*putRowsDecodedCharge(r)
	if limit > 0 {
		charge = min(charge, max(limit/2, 1))
	}
	return max(charge, 1)
}

// putRowsDecodedCharge is the data decoded from the body that the charge
// covers at first: the body's length, or the limit for a body that can
// inflate to it, gzip or an Avro file, whose codec can. Records that outgrow
// it grow the charge (growTo).
func putRowsDecodedCharge(r *http.Request) int64 {
	body := r.ContentLength
	if body < 0 || body > putRowsMaxPayload || isGzipEncoded(r) || r.Header.Get("x-amz-payload-format") == "AVRO" {
		return putRowsMaxPayload
	}
	return body
}

func isGzipEncoded(r *http.Request) bool {
	for _, encoding := range contentEncodings(r) {
		if encoding == "gzip" {
			return true
		}
	}
	return false
}

func contentEncodings(r *http.Request) []string {
	var out []string
	for _, value := range r.Header.Values("Content-Encoding") {
		for _, encoding := range strings.Split(value, ",") {
			if encoding = strings.ToLower(strings.TrimSpace(encoding)); encoding != "" {
				out = append(out, encoding)
			}
		}
	}
	return out
}

func (h *putRowsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	accepted, err := h.putRows(r)
	if err != nil {
		if err.status >= http.StatusInternalServerError {
			glog.Errorf("PutRows %s: %v", r.URL.Query().Get("tableArn"), err)
		} else {
			glog.V(1).Infof("PutRows %s refused: %v", r.URL.Query().Get("tableArn"), err)
		}
		writePutRowsError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]int64{"acceptedRows": accepted})
}

func (h *putRowsHandler) putRows(r *http.Request) (int64, *putRowsError) {
	query := r.URL.Query()
	tableARN := query.Get("tableArn")
	switch {
	case tableARN == "":
		return 0, badPutRows("tableArn is required")
	case len(tableARN) > putRowsMaxTableARN:
		return 0, badPutRows("tableArn is longer than %d characters", putRowsMaxTableARN)
	}
	if channel := query.Get("channelId"); channel != "" && channel != "default" {
		return 0, badPutRows("channel %q does not exist: only the default channel is supported", channel)
	}
	format := r.Header.Get("x-amz-payload-format")
	switch format {
	case "JSON", "AVRO":
	case "":
		return 0, badPutRows("x-amz-payload-format is required")
	default:
		return 0, badPutRows("payload format %q is not JSON or AVRO", format)
	}
	if strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") || r.Header.Get("X-Amz-Decoded-Content-Length") != "" {
		return 0, badPutRows("an aws-chunked body is not accepted: send the payload whole, its checksum in a header")
	}
	for _, encoding := range contentEncodings(r) {
		if encoding != "gzip" && encoding != "identity" {
			return 0, badPutRows("Content-Encoding %q is not accepted: use gzip or identity", encoding)
		}
	}
	if len(contentEncodings(r)) > 1 {
		return 0, badPutRows("a body is encoded once at most")
	}
	sum, expected, perr := putRowsChecksum(r)
	if perr != nil {
		return 0, perr
	}

	target, err := h.authorize(r, tableARN)
	if err != nil {
		return 0, putRowsCatalogError(err)
	}
	_, meta, err := h.catalog.LoadTable(r.Context(), target.BucketName, target.Namespace, target.Name)
	if err != nil {
		return 0, putRowsCatalogError(err)
	}
	if target.TableUUID != "" && meta.TableUUID().String() != target.TableUUID {
		return 0, &putRowsError{http.StatusConflict, putRowsInvalidState, "the table was replaced while the request was authorized, retry the request"}
	}
	if err := putrows.CheckTable(meta); err != nil {
		return 0, badPutRows("%v", err)
	}
	validator, err := putrows.NewValidator(meta.CurrentSchema(), meta.PartitionSpec())
	if err != nil {
		return 0, badPutRows("%v", err)
	}

	batches, perr := h.readRows(r, format, validator, sum, expected)
	if perr != nil {
		return 0, perr
	}
	defer func() {
		for _, b := range batches {
			b.Record.Release()
		}
	}()

	writer := &putrows.Writer{
		Catalog: h.catalog,
		Files:   putrows.FilerFiles{Filer: h.filer, Bucket: target.BucketName, Root: meta.Location()},
	}
	result, err := writer.Append(r.Context(), putrows.Table{Bucket: target.BucketName, Namespace: target.Namespace, Name: target.Name}, meta, batches)
	if err != nil {
		return 0, putRowsCatalogError(err)
	}
	return result.Rows, nil
}

// putRowsChecksum is the hash to sum the body with and the checksum it must
// come to: the algorithm x-amz-sdk-checksum-algorithm names, else the one
// checksum header the request carries. Every payload carries one.
func putRowsChecksum(r *http.Request) (hash.Hash, []byte, *putRowsError) {
	carried := ""
	for candidate := range putRowsChecksums {
		if r.Header.Get(putRowsChecksumHeader(candidate)) == "" {
			continue
		}
		if carried != "" {
			return nil, nil, badPutRows("the request carries more than one checksum header: send one")
		}
		carried = candidate
	}
	name := strings.ToUpper(r.Header.Get("x-amz-sdk-checksum-algorithm"))
	if name == "" {
		if carried == "" {
			return nil, nil, badPutRows("a checksum of the payload is required")
		}
		name = carried
	}
	algorithm, ok := putRowsChecksums[name]
	if !ok {
		return nil, nil, badPutRows("checksum algorithm %q is not supported", name)
	}
	if algorithm == ChecksumAlgorithmSHA1 && fips140Enforced() {
		return nil, nil, badPutRows("checksum algorithm SHA1 is not available in FIPS mode")
	}
	header := putRowsChecksumHeader(name)
	value := r.Header.Get(header)
	if value == "" {
		return nil, nil, badPutRows("%s is required with checksum algorithm %s", header, name)
	}
	sum := getCheckSumWriter(algorithm)
	expected, err := base64.StdEncoding.Strict().DecodeString(value)
	if err != nil || len(expected) != sum.Size() {
		return nil, nil, badPutRows("%s is not a base64 %s checksum", header, name)
	}
	return sum, expected, nil
}

func putRowsChecksumHeader(algorithm string) string {
	return "x-amz-checksum-" + strings.ToLower(algorithm)
}

// readRows reads the rows of the body, in format, checked against its
// checksum and the payload limits, into batches of the table's columns. On an
// error no batch is returned.
func (h *putRowsHandler) readRows(r *http.Request, format string, validator *putrows.Validator, sum hash.Hash, expected []byte) ([]putrows.Batch, *putRowsError) {
	if r.Body == nil {
		return nil, badPutRows("the payload has no rows")
	}
	body := io.TeeReader(&cappedReader{r: r.Body, left: h.maxPayload, err: errPayloadTooLarge}, sum)
	payload := body
	gzipped := isGzipEncoded(r)
	if gzipped {
		zr, err := gzip.NewReader(body)
		if err != nil {
			return nil, h.bodyError(body, sum, expected, gzipped, err)
		}
		defer zr.Close()
		payload = &cappedReader{r: zr, left: h.maxPayload, err: errUnzippedTooLarge}
	}

	limits := h.limits
	if held := putRowsReservationOf(r.Context()); held != nil {
		limits.Charged, limits.Grow = held.decoded, held.growTo
	}
	var batches []putrows.Batch
	var err error
	if format == "AVRO" {
		opts := putrows.AvroOptions{Compressed: isGzipEncoded(r), MaxDecodedBytes: h.maxPayload}
		batches, err = validator.ReadAvro(payload, memory.DefaultAllocator, limits, opts)
	} else {
		batches, err = validator.Read(payload, memory.DefaultAllocator, limits)
	}
	if err != nil {
		return nil, h.bodyError(body, sum, expected, gzipped, err)
	}
	release := func() {
		for _, b := range batches {
			b.Record.Release()
		}
	}
	// the checksum covers the whole body, past what the rows took of it
	if perr := h.bodyError(body, sum, expected, gzipped, nil); perr != nil {
		release()
		return nil, perr
	}
	return batches, nil
}

// bodyError reads what is left of body and answers for the payload: a body
// over the limit, then a checksum that does not match, then readErr, what
// reading the rows ran into. With neither it is nil.
func (h *putRowsHandler) bodyError(body io.Reader, sum hash.Hash, expected []byte, gzipped bool, readErr error) *putRowsError {
	_, drainErr := io.Copy(io.Discard, body)
	switch {
	case errors.Is(readErr, errPayloadTooLarge), errors.Is(drainErr, errPayloadTooLarge):
		return badPutRows("%v", errPayloadTooLarge)
	case drainErr != nil:
		return badPutRows("the request body could not be read: %v", drainErr)
	case !bytes.Equal(sum.Sum(nil), expected):
		return badPutRows("the checksum does not match the payload")
	case readErr == nil:
		return nil
	}
	var formatErr *putrows.FormatError
	var schemaErr *putrows.SchemaError
	var limitErr *putrows.LimitError
	var corrupt flate.CorruptInputError
	switch {
	case errors.As(readErr, &schemaErr):
		return &putRowsError{http.StatusBadRequest, putRowsBadRow, schemaErr.Error()}
	case errors.As(readErr, &formatErr), errors.As(readErr, &limitErr), errors.Is(readErr, errUnzippedTooLarge):
		return badPutRows("%v", readErr)
	case errors.Is(readErr, errPutRowsBusy):
		return &putRowsError{http.StatusTooManyRequests, putRowsTooMany, readErr.Error()}
	case gzipped && (errors.Is(readErr, gzip.ErrHeader) || errors.Is(readErr, gzip.ErrChecksum) || errors.As(readErr, &corrupt) || errors.Is(readErr, io.ErrUnexpectedEOF)):
		return badPutRows("the body is not valid gzip: %v", readErr)
	}
	return badPutRows("the request body could not be read: %v", readErr)
}

// putRowsCatalogError answers for an error of the catalog or the writer.
func putRowsCatalogError(err error) *putRowsError {
	switch {
	case errors.Is(err, putrows.ErrTableChanged):
		return &putRowsError{http.StatusConflict, putRowsInvalidState, err.Error() + ", retry the request"}
	case errors.Is(err, s3tables.ErrUnsupportedTable):
		return badPutRows("%v", err)
	}
	status := http.StatusInternalServerError
	var tableErr *s3tables.S3TablesError
	var reqErr iceberg.RequestError
	switch {
	case errors.As(err, &tableErr):
		switch tableErr.Type {
		case s3tables.ErrCodeNoSuchBucket, s3tables.ErrCodeNoSuchNamespace, s3tables.ErrCodeNoSuchTable:
			status = http.StatusNotFound
		case s3tables.ErrCodeAccessDenied:
			status = http.StatusForbidden
		case s3tables.ErrCodeInvalidRequest:
			status = http.StatusBadRequest
		case s3tables.ErrCodeConflict:
			status = http.StatusConflict
		}
	case errors.As(err, &reqErr):
		status = reqErr.Status()
	}
	switch {
	case status == http.StatusNotFound:
		return &putRowsError{status, putRowsNotFound, err.Error()}
	case status == http.StatusForbidden:
		return &putRowsError{status, putRowsAccessDenied, err.Error()}
	case status == http.StatusConflict:
		return &putRowsError{status, putRowsInvalidState, err.Error() + ", retry the request"}
	case status >= 400 && status < 500:
		return &putRowsError{http.StatusBadRequest, putRowsBadRequest, err.Error()}
	}
	return &putRowsError{http.StatusInternalServerError, putRowsInternal, err.Error()}
}

func writePutRowsError(w http.ResponseWriter, err *putRowsError) {
	w.Header().Set("X-Amzn-ErrorType", err.code)
	writeS3TablesError(w, err.status, err.code, err.message)
}

// cappedReader reads at most left bytes of r, and answers err when r holds
// more.
type cappedReader struct {
	r    io.Reader
	left int64
	err  error
}

func (c *cappedReader) Read(p []byte) (int, error) {
	if c.left <= 0 {
		var one [1]byte
		if n, err := c.r.Read(one[:]); n > 0 {
			return 0, c.err
		} else if err != nil {
			return 0, err
		}
		return 0, nil
	}
	if int64(len(p)) > c.left {
		p = p[:c.left]
	}
	n, err := c.r.Read(p)
	c.left -= int64(n)
	return n, err
}

// adminCatalog is the catalog a PutRows request reads and commits the table
// through: as the admin account, detached from the caller, whose PutRows
// permissions the request checked already. The caller's identity stays out
// of the catalog's context, so neither its grants nor its policies decide a
// commit it was authorized for, and the request's audit record keeps its name.
type adminCatalog struct{ server *iceberg.Server }

func (c adminCatalog) LoadTable(ctx context.Context, bucket string, namespace []string, name string) (string, table.Metadata, error) {
	return c.server.LoadTable(callerlessContext{ctx}, bucket, namespace, name, s3_constants.AccountAdminId)
}

func (c adminCatalog) CommitTable(ctx context.Context, bucket string, namespace []string, name string, commit *iceberg.TableCommit) (*iceberg.CommitTableResponse, error) {
	return c.server.CommitTable(callerlessContext{ctx}, bucket, namespace, name, s3_constants.AccountAdminId, commit)
}

// callerlessContext keeps a context's deadline and cancellation and none of
// its values.
type callerlessContext struct{ context.Context }

func (callerlessContext) Value(any) any { return nil }
