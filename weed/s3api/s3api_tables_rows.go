package s3api

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// The S3 Tables data plane: PutRows and GetChannel on two literal routes of
// the S3 port, as the row ingestion design lays them out.
// A request is authenticated, authorized against the table its tableArn
// names and, for PutRows, checked for its payload format and checksum. Rows
// are not admitted yet: admission into the table's write-ahead log comes with
// the validator. Until then PutRows answers 501 after those checks, and
// GetChannel finds no channel, which only the first admitted batch creates.

const (
	// rowsMaxPayload is the largest PutRows payload, as AWS limits it.
	rowsMaxPayload = 50 << 20
	// rowsMaxTableARN and rowsMaxChannelID are the model's limits.
	rowsMaxTableARN  = 2048
	rowsMaxChannelID = 64
	// rowsDefaultChannel is the one channel a table has.
	rowsDefaultChannel = "default"
)

// The error codes the data plane answers with: the SDK model's, and
// NotImplementedException, which the model does not have, for rows SeaweedFS
// does not admit yet.
const (
	rowsBadRequest     = "BadRequestException"
	rowsAccessDenied   = "AccessDeniedException"
	rowsNotFound       = "NotFoundException"
	rowsInternal       = "InternalServerErrorException"
	rowsNotImplemented = "NotImplementedException"
)

// rowsError is a refusal: its status, error code and message.
type rowsError struct {
	status  int
	code    string
	message string
}

func (e *rowsError) Error() string { return e.code + ": " + e.message }

func badRows(format string, args ...any) *rowsError {
	return &rowsError{http.StatusBadRequest, rowsBadRequest, fmt.Sprintf(format, args...)}
}

// rowsHandler serves PutRows and GetChannel.
type rowsHandler struct {
	// authorizePutRows and authorizeGetChannel check that the caller of r may
	// call the operation on the table tableARN names.
	authorizePutRows    func(r *http.Request, tableARN string) (*s3tables.PutRowsTable, error)
	authorizeGetChannel func(r *http.Request, tableARN string) (*s3tables.PutRowsTable, error)
	// chunkedReader decodes an aws-chunked body, checking its chunk
	// signatures and trailing checksum as it reads.
	chunkedReader func(r *http.Request) (io.ReadCloser, s3err.ErrorCode)
}

func newRowsHandler(s3a *S3ApiServer, tables *S3TablesApiServer) *rowsHandler {
	return newRowsHandlerOn(tables.handler, tables, s3a.iam)
}

// newRowsHandlerOn serves the data plane with handler authorizing requests
// against the tables of filer, and iam checking aws-chunked bodies.
func newRowsHandlerOn(handler *s3tables.S3TablesHandler, filer s3tables.FilerClient, iam *IdentityAccessManagement) *rowsHandler {
	return &rowsHandler{
		authorizePutRows: func(r *http.Request, tableARN string) (*s3tables.PutRowsTable, error) {
			return handler.AuthorizePutRows(r, filer, tableARN)
		},
		authorizeGetChannel: func(r *http.Request, tableARN string) (*s3tables.PutRowsTable, error) {
			return handler.AuthorizeGetChannel(r, filer, tableARN)
		},
		chunkedReader: iam.newChunkedReader,
	}
}

// registerRowsRoutes serves PutRows and GetChannel. The table bucket tableArn
// names is the bucket the circuit breaker charges, which limits it only while
// the breaker is enabled globally. Signature verification, which may read a
// whole PutRows payload to hash it, reads under PutRows' payload limit.
func (s3a *S3ApiServer) registerRowsRoutes(router *mux.Router, serviceMatcher mux.MatcherFunc, tables *S3TablesApiServer) {
	h := newRowsHandler(s3a, tables)
	router.Methods(http.MethodPost).Path("/tables/rows").MatcherFunc(serviceMatcher).Name("S3Tables-PutRows").HandlerFunc(
		track(withTableBucket(s3a.Limit(withRowsBodyLimit(s3a.authenticateS3Tables(h.putRows)), s3_constants.ACTION_WRITE)), "S3Tables-PutRows"))
	router.Methods(http.MethodGet).Path("/tables/channel").MatcherFunc(serviceMatcher).Name("S3Tables-GetChannel").HandlerFunc(
		track(withTableBucket(s3a.Limit(s3a.authenticateS3Tables(h.getChannel), s3_constants.ACTION_READ)), "S3Tables-GetChannel"))
}

// withTableBucket sets the bucket route variable the circuit breaker charges
// to the table bucket of the request's tableArn, when it names one.
func withTableBucket(f http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if bucket := tableBucketOfARN(r.URL.Query().Get("tableArn")); bucket != "" {
			vars := mux.Vars(r)
			merged := make(map[string]string, len(vars)+1)
			for k, v := range vars {
				merged[k] = v
			}
			merged["bucket"] = bucket
			r = mux.SetURLVars(r, merged)
		}
		f(w, r)
	}
}

// tableBucketOfARN is the table bucket a table ARN names, as SeaweedFS or AWS
// spells the table after it, or "" for no valid bucket.
func tableBucketOfARN(arn string) string {
	_, resource, found := strings.Cut(arn, ":bucket/")
	if !found {
		return ""
	}
	bucket, _, found := strings.Cut(resource, "/table/")
	if !found || !s3tables.IsValidBucketName(bucket) {
		return ""
	}
	return bucket
}

// withRowsBodyLimit lets signature verification, which reads the body of a
// request whose payload hash it computes, read a whole PutRows payload.
func withRowsBodyLimit(f http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		f(w, r.WithContext(s3_constants.SetRequestBodyLimitInContext(r.Context(), rowsMaxPayload)))
	}
}

// rowsTarget is the table ARN of a data-plane request: its tableArn query
// parameter, once, and a channelId that names the default channel if any.
func rowsTarget(r *http.Request) (string, *rowsError) {
	query := r.URL.Query()
	arns := query["tableArn"]
	switch {
	case len(arns) == 0 || arns[0] == "":
		return "", badRows("tableArn is required")
	case len(arns) > 1:
		return "", badRows("tableArn is given more than once")
	case len(arns[0]) > rowsMaxTableARN:
		return "", badRows("tableArn is longer than %d characters", rowsMaxTableARN)
	}
	switch channels := query["channelId"]; {
	case len(channels) > 1:
		return "", badRows("channelId is given more than once")
	case len(channels) == 1 && len(channels[0]) > rowsMaxChannelID:
		return "", badRows("channelId is longer than %d characters", rowsMaxChannelID)
	case len(channels) == 1 && channels[0] != rowsDefaultChannel:
		return "", badRows("channel %q is not supported: a table has only the default channel", channels[0])
	}
	return arns[0], nil
}

// tableAccessError answers a refusal of the S3 Tables handler in the data
// plane's error codes.
func tableAccessError(err error) *rowsError {
	var tableErr *s3tables.S3TablesError
	if !errors.As(err, &tableErr) {
		return &rowsError{http.StatusInternalServerError, rowsInternal, err.Error()}
	}
	switch tableErr.Type {
	case s3tables.ErrCodeAccessDenied:
		return &rowsError{http.StatusForbidden, rowsAccessDenied, tableErr.Message}
	case s3tables.ErrCodeNoSuchTable, s3tables.ErrCodeNoSuchBucket, s3tables.ErrCodeNoSuchNamespace:
		return &rowsError{http.StatusNotFound, rowsNotFound, tableErr.Message}
	case s3tables.ErrCodeInvalidRequest:
		return badRows("%s", tableErr.Message)
	}
	return &rowsError{http.StatusInternalServerError, rowsInternal, tableErr.Message}
}

func (h *rowsHandler) putRows(w http.ResponseWriter, r *http.Request) {
	writeRowsResult(w, r, "PutRows", h.checkPutRows(r))
}

// checkPutRows checks a PutRows request as far as SeaweedFS can take it: the
// table and the caller's grants, the payload format and the payload's
// checksum. It never accepts rows yet.
func (h *rowsHandler) checkPutRows(r *http.Request) *rowsError {
	tableARN, rerr := rowsTarget(r)
	if rerr != nil {
		return rerr
	}
	switch format := r.Header.Get("x-amz-payload-format"); format {
	case "JSON", "AVRO":
	case "":
		return badRows("x-amz-payload-format is required")
	default:
		return badRows("payload format %q is not JSON or AVRO", format)
	}
	if _, err := h.authorizePutRows(r, tableARN); err != nil {
		return tableAccessError(err)
	}
	if rerr := h.readPayload(r); rerr != nil {
		return rerr
	}
	return &rowsError{http.StatusNotImplemented, rowsNotImplemented, "SeaweedFS does not admit rows yet: the payload was checked, no row was accepted"}
}

// readPayload reads the payload of a PutRows request and checks it against
// its checksum: a header the SDK computed over the body, or, for an
// aws-chunked body, the trailer that follows it. A payload carries exactly one
// checksum, of an algorithm the SDK model names.
func (h *rowsHandler) readPayload(r *http.Request) *rowsError {
	chunked := isAwsChunked(r)
	var encodings []string
	for _, v := range r.Header.Values("Content-Encoding") {
		for _, part := range strings.Split(v, ",") {
			if part = strings.ToLower(strings.TrimSpace(part)); part != "" && part != "aws-chunked" {
				encodings = append(encodings, part)
			}
		}
	}
	switch {
	case len(encodings) > 1:
		return badRows("the payload is encoded more than once: use gzip or identity")
	case len(encodings) == 1 && encodings[0] != "gzip" && encodings[0] != "identity":
		return badRows("Content-Encoding %q is not supported: use gzip or identity", encodings[0])
	}

	body := r.Body
	var check requestBodyChecksum
	if chunked {
		if r.Header.Get(s3_constants.AmzTrailer) == "" {
			return badRows("an aws-chunked payload carries its checksum in a trailer, and x-amz-trailer names none")
		}
		for _, header := range checksumHeaders {
			if r.Header.Get(header.header) != "" {
				return badRows("the payload carries more than one checksum")
			}
		}
		reader, errCode := h.chunkedReader(r)
		if errCode != s3err.ErrNone {
			return badRows("%s", s3err.GetAPIError(errCode).Description)
		}
		body = reader
	} else {
		var errCode s3err.ErrorCode
		if check, errCode = parseRequestBodyChecksum(r); errCode != s3err.ErrNone {
			return badRows("the payload's checksum headers are invalid: %s", s3err.GetAPIError(errCode).Description)
		}
		if check.checksumAlg == ChecksumAlgorithmNone {
			return badRows("a checksum of the payload is required")
		}
	}
	if body == nil {
		return badRows("the payload is empty")
	}
	defer body.Close()
	payload, err := io.ReadAll(io.LimitReader(body, rowsMaxPayload+1))
	switch {
	case errors.Is(err, errRequestBodyTooLarge) || int64(len(payload)) > rowsMaxPayload:
		return badRows("the payload is larger than %d MiB", rowsMaxPayload>>20)
	case err != nil:
		return badRows("the payload could not be read: %v", err)
	case len(payload) == 0:
		return badRows("the payload is empty")
	}
	if !chunked {
		if errCode := check.verify(payload); errCode != s3err.ErrNone {
			return badRows("the payload does not match its %s checksum", check.checksumAlg)
		}
	}
	return nil
}

// isAwsChunked reports whether the body of r is aws-chunked: signed or
// unsigned streaming chunks, or the content encoding named.
func isAwsChunked(r *http.Request) bool {
	switch r.Header.Get("X-Amz-Content-Sha256") {
	case streamingContentSHA256, streamingContentSHA256Trailer, streamingUnsignedPayload:
		return true
	}
	for _, v := range r.Header.Values("Content-Encoding") {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), "aws-chunked") {
				return true
			}
		}
	}
	return false
}

func (h *rowsHandler) getChannel(w http.ResponseWriter, r *http.Request) {
	tableARN, rerr := rowsTarget(r)
	if rerr == nil {
		if _, err := h.authorizeGetChannel(r, tableARN); err != nil {
			rerr = tableAccessError(err)
		} else {
			rerr = &rowsError{http.StatusNotFound, rowsNotFound, "the table has no channel: it is created by the first batch PutRows admits"}
		}
	}
	writeRowsResult(w, r, "GetChannel", rerr)
}

// writeRowsResult answers a data-plane request refused with err, in the S3
// Tables JSON error envelope.
func writeRowsResult(w http.ResponseWriter, r *http.Request, operation string, err *rowsError) {
	if err.status >= http.StatusInternalServerError && err.status != http.StatusNotImplemented {
		glog.Errorf("%s %s: %v", operation, r.URL.Query().Get("tableArn"), err)
	} else {
		glog.V(1).Infof("%s %s refused: %v", operation, r.URL.Query().Get("tableArn"), err)
	}
	writeS3TablesError(w, err.status, err.code, err.message)
}
