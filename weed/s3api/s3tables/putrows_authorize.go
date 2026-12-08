package s3tables

import (
	"errors"
	"net/http"
	"net/http/httptest"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// PutRowsOperations are the permissions a PutRows caller needs on the table,
// all of them: S3 Tables has no s3tables:PutRows action of its own.
var PutRowsOperations = []string{"GetTableData", "PutTableData", "GetTableMetadataLocation", "UpdateTableMetadataLocation"}

// GetChannelOperations are the permissions a GetChannel caller needs on the
// table.
var GetChannelOperations = []string{"GetChannel"}

// PutRowsTable is the table a PutRows request was authorized to write.
type PutRowsTable struct {
	BucketName string
	Namespace  []string
	Name       string
	// TableUUID is the Iceberg table UUID the catalog record holds, "" for a
	// record that holds none. The rows go to the table with this UUID only.
	TableUUID string
}

// AuthorizePutRows checks that the caller of r may write rows to the table
// tableARN names: every operation of PutRowsOperations, on the table's policy
// combined with its bucket's, as the table handlers decide. A caller that may
// not read the table is told it does not exist; one that may read it but not
// write rows is refused. Only an Iceberg table outside a vector bucket's index
// namespace takes rows. Refusals are *S3TablesError.
func (h *S3TablesHandler) AuthorizePutRows(r *http.Request, filerClient FilerClient, tableARN string) (*PutRowsTable, error) {
	return h.authorizeTableData(r, filerClient, tableARN, "PutRows", PutRowsOperations)
}

// AuthorizeGetChannel checks that the caller of r may read the channel status
// of the table tableARN names: s3tables:GetChannel, decided as
// AuthorizePutRows decides its operations. It takes a table of any format: one
// PutRows does not write has no channel to report.
func (h *S3TablesHandler) AuthorizeGetChannel(r *http.Request, filerClient FilerClient, tableARN string) (*PutRowsTable, error) {
	return h.authorizeTableData(r, filerClient, tableARN, "GetChannel", GetChannelOperations)
}

func (h *S3TablesHandler) authorizeTableData(r *http.Request, filerClient FilerClient, tableARN, api string, operations []string) (*PutRowsTable, error) {
	recorder := httptest.NewRecorder()
	target, err := h.authorizeTableOperations(recorder, r, filerClient, tableARN, api, operations)
	if err == nil {
		return target, nil
	}
	if decoded := decodeS3TablesHTTPResponse(recorder, nil); decoded != nil {
		return nil, decoded
	}
	return nil, err
}

func (h *S3TablesHandler) authorizeTableOperations(w http.ResponseWriter, r *http.Request, filerClient FilerClient, tableARN, api string, operations []string) (*PutRowsTable, error) {
	bucketName, namespaceName, tableName, err := parseTableFromARN(tableARN)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return nil, err
	}
	tablePath := GetTablePath(bucketName, namespaceName, tableName)
	access, err := h.readTableAccess(r.Context(), filerClient, bucketName, tablePath)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchTable, "table not found")
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, err.Error())
		}
		return nil, err
	}

	metadata := access.metadata
	resourceARN := h.generateTableARN(metadata.OwnerAccountID, bucketName, namespaceName+"/"+tableName)
	bucketARN := h.generateTableBucketARN(access.bucketMetadata.OwnerAccountID, bucketName)
	principal := h.getAccountID(r)
	identityActions := getIdentityActions(r)
	policyContext := &PolicyContext{
		TrustedIssuers:   h.trustedIssuers(r),
		Subject:          callerSubject(r),
		IsLocalAccountID: h.localAccountIDs,
		TableBucketName:  bucketName,
		Namespace:        namespaceName,
		TableName:        tableName,
		TableBucketTags:  access.bucketTags,
		ResourceTags:     access.tableTags,
		IdentityActions:  identityActions,
		DefaultAllow:     h.defaultAllowFor(r),
	}
	for _, operation := range operations {
		if CheckTableOrBucketPermission(operation, principal,
			metadata.OwnerAccountID, access.tablePolicy, resourceARN,
			access.bucketMetadata.OwnerAccountID, access.bucketPolicy, bucketARN, policyContext) {
			continue
		}
		if h.canReadEntry("GetTable", principal, metadata.OwnerAccountID, access.bucketMetadata.OwnerAccountID, access.tablePolicy, access.bucketPolicy,
			resourceARN, bucketARN, bucketName, namespaceName, tableName, access.bucketTags, access.tableTags, identityActions, r) {
			h.writeError(w, http.StatusForbidden, ErrCodeAccessDenied, "not authorized to call "+api+" on the table: it needs s3tables:"+operation)
		} else {
			h.writeError(w, http.StatusNotFound, ErrCodeNoSuchTable, "table not found")
		}
		return nil, NewAuthError(api, principal, "not authorized: needs s3tables:"+operation)
	}

	namespace := []string{namespaceName}
	target := &PutRowsTable{BucketName: bucketName, Namespace: namespace, Name: tableName}
	if metadata.Metadata != nil && metadata.Metadata.Iceberg != nil {
		target.TableUUID = metadata.Metadata.Iceberg.TableUUID
	}
	if api != "PutRows" {
		return target, nil
	}
	// After authorization, so a caller who may not write learns nothing more.
	if metadata.Format != FormatIceberg && metadata.Format != "" { // a record written before formats was Iceberg
		err := errors.New("PutRows writes Iceberg tables only, this table's format is " + metadata.Format)
		h.writeError(w, http.StatusBadRequest, ErrCodeInvalidRequest, err.Error())
		return nil, err
	}
	if err := h.checkVectorNamespaceWrite(r.Context(), filerClient, bucketName, namespace); err != nil {
		var tableErr *S3TablesError
		if errors.As(err, &tableErr) {
			h.writeError(w, http.StatusForbidden, tableErr.Type, tableErr.Message)
		} else {
			h.writeError(w, http.StatusInternalServerError, ErrCodeInternalError, err.Error())
		}
		return nil, err
	}
	return target, nil
}
