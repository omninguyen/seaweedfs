package s3tables_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path"
	"strings"
	"testing"

	icebergtypes "github.com/apache/iceberg-go"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

type putRowsFiler struct{ client filer_pb.SeaweedFilerClient }

func (f putRowsFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f.client)
}

const putRowsTableARN = "arn:aws:s3tables:us-east-1:000000000000:bucket/warehouse/table/sales/orders"

// putRowsTable is table warehouse/sales/orders, owned by the default account,
// and a handler that allows nothing by default, as one with IAM configured.
func putRowsTable(t *testing.T) (*s3tables.S3TablesHandler, *s3tablestest.MemFiler, putRowsFiler, string) {
	t.Helper()
	ctx := context.Background()
	fs := s3tablestest.Start(t)
	filer := putRowsFiler{fs.Client}
	manager, client := s3tables.NewManager(), s3tables.NewManagerClient(fs.Client)
	var bucket s3tables.CreateTableBucketResponse
	if err := manager.Execute(ctx, client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "warehouse"}, &bucket, ""); err != nil {
		t.Fatalf("create table bucket: %v", err)
	}
	if err := manager.Execute(ctx, client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: bucket.ARN, Namespace: []string{"sales"}}, nil, ""); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	schema := icebergtypes.NewSchema(0, icebergtypes.NestedField{ID: 1, Name: "id", Type: icebergtypes.PrimitiveTypes.Int64, Required: true})
	_, meta, err := iceberg.NewServer(filer, nil).CreateTable(ctx, "warehouse", []string{"sales"}, iceberg.CreateTableRequest{Name: "orders", Schema: schema}, "")
	if err != nil {
		t.Fatalf("create table: %v", err)
	}
	h := s3tables.NewS3TablesHandler()
	h.SetDefaultAllow(false)
	return h, fs, filer, meta.TableUUID().String()
}

// requestAs is a request authenticated as name, with the identity actions
// its grants give.
func requestAs(name string, actions ...string) *http.Request {
	r, _ := http.NewRequest(http.MethodPost, "/tables/rows", nil)
	ctx := s3_constants.SetIdentityNameInContext(r.Context(), name)
	ctx = s3_constants.SetIdentityInContext(ctx, &struct {
		Name    string
		Actions []string
	}{Name: name, Actions: actions})
	return r.WithContext(ctx)
}

func wantTableError(t *testing.T, err error, code, message string) {
	t.Helper()
	var tableErr *s3tables.S3TablesError
	if !errors.As(err, &tableErr) || tableErr.Type != code || !strings.Contains(tableErr.Message, message) {
		t.Fatalf("error %v, want %s about %q", err, code, message)
	}
}

func TestAuthorizePutRows(t *testing.T) {
	h, _, filer, tableUUID := putRowsTable(t)
	allFour := []string{"s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation"}

	for name, r := range map[string]*http.Request{
		"the owner":                requestAs(s3tables.DefaultAccountID),
		"a caller with all four":   requestAs("writer", allFour...),
		"a caller with s3tables:*": requestAs("writer", "s3tables:*"),
	} {
		t.Run(name, func(t *testing.T) {
			target, err := h.AuthorizePutRows(r, filer, putRowsTableARN)
			if err != nil {
				t.Fatalf("authorize: %v", err)
			}
			if target.BucketName != "warehouse" || len(target.Namespace) != 1 || target.Namespace[0] != "sales" || target.Name != "orders" || target.TableUUID != tableUUID {
				t.Fatalf("target %+v, want warehouse/sales/orders with UUID %s", target, tableUUID)
			}
		})
	}

	// each of the four is needed: a caller who can read the table learns which
	for i, missing := range allFour {
		actions := append([]string{"s3tables:GetTable"}, allFour[:i]...)
		actions = append(actions, allFour[i+1:]...)
		_, err := h.AuthorizePutRows(requestAs("writer", actions...), filer, putRowsTableARN)
		wantTableError(t, err, s3tables.ErrCodeAccessDenied, missing)
	}

	// one who cannot read it learns nothing
	_, err := h.AuthorizePutRows(requestAs("stranger", allFour[1:]...), filer, putRowsTableARN)
	wantTableError(t, err, s3tables.ErrCodeNoSuchTable, "not found")

	_, err = h.AuthorizePutRows(requestAs(s3tables.DefaultAccountID), filer, strings.Replace(putRowsTableARN, "orders", "missing", 1))
	wantTableError(t, err, s3tables.ErrCodeNoSuchTable, "not found")

	_, err = h.AuthorizePutRows(requestAs(s3tables.DefaultAccountID), filer, "arn:aws:s3tables:us-east-1:000000000000:bucket/warehouse")
	wantTableError(t, err, s3tables.ErrCodeInvalidRequest, "invalid table ARN")
}

// A Deny in the bucket's policy vetoes a grant the caller's identity holds.
func TestAuthorizePutRowsBucketPolicyDeny(t *testing.T) {
	h, fs, filer, _ := putRowsTable(t)
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:PutTableData","Resource":"*"}]}`
	err := s3tables.NewManager().Execute(context.Background(), s3tables.NewManagerClient(fs.Client), "PutTableBucketPolicy",
		&s3tables.PutTableBucketPolicyRequest{TableBucketARN: "arn:aws:s3tables:us-east-1:000000000000:bucket/warehouse", ResourcePolicy: policy}, nil, "")
	if err != nil {
		t.Fatalf("put bucket policy: %v", err)
	}
	_, err = h.AuthorizePutRows(requestAs("writer", "s3tables:GetTable", "s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation"), filer, putRowsTableARN)
	wantTableError(t, err, s3tables.ErrCodeAccessDenied, "PutTableData")
}

// Only an Iceberg table takes rows.
func TestAuthorizePutRowsRefusesCatalogOnlyTable(t *testing.T) {
	h, fs, filer, _ := putRowsTable(t)
	record, _ := json.Marshal(map[string]any{"name": "dataset", "namespace": "sales", "format": s3tables.FormatLance, "ownerAccountId": s3tables.DefaultAccountID})
	tablePath := s3tables.GetTablePath("warehouse", "sales", "dataset")
	fs.Put(path.Dir(tablePath), path.Base(tablePath), map[string][]byte{s3tables.ExtendedKeyMetadata: record})

	_, err := h.AuthorizePutRows(requestAs(s3tables.DefaultAccountID), filer, strings.Replace(putRowsTableARN, "orders", "dataset", 1))
	wantTableError(t, err, s3tables.ErrCodeInvalidRequest, "Iceberg tables only")
}

// The actions PutRows and GetChannel callers need are declared where policies
// and the admin UI look actions up.
func TestPutRowsActionsAreDeclared(t *testing.T) {
	declared := []string{
		s3_constants.S3TABLES_ACTION_GET_TABLE_DATA,
		s3_constants.S3TABLES_ACTION_PUT_TABLE_DATA,
		s3_constants.S3TABLES_ACTION_GET_TABLE_METADATA_LOCATION,
		s3_constants.S3TABLES_ACTION_UPDATE_TABLE_METADATA_LOCATION,
		s3_constants.S3TABLES_ACTION_GET_CHANNEL,
	}
	operations := append(append([]string{}, s3tables.PutRowsOperations...), s3tables.GetChannelOperations...)
	if len(operations) != len(declared) {
		t.Fatalf("%d operations, %d declared actions", len(operations), len(declared))
	}
	for i, operation := range operations {
		if "s3tables:"+operation != declared[i] {
			t.Errorf("operation %s is declared as %s", operation, declared[i])
		}
	}
}

// GetChannel needs s3tables:GetChannel on the table, and answers for a table
// of any format.
func TestAuthorizeGetChannel(t *testing.T) {
	h, fs, filer, tableUUID := putRowsTable(t)
	for name, r := range map[string]*http.Request{
		"the owner":                requestAs(s3tables.DefaultAccountID),
		"a caller with GetChannel": requestAs("reader", "s3tables:GetChannel"),
		"a caller with s3tables:*": requestAs("reader", "s3tables:*"),
	} {
		t.Run(name, func(t *testing.T) {
			target, err := h.AuthorizeGetChannel(r, filer, putRowsTableARN)
			if err != nil {
				t.Fatalf("authorize: %v", err)
			}
			if target.BucketName != "warehouse" || target.Name != "orders" || target.TableUUID != tableUUID {
				t.Fatalf("target %+v, want warehouse/sales/orders with UUID %s", target, tableUUID)
			}
		})
	}

	// the four PutRows grants do not include it
	_, err := h.AuthorizeGetChannel(requestAs("writer", "s3tables:GetTable", "s3tables:GetTableData", "s3tables:PutTableData",
		"s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation"), filer, putRowsTableARN)
	wantTableError(t, err, s3tables.ErrCodeAccessDenied, "s3tables:GetChannel")
	_, err = h.AuthorizeGetChannel(requestAs("stranger", "s3tables:PutTableData"), filer, putRowsTableARN)
	wantTableError(t, err, s3tables.ErrCodeNoSuchTable, "not found")

	record, _ := json.Marshal(map[string]any{"name": "dataset", "namespace": "sales", "format": s3tables.FormatLance, "ownerAccountId": s3tables.DefaultAccountID})
	tablePath := s3tables.GetTablePath("warehouse", "sales", "dataset")
	fs.Put(path.Dir(tablePath), path.Base(tablePath), map[string][]byte{s3tables.ExtendedKeyMetadata: record})
	if _, err := h.AuthorizeGetChannel(requestAs(s3tables.DefaultAccountID), filer, strings.Replace(putRowsTableARN, "orders", "dataset", 1)); err != nil {
		t.Fatalf("authorize a Lance table: %v", err)
	}
}
