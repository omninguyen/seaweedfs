package s3tables

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/stretchr/testify/require"
)

// rowsFixtures holds the PutRows and GetChannel requests boto3 and the AWS
// CLI sent, captured by ../sdk_fixtures/capture/capture.py. They address the
// table fixtures/ns/events of account 111122223333, testAccountID. The path is
// taken from this file, as weed mini changes the working directory.
var rowsFixtures = func() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "sdk_fixtures", "requests")
}()

type rowsFixture struct {
	name      string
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
}

func loadRowsFixtures(t *testing.T) []rowsFixture {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(rowsFixtures, "*.json"))
	require.NoError(t, err)
	require.NotEmpty(t, paths, "no fixtures in %s", rowsFixtures)
	sort.Strings(paths)
	var fixtures []rowsFixture
	for _, path := range paths {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		f := rowsFixture{name: strings.TrimSuffix(filepath.Base(path), ".json")}
		require.NoError(t, json.Unmarshal(data, &f), path)
		fixtures = append(fixtures, f)
	}
	return fixtures
}

type rowsAnswer struct {
	Status  int
	Type    string `json:"__type"`
	Message string `json:"message"`
}

// replay sends f to endpoint as the client sent it, its headers, host and
// body, signed again now with the given key in place of the capture's
// placeholders.
func (f rowsFixture) replay(t *testing.T, endpoint, accessKey, secretKey string) rowsAnswer {
	t.Helper()
	body := []byte(f.Request.Body)
	if f.Request.BodyEncoding == "base64" {
		var err error
		body, err = base64.StdEncoding.DecodeString(f.Request.Body)
		require.NoError(t, err)
	}
	target := endpoint + f.Request.Path
	if f.Request.Query != "" {
		target += "?" + f.Request.Query
	}
	req, err := http.NewRequest(f.Request.Method, target, bytes.NewReader(body))
	require.NoError(t, err)
	for k, v := range f.Request.Headers {
		switch k {
		case "authorization", "x-amz-date", "host", "content-length", "amz-sdk-invocation-id":
			continue
		}
		req.Header.Set(k, v)
	}
	server, err := url.Parse(endpoint)
	require.NoError(t, err)
	req.Host = strings.Replace(strings.Replace(f.Request.Host, "127.0.0.1:<port>", server.Host, 1), "<port>", server.Port(), 1)
	sum := sha256.Sum256(body)
	err = v4.NewSigner().SignHTTP(context.Background(), aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secretKey},
		req, hex.EncodeToString(sum[:]), "s3tables", "us-east-1", time.Now())
	require.NoError(t, err)

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	answer := rowsAnswer{Status: resp.StatusCode}
	_ = json.Unmarshal(data, &answer)
	return answer
}

// createFixtureTable creates the table the fixtures address, as the admin
// of testAccountID.
func createFixtureTable(t *testing.T, client *S3TablesClient) {
	t.Helper()
	bucket, err := client.CreateTableBucket("fixtures", nil)
	require.NoError(t, err)
	_, err = client.CreateNamespace(bucket.ARN, []string{"ns"})
	require.NoError(t, err)
	_, err = client.CreateTable(bucket.ARN, []string{"ns"}, "events", "ICEBERG", nil, nil)
	require.NoError(t, err)
}

// wantedAnswer is what the gateway answers the caller with every grant: rows
// checked as far as admission, which SeaweedFS does not do yet, and no channel,
// which only an admitted batch creates. A table ID in the ARN is not a
// SeaweedFS table ARN yet.
func wantedAnswer(f rowsFixture) (int, string, string) {
	switch {
	case f.Operation == "GetChannel":
		return http.StatusNotFound, "NotFoundException", "the table has no channel"
	case strings.Contains(f.name, "table-id-arn"):
		return http.StatusBadRequest, "BadRequestException", "invalid table ARN"
	}
	return http.StatusNotImplemented, "NotImplementedException", "does not admit rows yet"
}

// Every request boto3 and the AWS CLI send reaches its operation on a running
// gateway, an account-prefixed host included, and passes its checks: the
// payload's checksum of each algorithm, the payload format, the table.
func TestRowsFixturesReplay(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	createFixtureTable(t, NewS3TablesClient(sharedCluster.s3Endpoint, testRegion, testAccessKey, testSecretKey))
	for _, f := range loadRowsFixtures(t) {
		t.Run(f.name, func(t *testing.T) {
			got := f.replay(t, sharedCluster.s3Endpoint, testAccessKey, testSecretKey)
			status, code, message := wantedAnswer(f)
			require.Equal(t, status, got.Status, "%+v", got)
			require.Equal(t, code, got.Type, "%+v", got)
			require.Contains(t, got.Message, message)
		})
	}
}

// With IAM, PutRows needs all four table data grants and GetChannel its own;
// a caller who may not read the table learns only that it is not found.
func TestRowsFixturesPermissions(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping IAM integration test in short mode")
	}
	type identity struct{ name, key string }
	writer := identity{"writer", "writer-key"}
	partial := identity{"partial", "partial-key"}
	reader := identity{"channel-reader", "reader-key"}
	stranger := identity{"stranger", "stranger-key"}
	static := func(id identity, actions ...string) string {
		quoted, _ := json.Marshal(actions)
		return fmt.Sprintf(`{"name":%q,"credentials":[{"accessKey":%q,"secretKey":%q}],"actions":%s}`, id.name, id.key, id.key+"-secret", quoted)
	}
	config := fmt.Sprintf(`{
  "sts": {"tokenDuration": "1h", "maxSessionLength": "12h", "issuer": "seaweedfs-sts", "signingKey": %q},
  "accounts": [{"id": %q, "displayName": "tables-integration"}],
  "identities": [
    {"name": "admin", "credentials": [{"accessKey": %q, "secretKey": %q}], "account": {"id": %q, "displayName": "tables-integration"}, "actions": ["Admin"]},
    %s, %s, %s, %s
  ],
  "policy": {"defaultEffect": "Deny", "storeType": "memory"}
}`, testIAMSigningKey, testAccountID, testAccessKey, testSecretKey, testAccountID,
		static(writer, "s3tables:GetTable", "s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation"),
		static(partial, "s3tables:GetTable", "s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation"),
		static(reader, "s3tables:GetTable", "s3tables:GetChannel"),
		static(stranger, "s3tables:ListTableBuckets"))
	path := filepath.Join(t.TempDir(), "iam_config.json")
	require.NoError(t, os.WriteFile(path, []byte(config), 0644))
	cluster, err := startMiniClusterWithExtraArgs(t, []string{"-s3.config=" + path, "-s3.iam.config=" + path})
	require.NoError(t, err, "failed to start cluster with IAM config")
	defer cluster.Stop()
	createFixtureTable(t, NewS3TablesClient(cluster.s3Endpoint, testRegion, testAccessKey, testSecretKey))

	var putRows, getChannel rowsFixture
	for _, f := range loadRowsFixtures(t) {
		switch f.name {
		case "boto3-put-rows-json":
			putRows = f
		case "cli-get-channel":
			getChannel = f
		}
	}
	require.NotEmpty(t, putRows.name)
	require.NotEmpty(t, getChannel.name)
	for _, tc := range []struct {
		f       rowsFixture
		caller  identity
		status  int
		code    string
		message string
	}{
		{putRows, writer, http.StatusNotImplemented, "NotImplementedException", "does not admit rows yet"},
		{putRows, partial, http.StatusForbidden, "AccessDeniedException", "s3tables:UpdateTableMetadataLocation"},
		{putRows, reader, http.StatusForbidden, "AccessDeniedException", "s3tables:GetTableData"},
		{putRows, stranger, http.StatusNotFound, "NotFoundException", "table not found"},
		{getChannel, reader, http.StatusNotFound, "NotFoundException", "the table has no channel"},
		{getChannel, writer, http.StatusForbidden, "AccessDeniedException", "s3tables:GetChannel"},
		{getChannel, stranger, http.StatusNotFound, "NotFoundException", "table not found"},
	} {
		t.Run(tc.f.Operation+" as "+tc.caller.name, func(t *testing.T) {
			got := tc.f.replay(t, cluster.s3Endpoint, tc.caller.key, tc.caller.key+"-secret")
			require.Equal(t, tc.status, got.Status, "%+v", got)
			require.Equal(t, tc.code, got.Type, "%+v", got)
			require.Contains(t, got.Message, tc.message)
		})
	}
}
