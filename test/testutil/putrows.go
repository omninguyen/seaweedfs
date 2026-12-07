package testutil

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3tables"
	"github.com/aws/aws-sdk-go-v2/service/s3tables/types"
)

// TableARN is the ARN of table name in namespace of table bucket bucket, as
// the gateway reads the table from it: the region and account in it are not
// checked.
func TableARN(bucket, namespace, name string) string {
	return "arn:aws:s3tables:us-west-2:000000000000:bucket/" + bucket + "/table/" + namespace + "/" + name
}

// PutRows sends rows, newline-delimited JSON, to the table tableARN names
// through the AWS SDK's S3 Tables client on the gateway at endpoint, and
// returns how many rows it accepted.
func PutRows(t testing.TB, endpoint, accessKey, secretKey, tableARN string, rows []byte) int64 {
	t.Helper()
	client := s3tables.New(s3tables.Options{
		Region:       "us-west-2",
		BaseEndpoint: aws.String(endpoint),
		Credentials:  credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
	})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out, err := client.PutRows(ctx, &s3tables.PutRowsInput{
		TableARN:      aws.String(tableARN),
		PayloadFormat: types.PayloadFormatJson,
		Payload:       rows,
	})
	if err != nil {
		t.Fatalf("PutRows to %s: %v", tableARN, err)
	}
	return aws.ToInt64(out.AcceptedRows)
}

// EventRows are rows of a table with columns id (long), ts (timestamptz) and
// note (string), for ids first to first+n-1: row i falls at 10:00:00 plus i
// seconds UTC on 2026-01-01 for an even i, 2026-01-02 for an odd one, with
// note "row-<i>".
func EventRows(first, n int) []byte {
	var b strings.Builder
	for i := first; i < first+n; i++ {
		fmt.Fprintf(&b, `{"id":%d,"ts":"%s","note":"row-%d"}`+"\n", i, EventTime(i).Format(time.RFC3339), i)
	}
	return []byte(b.String())
}

// EventTime is when EventRows puts row i.
func EventTime(i int) time.Time {
	return time.Date(2026, 1, 1+i%2, 10, 0, i, 0, time.UTC)
}
