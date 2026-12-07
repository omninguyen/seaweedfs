package catalog_trino

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/test/testutil"
)

// TestTrinoReadsPutRows writes rows with PutRows into a table Trino created,
// partitioned by day(ts) and bucket(id, 4), with a Trino INSERT between two
// PutRows requests. Trino reads every row back, finds rows by id through
// bucket pruning, which holds only if PutRows partitions rows as Trino does,
// and lists one snapshot per commit.
func TestTrinoReadsPutRows(t *testing.T) {
	env := setupTrinoTest(t)
	defer env.Cleanup(t)

	tableBucket := "iceberg-tables"
	namespace := "trino_putrows_" + randomString(6)
	table := "iceberg." + namespace + ".events"
	runTrinoSQL(t, env.trinoContainer, "CREATE SCHEMA IF NOT EXISTS iceberg."+namespace)
	runTrinoSQL(t, env.trinoContainer, fmt.Sprintf(`CREATE TABLE %s (id BIGINT, ts TIMESTAMP(6) WITH TIME ZONE, note VARCHAR)
WITH (format_version = 2, partitioning = ARRAY['day(ts)', 'bucket(id, 4)'])`, table))

	snapshots := fmt.Sprintf(`SELECT count(*) FROM iceberg.%s."events$snapshots"`, namespace)
	// Trino commits a snapshot of its own when it creates the table
	before := strings.Trim(strings.TrimSpace(runTrinoSQL(t, env.trinoContainer, snapshots)), `"`)

	endpoint := fmt.Sprintf("http://127.0.0.1:%d", env.s3Port)
	arn := testutil.TableARN(tableBucket, namespace, "events")
	if got := testutil.PutRows(t, endpoint, env.accessKey, env.secretKey, arn, testutil.EventRows(1, 10)); got != 10 {
		t.Fatalf("first PutRows accepted %d rows, want 10", got)
	}
	runTrinoSQL(t, env.trinoContainer, fmt.Sprintf(`INSERT INTO %s VALUES (100, TIMESTAMP '2026-01-03 00:00:00 UTC', 'trino')`, table))
	if got := testutil.PutRows(t, endpoint, env.accessKey, env.secretKey, arn, testutil.EventRows(11, 10)); got != 10 {
		t.Fatalf("second PutRows accepted %d rows, want 10", got)
	}

	ids := make([]string, 20)
	for i := range ids {
		ids[i] = fmt.Sprint(i + 1)
	}
	for _, check := range []struct {
		sql, want string
	}{
		// ids 1 to 20 and Trino's 100, on three days
		{fmt.Sprintf(`SELECT count(*), sum(id), count(DISTINCT date(ts AT TIME ZONE 'UTC')) FROM %s`, table), `"21","310","3"`},
		{fmt.Sprintf(`SELECT count(*) FROM %s WHERE id IN (%s)`, table, strings.Join(ids, ",")), `"20"`},
		{fmt.Sprintf(`SELECT count(*) FROM %s WHERE id = 7`, table), `"1"`},
		{fmt.Sprintf(`SELECT note, CAST(to_unixtime(ts) AS BIGINT) FROM %s WHERE id = 7`, table), fmt.Sprintf(`"row-7","%d"`, testutil.EventTime(7).Unix())},
		{fmt.Sprintf(`SELECT count(*) FROM %s WHERE ts >= TIMESTAMP '2026-01-02 00:00:00 UTC' AND ts < TIMESTAMP '2026-01-03 00:00:00 UTC'`, table), `"10"`},
		{snapshots, fmt.Sprintf(`"%d"`, atoi(t, before)+3)}, // one per commit
	} {
		if got := strings.TrimSpace(runTrinoSQL(t, env.trinoContainer, check.sql)); got != check.want {
			t.Errorf("%s\ngot %s, want %s", check.sql, got, check.want)
		}
	}
}

func atoi(t *testing.T, s string) int {
	t.Helper()
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("%q is not a count: %v", s, err)
	}
	return n
}
