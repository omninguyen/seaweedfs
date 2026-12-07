package catalog_spark

import (
	"fmt"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/test/testutil"
)

// TestSparkReadsPutRows writes rows with PutRows into a table Spark created,
// partitioned by days(ts) and bucket(4, id), with a Spark INSERT between two
// PutRows requests. Spark reads every row back, finds rows by id through
// bucket pruning, which holds only if PutRows partitions rows as Spark does,
// and lists one snapshot per commit.
func TestSparkReadsPutRows(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}

	env, _, tableBucket := setupSparkTestEnv(t)
	namespace := "spark_putrows_" + randomString(6)
	table := "iceberg." + namespace + ".events"
	run := func(sql string) string {
		t.Helper()
		return runSparkPySQL(t, env.sparkContainer, `spark.conf.set("spark.sql.session.timeZone", "UTC")`+"\n"+sql, env.icebergRestPort, env.s3Port)
	}

	output := run(fmt.Sprintf(`
spark.sql("CREATE NAMESPACE iceberg.%[1]s")
spark.sql("CREATE TABLE %[2]s (id BIGINT, ts TIMESTAMP, note STRING) USING iceberg PARTITIONED BY (days(ts), bucket(4, id)) TBLPROPERTIES ('format-version'='2')")
print("Table created")
`, namespace, table))
	if !strings.Contains(output, "Table created") {
		t.Fatalf("create table failed, output: %s", output)
	}

	output = run(fmt.Sprintf(`print(f"Snapshots before: {spark.table('%s.snapshots').count()}")`, table))
	var before int
	at := strings.Index(output, "Snapshots before: ")
	if at < 0 {
		t.Fatalf("no snapshot count before the writes, output: %s", output)
	}
	if _, err := fmt.Sscanf(output[at:], "Snapshots before: %d", &before); err != nil {
		t.Fatalf("snapshot count before the writes: %v, output: %s", err, output)
	}

	endpoint := fmt.Sprintf("http://127.0.0.1:%d", env.s3Port)
	arn := testutil.TableARN(tableBucket, namespace, "events")
	if got := testutil.PutRows(t, endpoint, env.accessKey, env.secretKey, arn, testutil.EventRows(1, 10)); got != 10 {
		t.Fatalf("first PutRows accepted %d rows, want 10", got)
	}
	output = run(fmt.Sprintf(`
spark.sql("INSERT INTO %s VALUES (100, TIMESTAMP '2026-01-03 00:00:00', 'spark')")
print("Inserted")
`, table))
	if !strings.Contains(output, "Inserted") {
		t.Fatalf("Spark insert after PutRows failed, output: %s", output)
	}
	if got := testutil.PutRows(t, endpoint, env.accessKey, env.secretKey, arn, testutil.EventRows(11, 10)); got != 10 {
		t.Fatalf("second PutRows accepted %d rows, want 10", got)
	}

	output = run(fmt.Sprintf(`
row = spark.sql("SELECT COUNT(*) AS c, SUM(id) AS s, COUNT(DISTINCT CAST(ts AS DATE)) AS d FROM %[1]s").collect()[0]
print(f"Totals: {row['c']} {row['s']} {row['d']}")
found = sum(spark.sql(f"SELECT COUNT(*) AS c FROM %[1]s WHERE id = {i}").collect()[0]['c'] for i in range(1, 21))
print(f"Found by id: {found}")
seven = spark.sql("SELECT note, CAST(ts AS LONG) AS e FROM %[1]s WHERE id = 7").collect()[0]
print(f"Row 7: {seven['note']} {seven['e']}")
day2 = spark.sql("SELECT COUNT(*) AS c FROM %[1]s WHERE ts >= TIMESTAMP '2026-01-02 00:00:00' AND ts < TIMESTAMP '2026-01-03 00:00:00'").collect()[0]['c']
print(f"Day 2: {day2}")
print(f"Snapshots: {spark.table('%[1]s.snapshots').count()}")
`, table))
	for _, want := range []string{
		"Totals: 21 310 3", // ids 1 to 20 and Spark's 100, on three days
		"Found by id: 20",
		fmt.Sprintf("Row 7: row-7 %d", testutil.EventTime(7).Unix()),
		"Day 2: 10",
		fmt.Sprintf("Snapshots: %d", before+3), // one per commit
	} {
		if !strings.Contains(output, want) {
			t.Errorf("expected %q, output: %s", want, output)
		}
	}
}
