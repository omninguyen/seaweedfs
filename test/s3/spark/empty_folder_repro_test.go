package spark

import (
	"strings"
	"testing"
)

// emptyFolderScript writes to a table while the folders of the write before it are
// still waiting for the empty-folder cleaner. S3 has no such folders, so each step must
// behave as if they were gone.
const emptyFolderScript = `
import sys

df = spark.range(0, 100, 1, 2).selectExpr("id", "id % 2 as p")

def step(name, run):
    try:
        print(name + "_ROWS=" + str(run()))
    except Exception as err:
        print(name + "_FAILED: " + str(err)[:2000])

def append_twice():
    target = "s3a://test/empty-folders/append"
    for _ in range(2):
        df.write.mode("append").partitionBy("p").parquet(target)
    return spark.read.parquet(target).count()

def write_after_delete(mode):
    target = "s3a://test/empty-folders/rewrite-" + mode + "/table"
    df.write.partitionBy("p").parquet(target)
    path = spark._jvm.org.apache.hadoop.fs.Path(target)
    path.getFileSystem(spark._jsc.hadoopConfiguration()).delete(path, True)
    df.write.mode(mode).partitionBy("p").parquet(target)
    return spark.read.parquet(target).count()

step("APPEND", append_twice)
step("REWRITE", lambda: write_after_delete("error"))
step("IGNORE", lambda: write_after_delete("ignore"))
spark.stop()
sys.exit(0)
`

// TestSparkWritesOverEmptyFolders covers the folders a Spark job leaves empty: the task
// folders of a partitioned append, which FileOutputCommitter v1 lists on the next job,
// and a deleted table, which must not count as existing.
func TestSparkWritesOverEmptyFolders(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Spark integration test in short mode")
	}

	env := setupSparkIssue8234Env(t)
	code, output := runSparkPyScript(t, env.sparkContainer, emptyFolderScript, env.s3Port)
	if code != 0 {
		t.Fatalf("Spark script exited with code %d; output:\n%s", code, output)
	}
	for _, want := range []string{"APPEND_ROWS=200", "REWRITE_ROWS=100", "IGNORE_ROWS=100"} {
		if !strings.Contains(output, want) {
			t.Errorf("expected %s in output, got:\n%s", want, output)
		}
	}
}
