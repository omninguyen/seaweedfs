package sparklance

import "testing"

// TestSparkLanceTableLifecycle walks a table through everything Spark does to
// one once it exists: CTAS and every DataFrameWriterV2 mode, time travel,
// DELETE / UPDATE / MERGE INTO, renaming within and across namespaces, the
// refusals a client should get (bad credentials, a taken name, a non-empty or
// cascading namespace drop), and both kinds of DROP TABLE.
func TestSparkLanceTableLifecycle(t *testing.T) {
	requireIntegration(t)

	env := newEnvironment(t)
	defer env.cleanup()

	env.start(t)

	bucket := "sparklifecycle-" + randomSuffix()
	env.createTableBucket(t, bucket)

	env.mustRunSpark(t, "spark_lance_lifecycle.py", env.driverArgs(bucket)...)
}
