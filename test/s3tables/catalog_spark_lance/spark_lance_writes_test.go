package sparklance

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
)

// TestSparkLanceBulkWrite writes one table big enough to be spread over many
// tasks and fragments, each data file past lance's 5MB upload part size, and
// checks every row and vector element came back. The size is
// SPARK_LANCE_BULK_ROWS rows (default 200000) of 64 floats: about 50MB, which
// keeps a CI run short; raise it for a heavier local run.
func TestSparkLanceBulkWrite(t *testing.T) {
	requireIntegration(t)

	env := newEnvironment(t)
	defer env.cleanup()

	env.start(t)

	bucket := "sparkbulk-" + randomSuffix()
	env.createTableBucket(t, bucket)

	args := append(env.driverArgs(bucket), "--role", "bulk",
		"--rows", strconv.Itoa(envInt(t, "SPARK_LANCE_BULK_ROWS", 200_000)))
	env.mustRunSpark(t, "spark_lance_writes.py", args...)
}

// TestSparkLanceConcurrentCommits checks that commits racing for the same
// table each land, once, as their own version - first between the threads of
// one Spark application, then between separate Spark applications, which is
// the case where nothing on the client side can serialize them and only the
// store's put-if-not-exists stands between two writers and a lost commit.
func TestSparkLanceConcurrentCommits(t *testing.T) {
	requireIntegration(t)

	env := newEnvironment(t)
	defer env.cleanup()

	env.start(t)

	bucket := "sparkcommits-" + randomSuffix()
	env.createTableBucket(t, bucket)
	base := env.driverArgs(bucket)

	t.Run("threads of one application", func(t *testing.T) {
		env.mustRunSpark(t, "spark_lance_writes.py", append(base, "--role", "threads")...)
	})

	t.Run("separate applications", func(t *testing.T) {
		const writers = 2
		shape := []string{"--writers", strconv.Itoa(writers), "--workers", "3", "--commits", "4", "--batch", "50"}

		env.mustRunSpark(t, "spark_lance_writes.py", append(append(base, "--role", "setup"), shape...)...)

		ctx, cancel := context.WithTimeout(context.Background(), clientTimeout)
		defer cancel()

		outputs := make([]string, writers)
		errs := make([]error, writers)
		var wg sync.WaitGroup
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				args := append(append(append([]string{}, base...), "--role", "writer",
					"--writer-id", strconv.Itoa(w)), shape...)
				outputs[w], errs[w] = env.runSpark(ctx, t, "spark_lance_writes.py", args...)
			}(w)
		}
		wg.Wait()
		for w := 0; w < writers; w++ {
			t.Logf("writer %d output:\n%s", w, tailLines(outputs[w], 40))
			if errs[w] != nil || !strings.Contains(outputs[w], "PASS") {
				t.Fatalf("writer %d failed: %v", w, errs[w])
			}
		}

		env.mustRunSpark(t, "spark_lance_writes.py", append(append(base, "--role", "verify"), shape...)...)
	})
}

func envInt(t *testing.T, name string, fallback int) int {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.Atoi(value)
	if err != nil || n <= 0 {
		t.Fatalf("%s=%q is not a positive number", name, value)
	}
	return n
}
