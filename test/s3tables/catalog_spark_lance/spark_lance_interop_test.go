package sparklance

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/testutil"
)

// clientImage is the LanceDB suite's own client image, built from its
// Dockerfile, so both suites pin the same LanceDB and pylance and share the
// build cache.
const clientImage = "seaweedfs-lancedb-test"

// TestSparkLanceInterop shares tables between Spark and LanceDB/pylance
// through the catalog, each side reading and extending what the other wrote:
// LanceDB indexes and searches a table Spark wrote, pylance compacts and
// appends to one, Spark reads and appends to a table LanceDB created, and a
// vector search finds a row Spark wrote after the index was built.
func TestSparkLanceInterop(t *testing.T) {
	requireIntegration(t)

	image := prepareClientImage(t)

	env := newEnvironment(t)
	defer env.cleanup()

	env.start(t)

	bucket := "sparkinterop-" + randomSuffix()
	env.createTableBucket(t, bucket)
	args := env.driverArgs(bucket)

	env.mustRunSpark(t, "spark_lance_interop.py", append(args, "--step", "write")...)
	env.mustRunClient(t, image, "--step", "read", bucket)
	env.mustRunSpark(t, "spark_lance_interop.py", append(args, "--step", "read")...)
	env.mustRunClient(t, image, "--step", "final", bucket)
}

// prepareClientImage builds the LanceDB client image, or takes a prebuilt one
// from SPARK_LANCE_CLIENT_IMAGE - for a machine whose builds cannot reach PyPI
// directly. A prebuilt image needs the packages that Dockerfile pins.
func prepareClientImage(t *testing.T) string {
	t.Helper()
	if image := os.Getenv("SPARK_LANCE_CLIENT_IMAGE"); image != "" {
		t.Logf("using the prebuilt client image %s", image)
		return image
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	contextDir, err := filepath.Abs(filepath.Join("..", "catalog_lancedb"))
	if err != nil {
		t.Fatalf("resolve the client image's directory: %v", err)
	}
	cmd := exec.CommandContext(ctx, "docker", "build",
		"-t", clientImage, "-f", filepath.Join(contextDir, "Dockerfile.client"), contextDir)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build the LanceDB client image: %v\n%s", err, out)
	}
	return clientImage
}

// mustRunClient runs lance_client_ops.py from this directory in the client
// image and fails the test unless it reports PASS.
func (env *environment) mustRunClient(t *testing.T, image, flag, value, bucket string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), clientTimeout)
	defer cancel()

	scriptsDir, err := filepath.Abs(".")
	if err != nil {
		t.Fatalf("resolve the driver directory: %v", err)
	}

	cmdArgs := []string{"run", "--rm",
		"--add-host", "host.docker.internal:host-gateway",
		"-v", scriptsDir + ":/work:ro",
		// Also in the environment, not only in storage_options: LanceDB takes
		// some paths through the options the namespace vends, and a gateway
		// without STS vends none, leaving lance's provider chain to find them.
		"-e", "AWS_ACCESS_KEY_ID=" + env.accessKey,
		"-e", "AWS_SECRET_ACCESS_KEY=" + env.secretKey,
		"-e", "AWS_REGION=us-east-1",
		"-e", "AWS_ENDPOINT_URL=" + env.s3EndpointForContainers(),
		"-e", "AWS_ALLOW_HTTP=true",
		image,
		"python3", "/work/lance_client_ops.py",
		flag, value,
	}
	cmdArgs = append(cmdArgs, env.driverArgs(bucket)...)
	out, err := exec.CommandContext(ctx, "docker", cmdArgs...).CombinedOutput()
	t.Logf("client %s %s output:\n%s", flag, value, tailLines(string(out), 60))
	if err != nil {
		if testutil.IsIllegalInstruction(err) {
			t.Skipf("the LanceDB client image cannot run on this CPU: %v", err)
		}
		t.Fatalf("the LanceDB client (%s %s) failed: %v", flag, value, err)
	}
	if !strings.Contains(string(out), "PASS") {
		t.Fatalf("the LanceDB client (%s %s) did not report PASS", flag, value)
	}
}
