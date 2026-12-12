// Package duckdb races DuckDB writers against the SeaweedFS Iceberg REST
// catalog, the way analytics users on S3 Tables run it.
//
// The catalog commits by compare-and-swap and, when it loses that race,
// re-applies the client's updates to the new metadata itself. That is only safe
// when the client's requirements pin the snapshot it built on, so what the
// client sends decides whether a lost race is a clean 409 or a lost update.
// duckdb_concurrency.py races real writers and duckdb_catalog.py covers the
// rest; the proxy here records every commit
// on its way through, so a failure says what the client sent and what the
// catalog answered.
package duckdb

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/test/testutil"
)

const (
	defaultClientImage = "seaweedfs-duckdb-iceberg-test"
	startupTimeout     = 60 * time.Second
	clientTimeout      = 20 * time.Minute
)

// TestDuckDBIcebergCatalog runs the A-D scenarios of duckdb_catalog.py: OAuth2
// and SigV4 connections, DDL, DML with time travel, and pyiceberg on the other
// side of the same tables.
func TestDuckDBIcebergCatalog(t *testing.T) {
	rec, _ := runSuite(t, "duckdb_catalog.py")
	// A2 is the S3 Tables way in; make sure it really arrived signed.
	if only := os.Getenv("DUCKDB_ICEBERG_ONLY"); only == "" || strings.Contains(only, "A2") {
		if rec.schemeCount("duckdb", "sigv4") == 0 {
			t.Errorf("no DuckDB request reached the catalog signed with SigV4")
		}
	}
}

// TestDuckDBIcebergConcurrency runs the E scenarios: DuckDB writers racing on
// one table, with pyiceberg where a second engine matters. Every commit must be
// answered with success or 409 - a lost race is a conflict, never a 400 or a
// 500 - and the client checks that every committed row, and only those, is in
// the table.
func TestDuckDBIcebergConcurrency(t *testing.T) {
	runSuite(t, "duckdb_concurrency.py")
}

// runSuite starts a cluster with a table bucket, puts the recorder in front of
// its catalog, and runs one driver against it.
func runSuite(t *testing.T, script string) (*recorder, string) {
	t.Helper()
	if testing.Short() {
		t.Skip("Skipping integration test in short mode")
	}
	if !hasDocker() {
		t.Skip("Docker not available, skipping DuckDB Iceberg integration test")
	}

	env := newEnvironment(t)
	t.Cleanup(env.cleanup)
	env.start(t)

	bucket := "duckdb-" + randomSuffix()
	env.createTableBucket(t, bucket)

	rec := env.startRecorder(t)
	// Reported even when the client fails: what was sent and answered is the
	// first thing a failure here needs.
	var out string
	t.Cleanup(func() { rec.report(t, out) })
	out = env.runClient(t, clientImage(t), bucket, script)
	return rec, out
}

type environment struct {
	weedBinary string
	dataDir    string
	bindIP     string

	masterPort     int
	masterGrpcPort int
	volumePort     int
	volumeGrpcPort int
	filerPort      int
	filerGrpcPort  int
	s3Port         int
	s3GrpcPort     int
	icebergPort    int
	proxyPort      int

	accessKey string
	secretKey string

	weedCancel context.CancelFunc
	weedCmd    *exec.Cmd
	proxy      *http.Server
}

func newEnvironment(t *testing.T) *environment {
	t.Helper()

	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("get working directory: %v", err)
	}
	seaweedDir := wd
	for i := 0; i < 5; i++ {
		if _, err := os.Stat(filepath.Join(seaweedDir, "go.mod")); err == nil {
			break
		}
		seaweedDir = filepath.Dir(seaweedDir)
	}

	weedBinary := filepath.Join(seaweedDir, "weed", "weed")
	if info, statErr := os.Stat(weedBinary); statErr == nil && !info.IsDir() {
		// `make test` builds first; a plain `go test` will otherwise drive a
		// binary from days ago and report a pass for code it never ran.
		t.Logf("using %s, built %s", weedBinary, info.ModTime().Format(time.RFC3339))
	} else {
		weedBinary = "weed"
		if _, err := exec.LookPath(weedBinary); err != nil {
			t.Skip("weed binary not found, skipping integration test")
		}
	}

	dataDir, err := os.MkdirTemp("", "seaweed-duckdb-iceberg-test-*")
	if err != nil {
		t.Fatalf("create temp dir: %v", err)
	}

	ports := testutil.MustAllocatePorts(t, 10)
	return &environment{
		weedBinary:     weedBinary,
		dataDir:        dataDir,
		bindIP:         testutil.FindBindIP(),
		masterPort:     ports[0],
		masterGrpcPort: ports[1],
		volumePort:     ports[2],
		volumeGrpcPort: ports[3],
		filerPort:      ports[4],
		filerGrpcPort:  ports[5],
		s3Port:         ports[6],
		s3GrpcPort:     ports[7],
		icebergPort:    ports[8],
		proxyPort:      ports[9],
		accessKey:      "AKIAIOSFODNN7EXAMPLE",
		secretKey:      "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
	}
}

func (env *environment) start(t *testing.T) {
	t.Helper()

	iamConfigPath, err := testutil.WriteIAMConfig(env.dataDir, env.accessKey, env.secretKey)
	if err != nil {
		t.Fatalf("write IAM config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	env.weedCancel = cancel

	args := append([]string{"mini",
		"-master.port", fmt.Sprintf("%d", env.masterPort),
		"-master.port.grpc", fmt.Sprintf("%d", env.masterGrpcPort),
		"-volume.port", fmt.Sprintf("%d", env.volumePort),
		"-volume.port.grpc", fmt.Sprintf("%d", env.volumeGrpcPort),
		"-filer.port", fmt.Sprintf("%d", env.filerPort),
		"-filer.port.grpc", fmt.Sprintf("%d", env.filerGrpcPort),
		"-s3.port", fmt.Sprintf("%d", env.s3Port),
		"-s3.port.grpc", fmt.Sprintf("%d", env.s3GrpcPort),
		"-s3.port.iceberg", fmt.Sprintf("%d", env.icebergPort),
		"-s3.config", iamConfigPath,
		"-ip", env.bindIP,
		"-ip.bind", "0.0.0.0",
		"-dir", env.dataDir,
	}, testutil.MiniAdminArgs(testutil.MustFreeMiniPort(t, "admin"))...)
	args = append(args, "-webdav=false", "-s3.port.lance=0")

	cmd := exec.CommandContext(ctx, env.weedBinary, args...)
	cmd.Dir = env.dataDir
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(),
		"AWS_ACCESS_KEY_ID="+env.accessKey,
		"AWS_SECRET_ACCESS_KEY="+env.secretKey,
	)
	if err := cmd.Start(); err != nil {
		t.Fatalf("start SeaweedFS: %v", err)
	}
	env.weedCmd = cmd

	url := fmt.Sprintf("http://%s:%d/v1/config", env.bindIP, env.icebergPort)
	if !waitForHTTP(url, startupTimeout) {
		t.Fatalf("the Iceberg REST catalog did not become ready at %s", url)
	}
}

// waitForHTTP polls until the URL answers at all; an auth refusal means the
// server is up, which is all that is being waited on.
func waitForHTTP(url string, timeout time.Duration) bool {
	client := &http.Client{Timeout: 2 * time.Second}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			status := resp.StatusCode
			resp.Body.Close()
			if status < 500 {
				return true
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return false
}

func (env *environment) cleanup() {
	if env.proxy != nil {
		_ = env.proxy.Close()
	}
	if env.weedCancel != nil {
		env.weedCancel()
	}
	if env.weedCmd != nil {
		_ = env.weedCmd.Wait()
	}
	if env.dataDir != "" {
		_ = os.RemoveAll(env.dataDir)
	}
}

func (env *environment) createTableBucket(t *testing.T, bucket string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, env.weedBinary, "shell",
		fmt.Sprintf("-master=%s:%d.%d", env.bindIP, env.masterPort, env.masterGrpcPort),
	)
	cmd.Stdin = strings.NewReader(fmt.Sprintf(
		"s3tables.bucket -create -name %s -account 000000000000\nexit\n", bucket))
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("create table bucket %s: %v\n%s", bucket, err, out)
	}
	t.Logf("created table bucket %s", bucket)
}

// commitRecord is one catalog write the proxy saw.
type commitRecord struct {
	client       string
	kind         string // create, commit, or transaction
	path         string
	status       int
	requirements []string
	updates      []string
}

type recorder struct {
	mu      sync.Mutex
	records []commitRecord
	// schemes counts every request by client and how it authenticated.
	schemes map[string]map[string]int
}

func (rec *recorder) schemeCount(client, scheme string) int {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	return rec.schemes[client][scheme]
}

func authScheme(header string) string {
	switch h := strings.ToLower(header); {
	case h == "":
		return "none"
	case strings.HasPrefix(h, "bearer "):
		return "bearer"
	case strings.HasPrefix(h, "aws4-hmac-sha256"):
		return "sigv4"
	}
	return "other"
}

// startRecorder puts a reverse proxy in front of the catalog. The clients talk
// to it, so every commit is seen with its requirements and its answer.
func (env *environment) startRecorder(t *testing.T) *recorder {
	t.Helper()

	target, _ := url.Parse(fmt.Sprintf("http://%s:%d", env.bindIP, env.icebergPort))
	// The Host header is left as the client sent it: SigV4 signs it, and the
	// catalog checks the signature against what arrives.
	proxy := httputil.NewSingleHostReverseProxy(target)

	rec := &recorder{schemes: map[string]map[string]int{}}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		client, scheme := clientOf(r.UserAgent()), authScheme(r.Header.Get("Authorization"))
		rec.mu.Lock()
		if rec.schemes[client] == nil {
			rec.schemes[client] = map[string]int{}
		}
		rec.schemes[client][scheme]++
		rec.mu.Unlock()
		kind := writeKind(r)
		var body []byte
		if kind != "" {
			body, _ = io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
		}
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		proxy.ServeHTTP(sw, r)
		if kind == "" {
			return
		}
		requirements, updates := commitShape(kind, body)
		rec.mu.Lock()
		rec.records = append(rec.records, commitRecord{
			client:       client,
			kind:         kind,
			path:         r.URL.Path,
			status:       sw.status,
			requirements: requirements,
			updates:      updates,
		})
		rec.mu.Unlock()
	})

	listener, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", env.proxyPort))
	if err != nil {
		t.Fatalf("listen for the commit recorder: %v", err)
	}
	env.proxy = &http.Server{Handler: handler}
	go func() { _ = env.proxy.Serve(listener) }()
	return rec
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// writeKind names the catalog writes the race is about, or "" for anything else.
func writeKind(r *http.Request) string {
	if r.Method != http.MethodPost {
		return ""
	}
	segs := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	n := len(segs)
	if n >= 2 && segs[n-2] == "transactions" && segs[n-1] == "commit" {
		return "transaction"
	}
	for i := 2; i < n; i++ {
		if segs[i] != "tables" || segs[i-2] != "namespaces" {
			continue
		}
		switch i {
		case n - 1:
			return "create"
		case n - 2:
			return "commit"
		}
	}
	return ""
}

// commitShape lists the requirement types and update actions a commit carried.
func commitShape(kind string, body []byte) (requirements, updates []string) {
	type change struct {
		Requirements []struct {
			Type string `json:"type"`
		} `json:"requirements"`
		Updates []struct {
			Action string `json:"action"`
		} `json:"updates"`
	}
	var changes []change
	switch kind {
	case "commit":
		var c change
		if json.Unmarshal(body, &c) == nil {
			changes = append(changes, c)
		}
	case "transaction":
		var tx struct {
			TableChanges []change `json:"table-changes"`
		}
		if json.Unmarshal(body, &tx) == nil {
			changes = tx.TableChanges
		}
	}
	for _, c := range changes {
		for _, r := range c.Requirements {
			requirements = append(requirements, r.Type)
		}
		for _, u := range c.Updates {
			updates = append(updates, u.Action)
		}
	}
	return requirements, updates
}

func clientOf(userAgent string) string {
	ua := strings.ToLower(userAgent)
	switch {
	case strings.Contains(ua, "duckdb"):
		return "duckdb"
	case strings.Contains(ua, "pyiceberg"), strings.Contains(ua, "python-requests"):
		return "pyiceberg"
	case ua == "":
		return "unknown"
	}
	return userAgent
}

// report fails on any catalog write answered with something other than a 2xx
// or a conflict, then logs what each client sent and how its races ended.
func (rec *recorder) report(t *testing.T, clientOutput string) {
	t.Helper()
	rec.mu.Lock()
	defer rec.mu.Unlock()

	type tally struct {
		statuses     map[int]int
		requirements map[string]int
		commits      int
		transactions int
	}
	byClient := map[string]*tally{}
	for _, r := range rec.records {
		// 204 is how a multi-table commit succeeds; 401 and 403 are a
		// credential refused, which A3 asks for.
		switch {
		case r.status >= 200 && r.status <= 299, r.status == http.StatusConflict,
			r.status == http.StatusUnauthorized, r.status == http.StatusForbidden:
		default:
			t.Errorf("%s %s by %s was answered %d; a lost race must be a 409 (requirements %v, updates %v)",
				r.kind, r.path, r.client, r.status, r.requirements, r.updates)
		}
		c := byClient[r.client]
		if c == nil {
			c = &tally{statuses: map[int]int{}, requirements: map[string]int{}}
			byClient[r.client] = c
		}
		c.statuses[r.status]++
		if r.kind == "create" {
			continue
		}
		if r.kind == "transaction" {
			c.transactions++
		} else {
			c.commits++
		}
		seen := map[string]bool{}
		for _, req := range r.requirements {
			if !seen[req] {
				c.requirements[req]++
				seen[req] = true
			}
		}
	}

	clients := make([]string, 0, len(byClient))
	for name := range byClient {
		clients = append(clients, name)
	}
	sort.Strings(clients)
	for _, name := range clients {
		c := byClient[name]
		var reqs []string
		for req, n := range c.requirements {
			reqs = append(reqs, fmt.Sprintf("%s in %d", req, n))
		}
		sort.Strings(reqs)
		t.Logf("%s: %d table commits, %d multi-table commits, answers %v; requirements sent: %s; requests by auth: %v",
			name, c.commits, c.transactions, c.statuses, strings.Join(reqs, ", "), rec.schemes[name])
	}

	if duck := byClient["duckdb"]; duck != nil {
		surfaced := surfacedConflicts(clientOutput)
		conflicts := duck.statuses[http.StatusConflict]
		switch {
		case surfaced < 0, conflicts == 0:
		case conflicts > surfaced:
			t.Logf("DuckDB retried %d of its %d conflicts itself and surfaced %d to the user", conflicts-surfaced, conflicts, surfaced)
		default:
			t.Logf("DuckDB surfaced all %d of its conflicts to the user and retried none (its behavior, not the catalog's)", conflicts)
		}
		if duck.commits > 0 && duck.requirements["assert-ref-snapshot-id"] == 0 {
			t.Logf("DuckDB never sent assert-ref-snapshot-id, so only the catalog's own checks stood between a lost race and a lost update")
		}
	}
}

// surfacedConflicts reads the client's SUMMARY line, or -1 without one.
func surfacedConflicts(output string) int {
	scanner := bufio.NewScanner(strings.NewReader(output))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if !strings.HasPrefix(line, "SUMMARY ") {
			continue
		}
		var summary struct {
			SurfacedConflicts int `json:"surfaced_conflicts"`
		}
		if json.Unmarshal([]byte(strings.TrimPrefix(line, "SUMMARY ")), &summary) == nil {
			return summary.SurfacedConflicts
		}
	}
	return -1
}

// clientImage builds Dockerfile.client, unless DUCKDB_ICEBERG_CLIENT_IMAGE names
// an image already built.
func clientImage(t *testing.T) string {
	t.Helper()

	if image := os.Getenv("DUCKDB_ICEBERG_CLIENT_IMAGE"); image != "" {
		t.Logf("using the prebuilt client image %s", image)
		return image
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "build",
		"-t", defaultClientImage, "-f", "Dockerfile.client", ".")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build the DuckDB client image: %v\n%s", err, out)
	}
	return defaultClientImage
}

func (env *environment) runClient(t *testing.T, image, bucket, script string) string {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), clientTimeout)
	defer cancel()

	args := []string{"run", "--rm",
		"--add-host", "host.docker.internal:host-gateway",
		"-e", "AWS_REGION=us-east-1",
	}
	// The scripts are mounted over the image's copies, so a prebuilt image
	// always runs the scripts of this checkout.
	for _, file := range []string{"duckdb_common.py", "duckdb_catalog.py", "duckdb_concurrency.py"} {
		path, err := filepath.Abs(file)
		if err != nil {
			t.Fatalf("locate %s: %v", file, err)
		}
		args = append(args, "-v", path+":/app/"+file+":ro")
	}
	args = append(args, image,
		"python3", "/app/"+script,
		// Through the recorder, not straight to the catalog.
		"--catalog-url", fmt.Sprintf("http://host.docker.internal:%d", env.proxyPort),
		"--s3-endpoint", fmt.Sprintf("host.docker.internal:%d", env.s3Port),
		"--bucket", bucket,
		"--access-key", env.accessKey,
		"--secret-key", env.secretKey,
	)
	if only := os.Getenv("DUCKDB_ICEBERG_ONLY"); only != "" {
		args = append(args, "--only", only)
	}
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	t.Logf("DuckDB client output:\n%s", out)
	if err != nil {
		if testutil.IsIllegalInstruction(err) {
			t.Skipf("the DuckDB client image cannot run on this CPU: %v", err)
		}
		t.Fatalf("the DuckDB client failed: %v", err)
	}
	if strings.Contains(string(out), "SKIP:") {
		t.Skip("the DuckDB iceberg extension is not available in the client image")
	}
	if !strings.Contains(string(out), "\nPASS") {
		t.Fatalf("the DuckDB client did not report PASS")
	}
	return string(out)
}

func hasDocker() bool {
	return exec.Command("docker", "version").Run() == nil
}

func randomSuffix() string {
	const charset = "abcdefghijklmnopqrstuvwxyz0123456789"
	suffix := make([]byte, 8)
	for i := range suffix {
		suffix[i] = charset[rand.Intn(len(charset))]
	}
	return string(suffix)
}
