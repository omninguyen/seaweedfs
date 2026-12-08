#!/usr/bin/env python3
"""Capture the PutRows and GetChannel requests boto3 and the AWS CLI send.

Each case sends one request with a fixed key, region and table ARN, answers it
with a response fixture from ../responses, and writes what the client sent and
what it made of the answer to ../requests/<client>-<case>.json. The volatile
parts of a request (the signing time, the signature, the invocation id, the
port) are replaced by placeholders, so a capture run again on the same client
versions writes the same files.

boto3 is captured in process: a before-send hook takes the signed request and
returns the response, so no request leaves the process and an account-prefixed
host needs no DNS. The AWS CLI is captured with a local HTTP server.

    pip install -r requirements.txt   # the pinned boto3 and botocore
    python capture.py                 # boto3 only
    AWS_CLI=/path/to/aws python capture.py --cli   # also AWS CLI v2 2.43.4
"""

import argparse
import base64
import http.server
import json
import os
import re
import subprocess
import sys
import tempfile
import threading
import urllib.parse

import boto3
import botocore
from botocore.awsrequest import AWSResponse
from botocore.config import Config
from botocore.exceptions import ClientError

HERE = os.path.dirname(os.path.abspath(__file__))
REQUESTS = os.path.join(HERE, "..", "requests")
RESPONSES = os.path.join(HERE, "..", "responses")

BOTO3_VERSION = "1.44.18"
BOTOCORE_VERSION = "1.44.18"
CLI_VERSION = "2.43.4"

ACCESS_KEY = "AKIAIOSFODNN7EXAMPLE"
SECRET_KEY = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
REGION = "us-east-1"
ACCOUNT = "111122223333"
# A table ARN as SeaweedFS issues it today, namespace and name in the
# resource, and one as AWS issues it, a table ID.
SEAWEED_ARN = "arn:aws:s3tables:us-east-1:111122223333:bucket/fixtures/table/ns/events"
AWS_ARN = "arn:aws:s3tables:us-east-1:111122223333:bucket/fixtures/table/2f1c0b7e-9d4a-4c55-8a62-3e5d1b9f7a10"
ENDPOINT = "http://127.0.0.1:8333"
# The endpoint rules prefix the table's account to an override whose
# authority starts with "putrows.".
PUTROWS_ENDPOINT = "http://putrows.seaweedfs.internal:8333"

JSON_ROWS = b'{"id":1,"name":"a"}\n{"id":2,"name":"b"}\n'
AVRO_SCHEMA = {
    "type": "record",
    "name": "event",
    "fields": [{"name": "id", "type": "long"}, {"name": "name", "type": "string"}],
}
AVRO_SYNC = b"seaweedfs-fixtur"


def avro_long(n):
    n = (n << 1) ^ (n >> 63)
    out = bytearray()
    while n & ~0x7F:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def avro_bytes(b):
    return avro_long(len(b)) + b


def avro_file(rows):
    """An Avro object container file of rows, null codec, one block."""
    meta = [
        (b"avro.codec", b"null"),
        (b"avro.schema", json.dumps(AVRO_SCHEMA, separators=(",", ":")).encode()),
    ]
    header = b"Obj\x01" + avro_long(len(meta))
    for key, value in meta:
        header += avro_bytes(key) + avro_bytes(value)
    header += avro_long(0) + AVRO_SYNC
    data = b"".join(avro_long(r["id"]) + avro_bytes(r["name"].encode()) for r in rows)
    return header + avro_long(len(rows)) + avro_long(len(data)) + data + AVRO_SYNC


AVRO_ROWS = avro_file([{"id": 1, "name": "a"}, {"id": 2, "name": "b"}])


def response_fixture(name):
    with open(os.path.join(RESPONSES, name + ".json")) as f:
        return json.load(f)


def response_bytes(fixture):
    return json.dumps(fixture["body"], separators=(",", ":")).encode()


def normalize_headers(headers):
    out = {}
    for key, value in headers:
        if isinstance(value, bytes):
            value = value.decode("latin-1")
        lower = key.lower()
        if lower == "authorization":
            value = re.sub(r"Credential=([^/]+)/\d{8}/", r"Credential=\1/<yyyymmdd>/", value)
            value = re.sub(r"Signature=[0-9a-f]{64}", "Signature=<signature>", value)
        elif lower == "x-amz-date":
            value = "<yyyymmddThhmmssZ>"
        elif lower == "amz-sdk-invocation-id":
            value = "<invocation-id>"
        elif lower == "user-agent":
            value = value.split(" ")[0]
        elif lower == "host":
            value = re.sub(r":\d+$", ":<port>", value)
        out[lower] = value
    return dict(sorted(out.items()))


def encode_body(body):
    if not body:
        return {"body": "", "bodyEncoding": "utf-8"}
    try:
        return {"body": body.decode("utf-8"), "bodyEncoding": "utf-8"}
    except UnicodeDecodeError:
        return {"body": base64.b64encode(body).decode(), "bodyEncoding": "base64"}


def request_record(method, url, headers, body):
    parts = urllib.parse.urlsplit(url)
    host = re.sub(r":\d+$", ":<port>", parts.netloc)
    record = {"method": method, "host": host, "path": parts.path, "query": parts.query}
    record["headers"] = normalize_headers(headers)
    record.update(encode_body(body))
    return record


def write_fixture(name, fixture):
    path = os.path.join(REQUESTS, name + ".json")
    with open(path, "w") as f:
        json.dump(fixture, f, indent=2, sort_keys=False)
        f.write("\n")
    print("wrote", os.path.relpath(path, os.path.join(HERE, "..")))


class FixedRaw:
    """The raw response botocore streams a fixture body from."""

    def __init__(self, data):
        self.data = data

    def stream(self, **kwargs):
        yield self.data


def capture_boto3(case):
    session = boto3.session.Session(
        aws_access_key_id=ACCESS_KEY, aws_secret_access_key=SECRET_KEY, region_name=REGION
    )
    client = session.client(
        "s3tables",
        endpoint_url=case.get("endpoint", ENDPOINT),
        config=Config(retries={"max_attempts": 1, "mode": "standard"}),
    )
    fixture = response_fixture(case["response"])
    captured = {}

    def before_send(request, **kwargs):
        body = request.body
        if hasattr(body, "read"):
            body = body.read()
        if body is None:
            body = b""
        if isinstance(body, str):
            body = body.encode()
        captured["request"] = request_record(request.method, request.url, request.headers.items(), body)
        headers = dict(fixture.get("headers", {}))
        return AWSResponse(request.url, fixture["status"], headers, FixedRaw(response_bytes(fixture)))

    client.meta.events.register("before-send.s3tables", before_send)
    method = getattr(client, botocore.xform_name(case["operation"]))
    try:
        result = method(**case["params"])
        result.pop("ResponseMetadata", None)
        parsed = {"result": result}
    except ClientError as e:
        parsed = {"error": e.response["Error"]["Code"], "status": e.response["ResponseMetadata"]["HTTPStatusCode"]}
    return {
        "client": "boto3 %s, botocore %s" % (boto3.__version__, botocore.__version__),
        "operation": case["operation"],
        "input": describe_params(case["params"]),
        "endpointOverride": case.get("endpoint", ENDPOINT),
        "request": captured["request"],
        "response": case["response"],
        "parsed": parsed,
    }


def describe_params(params):
    out = {}
    for key, value in params.items():
        if isinstance(value, bytes):
            out[key] = "<%d bytes, sha256 in the request>" % len(value)
        else:
            out[key] = value
    return out


BOTO3_CASES = [
    ("put-rows-json", {"operation": "PutRows", "response": "put-rows-accepted",
                       "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON"}}),
    ("put-rows-json-crc32c", {"operation": "PutRows", "response": "put-rows-accepted",
                              "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON",
                                         "checksumAlgorithm": "CRC32C"}}),
    ("put-rows-json-crc64nvme", {"operation": "PutRows", "response": "put-rows-accepted",
                                 "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON",
                                            "checksumAlgorithm": "CRC64NVME"}}),
    ("put-rows-json-sha1", {"operation": "PutRows", "response": "put-rows-accepted",
                            "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON",
                                       "checksumAlgorithm": "SHA1"}}),
    ("put-rows-json-sha256", {"operation": "PutRows", "response": "put-rows-accepted",
                              "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON",
                                         "checksumAlgorithm": "SHA256"}}),
    ("put-rows-avro", {"operation": "PutRows", "response": "put-rows-accepted",
                       "params": {"tableARN": SEAWEED_ARN, "payload": AVRO_ROWS, "payloadFormat": "AVRO"}}),
    ("put-rows-channel", {"operation": "PutRows", "response": "put-rows-accepted",
                          "params": {"tableARN": SEAWEED_ARN, "channelId": "default", "payload": JSON_ROWS,
                                     "payloadFormat": "JSON"}}),
    ("put-rows-table-id-arn", {"operation": "PutRows", "response": "put-rows-accepted",
                               "params": {"tableARN": AWS_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON"}}),
    ("put-rows-account-host", {"operation": "PutRows", "response": "put-rows-accepted", "endpoint": PUTROWS_ENDPOINT,
                               "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON"}}),
    ("put-rows-bad-request", {"operation": "PutRows", "response": "bad-request",
                              "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON"}}),
    ("put-rows-access-denied", {"operation": "PutRows", "response": "access-denied",
                                "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON"}}),
    ("put-rows-not-found", {"operation": "PutRows", "response": "not-found",
                            "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON"}}),
    ("put-rows-too-many-requests", {"operation": "PutRows", "response": "too-many-requests",
                                    "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON"}}),
    ("put-rows-invalid-state", {"operation": "PutRows", "response": "invalid-state",
                                "params": {"tableARN": SEAWEED_ARN, "payload": JSON_ROWS, "payloadFormat": "JSON"}}),
    ("get-channel", {"operation": "GetChannel", "response": "get-channel-active",
                     "params": {"tableARN": SEAWEED_ARN}}),
    ("get-channel-failing", {"operation": "GetChannel", "response": "get-channel-failing",
                             "params": {"tableARN": SEAWEED_ARN, "channelId": "default"}}),
    ("get-channel-account-host", {"operation": "GetChannel", "response": "get-channel-active",
                                  "endpoint": PUTROWS_ENDPOINT, "params": {"tableARN": SEAWEED_ARN}}),
    ("get-channel-not-found", {"operation": "GetChannel", "response": "not-found",
                               "params": {"tableARN": SEAWEED_ARN}}),
    ("get-channel-forbidden", {"operation": "GetChannel", "response": "forbidden",
                               "params": {"tableARN": SEAWEED_ARN}}),
]


class CaptureServer(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), CaptureHandler)
        self.fixture = None
        self.captured = []


class CaptureHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def read_body(self):
        if "chunked" in self.headers.get("Transfer-Encoding", "").lower():
            body = b""
            while True:
                size = int(self.rfile.readline().split(b";")[0].strip(), 16)
                chunk = self.rfile.read(size)
                self.rfile.readline()
                if size == 0:
                    while self.rfile.readline() not in (b"\r\n", b"\n", b""):
                        pass
                    return body
                body += chunk
        return self.rfile.read(int(self.headers.get("Content-Length", "0")))

    def answer(self):
        body = self.read_body()
        url = "http://%s%s" % (self.headers.get("Host", ""), self.path)
        self.server.captured.append(request_record(self.command, url, self.headers.items(), body))
        fixture = self.server.fixture
        data = response_bytes(fixture)
        self.send_response(fixture["status"])
        for key, value in fixture.get("headers", {}).items():
            self.send_header(key, value)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    do_GET = answer
    do_POST = answer


def capture_cli(aws, server, name, case, payload_dir):
    server.fixture = response_fixture(case["response"])
    server.captured.clear()
    endpoint = "http://127.0.0.1:%d" % server.server_address[1]
    args = [aws, "s3tables", case["command"], "--endpoint-url", endpoint, "--region", REGION, "--output", "json"]
    args += case["args"]
    if "payload" in case:
        path = os.path.join(payload_dir, name)
        with open(path, "wb") as f:
            f.write(case["payload"])
        args += ["--payload", "fileb://" + path]
    env = {
        "PATH": os.environ.get("PATH", ""),
        "HOME": payload_dir,
        "AWS_ACCESS_KEY_ID": ACCESS_KEY,
        "AWS_SECRET_ACCESS_KEY": SECRET_KEY,
        "AWS_CONFIG_FILE": os.path.join(payload_dir, "missing-config"),
        "AWS_SHARED_CREDENTIALS_FILE": os.path.join(payload_dir, "missing-credentials"),
        "AWS_MAX_ATTEMPTS": "1",
        "AWS_PAGER": "",
        "AWS_EC2_METADATA_DISABLED": "true",
    }
    proc = subprocess.run(args, env=env, capture_output=True, text=True, timeout=120)
    if len(server.captured) != 1:
        sys.exit("aws %s sent %d requests: %s" % (case["command"], len(server.captured), proc.stderr))
    if proc.returncode == 0:
        parsed = {"result": json.loads(proc.stdout) if proc.stdout.strip() else {}}
    else:
        match = re.search(r"\((\w+)\) when calling", proc.stderr)
        parsed = {"error": match.group(1) if match else proc.stderr.strip(), "exitCode": proc.returncode}
    shown = [a if not a.startswith("fileb://") else "fileb://<payload>" for a in args[1:]]
    shown[shown.index("--endpoint-url") + 1] = "http://127.0.0.1:<port>"
    return {
        "client": "aws-cli %s" % CLI_VERSION,
        "operation": case["operation"],
        "input": {"command": "aws " + " ".join(shown)},
        "endpointOverride": "http://127.0.0.1:<port>",
        "request": server.captured[0],
        "response": case["response"],
        "parsed": parsed,
    }


CLI_CASES = [
    ("put-rows-json", {"command": "put-rows", "operation": "PutRows", "response": "put-rows-accepted",
                       "payload": JSON_ROWS, "args": ["--table-arn", SEAWEED_ARN, "--payload-format", "JSON"]}),
    ("put-rows-json-sha256", {"command": "put-rows", "operation": "PutRows", "response": "put-rows-accepted",
                              "payload": JSON_ROWS,
                              "args": ["--table-arn", SEAWEED_ARN, "--payload-format", "JSON",
                                       "--checksum-algorithm", "SHA256"]}),
    ("put-rows-avro", {"command": "put-rows", "operation": "PutRows", "response": "put-rows-accepted",
                       "payload": AVRO_ROWS, "args": ["--table-arn", SEAWEED_ARN, "--payload-format", "AVRO"]}),
    ("put-rows-table-id-arn", {"command": "put-rows", "operation": "PutRows", "response": "put-rows-accepted",
                               "payload": JSON_ROWS, "args": ["--table-arn", AWS_ARN, "--payload-format", "JSON"]}),
    ("put-rows-bad-request", {"command": "put-rows", "operation": "PutRows", "response": "bad-request",
                              "payload": JSON_ROWS, "args": ["--table-arn", SEAWEED_ARN, "--payload-format", "JSON"]}),
    ("get-channel", {"command": "get-channel", "operation": "GetChannel", "response": "get-channel-active",
                     "args": ["--table-arn", SEAWEED_ARN]}),
    ("get-channel-not-found", {"command": "get-channel", "operation": "GetChannel", "response": "not-found",
                               "args": ["--table-arn", SEAWEED_ARN, "--channel-id", "default"]}),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--cli", action="store_true", help="also capture the AWS CLI found at $AWS_CLI or on PATH")
    args = parser.parse_args()
    if boto3.__version__ != BOTO3_VERSION or botocore.__version__ != BOTOCORE_VERSION:
        sys.exit("capture needs boto3 %s and botocore %s, found %s and %s"
                 % (BOTO3_VERSION, BOTOCORE_VERSION, boto3.__version__, botocore.__version__))
    for name, case in BOTO3_CASES:
        write_fixture("boto3-" + name, capture_boto3(case))
    if not args.cli:
        return
    aws = os.environ.get("AWS_CLI", "aws")
    version = subprocess.run([aws, "--version"], capture_output=True, text=True).stdout
    if not version.startswith("aws-cli/%s " % CLI_VERSION):
        sys.exit("capture needs AWS CLI %s, found %r" % (CLI_VERSION, version.strip()))
    server = CaptureServer()
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with tempfile.TemporaryDirectory() as payload_dir:
            for name, case in CLI_CASES:
                write_fixture("cli-" + name, capture_cli(aws, server, name, case, payload_dir))
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()
