# PutRows and GetChannel SDK fixtures

What boto3 and the AWS CLI send for the S3 Tables data plane, `PutRows` and
`GetChannel`, and the responses they read, so the gateway is tested against
real client requests rather than ones written by hand: the first task of the
row ingestion design.

| Client | Version | s3tables model |
| --- | --- | --- |
| boto3, botocore | 1.44.18 | 2018-05-10, as botocore 1.44.18 ships it |
| AWS CLI v2 | 2.43.4 | the same model, byte for byte |

- `requests/<client>-<case>.json`: one request as the client sent it, with the
  inputs it was given, the response fixture it was answered with, and what the
  client read from that response (`parsed`).
- `responses/<name>.json`: a response as the gateway writes it: status,
  headers and body, errors in the S3 Tables JSON envelope (`__type`,
  `message`).
- `capture/capture.py`: writes `requests/` again.

## What the requests show

- Both operations sign for the service `s3tables` and carry no
  `x-amz-content-sha256`: the gateway hashes the body to check the signature.
- PutRows sends the payload whole, its checksum in a header, never aws-chunked:
  CRC32 by default in boto3, CRC64NVME by default in the AWS CLI, and any of
  CRC32, CRC32C, CRC64NVME, SHA1 and SHA256 when asked.
- `tableArn` and `channelId` are query parameters; `x-amz-payload-format` is
  `JSON` or `AVRO`.
- An endpoint override is used as given. One whose host starts with
  `putrows.` gets the table's account prefixed, as the endpoint rules do
  (`111122223333.putrows.seaweedfs.internal`).
- Neither client checks the ARN against the model's pattern, which only admits
  a table ID: a table ARN as SeaweedFS issues it, with the namespace and name,
  is sent as is.
- Both read the S3 Tables error envelope into the model's error codes, and an
  error the model does not list, `InvalidStateException`, by its name.

## Capturing again

The volatile parts of a request, the signing time, the signature, the
invocation ID and the port, are written as placeholders, so a capture on the
same versions writes the same files.

```sh
python3 -m venv /tmp/sdkenv
/tmp/sdkenv/bin/pip install -r capture/requirements.txt
/tmp/sdkenv/bin/python capture/capture.py              # boto3 cases
AWS_CLI=/path/to/aws-cli-2.43.4/aws \
  /tmp/sdkenv/bin/python capture/capture.py --cli      # and the CLI cases
```

boto3 is captured in process, a `before-send` hook answering each request, so
nothing leaves the machine. The AWS CLI is captured with a local HTTP server.

## Tests that read them

- `weed/s3api/s3api_tables_rows_test.go`: every request routes to its
  operation, with or without an account-prefixed host; S3 requests for objects
  named `tables/rows` and `tables/channel` do not; every PutRows payload passes
  its checksum and fails it with a byte changed; each client's reading of the
  responses matches the fixtures, and the AWS SDK for Go reads them too.
- `test/s3tables/table-buckets/rows_fixtures_test.go`: the requests, signed
  again, against `weed mini`, and the grants each operation needs.
