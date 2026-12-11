# Lance PyTorch Integration Test

Trains PyTorch on Lance tables served by the SeaweedFS Lance Namespace, through
`lance.torch`.

The LanceDB and Spark suites show the catalog can be browsed and written. A
training job reads differently: many processes scan one table at once, take
rows at random, read a pinned version while it is being appended to, and pull
large blobs in byte ranges. Each step below is one of those readers.

## What it does

`TestLancePyTorch` starts `weed mini` with S3 and the Lance Namespace, creates a
`LANCE` table bucket, and runs `pytorch_ops.py` in a container. The script
declares `train` through the namespace (4096 rows, 8 fragments: `id`, `label`
in 4 classes, `features` as `float32[16]`) and opens it by identifier, so the
catalog says where it is.

| Step | What it proves |
| --- | --- |
| P1 `LanceDataset` | a full scan yields every id once, as `float32` tensors of the right shape; `columns` and `filter` hold |
| P2 `SafeLanceDataset` + `get_safe_loader` | 4 spawned workers, 2 shuffled epochs: every id once per epoch |
| P3 sharding | two `torch.distributed` ranks (gloo) split by fragment and by batch, and two DataLoader workers split by worker id: no overlap, nothing missed |
| P4 `samples=` | random takes give distinct ids from the whole table |
| P5 training | a linear model learns the classes: the loss falls and accuracy passes 0.9 |
| P6 write back | predictions and embeddings land in a new table through the namespace, are listed, read back, and searched by vector |
| P7 pinned version | a reader holds version v while another process appends: every scan of v is exact, and the latest version has the new rows |
| P8 blob column | blob-encoded payloads read through `LanceDataset` match their digests, and ranged reads from the middle are exact |

pylance 10 has no filtered sampling (`samples=` with `filter=` raises
`NotImplementedError` in the client), so P4 does not combine them.

## Running it

    cd test/s3tables/catalog_lance_pytorch
    (cd ../../../weed && go build .)     # the harness runs this binary
    go test -run TestLancePyTorch -v -timeout 30m .

Skipped without Docker, and in `-short` mode. The first run builds
`Dockerfile.client` (CPU torch and the pylance the LanceDB suite pins), which
takes a few minutes.

- `LANCE_PYTORCH_CLIENT_IMAGE=<image>` uses an image already built instead.
  The harness mounts `pytorch_ops.py` into the container, so the image only has
  to carry the packages.
- `LANCE_PYTORCH_ONLY=P1,P7` runs only those steps.
