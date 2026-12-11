#!/usr/bin/env python3
"""Train PyTorch on Lance tables served by the SeaweedFS Lance Namespace.

LanceDB and Spark check that the catalog can be browsed and written. A training
job reads differently: many processes scan the same table at once, take rows
at random, read a pinned version while it is being appended to, and pull large
blobs in byte ranges. Each step below is one of those readers, run through
lance.torch against a table the namespace resolves.

Everything it prints is a step line, then PASS, or a line starting with FAIL,
so the Go harness reports the first real failure rather than a stack trace.
"""

import argparse
import hashlib
import json
import os
import socket
import sys
import tempfile
import time
import traceback
import warnings

warnings.filterwarnings("ignore")

import lance
import lance_namespace as ln
import numpy as np
import pyarrow as pa
import torch
import torch.distributed as dist
import torch.multiprocessing as mp
from lance.sampler import ShardedBatchSampler, ShardedFragmentSampler
from lance.torch.data import LanceDataset, SafeLanceDataset, get_safe_loader

DIM = 16
CLASSES = 4
FRAGMENT_ROWS = 512


class StepFailed(Exception):
    pass


def check(condition, message):
    if not condition:
        raise StepFailed(message)


def connect(args):
    return ln.connect(
        "rest",
        {
            "uri": args.namespace_url,
            "header.x-api-key": f"{args.access_key}:{args.secret_key}",
        },
    )


def table_id(args, name):
    return [args.bucket, args.namespace, name]


def open_table(ns, args, storage, name, version=None):
    """Opens a table by its identifier, so the catalog says where it is."""
    return lance.dataset(
        namespace_client=ns,
        table_id=table_id(args, name),
        storage_options=storage,
        version=version,
    )


def declare_and_write(ns, args, storage, name, data, **write_options):
    declared = ns.declare_table(ln.DeclareTableRequest(id=table_id(args, name)))
    lance.write_dataset(
        data, declared.location, storage_options=storage, mode="create", **write_options
    )
    return declared.location


def training_rows(count):
    """Four well separated classes, so a linear model has something to learn."""
    rng = np.random.default_rng(7)
    centers = rng.normal(size=(CLASSES, DIM)).astype(np.float32) * 3
    labels = np.arange(count) % CLASSES
    features = centers[labels] + rng.normal(size=(count, DIM)).astype(np.float32)
    return pa.table(
        {
            "id": pa.array(np.arange(count), type=pa.int64()),
            "label": pa.array(labels, type=pa.int64()),
            "features": pa.FixedSizeListArray.from_arrays(
                pa.array(features.reshape(-1), type=pa.float32()), DIM
            ),
        }
    )


def ids_of(batches):
    """The ids a LanceDataset yielded, whatever shape its batches came in."""
    ids = []
    for batch in batches:
        tensor = batch["id"] if isinstance(batch, dict) else batch
        ids.extend(tensor.tolist())
    return ids


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


# Worker entry points. They live at module level because DataLoader workers and
# the processes below are spawned: a forked child would inherit lance's Rust
# runtime threads mid-flight.


def collate_rows(rows):
    return [(row["id"], row["label"], len(row["features"])) for row in rows]


def ddp_shard(rank, world_size, port, uri, storage, out_path):
    """One rank of a two-rank job; reports which ids it read."""
    dist.init_process_group(
        "gloo",
        init_method=f"tcp://127.0.0.1:{port}",
        rank=rank,
        world_size=world_size,
    )
    try:
        ds = lance.dataset(uri, storage_options=storage)
        # No sampler: LanceDataset takes the rank from torch.distributed and
        # shards by fragment, which is what a DDP job gets by default.
        auto = ids_of(LanceDataset(ds, batch_size=128, columns=["id"]))
        batched = ids_of(
            LanceDataset(
                ds,
                batch_size=100,
                columns=["id"],
                sampler=ShardedBatchSampler(rank, world_size),
            )
        )
        gathered = [None] * world_size
        dist.all_gather_object(gathered, {"rank": rank, "auto": auto, "batch": batched})
        if rank == 0:
            with open(out_path, "w") as out:
                json.dump(gathered, out)
    finally:
        dist.destroy_process_group()


def append_rows(uri, storage, start, rounds, per_round):
    """Appends while another process reads, one commit per round."""
    for r in range(rounds):
        first = start + r * per_round
        rows = training_rows(first + per_round).slice(first, per_round)
        lance.write_dataset(rows, uri, storage_options=storage, mode="append")
        time.sleep(0.2)


# P1 - P8


def p1_full_scan(ctx):
    ds = open_table(ctx.ns, ctx.args, ctx.storage, "train")
    rows = ctx.args.rows
    check(
        len(ds.get_fragments()) >= 4,
        f"want several fragments, got {len(ds.get_fragments())}",
    )

    seen = []
    for batch in LanceDataset(ds, batch_size=256, columns=["id", "label", "features"]):
        check(batch["features"].dtype == torch.float32, f"features are {batch['features'].dtype}")
        check(batch["features"].shape[1] == DIM, f"features shape {tuple(batch['features'].shape)}")
        check(batch["label"].dtype == torch.int64, f"labels are {batch['label'].dtype}")
        check(batch["id"].shape[0] <= 256, f"a batch of {batch['id'].shape[0]} rows")
        seen.extend(batch["id"].tolist())
    check(sorted(seen) == list(range(rows)), f"read {len(seen)} ids, want each of {rows} once")

    # A single column comes back as a bare tensor rather than a dict.
    only = next(iter(LanceDataset(ds, batch_size=64, columns=["features"])))
    check(torch.is_tensor(only) and tuple(only.shape) == (64, DIM), "columns=['features'] did not yield a tensor")

    filtered = list(LanceDataset(ds, batch_size=256, columns=["id", "label"], filter="label = 2"))
    labels = torch.cat([b["label"] for b in filtered])
    check(len(labels) == rows // CLASSES, f"filter kept {len(labels)} rows, want {rows // CLASSES}")
    check(bool((labels == 2).all()), "filter let through other labels")

    # The same table opened by URI rather than by identifier.
    by_uri = LanceDataset(
        ctx.location, batch_size=512, columns=["id"],
        dataset_options={"storage_options": ctx.storage},
    )
    check(len(ids_of(by_uri)) == rows, "opening by URI read a different row count")
    return f"{rows} rows in {len(ds.get_fragments())} fragments, filter label = 2 -> {len(labels)}"


def p2_safe_loader(ctx):
    dataset = SafeLanceDataset(ctx.location, dataset_options={"storage_options": ctx.storage})
    check(len(dataset) == ctx.args.rows, f"len() is {len(dataset)}, want {ctx.args.rows}")
    loader = get_safe_loader(
        dataset, batch_size=128, num_workers=4, shuffle=True, collate_fn=collate_rows
    )
    orders = []
    for epoch in range(2):
        ids = []
        for batch in loader:
            for row_id, label, width in batch:
                check(width == DIM and 0 <= label < CLASSES, f"row {row_id} came back malformed")
                ids.append(row_id)
        check(sorted(ids) == list(range(ctx.args.rows)), f"epoch {epoch} read {len(ids)} ids, not each once")
        orders.append(ids)
    check(orders[0] != sorted(orders[0]), "shuffle=True read the rows in order")
    check(orders[0] != orders[1], "both epochs read the same order")
    return "4 workers, 2 shuffled epochs, every id once per epoch"


def p3_sharding(ctx):
    ds = open_table(ctx.ns, ctx.args, ctx.storage, "train")
    every = list(range(ctx.args.rows))

    # Two ranks of a torch.distributed job (gloo, CPU).
    out_path = os.path.join(tempfile.mkdtemp(), "shards.json")
    mp.spawn(
        ddp_shard,
        args=(2, free_port(), ctx.location, ctx.storage, out_path),
        nprocs=2,
        join=True,
    )
    with open(out_path) as f:
        shards = sorted(json.load(f), key=lambda s: s["rank"])

    fragment_rows = [f.count_rows() for f in ds.get_fragments()]
    for kind in ("auto", "batch"):
        a, b = shards[0][kind], shards[1][kind]
        check(not set(a) & set(b), f"{kind}: the two ranks read {len(set(a) & set(b))} ids in common")
        check(sorted(a + b) == every, f"{kind}: the ranks together read {len(a) + len(b)} ids, not each once")
        check(a and b, f"{kind}: a rank read nothing")
    for rank in (0, 1):
        want = sum(fragment_rows[rank::2])
        got = len(shards[rank]["auto"])
        check(got == want, f"rank {rank} read {got} rows, want its fragments' {want}")

    # DataLoader workers shard the same way, by worker id.
    loader = torch.utils.data.DataLoader(
        LanceDataset(ds, batch_size=128, columns=["id"]),
        batch_size=None,
        num_workers=2,
        multiprocessing_context="spawn",
    )
    workers = ids_of(loader)
    check(sorted(workers) == every, f"2 DataLoader workers read {len(workers)} ids, not each once")
    return (
        f"ranks read {len(shards[0]['auto'])}+{len(shards[1]['auto'])} by fragment, "
        f"{len(shards[0]['batch'])}+{len(shards[1]['batch'])} by batch; 2 workers, no overlap"
    )


def p4_sampling(ctx):
    ds = open_table(ctx.ns, ctx.args, ctx.storage, "train")
    np.random.seed(0)
    sampled = ids_of(LanceDataset(ds, batch_size=128, columns=["id"], samples=500))
    check(len(sampled) == 500, f"samples=500 read {len(sampled)} rows")
    check(len(set(sampled)) == 500, "samples=500 read a row twice")
    check(all(0 <= i < ctx.args.rows for i in sampled), "a sampled id is not in the table")

    # Another seed, another sample: the rows are taken at random, not a prefix.
    # (pylance 10 has no filtered sampling, so samples= is not combined with filter=.)
    np.random.seed(1)
    again = ids_of(LanceDataset(ds, batch_size=128, columns=["id"], samples=500))
    check(len(set(again)) == 500, f"the second sample read {len(set(again))} distinct ids")
    overlap = len(set(sampled) & set(again))
    check(overlap < 250, f"two seeds sampled {overlap} of the same 500 ids")
    check(max(sampled) - min(sampled) > ctx.args.rows // 2, "the sample is bunched in one part of the table")
    return f"500 distinct ids from random takes, {overlap} shared with a second seed"


def p5_train(ctx):
    ds = open_table(ctx.ns, ctx.args, ctx.storage, "train")
    torch.manual_seed(0)
    model = torch.nn.Linear(DIM, CLASSES)
    optim = torch.optim.Adam(model.parameters(), lr=0.05)
    loss_fn = torch.nn.CrossEntropyLoss()

    losses = []
    for epoch in range(5):
        total, batches = 0.0, 0
        sampler = ShardedFragmentSampler(0, 1, randomize=True, seed=epoch)
        for batch in LanceDataset(ds, batch_size=128, columns=["label", "features"], sampler=sampler):
            optim.zero_grad()
            loss = loss_fn(model(batch["features"]), batch["label"])
            loss.backward()
            optim.step()
            total += loss.item()
            batches += 1
        losses.append(total / batches)

    correct = seen = 0
    with torch.no_grad():
        for batch in LanceDataset(ds, batch_size=512, columns=["label", "features"]):
            correct += int((model(batch["features"]).argmax(1) == batch["label"]).sum())
            seen += len(batch["label"])
    accuracy = correct / seen
    check(losses[-1] < losses[0] * 0.5, f"loss went {losses[0]:.3f} -> {losses[-1]:.3f}")
    check(accuracy > 0.9, f"accuracy {accuracy:.3f}")
    ctx.model = model
    return f"loss {losses[0]:.3f} -> {losses[-1]:.3f}, accuracy {accuracy:.3f}"


def p6_write_back(ctx):
    ds = open_table(ctx.ns, ctx.args, ctx.storage, "train")
    ids, preds, embeddings, labels = [], [], [], []
    with torch.no_grad():
        for batch in LanceDataset(ds, batch_size=512, columns=["id", "label", "features"]):
            logits = ctx.model(batch["features"])
            ids.append(batch["id"])
            labels.append(batch["label"])
            preds.append(logits.argmax(1))
            embeddings.append(logits)
    ids = torch.cat(ids).numpy()
    labels = torch.cat(labels).numpy()
    preds = torch.cat(preds).numpy()
    embeddings = torch.cat(embeddings).numpy().astype(np.float32)

    data = pa.table(
        {
            "id": pa.array(ids, type=pa.int64()),
            "pred": pa.array(preds, type=pa.int64()),
            "embedding": pa.FixedSizeListArray.from_arrays(
                pa.array(embeddings.reshape(-1), type=pa.float32()), CLASSES
            ),
        }
    )
    declare_and_write(ctx.ns, ctx.args, ctx.storage, "predictions", data)

    listed = ctx.ns.list_tables(ln.ListTablesRequest(id=[ctx.args.bucket, ctx.args.namespace])).tables
    check(any(name.endswith("predictions") for name in listed), f"predictions not listed: {listed}")

    back = open_table(ctx.ns, ctx.args, ctx.storage, "predictions")
    check(back.count_rows() == len(ids), f"read back {back.count_rows()} rows, want {len(ids)}")
    stored = back.to_table(columns=["id", "pred"]).to_pydict()
    stored = dict(zip(stored["id"], stored["pred"]))
    check(all(stored[int(i)] == int(p) for i, p in zip(ids, preds)), "stored predictions differ from the model's")
    agree = float((preds == labels).mean())
    check(agree > 0.9, f"stored predictions match the labels {agree:.3f} of the time")

    probe = 17
    query = embeddings[list(ids).index(probe)]
    hits = back.to_table(nearest={"column": "embedding", "q": query, "k": 5}).to_pydict()
    check(len(hits["id"]) == 5, f"search returned {len(hits['id'])} hits")
    check(hits["id"][0] == probe and hits["_distance"][0] < 1e-6, f"nearest to row {probe} was {hits['id'][0]}")
    same = sum(1 for p in hits["pred"] if p == stored[probe])
    check(same >= 4, f"only {same} of 5 neighbours share the prediction")
    return f"{len(ids)} predictions written and listed, search for row {probe} -> {hits['id']}"


def p7_snapshot(ctx):
    rows = ctx.args.rows
    pinned = open_table(ctx.ns, ctx.args, ctx.storage, "train")
    version = pinned.version
    rounds, per_round = 4, 128

    writer = mp.get_context("spawn").Process(
        target=append_rows, args=(ctx.location, ctx.storage, rows, rounds, per_round)
    )
    writer.start()
    scans = 0
    while True:
        running = writer.is_alive()
        snapshot = lance.dataset(ctx.location, version=version, storage_options=ctx.storage)
        ids = ids_of(LanceDataset(snapshot, batch_size=64, columns=["id"]))
        check(sorted(ids) == list(range(rows)), f"scan {scans} of version {version} read {len(ids)} ids")
        scans += 1
        if not running:
            break
    writer.join()
    check(writer.exitcode == 0, f"the appender exited with {writer.exitcode}")

    latest = open_table(ctx.ns, ctx.args, ctx.storage, "train")
    total = rows + rounds * per_round
    check(latest.version == version + rounds, f"version {latest.version}, want {version + rounds}")
    newest = ids_of(LanceDataset(latest, batch_size=512, columns=["id"]))
    check(sorted(newest) == list(range(total)), f"the latest version read {len(newest)} ids, want {total}")
    old = lance.dataset(ctx.location, version=version, storage_options=ctx.storage).count_rows()
    check(old == rows, f"version {version} now holds {old} rows")
    return f"{scans} scans of version {version} during {rounds} appends, latest v{latest.version} has {total} rows"


def blob_payload(i):
    rng = np.random.default_rng(1000 + i)
    return rng.bytes(int(rng.integers(32 * 1024, 256 * 1024)))


def blob_digests(batch, **kwargs):
    """to_tensor_fn for a blob column: reads each blob whole, keeps its digest."""
    out = []
    for row_id, blob in zip(batch["id"].to_pylist(), batch["blob"]):
        with blob as f:
            data = f.read()
        out.append((row_id, hashlib.sha256(data).hexdigest(), len(data)))
    return out


def p8_blobs(ctx):
    count = 32
    payloads = [blob_payload(i) for i in range(count)]
    schema = pa.schema(
        [
            pa.field("id", pa.int64()),
            pa.field("blob", pa.large_binary(), metadata={"lance-encoding:blob": "true"}),
        ]
    )
    data = pa.table({"id": list(range(count)), "blob": payloads}, schema=schema)
    declare_and_write(ctx.ns, ctx.args, ctx.storage, "blobs", data, max_rows_per_file=8)
    ds = open_table(ctx.ns, ctx.args, ctx.storage, "blobs")

    digests = {}
    for batch in LanceDataset(ds, batch_size=8, columns=["id", "blob"], to_tensor_fn=blob_digests):
        for row_id, digest, size in batch:
            digests[row_id] = (digest, size)
    check(sorted(digests) == list(range(count)), f"read {len(digests)} blobs, want {count}")
    for i, payload in enumerate(payloads):
        want = (hashlib.sha256(payload).hexdigest(), len(payload))
        check(digests[i] == want, f"blob {i} came back {digests[i][1]} bytes with another digest")

    # Pieces from the middle, which is what a byte-range read is for.
    rows = list(range(0, count, 5))
    blobs = ds.take_blobs("blob", indices=rows)
    for i, blob in zip(rows, blobs):
        payload = payloads[i]
        check(blob.size() == len(payload), f"blob {i} reports {blob.size()} bytes, want {len(payload)}")
        offset = len(payload) // 3
        blob.seek(offset)
        piece = blob.read(4096)
        check(piece == payload[offset:offset + 4096], f"blob {i}: the range at {offset} came back wrong")
        blob.close()
    total = sum(len(p) for p in payloads)
    return f"{count} blobs, {total // 1024} KiB, every digest matches; {len(rows)} ranged reads"


STEPS = [
    ("P1 LanceDataset full scan", p1_full_scan),
    ("P2 SafeLanceDataset + get_safe_loader", p2_safe_loader),
    ("P3 sharding across ranks and workers", p3_sharding),
    ("P4 sampling", p4_sampling),
    ("P5 training", p5_train),
    ("P6 predictions written back", p6_write_back),
    ("P7 pinned version during appends", p7_snapshot),
    ("P8 blob column", p8_blobs),
]


class Context:
    pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--namespace-url", required=True)
    parser.add_argument("--s3-endpoint", required=True)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--namespace", default="ml")
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--access-key", default="any")
    parser.add_argument("--secret-key", default="any")
    parser.add_argument("--only", default="", help="comma-separated steps to run, e.g. P1,P3")
    args = parser.parse_args()
    if args.rows % CLASSES or args.rows < 4 * FRAGMENT_ROWS:
        print(f"FAIL: --rows must be a multiple of {CLASSES} and at least {4 * FRAGMENT_ROWS}")
        return 1

    ctx = Context()
    ctx.args = args
    # The namespace vends an endpoint right for its own host; a container
    # reaches the gateway by another name, and a gateway without STS vends no
    # credentials, so both are given here.
    ctx.storage = {
        "aws_endpoint": args.s3_endpoint,
        "allow_http": "true",
        "aws_access_key_id": args.access_key,
        "aws_secret_access_key": args.secret_key,
        "aws_region": "us-east-1",
    }
    ctx.ns = connect(args)
    print(f"torch {torch.__version__}, pylance {lance.__version__}, namespace {args.namespace_url}")

    ctx.ns.create_namespace(ln.CreateNamespaceRequest(id=[args.bucket], mode="EXIST_OK"))
    ctx.ns.create_namespace(ln.CreateNamespaceRequest(id=[args.bucket, args.namespace], mode="EXIST_OK"))
    ctx.location = declare_and_write(
        ctx.ns, args, ctx.storage, "train", training_rows(args.rows), max_rows_per_file=FRAGMENT_ROWS
    )
    print(f"seeded {args.rows} rows at {ctx.location}")

    only = {s.strip().upper() for s in args.only.split(",") if s.strip()}
    for name, step in STEPS:
        if only and name.split()[0] not in only:
            continue
        started = time.time()
        try:
            detail = step(ctx)
        except StepFailed as err:
            print(f"FAIL: {name}: {err}")
            return 1
        except Exception as err:  # noqa: BLE001 - report the step, then the cause
            traceback.print_exc()
            print(f"FAIL: {name}: {type(err).__name__}: {err}")
            return 1
        print(f"{name}: {detail} ({time.time() - started:.1f}s)")

    print("PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
