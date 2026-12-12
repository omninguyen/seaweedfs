"""Shared pieces of the DuckDB suites: connections, outcomes, processes, checks.

Both drivers print step lines, then PASS, or a line starting with FAIL, so the
Go harness reports the first real failure rather than a stack trace.
"""

import argparse
import json
import multiprocessing as mp
import time
import traceback
import warnings

warnings.filterwarnings("ignore")

import duckdb
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import CommitFailedException

NAMESPACE = "ns"
JOIN_TIMEOUT = 300


class StepFailed(Exception):
    pass


class Unsupported(Exception):
    """DuckDB refused the statement itself; nothing reached the catalog."""


def check(condition, message):
    if not condition:
        raise StepFailed(message)


# Connections. Each process opens its own: these are separate clients, which is
# the whole point.


def duck(cfg):
    con = duckdb.connect()
    con.execute("LOAD httpfs")
    con.execute("LOAD iceberg")
    con.execute(
        f"""CREATE SECRET ice (
            TYPE ICEBERG,
            ENDPOINT '{cfg["catalog_url"]}',
            CLIENT_ID '{cfg["access_key"]}',
            CLIENT_SECRET '{cfg["secret_key"]}'
        )"""
    )
    con.execute(
        f"""CREATE SECRET s3 (
            TYPE S3,
            KEY_ID '{cfg["access_key"]}',
            SECRET '{cfg["secret_key"]}',
            ENDPOINT '{cfg["s3_host"]}',
            REGION 'us-east-1',
            URL_STYLE 'path',
            USE_SSL false
        )"""
    )
    con.execute(
        f"""ATTACH 's3://{cfg["bucket"]}' AS cat (
            TYPE ICEBERG,
            SECRET ice,
            ENDPOINT '{cfg["catalog_url"]}',
            READ_ONLY false
        )"""
    )
    return con


def iceberg(cfg):
    return load_catalog(
        "rest",
        **{
            "type": "rest",
            "uri": cfg["catalog_url"],
            "warehouse": f"s3://{cfg['bucket']}/",
            "prefix": cfg["bucket"],
            "credential": f"{cfg['access_key']}:{cfg['secret_key']}",
            "s3.endpoint": cfg["s3_url"],
            "s3.access-key-id": cfg["access_key"],
            "s3.secret-access-key": cfg["secret_key"],
            "s3.region": "us-east-1",
        },
    )


def table_ref(name):
    return f"cat.{NAMESPACE}.{name}"


# Outcomes. A lost race may surface as an error, but only as a conflict.

# "changed incompatibly" is DuckDB giving up its own retry after a 409. Which
# status the catalog answered is the recorder's to judge, not this list's.
CONFLICT_MARKERS = (
    "409", "commitfailed", "commit failed", "requirement failed", "conflict",
    "changed incompatibly",
)
UNSUPPORTED_MARKERS = ("not implemented", "not supported", "unsupported", "not yet supported")


def classify(err):
    message = str(err)
    lowered = message.lower()
    if isinstance(err, CommitFailedException) or any(m in lowered for m in CONFLICT_MARKERS):
        return "conflict", message
    if any(m in lowered for m in UNSUPPORTED_MARKERS):
        return "unsupported", message
    return "error", message


def attempt(fn):
    """Runs one statement and reports how it ended, never raising."""
    try:
        fn()
        return {"ok": True, "kind": "ok", "message": ""}
    except Exception as err:  # noqa: BLE001 - the outcome is the data
        kind, message = classify(err)
        return {"ok": False, "kind": kind, "message": message.splitlines()[0][:300]}


def run_parallel(targets, timeout=JOIN_TIMEOUT):
    """Starts one process per (function, args), returns their results in order.

    Spawned, not forked: a forked child would inherit DuckDB's threads.
    """
    ctx = mp.get_context("spawn")
    queue = ctx.Queue()
    procs = []
    for index, (fn, args) in enumerate(targets):
        p = ctx.Process(target=_run_child, args=(queue, index, fn, args))
        p.start()
        procs.append(p)
    results = {}
    deadline = time.time() + timeout
    while len(results) < len(procs):
        remaining = deadline - time.time()
        if remaining <= 0:
            for p in procs:
                p.kill()
            raise StepFailed(f"{len(procs) - len(results)} processes did not finish in {timeout}s")
        try:
            index, ok, payload = queue.get(timeout=remaining)
        except Exception:  # noqa: BLE001 - queue.Empty
            continue
        if not ok:
            raise StepFailed(f"process {index} crashed: {payload}")
        results[index] = payload
    for p in procs:
        p.join(10)
    return [results[i] for i in range(len(procs))]


def _run_child(queue, index, fn, args):
    try:
        queue.put((index, True, fn(*args)))
    except Exception:  # noqa: BLE001 - report the crash to the parent
        queue.put((index, False, traceback.format_exc()[-1500:]))


def ctx_barrier(parties):
    return mp.get_context("spawn").Barrier(parties, timeout=JOIN_TIMEOUT)


def tally(ledgers, scenario, notes):
    """Fails on any outcome that is not a commit or a conflict."""
    conflicts = unsupported = 0
    for ledger in ledgers:
        for entry in ledger:
            if entry["kind"] == "conflict":
                conflicts += 1
            elif entry["kind"] == "unsupported":
                unsupported += 1
            elif entry["kind"] == "error":
                raise StepFailed(f"{scenario}: a racing statement failed with something other than a conflict: {entry['message']}")
    notes["surfaced_conflicts"] += conflicts
    sample = next((e["message"] for l in ledgers for e in l if e["kind"] == "conflict"), None)
    if sample:
        notes.setdefault("conflict_samples", {})[scenario] = sample
    return conflicts, unsupported


def ids_in(cfg, name, where=""):
    con = duck(cfg)
    rows = con.execute(f"SELECT id FROM {table_ref(name)} {where}").fetchall()
    con.close()
    return [r[0] for r in rows]


def lineage(cfg, name):
    """The current snapshot's ancestry, and every snapshot the log knows."""
    tbl = iceberg(cfg).load_table((NAMESPACE, name))
    meta = tbl.metadata
    by_id = {s.snapshot_id: s for s in meta.snapshots}
    chain = []
    current = meta.current_snapshot_id
    while current is not None:
        snap = by_id.get(current)
        check(snap is not None, f"{name}: snapshot {current} is in the ancestry but not in the table")
        chain.append(snap)
        current = snap.parent_snapshot_id
    logged = [entry.snapshot_id for entry in meta.snapshot_log]
    return chain, logged, tbl


def check_lineage(cfg, name, expected_rows):
    chain, logged, tbl = lineage(cfg, name)
    on_chain = {s.snapshot_id for s in chain}
    orphaned = [sid for sid in logged if sid not in on_chain]
    # A snapshot the log recorded as current but the current snapshot does not
    # descend from is a commit some later commit built around: a lost update.
    check(not orphaned, f"{name}: snapshots {orphaned} were current once and are no longer in the ancestry")
    props = chain[0].summary.additional_properties if chain else {}
    # total-records counts rows in data files; a merge-on-read DELETE or UPDATE
    # leaves the old rows there and adds position deletes against them.
    records = int(props.get("total-records", 0))
    position_deletes = int(props.get("total-position-deletes", 0))
    if int(props.get("total-equality-deletes", 0)) == 0:
        live = records - position_deletes
        check(live == expected_rows, f"{name}: the current snapshot says {records} records less {position_deletes} position deletes = {live}, the table has {expected_rows}")
    scanned = tbl.scan(selected_fields=("id",)).to_arrow().num_rows
    check(scanned == expected_rows, f"{name}: pyiceberg reads {scanned} rows, DuckDB {expected_rows}")
    return len(chain)



def main(description, scenarios, extra_args=None):
    """Parses the harness's arguments and runs the scenarios in order."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--catalog-url", required=True)
    parser.add_argument("--s3-endpoint", required=True, help="host:port of the S3 gateway")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--access-key", required=True)
    parser.add_argument("--secret-key", required=True)
    parser.add_argument("--writers", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=6)
    parser.add_argument("--only", default="", help="comma-separated scenarios, e.g. E1,E6")
    args = parser.parse_args()

    cfg = {
        "catalog_url": args.catalog_url,
        "s3_host": args.s3_endpoint,
        "s3_url": f"http://{args.s3_endpoint}",
        "bucket": args.bucket,
        "access_key": args.access_key,
        "secret_key": args.secret_key,
        "writers": args.writers,
        "rounds": args.rounds,
    }
    print(f"duckdb {duckdb.__version__}, catalog {args.catalog_url}, bucket {args.bucket}")

    try:
        duckdb.connect().execute("LOAD iceberg; LOAD httpfs")
    except Exception as err:  # noqa: BLE001
        print(f"SKIP: the iceberg extension does not load: {str(err).splitlines()[0]}")
        return 0

    con = duck(cfg)
    con.execute(f"CREATE SCHEMA IF NOT EXISTS cat.{NAMESPACE}")
    con.close()

    notes = {"surfaced_conflicts": 0, "unsupported": []}
    only = {s.strip().upper() for s in args.only.split(",") if s.strip()}
    for name, scenario in scenarios:
        if only and name.split()[0] not in only:
            continue
        started = time.time()
        try:
            detail = scenario(cfg, notes)
        except Unsupported as err:
            notes["unsupported"].append(name.split()[0])
            print(f"{name}: UNSUPPORTED by DuckDB, nothing reached the catalog: {err}")
            continue
        except StepFailed as err:
            print(f"FAIL: {name}: {err}")
            return 1
        except Exception as err:  # noqa: BLE001
            traceback.print_exc()
            print(f"FAIL: {name}: {type(err).__name__}: {str(err).splitlines()[0] if str(err) else ''}")
            return 1
        print(f"{name}: {detail} ({time.time() - started:.1f}s)")

    print("SUMMARY " + json.dumps(notes))
    print("PASS")
    return 0
