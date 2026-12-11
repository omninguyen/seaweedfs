"""Helpers shared by the Spark drivers in this directory.

Every driver takes the same flags from the Go harness, builds the same Spark
session with the Lance Namespace catalog registered as `lance`, and reports in
the same way: each step prints what happened, and the last line is PASS, or a
line starting with FAIL that names the step, so the harness can report
something more useful than a stack trace.
"""

import argparse
import sys

from pyspark.sql import SparkSession

CATALOG = "lance"


def parser(description):
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--namespace-url", required=True)
    p.add_argument("--s3-endpoint", required=True)
    p.add_argument("--bucket", required=True)
    p.add_argument("--access-key", default="any")
    p.add_argument("--secret-key", default="any")
    # spark-submit already loads the connector; these are accepted so every
    # driver takes the same command line.
    p.add_argument("--packages", default="")
    p.add_argument("--ivy-dir", default="/tmp/ivy")
    return p


def check(condition, message):
    if not condition:
        print(f"FAIL: {message}", file=sys.stderr, flush=True)
        raise SystemExit(1)


def step(message):
    print(f"--- {message}", flush=True)


def storage_options(args):
    """object_store's own key names, which is what lance reads - not s3a's."""
    return {
        "aws_endpoint": args.s3_endpoint,
        "allow_http": "true",
        "aws_access_key_id": args.access_key,
        "aws_secret_access_key": args.secret_key,
        "aws_region": "us-east-1",
        "virtual_hosted_style_request": "false",
    }


def catalog_conf(name, args, secret_key=None):
    """The catalog properties for one Lance Namespace catalog.

    storage.* is handed to lance as its object_store options. Credentials go
    there because a gateway without STS vends none.
    """
    secret = args.secret_key if secret_key is None else secret_key
    prefix = f"spark.sql.catalog.{name}"
    conf = {
        prefix: "org.lance.spark.LanceNamespaceSparkCatalog",
        f"{prefix}.impl": "rest",
        f"{prefix}.uri": args.namespace_url,
        f"{prefix}.headers.x-api-key": f"{args.access_key}:{secret}",
    }
    for key, value in storage_options(args).items():
        conf[f"{prefix}.storage.{key}"] = value
    conf[f"{prefix}.storage.aws_secret_access_key"] = secret
    return conf


def session(app_name, args, extra_catalogs=None):
    builder = SparkSession.builder.appName(app_name)
    for key, value in catalog_conf(CATALOG, args).items():
        builder = builder.config(key, value)
    for name, secret in (extra_catalogs or {}).items():
        for key, value in catalog_conf(name, args, secret_key=secret).items():
            builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    print(f"spark {spark.version} connected to {args.namespace_url}", flush=True)
    return spark


def count(spark, sql):
    return spark.sql(sql).collect()[0][0]


def read_location(spark, args, location, version=None):
    """Reads a dataset straight off its location, with no catalog in the path."""
    reader = spark.read.format("lance")
    for key, value in storage_options(args).items():
        reader = reader.option(key, value)
    if version is not None:
        reader = reader.option("version", str(version))
    return reader.load(location)


def expect_failure(action, what, *needles):
    """Runs action and requires it to fail, with one of needles in the error.

    Returns the error text so a caller can print it. A step that should fail
    but succeeds is a FAIL; so is one that fails for an unrelated reason, which
    would otherwise pass for the refusal being tested.
    """
    try:
        action()
    except Exception as err:  # noqa: BLE001 - the error is what is under test
        text = str(err)
        first = _cause(text)
        if needles:
            lowered = text.lower()
            check(
                any(n.lower() in lowered for n in needles),
                f"{what} failed for an unexpected reason: {first[:400]}",
            )
        print(f"{what} refused as expected: {first[:300]}", flush=True)
        return text
    check(False, f"{what} succeeded, want a failure")
    return ""


def _cause(text):
    """The line of an error that says what went wrong.

    A Py4J error leads with "An error occurred while calling o71.sql.", which
    says nothing; the Java exception is on a later line.
    """
    lines = [line.strip(" :\t") for line in text.splitlines() if line.strip()]
    for line in lines:
        if "Exception" in line and not line.startswith("at "):
            return line
    return lines[0] if lines else text
