"""Step Functions tasks. State payloads contain references and counts only."""
import json
import os
import tempfile
import uuid
from pathlib import Path
from urllib.request import urlopen

import boto3
from botocore.exceptions import ClientError
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow.fs import S3FileSystem

from batch import VERSION, batch_month
from rules import PREFIX, SCHEMA, InvalidFile, columns, transform


class IncompleteBatch(ValueError):
    pass


def scope(job):
    if "test_id" in job:
        return f"negative-tests/{uuid.UUID(job['test_id']).hex}/"
    return ""


def read(s3, key):
    try:
        return json.loads(s3.Object(key).get()["Body"].read())
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("NoSuchKey", "404"):
            raise
        return None


def save(s3, key, value, **options):
    s3.put_object(Key=key, Body=json.dumps(value).encode(), ContentType="application/json",
                  **options)


def ingest(s3, month, kind, key):
    url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{kind}_tripdata_{month}.parquet"
    with urlopen(url, timeout=60) as response:
        size = response.headers.get("Content-Length")
        s3.upload_fileobj(response, key)
    obj = s3.Object(key)
    if not obj.content_length or (size and obj.content_length != int(size)):
        obj.delete()
        raise ValueError("Incomplete download")
    return obj.e_tag


def file_at(s3, key):
    return pq.ParquetFile(f"{s3.name}/{key}", filesystem=S3FileSystem(
        region=os.environ["AWS_REGION"]), pre_buffer=False)


def report_ok(s3, report):
    if not report or report["rules_version"] != VERSION:
        return False
    try:
        if s3.Object(report["input"]).e_tag != report["etag"]:
            return False
        with file_at(s3, report["output"]) as data:
            return (data.schema_arrow.equals(SCHEMA)
                    and data.metadata.num_rows == report["valid"]
                    and report["valid"] + report["quarantine"] == report["raw"])
    except (FileNotFoundError, pa.ArrowInvalid):
        return False
    except ClientError as e:
        if e.response["Error"]["Code"] == "404":
            return False
        raise


def process(s3, action, job):
    month, kind = job["month"], job["kind"]
    if kind not in PREFIX:
        raise ValueError("Unknown taxi type")
    root = scope(job)
    raw = f"{root}raw/{month}/{kind}.parquet"
    base = f"{root}transformed/{month}/{kind}"
    report_key = f"{base}/quality_report.json"
    output = f"{base}/data/trips.parquet"
    quarantine = f"{root}quarantine/{month}/{kind}/"
    if action == "Ingest":
        if not job["force"] and report_ok(s3, read(s3, report_key)):
            return {**job, "reuse": True}
        s3.Object(report_key).delete()
        return {**job, "reuse": False, "etag": ingest(s3, month, kind, raw)}
    try:
        with file_at(s3, raw) as source:
            if action == "Validate":
                columns(source, kind)
                return job
            with tempfile.TemporaryDirectory() as folder:
                good = str(Path(folder) / "trips.parquet")
                bad = str(Path(folder) / "rejected.parquet")
                counts = transform(source, kind, good, bad)
                s3.upload_file(good, output)
                s3.objects.filter(Prefix=quarantine).delete()
                if counts["quarantine"]:
                    s3.upload_file(bad, quarantine + "rejected.parquet")
    except (InvalidFile, pa.ArrowInvalid, pa.ArrowNotImplementedError) as error:
        s3.copy({"Bucket": s3.name, "Key": raw}, quarantine + "invalid.parquet")
        save(s3, quarantine + "error.json", {"file": raw, "reason": str(error)})
        raise
    report = {**counts, "input": raw, "output": output, "etag": job["etag"],
              "rules_version": VERSION, "taxi_type": kind}
    save(s3, report_key, report)
    return job


def queries(month, bucket):
    selects = [f"SELECT taxi_type, pickup_datetime, dropoff_datetime, "
               f"pickup_location_id, dropoff_location_id FROM transformed "
               f"WHERE batch = '{month}' AND source_type = '{kind}'" for kind in PREFIX]
    integration = " UNION ALL ".join(selects)
    verify = f"""SELECT taxi_type, count(*), count_if(
        pickup_datetime IS NULL OR dropoff_datetime IS NULL OR
        dropoff_datetime < pickup_datetime)
        FROM trusted WHERE batch = '{month}' GROUP BY taxi_type"""
    return {"merge": f"UNLOAD ({integration}) TO 's3://{bucket}/trusted/{month}/data/' "
                     "WITH (format='PARQUET', compression='SNAPPY')",
            "verify": verify}


def reconcile(reports, rows):
    checked = {kind: (int(count), int(errors)) for kind, count, errors in rows}
    if set(checked) != set(PREFIX) or len(rows) != len(PREFIX):
        raise ValueError("Unexpected source coverage")
    for kind in PREFIX:
        item = reports[kind]
        if (not item["valid"] or checked[kind] != (item["valid"], 0)
                or item["rules_version"] != VERSION
                or item["raw"] != item["valid"] + item["quarantine"]):
            raise ValueError(f"Verification failed: {kind}")
    return {key: sum(r[key] for r in reports.values())
            for key in ("raw", "valid", "quarantine")}


def handler(event, context):
    action, job = event["action"], event["job"]
    month = batch_month(job["month"])
    s3 = boto3.resource("s3").Bucket(os.environ["LAKE"])
    if action == "Lock":
        if "test_id" in job:
            raise ValueError("test_id is assigned by the workflow")
        if "omit" in job:
            if job["omit"] not in PREFIX or job.get("force"):
                raise ValueError("Select one taxi type to omit without --force")
            job = {**job, "test_id": uuid.uuid4().hex}
    root = scope(job)
    marker = f"{root}trusted/{month}/_SUCCESS.json"
    lock = f"{root}trusted/{month}/_RUNNING.json"
    if action == "Lock":
        save(s3, lock, {"execution": event["execution"]}, IfNoneMatch="*")
        return job
    if action == "Release":
        s3.Object(lock).delete()
        return job
    if action == "CheckBatch":
        force = job.get("force", False)
        if not force:
            existing = read(s3, marker)
            if existing:
                if existing.get("rules_version") != VERSION:
                    raise ValueError(f"Outdated rules for {month}. Re-run with --force.")
                return {"month": month, "skip": True}
        s3.Object(marker).delete()
        batch = {"month": month, "force": force}
        if root:
            batch["test_id"] = job["test_id"]
        return {**batch, "skip": False, "sources": [
            {**batch, "kind": k} for k in PREFIX if k != job.get("omit")]}
    if action in ("Ingest", "Validate", "Transform"):
        return process(s3, action, job)
    if action == "Prepare":
        failures = [item for item in job["outcomes"] if "error" in item]
        if failures:
            raise RuntimeError(f"Source failures: {failures}")
        # Check the actual Map outputs before clearing data or starting Athena.
        kinds = [item["kind"] for item in job["outcomes"]]
        if sorted(kinds) != sorted(PREFIX):
            missing = sorted(set(PREFIX) - set(kinds))
            raise IncompleteBatch(f"{month}: expected 4 sources, got {len(kinds)}; missing={missing}")
        if root:
            raise RuntimeError("Test batches cannot write to Trusted")
        s3.objects.filter(Prefix=f"trusted/{month}/data/").delete()
        return queries(month, s3.name)
    if action == "Publish":
        execution = job["verification"]
        query_id = execution.get("QueryExecution", execution)["QueryExecutionId"]
        reports = {k: read(s3, f"transformed/{month}/{k}/quality_report.json")
                   for k in PREFIX}
        result = boto3.client("athena").get_query_results(QueryExecutionId=query_id)
        rows = [[v.get("VarCharValue") for v in row["Data"]]
                for row in result["ResultSet"]["Rows"][1:]]
        summary = reconcile(reports, rows)
        # Glue supplies the SQL schema. Also inspect the actual UNLOAD files.
        written = 0
        for obj in s3.objects.filter(Prefix=f"trusted/{month}/data/"):
            with file_at(s3, obj.key) as data:
                schema = data.schema_arrow
                if (schema.names != SCHEMA.names or not pa.types.is_string(schema.types[0])
                        or not all(pa.types.is_timestamp(t) for t in schema.types[1:3])
                        or schema.types[3:] != SCHEMA.types[3:]):
                    raise InvalidFile(f"Unexpected output schema: {obj.key}")
                written += data.metadata.num_rows
        if written != summary["valid"]:
            raise ValueError("Unexpected number of published rows")
        save(s3, marker, {**summary, "month": month, "rules_version": VERSION,
                          "query": query_id, "sources": reports})
        return summary
    raise ValueError(action)
