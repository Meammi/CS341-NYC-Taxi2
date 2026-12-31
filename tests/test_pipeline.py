import io
from datetime import datetime
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import boto3
from botocore.exceptions import ClientError
from botocore.stub import Stubber
import pyarrow as pa
import pyarrow.fs as fs
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import pipeline
from batch import VERSION, batch_month
from rules import InvalidFile, SCHEMA, columns, transform


class BatchTest(unittest.TestCase):
    @patch.dict("os.environ", LAKE="test")
    @patch("pipeline.boto3.resource")
    @patch("pipeline.read", return_value=None)
    @patch("pipeline.ingest", return_value="etag")
    def test_missing_source_isolated_before_integration(self, ingest, read, resource):
        bucket = resource.return_value.Bucket.return_value
        job = {"month": "2024-01", "omit": "fhvhv"}

        def run(action, item):
            return pipeline.handler({"action": action, "job": item, "execution": "test"}, None)

        batch = run("CheckBatch", run("Lock", job))
        root = f"negative-tests/{batch['test_id']}/"
        self.assertEqual([s["kind"] for s in batch["sources"]], ["yellow", "green", "fhv"])
        batch["outcomes"] = [run("Ingest", s) for s in batch["sources"]]
        self.assertEqual([call.args[-1] for call in ingest.call_args_list],
                         [root + f"raw/2024-01/{k}.parquet" for k in ("yellow", "green", "fhv")])
        with self.assertRaisesRegex(pipeline.IncompleteBatch, "got 3.*fhvhv"):
            run("Prepare", batch)
        run("Release", batch)
        bucket.objects.filter.assert_not_called()
        bucket.put_object.assert_called_once()
        self.assertEqual(bucket.put_object.call_args.kwargs["Key"], root + "trusted/2024-01/_RUNNING.json")
        self.assertTrue(all(call.args[0].startswith(root) for call in bucket.Object.call_args_list))

    @patch.dict("os.environ", LAKE="test")
    @patch("pipeline.boto3.resource")
    def test_incomplete_normal_batch_cannot_clear_trusted(self, resource):
        event = {"action": "Prepare", "job": {"month": "2024-01",
                 "outcomes": [{"kind": k} for k in ("yellow", "green", "fhv", "fhv")]}}
        with self.assertRaisesRegex(pipeline.IncompleteBatch, "fhvhv"):
            pipeline.handler(event, None)
        resource.return_value.Bucket.return_value.objects.filter.assert_not_called()

    @patch("pipeline.boto3.resource")
    def test_invalid_month_rejected_before_lock(self, resource):
        event = {"action": "Lock", "job": {"month": "2024-13", "force": False},
                 "execution": "test"}
        with self.assertRaises(ValueError):
            pipeline.handler(event, None)
        resource.assert_not_called()

    def test_any_calendar_month(self):
        for month in ["2023-12", "2024-07", "2026-01"]:
            self.assertEqual(batch_month(month), month)
            sql = pipeline.queries(month, "test")["verify"]
            self.assertIn(f"batch = '{month}'", sql)
            self.assertNotIn("TIMESTAMP", sql)
        for invalid in ["2024-00", "2024-7", "0000-01", "2024-01/../", None]:
            with self.assertRaises(ValueError):
                batch_month(invalid)

    @patch.dict("os.environ", AWS_REGION="ap-southeast-1")
    def test_missing_dropoff_quarantines_file(self):
        with tempfile.TemporaryDirectory() as folder:
            bucket = MagicMock()
            bucket.name = Path(folder).as_posix()
            key = "raw/2024-01/yellow.parquet"
            raw = Path(folder) / key
            raw.parent.mkdir(parents=True)
            pq.write_table(pa.table({"tpep_pickup_datetime": [datetime(2024, 1, 5)],
                                     "PULocationID": [1], "DOLocationID": [2]}), raw)
            with patch("pipeline.S3FileSystem", return_value=fs.LocalFileSystem()):
                with self.assertRaisesRegex(InvalidFile, "tpep_dropoff_datetime"):
                    pipeline.process(bucket, "Validate", {"month": "2024-01", "kind": "yellow"})
            bucket.copy.assert_called_once_with({"Bucket": bucket.name, "Key": key},
                                                "quarantine/2024-01/yellow/invalid.parquet")
            bucket.put_object.assert_called_once()
            report = bucket.put_object.call_args.kwargs
            self.assertEqual(report["Key"], "quarantine/2024-01/yellow/error.json")
            self.assertIn(b"tpep_dropoff_datetime", report["Body"])
            bucket.upload_file.assert_not_called()

    @patch.dict("os.environ", AWS_REGION="ap-southeast-1")
    def test_validate_and_transform_with_real_parquet_reader(self):
        with tempfile.TemporaryDirectory() as folder:
            bucket = MagicMock()
            bucket.name = Path(folder).as_posix()
            raw = Path(folder) / "raw/2024-01/fhv.parquet"
            raw.parent.mkdir(parents=True)
            pq.write_table(pa.table({
                "pickup_datetime": [datetime(2024, 1, 1)],
                "dropOff_datetime": [datetime(2024, 1, 1, 0, 5)],
                "PUlocationID": [1], "DOlocationID": [2],
            }), raw)
            job = {"month": "2024-01", "kind": "fhv", "etag": "test"}
            with patch("pipeline.S3FileSystem", return_value=fs.LocalFileSystem()):
                self.assertEqual(pipeline.process(bucket, "Validate", job), job)
                pipeline.process(bucket, "Transform", job)
            bucket.upload_file.assert_called_once()
            self.assertEqual(bucket.put_object.call_args.kwargs["Key"],
                             "transformed/2024-01/fhv/quality_report.json")

    def test_read_marker_with_boto3_bucket(self):
        session = boto3.Session(aws_access_key_id="test", aws_secret_access_key="test",
                                region_name="ap-southeast-1")
        bucket = session.resource("s3").Bucket("test-lake")
        key = "trusted/2024-01/_SUCCESS.json"
        params = {"Bucket": bucket.name, "Key": key}
        with Stubber(bucket.meta.client) as stub:
            stub.add_client_error("get_object", "NoSuchKey", http_status_code=404,
                                  expected_params=params)
            stub.add_response("get_object", {"Body": io.BytesIO(b'{"valid": 8}')}, params)
            stub.add_client_error("get_object", "AccessDenied", http_status_code=403,
                                  expected_params=params)
            self.assertIsNone(pipeline.read(bucket, key))
            self.assertEqual(pipeline.read(bucket, key), {"valid": 8})
            with self.assertRaises(ClientError):
                pipeline.read(bucket, key)
            stub.assert_no_pending_responses()

    def test_all_sources(self):
        start = datetime(2024, 1, 1)
        end = datetime(2024, 7, 1)
        earlier = datetime(2023, 12, 31)
        for kind, prefix in [("yellow", "tpep_"), ("green", "lpep_"),
                             ("fhv", ""), ("fhvhv", "")]:
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as folder:
                raw, good, bad = [Path(folder) / name for name in ("r", "g", "b")]
                data = pa.table({
                    "DOlocationID": [None, 1, 2, 3, 4, 5],
                    prefix + ("dropOff_datetime" if kind == "fhv" else "dropoff_datetime"):
                        [start, end, end, earlier, earlier, None],
                    "PULocationID": [1] * 6,
                    prefix + "pickup_datetime":
                        [start, datetime(2024, 6, 30), end, start, earlier, None]})
                pq.write_table(data, raw)
                with pq.ParquetFile(raw) as source:
                    report = transform(source, kind, good, bad)
                self.assertEqual(report["valid"], 4)
                self.assertEqual(report["quarantine"], 2)
                self.assertEqual(report["violations"],
                                 {"negative_duration": 1, "missing_time": 1})
                output = pq.read_table(good)
                self.assertEqual(output.schema, SCHEMA)
                self.assertEqual(output["taxi_type"].to_pylist(), [kind] * 4)
                self.assertEqual(output["dropoff_location_id"].to_pylist(), [None, 1, 2, 4])
                self.assertEqual(pq.read_table(bad).num_rows, 2)

    def test_bad_file(self):
        with self.assertRaises(FileNotFoundError):
            pq.ParquetFile("missing-source.parquet")
        buffer = io.BytesIO()
        pq.write_table(pa.table({"unknown": [1]}), buffer)
        with self.assertRaises(InvalidFile):
            columns(pq.ParquetFile(buffer), "green")

    @patch("pipeline.urlopen")
    def test_incomplete_stream(self, fetch):
        response = fetch.return_value.__enter__.return_value
        response.headers = {"Content-Length": "1024"}
        bucket = MagicMock()
        bucket.Object.return_value.content_length = 55
        with self.assertRaises(ValueError):
            pipeline.ingest(bucket, "2024-01", "yellow", "input")
        bucket.Object.return_value.delete.assert_called_once()

    def test_verify(self):
        reports = {k: dict(raw=3, valid=2, quarantine=1, rules_version=VERSION)
                   for k in pipeline.PREFIX}
        rows = [(k, "2", "0") for k in reports]
        self.assertEqual(pipeline.reconcile(reports, rows)["valid"], 8)
        for mismatch in [rows[:3], rows[:3] + [("fhvhv", "2", "1")],
                         rows[:3] + [("fhvhv", "3", "0")]]:
            with self.assertRaises(ValueError):
                pipeline.reconcile(reports, mismatch)
        reports["green"]["raw"] = 4
        with self.assertRaises(ValueError):
            pipeline.reconcile(reports, rows)

    @patch("pipeline.ingest", return_value="new-etag")
    @patch("pipeline.file_at")
    @patch("pipeline.read")
    def test_retry_only_failed_source(self, read, file_at, ingest):
        bucket = MagicMock()
        bucket.Object.return_value.e_tag = "raw-etag"
        checked = file_at.return_value.__enter__.return_value
        checked.schema_arrow = SCHEMA
        checked.metadata.num_rows = 3
        for kind in pipeline.PREFIX:
            read.return_value = None if kind == "fhvhv" else {
                "rules_version": VERSION, "etag": "raw-etag", "input": kind,
                "output": "part.parquet", "raw": 4, "valid": 3, "quarantine": 1}
            result = pipeline.process(bucket, "Ingest", {
                "kind": kind, "month": "2024-01", "force": False})
            self.assertEqual(result["reuse"], kind != "fhvhv")
        ingest.assert_called_once_with(bucket, "2024-01", "fhvhv", "raw/2024-01/fhvhv.parquet")

    @patch.dict("os.environ", LAKE="test")
    @patch("pipeline.boto3")
    @patch("pipeline.file_at")
    @patch("pipeline.read")
    def test_marker_only_after_physical_count_matches(self, read, file_at, aws):
        bucket = aws.resource.return_value.Bucket.return_value
        bucket.objects.filter.return_value = [MagicMock()]
        data = file_at.return_value.__enter__.return_value
        data.schema_arrow = SCHEMA
        read.return_value = dict(raw=3, valid=2, quarantine=1, rules_version=VERSION)
        rows = [{"Data": [{"VarCharValue": v} for v in (k, "2", "0")]}
                for k in pipeline.PREFIX]
        aws.client.return_value.get_query_results.return_value = {
            "ResultSet": {"Rows": [{}] + rows}}
        event = {"action": "Publish", "job": {"month": "2024-01",
                 "verification": {"QueryExecutionId": "test"}}}
        data.metadata.num_rows = 7
        with self.assertRaises(ValueError):
            pipeline.handler(event, None)
        bucket.put_object.assert_not_called()
        data.metadata.num_rows = 8
        pipeline.handler(event, None)
        self.assertEqual(bucket.put_object.call_args.kwargs["Key"], "trusted/2024-01/_SUCCESS.json")

    @patch.dict("os.environ", LAKE="test")
    @patch("pipeline.boto3.resource")
    @patch("pipeline.read", return_value={"month": "2024-01", "rules_version": VERSION})
    def test_skip_force_and_partial_failure(self, read, resource):
        event = {"action": "CheckBatch", "job": {"month": "2024-01"}}
        self.assertTrue(pipeline.handler(event, None)["skip"])
        read.return_value = {"rules_version": "1"}
        with self.assertRaisesRegex(ValueError, "--force"):
            pipeline.handler(event, None)
        resource.return_value.Bucket.return_value.Object.assert_not_called()
        event["job"]["force"] = True
        jobs = pipeline.handler(event, None)["sources"]
        self.assertEqual(len(jobs), 4)
        self.assertTrue(all(s["force"] for s in jobs))
        event["action"] = "Prepare"
        event["job"]["outcomes"] = [{"kind": "fhvhv", "error": "InvalidFile"}]
        with self.assertRaises(RuntimeError):
            pipeline.handler(event, None)
        resource.return_value.Bucket.return_value.put_object.assert_not_called()
