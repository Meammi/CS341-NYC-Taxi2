"""Start an isolated three-source batch and verify the expected Step Functions failure."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import time
import uuid
import zipfile

import boto3

from run_batch import batch_month, config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--month", required=True, type=batch_month, metavar="YYYY-MM")
    parser.add_argument("--omit", choices=["yellow", "green", "fhv", "fhvhv"], default="fhvhv")
    args = parser.parse_args()
    cfg = config()
    session = boto3.Session(region_name=cfg["region"])
    # An older Lambda ignores "omit" and would run a normal batch.
    root = Path(__file__).resolve().parents[1]
    package = root / "infra/package.zip"
    with zipfile.ZipFile(package) as archive:
        if archive.read("pipeline.py") != (root / "src/pipeline.py").read_bytes():
            raise SystemExit("Rebuild package.zip and deploy the updated Lambda first.")
    deployed = session.client("lambda").get_function_configuration(FunctionName=cfg["lake"])
    digest = base64.b64encode(hashlib.sha256(package.read_bytes()).digest()).decode()
    if deployed["CodeSha256"] != digest or deployed["LastUpdateStatus"] != "Successful":
        raise SystemExit("Deploy the local package.zip and wait for Lambda to finish updating.")

    sfn = session.client("stepfunctions")
    name = f"negative-{args.month}-missing-{args.omit}-{uuid.uuid4().hex}"
    print(name, flush=True)
    arn = sfn.start_execution(stateMachineArn=cfg["arn"], name=name,
                              input=json.dumps(vars(args)))["executionArn"]
    print(arn, flush=True)
    while True:
        result = sfn.describe_execution(executionArn=arn)
        if result["status"] != "RUNNING":
            break
        time.sleep(5)
    cause = result.get("cause", "")
    expected = f"{args.month}: expected 4 sources, got 3; missing=['{args.omit}']"
    if (result["status"] != "FAILED" or result.get("error") != "IncompleteBatch"
            or expected not in cause):
        raise SystemExit(f"Unexpected result: {result['status']} {result.get('error')} {cause}")
    print(f"PASS: {expected}")


if __name__ == "__main__":
    main()
