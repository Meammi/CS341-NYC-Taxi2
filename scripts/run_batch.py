"""Start a monthly execution. No trip records pass through this process."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import uuid

import boto3

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from batch import batch_month


def config():
    infra = Path(__file__).resolve().parents[1] / "infra"
    return json.loads(subprocess.check_output(
        ["terraform", f"-chdir={infra}", "output", "-json", "pipeline"]))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--month", required=True, type=batch_month, metavar="YYYY-MM")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    cfg = config()
    client = boto3.client("stepfunctions", region_name=cfg["region"])
    name = f"taxi-{args.month}-{uuid.uuid4().hex}"
    print(f"Execution name: {name}", flush=True)
    result = client.start_execution(stateMachineArn=cfg["arn"], name=name,
                                    input=json.dumps(vars(args)))
    print(result["executionArn"])


if __name__ == "__main__":
    main()
