"""Rank all six verified months and print the Athena result location."""
import json
import time

import boto3

from run_batch import config
from batch import VERSION

MONTHS = tuple(f"2024-{n:02}" for n in range(1, 7))
PARTITIONS = ", ".join(f"'{month}'" for month in MONTHS)
SQL = f"""SELECT taxi_type,
       count_if(pickup_datetime >= TIMESTAMP '2024-01-01 00:00:00'
                AND pickup_datetime < TIMESTAMP '2024-07-01 00:00:00') AS trips,
       count(*) AS trusted_rows
FROM trusted
WHERE batch IN ({PARTITIONS})
GROUP BY taxi_type ORDER BY trips DESC, taxi_type"""


def snapshots(s3):
    markers = []
    for month in MONTHS:
        try:
            obj = s3.Object(f"trusted/{month}/_SUCCESS.json").get()
        except s3.meta.client.exceptions.NoSuchKey:
            raise SystemExit(f"Missing verified batch: {month}")
        marker = json.loads(obj["Body"].read())
        if marker.get("rules_version") != VERSION:
            raise SystemExit(f"Outdated rules for {month}. Re-run with --force.")
        markers.append(marker)
    return markers


def main():
    cfg = config()
    session = boto3.Session(region_name=cfg["region"])
    bucket = session.resource("s3").Bucket(cfg["lake"])
    before = snapshots(bucket)
    athena = session.client("athena")
    query = athena.start_query_execution(QueryString=SQL, WorkGroup=cfg["group"],
        QueryExecutionContext={"Database": cfg["database"]})["QueryExecutionId"]
    while True:
        result = athena.get_query_execution(QueryExecutionId=query)["QueryExecution"]
        status = result["Status"]
        if status["State"] == "SUCCEEDED":
            break
        if status["State"] in ("FAILED", "CANCELLED"):
            raise SystemExit(status)
        time.sleep(2)
    if snapshots(bucket) != before:
        raise SystemExit("Batch changed during analysis. Run again.")
    rows = athena.get_query_results(QueryExecutionId=query)["ResultSet"]["Rows"][1:]
    counts = {}
    for row in rows:
        kind, trips, total = (v["VarCharValue"] for v in row["Data"])
        counts[kind] = (int(trips), int(total))
    actual = {kind: total for kind, (_, total) in counts.items()}
    expected = {k: sum(m["sources"][k]["valid"] for m in before) for k in before[0]["sources"]}
    if actual != expected:
        raise SystemExit("Counts differ from verified monthly totals.")
    for kind, (trips, total) in counts.items():
        print(kind, trips, f"(outside period: {total - trips})")
    print(result["ResultConfiguration"]["OutputLocation"])


if __name__ == "__main__":
    main()
