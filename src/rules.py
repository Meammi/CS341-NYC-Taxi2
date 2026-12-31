"""NYC TLC schema mapping and trip rules shared across the four sources."""
from collections import Counter

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

PREFIX = {"yellow": "tpep_", "green": "lpep_", "fhv": "", "fhvhv": ""}
SCHEMA = pa.schema([
    ("taxi_type", pa.string()),
    ("pickup_datetime", pa.timestamp("us")),
    ("dropoff_datetime", pa.timestamp("us")),
    ("pickup_location_id", pa.int64()),
    ("dropoff_location_id", pa.int64()),
])


class InvalidFile(ValueError):
    pass


def columns(source, kind):
    prefix = PREFIX[kind]
    names = {name.lower(): name for name in source.schema_arrow.names}
    required = [prefix + "pickup_datetime", prefix + "dropoff_datetime",
                "pulocationid", "dolocationid"]
    missing = set(required) - names.keys()
    if missing or not source.metadata.num_rows:
        raise InvalidFile(f"empty input or missing columns: {sorted(missing)}")
    return [names[name] for name in required]


def transform(source, kind, valid_path, rejected_path):
    names = columns(source, kind)
    counts = Counter()
    bad_schema = SCHEMA.append(pa.field("error_reason", pa.string()))
    with (pq.ParquetWriter(valid_path, SCHEMA) as good,
          pq.ParquetWriter(rejected_path, bad_schema) as bad):
        for batch in source.iter_batches(columns=names, batch_size=65536):
            arrays = [pc.cast(batch.column(name), field.type)
                      for name, field in zip(names, list(SCHEMA)[1:])]
            pickup, dropoff = arrays[:2]
            table = pa.Table.from_arrays([pa.repeat(kind, batch.num_rows), *arrays],
                                         schema=SCHEMA)
            # First violation wins, so each rejected trip is counted only once.
            reason = pc.if_else(
                pc.or_(pc.is_null(pickup), pc.is_null(dropoff)), "missing_time",
                pc.if_else(pc.less(dropoff, pickup), "negative_duration",
                           pa.scalar(None, type=pa.string())))
            keep = pc.is_null(reason)
            accepted = table.filter(keep)
            if accepted.num_rows:
                good.write_table(accepted)
            if accepted.num_rows != batch.num_rows:
                rejected = table.append_column("error_reason", reason).filter(pc.invert(keep))
                counts.update(rejected["error_reason"].to_pylist())
                bad.write_table(rejected)
    total = source.metadata.num_rows
    return {"raw": total, "valid": total - counts.total(),
            "quarantine": counts.total(), "violations": dict(counts)}
