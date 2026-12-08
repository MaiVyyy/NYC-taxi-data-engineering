import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

from fastavro import reader


AVRO_FILE = Path(__file__).parent / "sample_cdc.avro"


def json_default(value):
    """Convert non-JSON Avro values for readable output."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()

    if isinstance(value, Decimal):
        return float(value)

    if isinstance(value, bytes):
        try:
            return value.decode("utf-8")
        except UnicodeDecodeError:
            return value.hex()

    return str(value)


if not AVRO_FILE.exists():
    raise SystemExit(
        f"AVRO_FILE_NOT_FOUND: {AVRO_FILE}"
    )

if AVRO_FILE.stat().st_size == 0:
    raise SystemExit(
        f"AVRO_FILE_EMPTY: {AVRO_FILE}"
    )


with AVRO_FILE.open("rb") as file_handle:
    avro_reader = reader(file_handle)

    print("=" * 70)
    print("AVRO_FILE:", AVRO_FILE)
    print("SIZE_BYTES:", AVRO_FILE.stat().st_size)

    print("=" * 70)
    print("AVRO_SCHEMA")

    print(
        json.dumps(
            avro_reader.writer_schema,
            ensure_ascii=False,
            indent=2,
            default=json_default,
        )
    )

    record_count = 0
    sample_records = []

    for record in avro_reader:
        record_count += 1

        if len(sample_records) < 3:
            sample_records.append(record)

    print("=" * 70)
    print("TOTAL_RECORDS:", record_count)

    for index, record in enumerate(
        sample_records,
        start=1,
    ):
        print("=" * 70)
        print(f"RECORD_{index}_KEYS:")

        if isinstance(record, dict):
            print(
                ", ".join(
                    sorted(record.keys())
                )
            )
        else:
            print(type(record).__name__)

        print(f"RECORD_{index}:")

        print(
            json.dumps(
                record,
                ensure_ascii=False,
                indent=2,
                default=json_default,
            )
        )

print("=" * 70)
print("AVRO_INSPECTION_PASS")
