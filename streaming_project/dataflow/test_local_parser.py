import json
from copy import deepcopy
from pathlib import Path

from fastavro import reader

from stream_pipeline import (
    ParseMetadataDoFn,
    ReadAvroFromGCSDoFn,
)


SAMPLE_FILE = Path("sample_cdc.avro")


class FakePubSubMessage:
    """Minimal Pub/Sub message object for local testing."""

    def __init__(self, data: bytes, message_id: str):
        self.data = data
        self.message_id = message_id
        self.attributes = {}


def main():
    if not SAMPLE_FILE.exists():
        raise SystemExit(
            f"SAMPLE_FILE_NOT_FOUND: {SAMPLE_FILE.resolve()}"
        )

    if SAMPLE_FILE.stat().st_size == 0:
        raise SystemExit(
            "SAMPLE_FILE_EMPTY"
        )

    metadata_payload = {
        "bucket": (
            "project-10ac8fd3-a322-4114-ab1-cdc"
        ),
        "name": (
            "datastream/nyc-taxi-stream/"
            "public_taxi_trip_events/sample_cdc.avro"
        ),
        "generation": "local-test-generation",
        "timeCreated": "2026-07-19T15:15:50Z",
    }

    fake_message = FakePubSubMessage(
        data=json.dumps(
            metadata_payload
        ).encode("utf-8"),
        message_id="local-message-001",
    )

    parsed_results = list(
        ParseMetadataDoFn().process(
            fake_message
        )
    )

    if len(parsed_results) != 1:
        raise AssertionError(
            "Metadata parser did not return one result."
        )

    parsed_metadata = parsed_results[0]

    if not isinstance(parsed_metadata, dict):
        raise AssertionError(
            "Metadata parser returned an error output."
        )

    assert (
        parsed_metadata["bucket"]
        == metadata_payload["bucket"]
    )

    assert (
        parsed_metadata["pubsub_message_id"]
        == "local-message-001"
    )

    print("METADATA_PARSE_PASS")
    print(
        "METADATA_BUCKET:",
        parsed_metadata["bucket"],
    )
    print(
        "METADATA_OBJECT:",
        parsed_metadata["name"],
    )

    normalized_records = []

    with SAMPLE_FILE.open("rb") as file_handle:
        avro_reader = reader(file_handle)

        for raw_record in avro_reader:
            normalized = (
                ReadAvroFromGCSDoFn.normalize_record(
                    record=raw_record,
                    metadata=parsed_metadata,
                )
            )

            ReadAvroFromGCSDoFn.validate_record(
                normalized
            )

            normalized_records.append(
                normalized
            )

    print(
        "AVRO_RECORD_COUNT:",
        len(normalized_records),
    )

    if len(normalized_records) != 2:
        raise AssertionError(
            "Expected exactly 2 AVRO records."
        )

    trip_ids = [
        record["trip_id"]
        for record in normalized_records
    ]

    event_ids = [
        record["event_id"]
        for record in normalized_records
    ]

    print(
        "TRIP_IDS:",
        ", ".join(trip_ids),
    )

    print(
        "EVENT_IDS:",
        ", ".join(
            str(value)
            for value in event_ids
        ),
    )

    expected_trip_ids = {
        "demo-yellow-001",
        "demo-green-001",
    }

    if set(trip_ids) != expected_trip_ids:
        raise AssertionError(
            f"Unexpected trip IDs: {trip_ids}"
        )

    # Verify invalid data is rejected.
    invalid_record = deepcopy(
        normalized_records[0]
    )

    invalid_record["trip_distance"] = "-1"

    try:
        ReadAvroFromGCSDoFn.validate_record(
            invalid_record
        )
    except ValueError as exc:
        print(
            "INVALID_RECORD_CHECK_PASS:",
            str(exc),
        )
    else:
        raise AssertionError(
            "Negative trip_distance was not rejected."
        )

    output_file = Path(
        "local_normalized_records.json"
    )

    output_file.write_text(
        json.dumps(
            normalized_records,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )

    print(
        "NORMALIZED_OUTPUT:",
        output_file.resolve(),
    )

    print("LOCAL_PARSER_TEST_PASS")


if __name__ == "__main__":
    main()
