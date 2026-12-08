import json
import os
from pathlib import Path
from urllib.parse import urlparse

import apache_beam as beam
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.util import assert_that, equal_to

from stream_pipeline import (
    ParseMetadataDoFn,
    ReadAvroFromGCSDoFn,
)


class FakePubSubMessage:
    """Pub/Sub message tối thiểu dùng cho local test."""

    def __init__(self, payload, message_id):
        self.data = json.dumps(payload).encode("utf-8")
        self.message_id = message_id
        self.attributes = {}


def get_sample_avro_uri():
    uri = os.environ.get("SAMPLE_AVRO_URI", "").strip()

    if uri:
        return uri

    workdir = Path(
        os.environ.get(
            "WORKDIR",
            str(Path.home() / "nyc-taxi-streaming"),
        )
    )

    evidence_file = (
        workdir
        / "evidence"
        / "cdc_avro_files.txt"
    )

    if not evidence_file.exists():
        raise RuntimeError(
            f"CDC evidence file not found: {evidence_file}"
        )

    avro_files = [
        line.strip()
        for line in evidence_file.read_text(
            encoding="utf-8"
        ).splitlines()
        if line.strip().endswith(".avro")
    ]

    if not avro_files:
        raise RuntimeError(
            "No AVRO URI found in cdc_avro_files.txt"
        )

    return avro_files[-1]


def split_gcs_uri(uri):
    parsed = urlparse(uri)

    if parsed.scheme != "gs":
        raise ValueError(
            f"Expected gs:// URI, received: {uri}"
        )

    return (
        parsed.netloc,
        parsed.path.lstrip("/"),
    )


def main():
    sample_uri = get_sample_avro_uri()

    bucket_name, object_name = split_gcs_uri(
        sample_uri
    )

    print("TEST_AVRO_URI:", sample_uri)
    print("BEAM_DIRECTRUNNER_TEST_START")

    valid_message = FakePubSubMessage(
        {
            "bucket": bucket_name,
            "name": object_name,
            "generation": "beam-local-test",
            "timeCreated": "2026-07-19T15:15:50Z",
        },
        "beam-valid-001",
    )

    non_avro_message = FakePubSubMessage(
        {
            "bucket": bucket_name,
            "name": "manual-test/eventarc-test.txt",
            "generation": "beam-text-test",
        },
        "beam-invalid-file-001",
    )

    missing_name_message = FakePubSubMessage(
        {
            "bucket": bucket_name,
            "generation": "beam-missing-name-test",
        },
        "beam-invalid-metadata-001",
    )

    with TestPipeline(
        runner="DirectRunner"
    ) as pipeline:
        input_messages = (
            pipeline
            | "CreateTestMessages"
            >> beam.Create(
                [
                    valid_message,
                    non_avro_message,
                    missing_name_message,
                ]
            )
        )

        parsed_metadata = (
            input_messages
            | "TestParseMetadata"
            >> beam.ParDo(
                ParseMetadataDoFn()
            ).with_outputs(
                ParseMetadataDoFn.ERROR_TAG,
                main="metadata",
            )
        )

        parsed_avro = (
            parsed_metadata.metadata
            | "TestReadAvro"
            >> beam.ParDo(
                ReadAvroFromGCSDoFn(
                    allowed_bucket=bucket_name,
                )
            ).with_outputs(
                ReadAvroFromGCSDoFn.ERROR_TAG,
                main="valid_records",
            )
        )

        all_errors = (
            (
                parsed_metadata.errors,
                parsed_avro.errors,
            )
            | "TestMergeErrors"
            >> beam.Flatten()
        )

        valid_summary = (
            parsed_avro.valid_records
            | "SelectValidFields"
            >> beam.Map(
                lambda row: (
                    row["event_id"],
                    row["trip_id"],
                    row["service_type"],
                    row["change_type"],
                )
            )
        )

        error_stages = (
            all_errors
            | "SelectErrorStage"
            >> beam.Map(
                lambda row: row["error_stage"]
            )
        )

        assert_that(
            valid_summary,
            equal_to(
                [
                    (
                        1,
                        "demo-yellow-001",
                        "yellow",
                        "INSERT",
                    ),
                    (
                        2,
                        "demo-green-001",
                        "green",
                        "INSERT",
                    ),
                ]
            ),
            label="AssertTwoValidTaxiRecords",
        )

        assert_that(
            error_stages,
            equal_to(
                [
                    "parse_pubsub_metadata",
                    "read_avro_from_gcs",
                ]
            ),
            label="AssertTwoDeadLetterStages",
        )

    print("VALID_RECORDS_EXPECTED: 2")
    print("ERROR_RECORDS_EXPECTED: 2")
    print("BEAM_DIRECTRUNNER_TEST_PASS")


if __name__ == "__main__":
    main()
