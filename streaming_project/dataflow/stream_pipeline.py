import io
import json
import logging
import uuid
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any, Dict, Iterable, Optional

import apache_beam as beam
from apache_beam.io.gcp.bigquery import (
    BigQueryDisposition,
    WriteToBigQuery,
)
from apache_beam.options.pipeline_options import (
    PipelineOptions,
    SetupOptions,
    StandardOptions,
)
from fastavro import reader
from google.cloud import storage


# ============================================================================
# BigQuery schemas
# ============================================================================

TRIPS_SCHEMA = {
    "fields": [
        {"name": "record_uuid", "type": "STRING", "mode": "NULLABLE"},
        {"name": "read_timestamp", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "source_timestamp", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "source_object", "type": "STRING", "mode": "NULLABLE"},
        {"name": "read_method", "type": "STRING", "mode": "NULLABLE"},
        {"name": "stream_name", "type": "STRING", "mode": "NULLABLE"},
        {"name": "schema_key", "type": "STRING", "mode": "NULLABLE"},

        {"name": "source_table", "type": "STRING", "mode": "NULLABLE"},
        {"name": "source_schema", "type": "STRING", "mode": "NULLABLE"},
        {"name": "primary_keys", "type": "STRING", "mode": "REPEATED"},
        {"name": "is_deleted", "type": "BOOLEAN", "mode": "NULLABLE"},
        {"name": "change_type", "type": "STRING", "mode": "NULLABLE"},
        {"name": "tx_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "lsn", "type": "STRING", "mode": "NULLABLE"},

        {"name": "event_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "trip_id", "type": "STRING", "mode": "NULLABLE"},
        {"name": "service_type", "type": "STRING", "mode": "NULLABLE"},
        {"name": "vendor_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "pickup_datetime", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "dropoff_datetime", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "passenger_count", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "trip_distance", "type": "NUMERIC", "mode": "NULLABLE"},
        {"name": "pickup_location_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "dropoff_location_id", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "payment_type", "type": "INTEGER", "mode": "NULLABLE"},
        {"name": "fare_amount", "type": "NUMERIC", "mode": "NULLABLE"},
        {"name": "tip_amount", "type": "NUMERIC", "mode": "NULLABLE"},
        {"name": "total_amount", "type": "NUMERIC", "mode": "NULLABLE"},
        {"name": "event_type", "type": "STRING", "mode": "NULLABLE"},
        {"name": "source_system", "type": "STRING", "mode": "NULLABLE"},
        {"name": "created_at", "type": "TIMESTAMP", "mode": "NULLABLE"},
        {"name": "updated_at", "type": "TIMESTAMP", "mode": "NULLABLE"},

        {"name": "gcs_bucket", "type": "STRING", "mode": "NULLABLE"},
        {"name": "gcs_object", "type": "STRING", "mode": "NULLABLE"},
        {"name": "gcs_generation", "type": "STRING", "mode": "NULLABLE"},
        {"name": "pubsub_message_id", "type": "STRING", "mode": "NULLABLE"},
        {"name": "processing_time", "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}


ERRORS_SCHEMA = {
    "fields": [
        {"name": "error_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "pubsub_message_id", "type": "STRING", "mode": "NULLABLE"},
        {"name": "gcs_bucket", "type": "STRING", "mode": "NULLABLE"},
        {"name": "gcs_object", "type": "STRING", "mode": "NULLABLE"},
        {"name": "gcs_generation", "type": "STRING", "mode": "NULLABLE"},
        {"name": "error_stage", "type": "STRING", "mode": "NULLABLE"},
        {"name": "error_message", "type": "STRING", "mode": "NULLABLE"},
        {"name": "raw_message", "type": "STRING", "mode": "NULLABLE"},
        {"name": "raw_record", "type": "STRING", "mode": "NULLABLE"},
        {"name": "processing_time", "type": "TIMESTAMP", "mode": "REQUIRED"},
    ]
}


# ============================================================================
# Pipeline options
# ============================================================================

class TaxiStreamingOptions(PipelineOptions):

    @classmethod
    def _add_argparse_args(cls, parser):
        parser.add_argument(
            "--input_subscription",
            default=None,
            help=(
                "Pub/Sub subscription path: "
                "projects/PROJECT/subscriptions/SUBSCRIPTION"
            ),
        )

        parser.add_argument(
            "--output_table",
            default=None,
            help="BigQuery destination: PROJECT:DATASET.TABLE",
        )

        parser.add_argument(
            "--error_table",
            default=None,
            help="BigQuery dead-letter destination: PROJECT:DATASET.TABLE",
        )

        parser.add_argument(
            "--allowed_bucket",
            required=False,
            default="",
            help="Only process objects from this GCS bucket.",
        )


# ============================================================================
# Helper functions
# ============================================================================

def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat()
        .replace("+00:00", "Z")
    )


def to_timestamp(value: Any) -> Optional[str]:
    """
    Convert Datastream/Avro timestamp values into BigQuery TIMESTAMP strings.
    """

    if value is None:
        return None

    if isinstance(value, dict):
        value = value.get("timestamp")

    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)

        return (
            value.astimezone(timezone.utc)
            .isoformat()
            .replace("+00:00", "Z")
        )

    if isinstance(value, date):
        return value.isoformat()

    return str(value)


def to_numeric(value: Any) -> Optional[str]:
    """
    BigQuery NUMERIC safely accepts decimal values represented as strings.
    """

    if value is None:
        return None

    if isinstance(value, Decimal):
        return format(value, "f")

    if isinstance(value, (int, float)):
        return str(value)

    return str(value)


def to_int(value: Any) -> Optional[int]:
    if value is None:
        return None

    return int(value)


def json_default(value: Any) -> str:
    if isinstance(value, datetime):
        return to_timestamp(value) or ""

    if isinstance(value, date):
        return value.isoformat()

    if isinstance(value, Decimal):
        return format(value, "f")

    if isinstance(value, bytes):
        return value.hex()

    return str(value)


def json_dump(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        default=json_default,
    )


def create_error(
    *,
    stage: str,
    message: str,
    metadata: Optional[Dict[str, Any]] = None,
    raw_message: Optional[str] = None,
    raw_record: Optional[Any] = None,
) -> Dict[str, Any]:

    metadata = metadata or {}

    return {
        "error_id": str(uuid.uuid4()),
        "pubsub_message_id": metadata.get("pubsub_message_id"),
        "gcs_bucket": metadata.get("bucket"),
        "gcs_object": metadata.get("name"),
        "gcs_generation": str(
            metadata.get("generation")
            or ""
        ),
        "error_stage": stage,
        "error_message": str(message)[:5000],
        "raw_message": raw_message,
        "raw_record": (
            json_dump(raw_record)
            if raw_record is not None
            else None
        ),
        "processing_time": utc_now(),
    }


# ============================================================================
# Step 1: Parse Pub/Sub metadata
# ============================================================================

class ParseMetadataDoFn(beam.DoFn):

    ERROR_TAG = "errors"

    def process(self, message) -> Iterable[Any]:
        raw_text = ""

        try:
            raw_text = message.data.decode("utf-8")

            payload = json.loads(raw_text)

            if not isinstance(payload, dict):
                raise ValueError(
                    "Pub/Sub payload must be a JSON object."
                )

            bucket = payload.get("bucket")
            object_name = payload.get("name")

            if not bucket:
                raise ValueError(
                    "Missing required metadata field: bucket"
                )

            if not object_name:
                raise ValueError(
                    "Missing required metadata field: name"
                )

            payload["pubsub_message_id"] = getattr(
                message,
                "message_id",
                None,
            )

            payload["_raw_message"] = raw_text

            yield payload

        except Exception as exc:
            yield beam.pvalue.TaggedOutput(
                self.ERROR_TAG,
                create_error(
                    stage="parse_pubsub_metadata",
                    message=str(exc),
                    raw_message=raw_text,
                ),
            )


# ============================================================================
# Step 2: Download and parse Datastream AVRO
# ============================================================================

class ReadAvroFromGCSDoFn(beam.DoFn):

    ERROR_TAG = "errors"

    def __init__(self, allowed_bucket: str = ""):
        self.allowed_bucket = allowed_bucket
        self.storage_client = None

    def setup(self):
        self.storage_client = storage.Client()

    def process(
        self,
        metadata: Dict[str, Any],
    ) -> Iterable[Any]:

        bucket_name = metadata.get("bucket")
        object_name = metadata.get("name")

        try:
            if (
                self.allowed_bucket
                and bucket_name != self.allowed_bucket
            ):
                raise ValueError(
                    f"Unexpected bucket: {bucket_name}"
                )

            if not str(object_name).lower().endswith(".avro"):
                raise ValueError(
                    f"Object is not an AVRO file: {object_name}"
                )

            bucket = self.storage_client.bucket(
                bucket_name
            )

            blob = bucket.blob(
                object_name
            )

            raw_bytes = blob.download_as_bytes()

            avro_reader = reader(
                io.BytesIO(raw_bytes)
            )

            record_found = False

            for avro_record in avro_reader:
                record_found = True

                try:
                    normalized = self.normalize_record(
                        record=avro_record,
                        metadata=metadata,
                    )

                    self.validate_record(normalized)

                    yield normalized

                except Exception as record_error:
                    yield beam.pvalue.TaggedOutput(
                        self.ERROR_TAG,
                        create_error(
                            stage="normalize_avro_record",
                            message=str(record_error),
                            metadata=metadata,
                            raw_message=metadata.get(
                                "_raw_message"
                            ),
                            raw_record=avro_record,
                        ),
                    )

            if not record_found:
                raise ValueError(
                    "AVRO file contains no records."
                )

        except Exception as exc:
            yield beam.pvalue.TaggedOutput(
                self.ERROR_TAG,
                create_error(
                    stage="read_avro_from_gcs",
                    message=str(exc),
                    metadata=metadata,
                    raw_message=metadata.get(
                        "_raw_message"
                    ),
                ),
            )

    @staticmethod
    def normalize_record(
        *,
        record: Dict[str, Any],
        metadata: Dict[str, Any],
    ) -> Dict[str, Any]:

        source = record.get(
            "source_metadata"
        ) or {}

        payload = record.get(
            "payload"
        ) or {}

        return {
            # Datastream metadata
            "record_uuid": record.get("uuid"),
            "read_timestamp": to_timestamp(
                record.get("read_timestamp")
            ),
            "source_timestamp": to_timestamp(
                record.get("source_timestamp")
            ),
            "source_object": record.get("object"),
            "read_method": record.get("read_method"),
            "stream_name": record.get("stream_name"),
            "schema_key": record.get("schema_key"),

            # Source metadata
            "source_table": source.get("table"),
            "source_schema": source.get("schema"),
            "primary_keys": source.get(
                "primary_keys"
            ) or [],
            "is_deleted": source.get("is_deleted"),
            "change_type": source.get("change_type"),
            "tx_id": to_int(source.get("tx_id")),
            "lsn": source.get("lsn"),

            # Taxi payload
            "event_id": to_int(payload.get("event_id")),
            "trip_id": payload.get("trip_id"),
            "service_type": payload.get("service_type"),
            "vendor_id": to_int(payload.get("vendor_id")),
            "pickup_datetime": to_timestamp(
                payload.get("pickup_datetime")
            ),
            "dropoff_datetime": to_timestamp(
                payload.get("dropoff_datetime")
            ),
            "passenger_count": to_int(
                payload.get("passenger_count")
            ),
            "trip_distance": to_numeric(
                payload.get("trip_distance")
            ),
            "pickup_location_id": to_int(
                payload.get("pickup_location_id")
            ),
            "dropoff_location_id": to_int(
                payload.get("dropoff_location_id")
            ),
            "payment_type": to_int(
                payload.get("payment_type")
            ),
            "fare_amount": to_numeric(
                payload.get("fare_amount")
            ),
            "tip_amount": to_numeric(
                payload.get("tip_amount")
            ),
            "total_amount": to_numeric(
                payload.get("total_amount")
            ),
            "event_type": payload.get("event_type"),
            "source_system": payload.get("source_system"),
            "created_at": to_timestamp(
                payload.get("created_at")
            ),
            "updated_at": to_timestamp(
                payload.get("updated_at")
            ),

            # Pipeline metadata
            "gcs_bucket": metadata.get("bucket"),
            "gcs_object": metadata.get("name"),
            "gcs_generation": str(
                metadata.get("generation")
                or ""
            ),
            "pubsub_message_id": metadata.get(
                "pubsub_message_id"
            ),
            "processing_time": utc_now(),
        }

    @staticmethod
    def validate_record(record: Dict[str, Any]) -> None:
        required_fields = [
            "record_uuid",
            "source_timestamp",
            "event_id",
            "trip_id",
        ]

        missing_fields = [
            field
            for field in required_fields
            if record.get(field) in (None, "")
        ]

        if missing_fields:
            raise ValueError(
                "Missing required normalized fields: "
                + ", ".join(missing_fields)
            )

        service_type = record.get(
            "service_type"
        )

        if (
            service_type is not None
            and service_type not in {"yellow", "green"}
        ):
            raise ValueError(
                f"Invalid service_type: {service_type}"
            )

        trip_distance = record.get(
            "trip_distance"
        )

        if (
            trip_distance is not None
            and Decimal(trip_distance) < 0
        ):
            raise ValueError(
                "trip_distance cannot be negative"
            )

        total_amount = record.get(
            "total_amount"
        )

        if (
            total_amount is not None
            and Decimal(total_amount) < 0
        ):
            raise ValueError(
                "total_amount cannot be negative"
            )


# ============================================================================
# Build pipeline
# ============================================================================

def run(argv=None):
    pipeline_options = PipelineOptions(argv)

    custom_options = pipeline_options.view_as(
        TaxiStreamingOptions
    )

    # PIPELINE_REQUIRED_OPTIONS_CHECK
    missing_options = [
        option_name
        for option_name, option_value in {
            "--input_subscription": custom_options.input_subscription,
            "--output_table": custom_options.output_table,
            "--error_table": custom_options.error_table,
        }.items()
        if not option_value
    ]

    if missing_options:
        raise ValueError(
            "Missing required pipeline options: "
            + ", ".join(missing_options)
        )

    pipeline_options.view_as(
        StandardOptions
    ).streaming = True

    pipeline_options.view_as(
        SetupOptions
    ).save_main_session = True

    with beam.Pipeline(
        options=pipeline_options
    ) as pipeline:

        pubsub_messages = (
            pipeline
            | "ReadMetadataFromPubSub"
            >> beam.io.ReadFromPubSub(
                subscription=(
                    custom_options.input_subscription
                ),
                with_attributes=True,
            )
        )

        parsed_metadata = (
            pubsub_messages
            | "ParseMetadataJSON"
            >> beam.ParDo(
                ParseMetadataDoFn()
            ).with_outputs(
                ParseMetadataDoFn.ERROR_TAG,
                main="metadata",
            )
        )

        parsed_avro = (
            parsed_metadata.metadata
            | "ReadAndNormalizeAvro"
            >> beam.ParDo(
                ReadAvroFromGCSDoFn(
                    allowed_bucket=(
                        custom_options.allowed_bucket
                    ),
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
            | "MergeDeadLetterRecords"
            >> beam.Flatten()
        )

        _ = (
            parsed_avro.valid_records
            | "WriteValidTripsToBigQuery"
            >> WriteToBigQuery(
                table=custom_options.output_table,
                schema=TRIPS_SCHEMA,
                create_disposition=(
                    BigQueryDisposition.CREATE_NEVER
                ),
                write_disposition=(
                    BigQueryDisposition.WRITE_APPEND
                ),
                method=(
                    WriteToBigQuery.Method.STREAMING_INSERTS
                ),
            )
        )

        _ = (
            all_errors
            | "WriteErrorsToBigQuery"
            >> WriteToBigQuery(
                table=custom_options.error_table,
                schema=ERRORS_SCHEMA,
                create_disposition=(
                    BigQueryDisposition.CREATE_NEVER
                ),
                write_disposition=(
                    BigQueryDisposition.WRITE_APPEND
                ),
                method=(
                    WriteToBigQuery.Method.STREAMING_INSERTS
                ),
            )
        )


if __name__ == "__main__":
    logging.getLogger().setLevel(
        logging.INFO
    )

    run()
