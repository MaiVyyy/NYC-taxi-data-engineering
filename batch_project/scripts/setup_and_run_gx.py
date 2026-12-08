from pathlib import Path

import great_expectations as gx
from great_expectations.checkpoint import Checkpoint


PROJECT_ID = "project-10ac8fd3-a322-4114-ab1"
DATASET = "nyc_taxi_staging"

GX_ROOT = (
    Path.home()
    / "nyc-taxi-gcp"
    / "gx"
)

DATASOURCE_NAME = "nyc_taxi_bigquery"
ASSET_NAME = "stg_taxi_trips_clean_asset"
SUITE_NAME = "taxi_trips_suite"
CHECKPOINT_NAME = "staging_checkpoint"

CONNECTION_STRING = (
    f"bigquery://{PROJECT_ID}/{DATASET}"
)


# ============================================================================
# Context
# ============================================================================

context = gx.get_context(
    context_root_dir=str(GX_ROOT)
)

print(f"GX_ROOT: {context.root_directory}")


# ============================================================================
# BigQuery datasource
# ============================================================================

try:
    datasource = context.sources.get(
        DATASOURCE_NAME
    )

    print(
        f"Datasource already exists: "
        f"{DATASOURCE_NAME}"
    )

except Exception:
    datasource = (
        context.sources.add_or_update_sql(
            name=DATASOURCE_NAME,
            connection_string=CONNECTION_STRING,
        )
    )

    print(
        f"Datasource created: "
        f"{DATASOURCE_NAME}"
    )


# ============================================================================
# Table asset
# ============================================================================

try:
    asset = datasource.get_asset(
        ASSET_NAME
    )

    print(
        f"Asset already exists: "
        f"{ASSET_NAME}"
    )

except Exception:
    asset = datasource.add_table_asset(
        name=ASSET_NAME,
        table_name="stg_taxi_trips_clean",
    )

    print(
        f"Asset created: "
        f"{ASSET_NAME}"
    )


batch_request = asset.build_batch_request()


# ============================================================================
# Expectation suite
# ============================================================================

context.add_or_update_expectation_suite(
    expectation_suite_name=SUITE_NAME
)

validator = context.get_validator(
    batch_request=batch_request,
    expectation_suite_name=SUITE_NAME,
)


checks = []


def add_check(name, result):
    checks.append(
        (
            name,
            bool(result.success),
        )
    )

    print(
        f"{name}: success={result.success}"
    )


# 1. Tổng số dòng tối thiểu
add_check(
    "row_count_minimum",
    validator.expect_table_row_count_to_be_between(
        min_value=200_000_000,
    ),
)

# 2. service_type không null
add_check(
    "service_type_not_null",
    validator.expect_column_values_to_not_be_null(
        column="service_type",
    ),
)

# 3. pickup_datetime không null
add_check(
    "pickup_datetime_not_null",
    validator.expect_column_values_to_not_be_null(
        column="pickup_datetime",
    ),
)

# 4. dropoff_datetime không null
add_check(
    "dropoff_datetime_not_null",
    validator.expect_column_values_to_not_be_null(
        column="dropoff_datetime",
    ),
)

# 5. Năm hợp lệ
add_check(
    "year_between_2021_2026",
    validator.expect_column_values_to_be_between(
        column="year",
        min_value=2021,
        max_value=2026,
    ),
)

# 6. Tháng hợp lệ
add_check(
    "month_valid",
    validator.expect_column_values_to_be_in_set(
        column="month",
        value_set=[
            "01",
            "02",
            "03",
            "04",
            "05",
            "06",
            "07",
            "08",
            "09",
            "10",
            "11",
            "12",
        ],
    ),
)

# 7. Khoảng cách phải lớn hơn 0
add_check(
    "trip_distance_positive",
    validator.expect_column_values_to_be_between(
        column="trip_distance",
        min_value=0,
        strict_min=True,
    ),
)

# 8. Tổng tiền phải lớn hơn 0
add_check(
    "total_amount_positive",
    validator.expect_column_values_to_be_between(
        column="total_amount",
        min_value=0,
        strict_min=True,
    ),
)


validator.save_expectation_suite(
    discard_failed_expectations=False
)

print(
    f"Expectation suite saved: "
    f"{SUITE_NAME}"
)


# ============================================================================
# Checkpoint
# ============================================================================

checkpoint = Checkpoint(
    name=CHECKPOINT_NAME,

    run_name_template=(
        "%Y%m%d-%H%M%S-"
        "nyc-taxi-staging"
    ),

    data_context=context,

    batch_request=batch_request,

    expectation_suite_name=SUITE_NAME,

    action_list=[
        {
            "name": "store_validation_result",
            "action": {
                "class_name":
                    "StoreValidationResultAction"
            },
        },
        {
            "name": "update_data_docs",
            "action": {
                "class_name":
                    "UpdateDataDocsAction"
            },
        },
    ],
)

context.add_or_update_checkpoint(
    checkpoint=checkpoint
)

print(
    f"Checkpoint saved: "
    f"{CHECKPOINT_NAME}"
)


# ============================================================================
# Run checkpoint
# ============================================================================

checkpoint_result = checkpoint.run()

checkpoint_success = bool(
    checkpoint_result["success"]
)

context.build_data_docs()

print("=" * 70)

for check_name, success in checks:
    print(
        f"{check_name}: "
        f"{'PASS' if success else 'FAIL'}"
    )

print("=" * 70)

print(
    f"CHECKPOINT_SUCCESS: "
    f"{checkpoint_success}"
)

print(
    "DATA_DOCS: "
    f"{GX_ROOT}/uncommitted/"
    "data_docs/local_site/index.html"
)

if not checkpoint_success:
    raise SystemExit(
        "GX checkpoint failed."
    )
