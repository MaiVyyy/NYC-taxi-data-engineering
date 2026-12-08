import os
from pathlib import Path

import great_expectations as gx


default_root = Path(__file__).resolve().parent

gx_root = Path(
    os.environ.get(
        "GX_ROOT_DIR",
        str(default_root),
    )
)

context = gx.get_context(
    context_root_dir=str(gx_root)
)

result = context.run_checkpoint(
    checkpoint_name="staging_checkpoint"
)

context.build_data_docs()

success = bool(
    result["success"]
)

print(
    f"GX_ROOT_DIR={gx_root}"
)

print(
    f"GX_CHECKPOINT_SUCCESS={success}"
)

if not success:
    raise SystemExit(
        "GX checkpoint failed."
    )
