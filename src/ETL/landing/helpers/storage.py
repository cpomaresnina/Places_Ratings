# Read and persist extraction documents without importing Databricks utilities.
import json
from pathlib import Path
from uuid import uuid4
from datetime import datetime, timezone

def save_extraction(extraction, category, study_area, data_kind, landing_path):
    extraction_id = uuid4().hex
    saved_at = datetime.now(timezone.utc)

    output_directory = (
        Path(landing_path)
        / data_kind
        / study_area
        / category
        / saved_at.strftime("%Y-%m-%d")
    )
    output_directory.mkdir(parents=True, exist_ok=True)

    output_path = output_directory / f"{extraction_id}.json"

    document = {
        "extraction_id": extraction_id,
        "saved_at_utc": saved_at.isoformat(),
        "data_kind": data_kind,
        "study_area": study_area,
        "requested_category": category,
        "extraction": extraction
    }

    # Exclusive creation prevents overwriting an existing file.
    with output_path.open("x", encoding="utf-8") as file:
        json.dump(document, file, ensure_ascii=False, indent=2)

    with output_path.open("r", encoding="utf-8") as file:
        recovered = json.load(file)
    if recovered != document:
        raise ValueError("Saved response verification failed.")
    return str(output_path)
