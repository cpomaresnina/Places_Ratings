"""Run ID and landing-manifest validation shared by the ETL notebooks."""
import hashlib
import json
import re
from pathlib import Path

from .search_plan import build_grid, build_payload


def ensure_text_widget(dbutils, name, default):
    if name not in dbutils.widgets.getAll():
        dbutils.widgets.text(name, str(default))


def validate_run_id(run_id):
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise ValueError("run_id must contain only letters, numbers, hyphens or underscores.")
    return run_id


def next_numeric_run_id(landing_path):
    """Return the next unused positive numeric ID found under the landing run directory."""
    baselines_directory = Path(landing_path) / "baselines"
    highest_id = 0
    if baselines_directory.is_dir():
        for entry in baselines_directory.iterdir():
            if entry.is_dir() and re.fullmatch(r"[0-9]+", entry.name):
                highest_id = max(highest_id, int(entry.name))
    return str(highest_id + 1)


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _planned_queries(definition):
    queries = {}
    for area, area_config in definition["areas"].items():
        points = build_grid(
            area_config["center"], area,
            definition["grid_spacing_meters"], definition["query_radius_meters"]
        )
        for category, types in definition["categories"].items():
            for point in points:
                payload = build_payload(types, point)
                identity = {"area": area, "category": category, "payload": payload}
                query_key = hashlib.sha256(_canonical(identity).encode("utf-8")).hexdigest()
                queries[query_key] = (area, category, payload)
    return queries


def load_run_metadata(run_id, landing_path, *, require_complete=True):
    """Validate a run manifest and its observed files; never call the API or write files."""
    validate_run_id(run_id)
    run_directory = Path(landing_path) / "baselines" / run_id
    manifest_path = run_directory / "run_manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"No run manifest found for {run_id}: {manifest_path}")

    with manifest_path.open(encoding="utf-8") as file:
        manifest = json.load(file)

    definition = manifest.get("definition")
    if not isinstance(definition, dict) or definition.get("run_id") != run_id:
        raise ValueError(f"Run manifest does not match selected run_id {run_id}.")
    fingerprint = hashlib.sha256(_canonical(definition).encode("utf-8")).hexdigest()
    if manifest.get("config_fingerprint") != fingerprint:
        raise ValueError(f"Run manifest fingerprint is invalid for {run_id}.")

    planned = _planned_queries(definition)
    observed_directory = run_directory / "observed"
    files = sorted(observed_directory.rglob("*.json")) if observed_directory.is_dir() else []
    completed = {}
    invalid_files = []
    for path in files:
        try:
            with path.open(encoding="utf-8") as file:
                document = json.load(file)
            extraction = document["extraction"]
            query_key = extraction["query_key"]
            expected_area, expected_category, expected_payload = planned[query_key]
            if (document.get("data_kind") != "observed"
                    or document.get("study_area") != expected_area
                    or document.get("requested_category") != expected_category
                    or extraction.get("run_id") != run_id
                    or extraction.get("config_fingerprint") != fingerprint
                    or extraction.get("http_status") != 200
                    or extraction.get("request_parameters") is None
                    or extraction.get("field_mask") != ",".join(definition["field_mask"])):
                raise ValueError("Response metadata does not match the run manifest.")
            if extraction.get("request_parameters") != expected_payload:
                raise ValueError("Request parameters do not match the run manifest.")
            response = extraction.get("response_data")
            if not isinstance(response, dict) or "error" in response:
                raise ValueError("Response body is missing or contains an API error.")
            places = response.get("places", [])
            if not isinstance(places, list) or not all(isinstance(place, dict) for place in places):
                raise ValueError("Response places must be an array of objects.")
            if query_key in completed:
                raise ValueError("Duplicate response for a planned query.")
            completed[query_key] = path
        except (OSError, ValueError, KeyError, TypeError, StopIteration):
            invalid_files.append(str(path))

    missing_query_keys = set(planned) - set(completed)
    unexpected_query_keys = set(completed) - set(planned)
    if require_complete and (invalid_files or missing_query_keys or unexpected_query_keys):
        raise ValueError(
            f"Run {run_id} is not complete: {len(missing_query_keys)} planned queries missing, "
            f"{len(invalid_files)} invalid/duplicate files, "
            f"{len(unexpected_query_keys)} unexpected query keys."
        )

    return {
        "run_id": run_id,
        "expected_response_count": len(planned),
        "saved_response_count": len(completed),
        "mapping_version": definition["mapping_version"],
        "field_set_version": definition["field_set_version"],
        "config_fingerprint": fingerprint,
        "run_directory": str(run_directory),
}


def initialize_run_parameters(spark, dbutils, landing_path, default_run_id="baseline_001"):
    """Read notebook widget parameters and expose the selected run as a SQL temp view."""
    ensure_text_widget(dbutils, "run_id", default_run_id)
    run_id = validate_run_id(dbutils.widgets.get("run_id"))
    metadata = load_run_metadata(run_id, landing_path)
    parameters = [(
        metadata["run_id"], metadata["expected_response_count"],
        metadata["mapping_version"], metadata["field_set_version"]
    )]
    spark.createDataFrame(
        parameters,
        ["run_id", "expected_response_count", "mapping_version", "field_set_version"]
    ).createOrReplaceTempView("places_run_parameters")
    return metadata
