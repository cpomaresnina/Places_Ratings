# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Landing ingestion — full-context baseline
# MAGIC Collect all agreed discovery and context fields in each Nearby Search response.
# MAGIC Five commercial nuclei × seven categories × nine points = 315 planned requests.
# MAGIC Output: landing/source_files/baselines/<run_id>/observed/...
# MAGIC Previous discovery files, enrichment files and Delta tables remain unchanged.
# MAGIC REFRESH_EXISTING only inspects the plan. NEW_BASELINE permits up to 315 live calls
# MAGIC under the current configuration; lower max_calls_per_run for a one-call pilot.
# MAGIC Enable generate_new_run_id to assign the next numeric ID (1, 2, 3, ...).
# MAGIC For an interrupted run, disable it and enter the assigned ID to resume.
# MAGIC After validation, Bronze must load only this selected baseline, not all runs.
# MAGIC Bronze and Silver load only the selected run; Gold reconciles all persisted runs.

# COMMAND ----------

# Locate the repository and import the baseline collector.
import importlib
import json
import sys
from pathlib import Path

working_directory = Path.cwd().resolve()
REPO_ROOT = next((p for p in [working_directory, *working_directory.parents]
                  if (p / 'config/places_baseline.json').is_file()
                  and (p / 'src/ETL/landing/helpers').is_dir()), None)
if REPO_ROOT is None:
    raise RuntimeError('Baseline configuration not found in the current Git folder.')
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
from src.ETL.landing.helpers import search_plan, storage, baseline_collector
importlib.reload(search_plan)
importlib.reload(storage)
importlib.reload(baseline_collector)

# COMMAND ----------

# Load the reusable query-plan template. Each run freezes its definition in its manifest.
with (REPO_ROOT / 'config/places_baseline.json').open(encoding='utf-8') as file:
    config = json.load(file)

if 'run_mode' not in dbutils.widgets.getAll():
    dbutils.widgets.dropdown('run_mode', 'REFRESH_EXISTING',
                             ['REFRESH_EXISTING', 'NEW_BASELINE'])
if 'generate_new_run_id' not in dbutils.widgets.getAll():
    dbutils.widgets.dropdown('generate_new_run_id', 'false', ['false', 'true'])
if 'run_id' not in dbutils.widgets.getAll():
    dbutils.widgets.text('run_id', '')

run_mode = dbutils.widgets.get('run_mode').strip().upper()
generate_new_run_id = dbutils.widgets.get('generate_new_run_id').strip().lower() == 'true'
requested_run_id = dbutils.widgets.get('run_id').strip()
if run_mode not in {'REFRESH_EXISTING', 'NEW_BASELINE'}:
    raise ValueError('run_mode must be REFRESH_EXISTING or NEW_BASELINE.')
if generate_new_run_id and run_mode != 'NEW_BASELINE':
    raise ValueError('generate_new_run_id=true requires run_mode=NEW_BASELINE.')

from src.ETL.landing.helpers.run_parameters import next_numeric_run_id, validate_run_id
if run_mode == 'NEW_BASELINE' and generate_new_run_id:
    requested_run_id = next_numeric_run_id(config['landing_path'])
    print(f'Automatically assigned new run_id: {requested_run_id}')
elif not requested_run_id and run_mode == 'REFRESH_EXISTING':
    requested_run_id = config['run_id']
elif not requested_run_id:
    raise ValueError(
        'Enter run_id when generate_new_run_id=false. Use the assigned ID to resume a collection.'
    )

if (run_mode == 'NEW_BASELINE'
        and requested_run_id == config['run_id']
        and not (Path(config['landing_path']) / 'baselines' / requested_run_id
                 / 'run_manifest.json').is_file()):
    raise ValueError('Choose a new run_id; the configured baseline ID is reserved for its existing run.')

config['run_id'] = validate_run_id(requested_run_id)

# Always honor the frozen definition for a run already in progress or being refreshed.
manifest_path = (Path(config['landing_path']) / 'baselines' / config['run_id']
                 / 'run_manifest.json')
if manifest_path.is_file():
    with manifest_path.open(encoding='utf-8') as file:
        manifest = json.load(file)
    definition = manifest.get('definition', {})
    if definition.get('run_id') != config['run_id']:
        raise ValueError('Run manifest does not match the selected run_id.')
    config.update(definition)

# COMMAND ----------

# Audit saved progress and field availability without calling Google.
def show_baseline_plan():
    status = baseline_collector.inspect_run(config)
    print(f"Run ID: {status['run_id']}")
    print(f"Fields requested: {len(config['field_mask'])}")
    print(f"Planned queries: {status['planned_queries']}")
    print(f"Completed queries: {status['completed_queries']}")
    print(f"Pending queries: {len(status['pending'])}")
    print(f"Saved response files: {status['saved_files']}")
    print(f"Files requiring review: {len(status['errors'])}")
    print(f"Duplicate response files: {status['duplicate_response_files']}")
    print(f"Maximum calls this execution: {min(len(status['pending']), config['max_calls_per_run'])}")
    print(f"Business appearances: {status['business_appearances']}")
    print(f"Unique place IDs: {status['unique_place_ids']}")
    print(f"Responses at limit: {status['potentially_truncated_responses']}")
    for field, count in status['reported_fields'].items():
        print(f"Reported {field}: {count}/{status['business_appearances']}")
    for error in status['errors']:
        print(error)
    return status

status = show_baseline_plan()

# COMMAND ----------

# Collect only in NEW_BASELINE mode. Existing-run processing belongs to Bronze/Silver/Gold.
if status['errors'] or status['duplicate_response_files']:
    raise RuntimeError('Review the landing inventory before continuing.')
if run_mode == 'NEW_BASELINE':
    if not status['pending']:
        raise RuntimeError(
            'This run is already complete. Choose REFRESH_EXISTING or provide a new run_id.'
        )
    baseline_collector.execute_baseline(
        config,
        api_key_provider=lambda: dbutils.secrets.get(
            scope=config['secret_scope'], key=config['secret_key']
        ),
        enabled=True
    )
    status = show_baseline_plan()
    if status['errors'] or status['duplicate_response_files'] or status['pending']:
        raise RuntimeError(
            'Collection is incomplete. Resume NEW_BASELINE with the same run_id; '
            'Bronze/Silver must not load a partial baseline.'
        )
else:
    print('REFRESH_EXISTING: no API calls and no files written.')

# COMMAND ----------

# Publish the selected ID for downstream job tasks.
dbutils.jobs.taskValues.set(
    key="run_id",
    value=config["run_id"]
)
print(f"Published run_id for downstream tasks: {config['run_id']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Operating notes
# MAGIC NEW_BASELINE calls the Places API. The generate_new_run_id flag assigns the next numeric
# MAGIC ID. If collection stops with queries pending, set that flag to false, enter the assigned
# MAGIC run_id, keep NEW_BASELINE selected and rerun to resume. The manifest freezes the selection.
# MAGIC REFRESH_EXISTING performs no calls or file writes; run Bronze, Silver and Gold for that ID.
# MAGIC Run only one collector at a time. A timeout or persistence failure can still require
# MAGIC repeating a billable call. No automatic retries are performed.
# MAGIC An omitted field is unknown; explicit false and zero are preserved as values.
# MAGIC Field availability is counted across appearances, not deduplicated businesses.
# MAGIC Reaching the 20-result limit signals potentially incomplete search coverage.
# MAGIC No deletion or Delta-table replacement is included in this notebook.