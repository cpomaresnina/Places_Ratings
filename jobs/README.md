# Databricks job orchestration

## Current workflow

The Lakeflow Job is currently configured in the Databricks workspace. [`places_ratings_pipeline.job.yml`](places_ratings_pipeline.job.yml) is a repository snapshot of its five data-processing tasks. The workspace remains authoritative: the current snapshot does not include the published dashboard refresh task and is not yet wired into the bundle for deployment.

The intended task order is:

```text
Landing ingestion -> Bronze load -> Silver load -> Gold load -> Semantic build -> Dashboard refresh
```

- Landing optionally calls Google Places and publishes the selected `run_id` as a task value.
- Bronze and Silver receive that ID from Landing. Silver invokes its preparation notebook inline.
- Gold reconciles all Silver runs; Semantic builds views across all Gold runs.
- The final Dashboard task refreshes the published dashboard after Semantic succeeds.
- Silver EDA and the one-time Landing setup notebook are not recurring job tasks.

The Landing notebook defaults to `run_mode=REFRESH_EXISTING` and `generate_new_run_id=false`. In that mode, provide the existing `run_id` to Landing; it publishes the selected ID for Bronze and Silver. For a new baseline, override the parameters with `run_mode=NEW_BASELINE` and `generate_new_run_id=true`. Landing assigns the next numeric ID and passes it to downstream tasks. Keep the Landing task's automatic retries at zero and the job's maximum concurrent runs at one to avoid overlapping API collection.

## Bring the workspace job under source control

Before using this snapshot to manage the workspace job, export or generate the complete definition. Compute, task parameters, dependencies, notifications, dashboard target, and run-as settings must match the existing workspace job.

From the repository root, with the Databricks CLI authenticated to the `dev` target, generate and bind the existing job:

```bash
databricks bundle generate job --existing-job-id <JOB_ID> --config-dir jobs --target dev --bind
```

Alternatively, open the job in Databricks, choose **View as code > YAML**, and save the complete definition as `jobs/<job-name>.yml`. If using this UI export, bind the generated resource to the existing job before deploying; otherwise a bundle deployment can create a second job.

After generation, add the resource file to the root bundle configuration, for example with `include: - jobs/*.yml` in `databricks.yml`, then:

1. Review the YAML and ensure it contains no credential values. Secret scope/key names are fine; secret values do not belong in Git.
2. Run `databricks bundle validate --target dev`.
3. Review the bundle's deployment state and confirm the resource is bound to the existing job.
4. Only then use `databricks bundle deploy --target dev` to make Git-managed changes to the workspace job.

Generating or validating the YAML does not change the running workspace job. Deployment is the step that applies repository changes to Databricks.
