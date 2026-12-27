# Incident format

The files of one recorded incident, the form the agent answers with, and the files of the answer key. The fields are defined in code, and this page says what the code cannot: where they come from and what may still change.

| What | Code |
| --- | --- |
| Evidence and its loader | [`evidence.py`](../src/pipeline_oncall_agent/evidence.py) |
| Answer form | [`answer.py`](../src/pipeline_oncall_agent/answer.py) |
| The 13 causes, with definitions, examples and tie-breaks | [`causes.py`](../src/pipeline_oncall_agent/causes.py) |
| Answer key and its loader | [`expected.py`](../evals/expected.py) |
| Catalogue entry, before anything is recorded | [`catalogue.py`](../evals/catalogue.py) |
| Kept-aside split: draw, check, correct | [`split.py`](../evals/split.py) |

## Files

```text
incidents/INC-3fa2/evidence/            what the agent may read
  incident.json                         id, format version, moment of the recording, platform version
  airflow_runs.jsonl                    one line per run
  airflow_tasks.jsonl                   one line per task attempt
  logs.jsonl                            one line per log file: its task attempt or service, total lines
  logs/<name>.log                       the log text, line by line as the platform stored it
  step_runs.jsonl  dataset_runs.jsonl  extract_coverage.jsonl
  telemetry_landing.jsonl  telemetry_offsets.jsonl
  manifest_nodes.jsonl  lineage.jsonl  finding_counts.jsonl
evals/answers/INC-3fa2/expected.json    cause, object at fault, affected tables
evals/answers/INC-3fa2/supporting.json  the facts that prove it, each with its evidence ids
```

Two examples are in [`tests/fixtures/`](../tests/fixtures/README.md).

## Rules

- The incident id says nothing about the incident, and is the name of the folder.
- An evidence id is the file and the line: `step_runs:3`, `logs/dbt_build-1:4`. Live mode uses the same `<source>:<key>` shape.
- An empty file means that there was nothing. A missing file is an error, and so is an unknown file or field. A link is refused.
- An error names the file, line and field, never the value, which can be a row value. An unknown name is shown only when it looks like a field or file name.
- Any id of a fact in `supporting.json` proves that fact. So an answer that cites the log and one that cites the run record both count. This gives more generous numbers than a flat list of ids, and the report says so.

## The object at fault

| Problem | Object | Written as |
| --- | --- | --- |
| Files, contracts, records, transformations | The table. For a file, the Bronze one; otherwise the first table where the problem shows | `<schema>.<table>`, as in Trino |
| A check that is still open | The table whose check is open, not the one held back | `<schema>.<table>` |
| An outage, a refused login, the stream | The service | Its name in the platform's Compose file |
| A late drop, no memory or disk | The task; the service when no task is involved | `<dag_id>.<task_id>` |

## The catalogue

`evals/incidents/<id>.json` fixes an incident before it is recorded: the question, the right answer, what proves it and the settings that repeat it. The recorder (POA-14) turns its rules into the answer key, because nobody may open the kept-aside entries.

| Rule in the entry | What the recorder does with it |
| --- | --- |
| `facts` | Each search is a record search (an evidence file and field values) or a log search (a task or service and a regular expression). Every line that a search finds is an id of that fact |
| `names_cause`, `failing_task` | An incident is `direct` when an id of a fact that names the cause is within the last 200 lines of the failing task's log. Otherwise, or when no task failed, it is `indirect`. `expected_difficulty` is only the estimate from reading the platform's code |
| `affected_from` | The start of the list of affected tables, in any layer: see [Affected tables](#affected-tables) |
| `needs` | The Open Data Platform issues that have to be done before the recording |
| `settings` | The simulator seed, the date of the export (for the stream, the day of the incident) and the parameters of the fault |

### Affected tables

An affected table is every table that the failure left with missing, wrong or old data, in any layer, the one at fault included. A healthy run has none. The recorder makes the list in this order:

| Step | Rule |
| --- | --- |
| 1. Start | The tables that `affected_from` names, and every Gold table downstream of them in the recorded dbt manifest |
| 2. Take out what is good | Only when the failing task is in `transform_lakehouse`: each Bronze or Silver table that a run of that DAG wrote after the stopped export of its source landed. It can be the failing run, an earlier one or a later one, because an open check fails again in each new run |
| 3. Take out what had no file | Each Bronze or Silver table for which the stopped export has no file. Today that is only `canopy_surveys`, which comes on the 1st of a month |
| 4. Keep the table at fault | When the object at fault is a table, it is always on the list |
| 5. Only what can be found | A table counts only when the recorded manifest names it. Models that start with `int_` never become a table and do not count. The platform's own bookkeeping does not count either: `silver_audit`, `gold_audit` and `gold_staging` |

- **The stopped export** is the one that the failure kept from reaching Gold, which may not be the one of `settings.export_date`. For an open check, it is the load that opened the check. For another source that the check holds back, it is that source's own waiting export.
- **A run wrote a batch table** when `dataset_runs` has a `ran` row with its label. `devices_scd2` has no such row. It is good when one run has both a `ran` row for Silver `devices` and a `silver-scd2` step that is `ran` in `step_runs`. The step alone proves nothing: it also says `ran` when it wrote nothing and a check was open.
- **No failing task, or one in another DAG:** step 2 takes nothing out. The export was refused or never landed, or the stream stopped, so later runs did not load the missing data. This covers all telemetry, which writes no `dataset_runs`.

An outage affects what the run would have built from the failed step on:

| Scenario | On the list | Not on the list |
| --- | --- | --- |
| 9, MinIO down during the landing | Bronze, Silver and Gold of that source | - |
| 10, Kafka down | Telemetry in Bronze and Silver, and the Gold tables that read it | - |
| 12, work volume full | The tables not yet written when the task stopped, and Gold | Bronze and Silver tables written before that |
| 14, Trino login refused | Gold | Bronze and Silver, which were already good |
| 17, a failed Bronze check | The table with the open check, Silver and Gold | The other Bronze tables |
| 18, a failed Silver check | The table with the open check, and Gold | Bronze and the other Silver tables |

The agent can find the same tables. The manifest names them and links Silver to Gold. It has no link from Bronze to Silver, because Spark does that step, but a Silver table has the name of its Bronze table, sometimes with an ending (`readings`, `readings_device_hour`). Five tables that a failure can leave old are not in the manifest, so they never count: four of the five `_scd2` tables and `silver.bioguardia_telemetry__alerts_quarantine`.

### The 24 scenarios

Two of each kind of failure and four healthy runs. A draw put one of each pair and two healthy runs aside, with 4 of the 7 hard failures among them. "Hard" means that we expect `indirect`.

| Scenario | What happens | Cause | Expected |
| --- | --- | --- | --- |
| 1 | A truncated file | `file_corrupt` | easy |
| 2 | A file that the manifest lists is not delivered | `file_missing` | easy |
| 3 | The operations drop is 12 hours overdue | `drop_not_delivered` | easy |
| 4 | The finance drop is overdue and the operations one landed | `drop_not_delivered` | easy |
| 5 | The corrected export of an earlier day has an undeclared column | `contract_mismatch` | hard |
| 6 | A contract type changes and the tables are not rebuilt | `contract_mismatch` | easy |
| 7 | The corrected export of an earlier day has fewer records than declared | `invalid_records` | hard |
| 8 | A table that others refer to arrives without ids | `invalid_records` | easy |
| 9 | MinIO is down during the landing | `service_unavailable` | easy |
| 10 | Kafka is down while the stream runs | `service_unavailable` | hard |
| 11 | The stream service runs out of memory | `resource_exhausted` | hard |
| 12 | The work volume is full | `resource_exhausted` | easy |
| 13 | PostgreSQL refuses the stream service's login after a rotation | `credential_rejected` | hard |
| 14 | The Trino password was rotated | `credential_rejected` | easy |
| 15 | A logic change drops rows from a Gold mart and no test notices | `transform_defect` | hard |
| 16 | A logic change that a dbt test catches | `transform_defect` | easy |
| 17 | A failed Bronze check holds Silver | `blocked_by_open_check` | easy |
| 18 | One failed Silver check holds all of Gold | `blocked_by_open_check` | easy |
| 19 | The stream consumer is stopped | `stream_stopped` | easy |
| 20 | The consumer was down for longer than Kafka keeps events | `stream_data_expired` | hard |
| 21 to 24 | A normal day; version 2 replaces version 1; `devices` schema 2; records quarantined as the contract says | `healthy` | - |

### The kept-aside half

`evals/kept_aside.json` has 12 ids, each with the SHA-256 of a salt followed by the entry's file. The entries, the 24 prepared scenarios, the script that prepared them, the random seeds and the salt are only in the private folder. It is all published with the final run, so anyone can repeat the draw.

| Command | Does |
| --- | --- |
| `uv run python -m evals.split check` | Says whether the hidden files are the committed ones and follow the rules of the split. Shows an id at most |
| `uv run python -m evals.split amend --scenario <N> --set <file> --reason "<text>"` | Corrects an entry in either half, without showing it. Every hash changes, so the new ones do not show which entry did. The old files stay in the private folder, and the old hashes in `kept_aside.json` |

- The reason of a correction is public. It must not name a scenario, a cause or an object.
- `--set` is a JSON file of field and new value, such as `{"facts.2": {...}, "settings.parameters.stopped_hours": 3}`. `{export_date}`, `{table}` or another parameter in a value stands for the entry's own. The id, scenario, kind and seed cannot be corrected.
- `draw` runs once. It refuses when a split exists.

## Settled and open fields

Checked on 2026-12-26 against the Open Data Platform: v0.4.0, the ODP-54 branch at `eef9e5e` and the issues of v0.5.0.

| Evidence | State | Detail |
| --- | --- | --- |
| Airflow runs and tasks | Settled | A run is `dag_id` and `run_id`, because run ids repeat between DAGs |
| `dataset_runs`, `extract_coverage`, `telemetry_landing`, `telemetry_offsets`, `step_runs` without the fields below | Settled | A `step_runs` row does not name its DAG or source |
| `manifest_nodes` | Settled | `manifest_nodes()` in [`gate.py`](../src/pipeline_oncall_agent/gate.py) takes these fields from the raw manifest and drops the rest |
| `finding_counts` | Settled | `check` is the finding table's `check_name`, or its `issue_class` where it has none. `table` is its `source_dataset`. Some tables have no date |
| `run_label` | Settled once ODP-54 merges | The Airflow run id, unchanged. Older rows have `_` for `:` and `+` |
| `error_type`, `error_message` | May change | ODP-219 uses more of the values. The schema checks the shape, not the list |
| The failure line | May change | It is log text here. POA-9 parses it |
| The stream service's log | May change | ODP-220, not built: one file per hour, by service start |
| `lineage` | Open | ODP-57, not built. Our own short form of an OpenLineage event; the DAG, run, step and error may be null |
| Runbook ids | Open | ODP-217. Its five headings are fixed, and only those are checked |

When one of them changes, validation fails and names the field. One PR then changes the schema, the fixtures and `format_version`. An incident of another version is refused. The 24 incidents are recorded after the platform issues that they need, so none of them has to be converted.
