# Incident format

The files of one recorded incident, the form the agent answers with, and the files of the answer key. The fields are defined in code, and this page says what the code cannot: where they come from and what may still change.

| What | Code |
| --- | --- |
| Evidence and its loader | [`evidence.py`](../src/pipeline_oncall_agent/evidence.py) |
| Answer form | [`answer.py`](../src/pipeline_oncall_agent/answer.py) |
| The 13 causes, with definitions, examples and tie-breaks | [`causes.py`](../src/pipeline_oncall_agent/causes.py) |
| Answer key and its loader | [`expected.py`](../evals/expected.py) |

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

When one of them changes, validation fails and names the field. One PR then changes the schema, the fixtures and `format_version`. An incident of another version is refused. The 24 incidents are recorded after ODP-54 and ODP-57, so none of them has to be converted.
