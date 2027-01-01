# Project status

Current state only; no history (that is in PRs, release notes and `docs/history/`). Updated by the PR that changes the state.

## Now

- **Open milestones:** [v0.1.0 Cited diagnosis with measured accuracy](https://github.com/FilipeOliveira94/pipeline-oncall-agent/milestone/1) (current), [v0.2.0 Document index with a quality gate](https://github.com/FilipeOliveira94/pipeline-oncall-agent/milestone/2), [v0.3.0 Draft fixes for known causes](https://github.com/FilipeOliveira94/pipeline-oncall-agent/milestone/3).
- **Live:** nothing yet. The repository has its rules, CI, the [incident format](docs/incident-format.md), the answer form, the list of causes, the answer instructions, the model client, the allowlist gate, the collectors of runs, logs, step and table results, missing dates, stream progress, dbt lineage and findings (over a recording, and over Airflow, MinIO, PostgreSQL and Trino, not yet tried on a real stack), the agent and its command line (over recorded incidents only), the next step from the platform's runbooks, the runner (with the agent as its only arm), the scorer and the report of the evaluation, the part of the recorder that reads, checks and saves a recording (tried on stand-ins only), and the 24 incidents with their answers, two of them retired: 11 in use for development, 11 kept aside.
- **Can start now, without the platform:** POA-59, POA-63 and POA-65.
- **Need a running Open Data Platform stack:** POA-14 and POA-34. The scripts of `evals/produce/` make the file and delivery failures (scenarios 1 to 5, 7 and 8) and the ones of the batch steps (6, 9 and 14 to 18) on a stack of their own.
- **Spending:** $0.05 of the $60 ceiling for v0.1, all of it from the $5 for dry runs.

## Waiting on the Open Data Platform

| ODP issue | Needed by |
| --- | --- |
| ODP-57, OpenLineage | POA-15, and after it POA-18, POA-19, POA-20 and POA-68 |
| ODP-218, read-only access (after ODP-57) | POA-17 |

## Health

| Area | State | Note |
| --- | --- | --- |
| CI | set up | lint, format, secret scan, tests; no model, key or platform |
| Deploy | none | runs locally |

## Waiting on Filipe

- POA-14, before its pilots: whether check 1 may leave out the two columns with table names that are part of a business key (`deleted_records`, `export_manifest`). The question is on #14.

## Known limits

- One Open Data Platform stack runs at a time, so recording incidents waits its turn.
