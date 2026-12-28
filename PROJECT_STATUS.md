# Project status

Current state only; no history (that is in PRs, release notes and `docs/history/`). Updated by the PR that changes the state.

## Now

- **Open milestones:** [v0.1.0 Cited diagnosis with measured accuracy](https://github.com/FilipeOliveira94/pipeline-oncall-agent/milestone/1) (current), [v0.2.0 Document index with a quality gate](https://github.com/FilipeOliveira94/pipeline-oncall-agent/milestone/2), [v0.3.0 Draft fixes for known causes](https://github.com/FilipeOliveira94/pipeline-oncall-agent/milestone/3).
- **Live:** nothing yet. The repository has its rules, CI, the [incident format](docs/incident-format.md), the answer form, the list of causes, the answer instructions, the model client, the allowlist gate, the collectors of runs and logs (over a recording, and over Airflow and MinIO, not yet tried on a real stack), those of step and table results, missing dates, stream progress, dbt lineage and findings (over a recording only), the agent and its command line (over recorded incidents only), the runner (with the agent as its only arm), the scorer and the report of the evaluation, and the 24 incidents with their answers: 12 for development, 12 kept aside.
- **Can start now, without the platform:** the live readers of POA-12, and POA-48.
- **Need a running Open Data Platform stack:** POA-33, then POA-14 and POA-34. The scripts of `evals/produce/` make the file and delivery failures (scenarios 1 to 5, 7 and 8) on a stack of their own.
- **Spending:** $0 of the $60 ceiling for v0.1.

## Waiting on the Open Data Platform

| ODP issue | Needed by |
| --- | --- |
| ODP-57, OpenLineage | POA-15, POA-18, POA-19 |
| ODP-219, failure lines in landing and telemetry | POA-18, POA-19, POA-20 |
| ODP-220, the stream service's log (after ODP-219) | POA-19, POA-20 |
| ODP-217, runbooks | POA-16 |
| ODP-218, read-only access (after ODP-57 and 220) | POA-17 |

## Health

| Area | State | Note |
| --- | --- | --- |
| CI | set up | lint, format, secret scan, tests; no model, key or platform |
| Deploy | none | runs locally |

## Waiting on Filipe

- Nothing now. The model API key is asked for when POA-11 needs its first paid run.

## Known limits

- One Open Data Platform stack runs at a time, so recording incidents waits its turn.
