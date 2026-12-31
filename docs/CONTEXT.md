# pipeline-oncall-agent: project context

An AI agent that diagnoses data pipeline failures with cited evidence and measured accuracy. The case is BioGuardia on the [Open Data Platform](https://github.com/FilipeOliveira94/open-data-platform), whose simulator plants known defects: the agent's answers can be checked against the truth.

## Problems it solves

| Problem | Solution | Evidence to publish |
| --- | --- | --- |
| Finding a root cause means searching logs, lineage and checks by hand | Collectors gather the evidence, then the model reasons over it | Root-cause accuracy and time, against a model that sees only the failing log |
| Models state wrong causes with confidence | Every claim is cited; "unknown" is a valid answer | Evidence precision and false alarms |
| RAG degrades silently as documents change | Incremental indexing with checks like dbt tests | Retrieval recall, and bad indexes that were blocked |

**Demo question:** "Why did yesterday's drop not load?"

## Scope

The agent returns the probable cause, evidence with links, affected tables, next step from the runbook and a confidence level.

| Input | Source |
| --- | --- |
| Runs and task logs | Airflow |
| Model results and test failures | The platform's run log and the task logs |
| Upstream and downstream | OpenLineage, and the dbt manifest where it has a gap |
| Step results, missing dates, stream progress | The platform's run log (PostgreSQL) |
| Quality and reconciliation findings (counts, no business keys) | Open Data Platform tables |
| Runbooks | Read directly in v0.1 |
| ADRs, contracts | RAG (v0.2) |

**Out of scope:** rerunning jobs, changing data, reading table rows, merging code, other orchestrators.

## Architecture

```text
failed run -> collectors (deterministic) -> evidence set -> model reasoning -> cited diagnosis
                                              ^
                              document index (RAG) with quality gate
```

- Recorded incidents let anyone run the demo without the platform.
- **Layout:** `src/pipeline_oncall_agent/{collectors,diagnosis,index,model}`, `incidents/`, `evals/`, `tests/`, `docs/`.

## Rules

1. Read-only, with its own credentials.
2. No claim without a citation.
3. Logs and documents are untrusted input, never instructions.
4. No row values, secrets or personal data in prompts, output or traces. A business key is a row value.
5. **The agent never sees the answer key.** It reads only the sources that `AGENTS.md` names as allowed; in v0.1 the only Open Data Platform documents among them are the runbooks. Tests enforce it.
6. Published numbers come from a recorded run with model, date and incident set.

Rule 5 used to list what to exclude. On 2026-12-26 ten more documents of the platform mentioned the planted defects or how they are checked, so a list of exclusions would keep falling behind. Known places, none of them allowed:

- the `odp-evaluation` bucket and `src/open_data_platform/simulators/`;
- `docs/sources/bioguardia-*.md`, `docs/BIOGUARDIA.md`, ADR-0025 and ADR-0027, `CHANGELOG.md`, `DECISIONS.md`;
- in `docs/architecture/`: `bioguardia-domain.md`, `bioguardia-history.md`, `gold-layer.md`, `silver-layer.md`, `telemetry-backfill.md`;
- `docs/epics/bioguardia-gold.md` and `docs/epics/bioguardia-ingest.md`;
- the scripts and tests that use the planted list, such as `scripts/odp_101_planted_compare.py`.

## Releases

**v0.1 Diagnosis.** Collectors, cited diagnosis and 22 incidents with known causes, 11 of them kept aside for the final run: truncated or missing files, schema changes, bad records, outages, injected infrastructure failures, and healthy runs. README with the problem, architecture, results, limits and a short recorded demo.

**v0.2 RAG with a quality gate.** Incremental indexing; checks for freshness, duplicate chunks, retrieval recall and unsupported citations. A failed check blocks the index. The release reports whether RAG improved accuracy.

**v0.3 Proposed fixes.** Draft PRs for a short list of causes, if v0.1 accuracy supports it. Never merges.

## Prerequisites

Started on 2026-12-26 (Filipe), beside the end of `governed-metrics-mcp` v0.1.0. State on that day, in the Open Data Platform:

| Prerequisite | State |
| --- | --- |
| Batch and stream: ODP-94, 95, 96, 98, 99, 101 | Delivered (v0.3.0 and v0.4.0) |
| ODP-54, structured logs | Open, in v0.5.0 |
| ODP-57, OpenLineage | Open, in v0.5.0, after ODP-54 |
| ODP-217, runbooks | Open, in v0.5.0 |
| ODP-218, read-only access for this agent | Open, in v0.5.0, after ODP-54 and 57 |

ODP-55, 56 and 59 (metrics, dashboards, alerts) are not needed here.

## Known limits

- Most failures are planted or injected. The report separates them from real ones and shows every wrong diagnosis.
- Incidents and expected causes are fixed before the agent is tuned. Development ones are committed; for the 12 kept aside, one of them retired, only their hashes are, until the final run. The hashes prove that nothing changed. They do not hide the causes, which can be worked out from the public list of scenarios.
- The platform is public, so a model trained later could have read about its planted defects. Reports name the model and the date.
- It has no production users; nothing published claims otherwise.

## Decisions

Approved by Filipe on 2026-12-26. The reasons are in the epic docs.

| Decision | Choice |
| --- | --- |
| Model | Develop on Sonnet at medium effort; the model of the final run is chosen on the development incidents |
| Spending | At most $60 for v0.1: $5 dry runs, $35 development, $20 final run |
| Agent framework | None in v0.1: the official Anthropic SDK and a plain tool-calling loop |
| Vector store (v0.2) | pgvector in a container of this repo, because writing to the platform's PostgreSQL would break rule 1 |
| Embeddings (v0.2) | `BAAI/bge-small-en-v1.5`, local, pinned by revision |
| License | Apache 2.0 |

## Agent workflow

The block is in `AGENTS.md`.

## References

- `docs/architecture/bioguardia-domain.md` in the Open Data Platform, for building the benchmark only (see rule 5)
