# pipeline-oncall-agent

An AI agent that finds out why a data pipeline failed. It reads the runs, logs, lineage and check results, then names a probable cause with the evidence for each claim, the affected tables and the next step. It may also answer "unknown".

The pipelines are those of BioGuardia, a synthetic environmental agency on the [Open Data Platform](https://github.com/FilipeOliveira94/open-data-platform). Its simulator plants known defects, and other failures are injected, so the agent's accuracy can be measured.

**Status:** the agent runs on recorded incidents, and there is no accuracy to report yet. The plan is in [ROADMAP.md](ROADMAP.md) and the brief in [docs/CONTEXT.md](docs/CONTEXT.md).

## Use

No incident is recorded in this repo yet. The first command writes a made-up one to try the agent on:

```sh
uv run python tests/agent_fixture.py /tmp/made-up
uv run pipeline-oncall diagnose INC-0001 "Why did the Gold build fail?" --repo /tmp/made-up
uv run pipeline-oncall show diagnoses/<name>.json
```

`diagnose` reads `incidents/<id>/evidence/`, asks a model, and prints the cause, the evidence with links, the affected tables, the confidence and the next step from the platform's runbook, which it never runs. It needs an API key (below), saves the diagnosis in `diagnoses/` and says what it cost. `--model`, `--effort` and `--repo <folder with incidents/>` change the defaults.

`show` prints a saved diagnosis, or a transcript of an evaluation run, without a key.

## Development

With [uv](https://docs.astral.sh/uv/) installed:

```sh
uv sync
uv run pytest
```

### Model API spending

v0.1 may spend at most $60 on the model API: $5 on dry runs, $35 on development and $20 on the final run. Before each request the client reserves the most it could cost, and does not send one that could pass the limit. This prints what each stage has spent and what is left:

```sh
uv run pipeline-oncall spending
```

- **Key:** paid runs read it from `PIPELINE_ONCALL_API_KEY` and from nowhere else. `diagnose` spends from the $5 for dry runs.
- **Record:** `~/.local/share/pipeline-oncall-agent/spending.jsonl`, shared by all checkouts. Deleting it would reset the count.
- **Limits:** in `src/pipeline_oncall_agent/model/limits.py`. No option or environment variable changes them.

## Repository settings

Merged branches are deleted automatically:

```sh
gh api -X PATCH repos/FilipeOliveira94/pipeline-oncall-agent -F delete_branch_on_merge=true
```

## License

Apache-2.0
