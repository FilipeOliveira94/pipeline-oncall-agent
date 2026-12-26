# pipeline-oncall-agent

An AI agent that finds out why a data pipeline failed. It reads the runs, logs, lineage and check results, then names a probable cause with the evidence for each claim, the affected tables and the next step. It may also answer "unknown".

The pipelines are those of BioGuardia, a synthetic environmental agency on the [Open Data Platform](https://github.com/FilipeOliveira94/open-data-platform). Its simulator plants known defects, and other failures are injected, so the agent's accuracy can be measured.

**Status:** just set up. There is no agent to run yet and no accuracy to report. The plan is in [ROADMAP.md](ROADMAP.md) and the brief in [docs/CONTEXT.md](docs/CONTEXT.md).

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

- **Key:** paid runs read it from `PIPELINE_ONCALL_API_KEY` and from nowhere else. No command makes a paid call yet.
- **Record:** `~/.local/share/pipeline-oncall-agent/spending.jsonl`, shared by all checkouts. Deleting it would reset the count.
- **Limits:** in `src/pipeline_oncall_agent/model/limits.py`. No option or environment variable changes them.

## Repository settings

Merged branches are deleted automatically:

```sh
gh api -X PATCH repos/FilipeOliveira94/pipeline-oncall-agent -F delete_branch_on_merge=true
```

## License

Apache-2.0
