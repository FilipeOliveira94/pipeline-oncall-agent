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

## Repository settings

Merged branches are deleted automatically:

```sh
gh api -X PATCH repos/FilipeOliveira94/pipeline-oncall-agent -F delete_branch_on_merge=true
```

## License

Apache-2.0
