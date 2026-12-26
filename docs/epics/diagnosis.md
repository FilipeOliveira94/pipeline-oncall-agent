# Diagnosis

Epic issue: [POA-1](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/1) · Slug: `diagnosis`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

The agent that reads the evidence of a pipeline failure and names its cause with citations.

## Decisions

All of 2026-12-26, approved by Filipe with the plan of the repository setup PR.

- **No agent framework.** The official Anthropic SDK and our own loop, about 100 lines, so that redaction, citation check, spending limit and recording sit at each step.
- **The answer is a form:** cause from a closed list, object at fault, evidence for each claim, affected tables, runbook section, confidence. Current Sonnet and Opus models refuse a forced tool call, so the prompt asks for the form and the loop checks it.
- **Collectors have two backends, recorded and live,** behind one interface. The same agent runs on both.
- **Evidence has a stable id and a link.** An invented id sends the form back, at most twice.
- **Logs are cut, not returned whole.** One Silver log of the platform is 12 MB (measured), about 3 million tokens (estimate), more than any model takes.
- **Findings are counts.** A business key is a row value, and no cause needs one.
- **Lineage has a fallback.** The dbt manifest covers Gold when OpenLineage has a gap.
- **No fallback to another model** when one refuses or fails, because the result would then not belong to one model.

## Reports

None yet.

## User feedback

None yet.

## Contributing factors

- The platform's log format changes with ODP-54 and its lineage arrives with ODP-57. The runbooks are ODP-217 and the read-only accounts ODP-218.

## Limitations

- A failure that leaves no trace in the allowed sources can only get `unknown`.
- The platform stops at the first broken file of a drop, so a second one appears in no evidence.

## Risks

- Text in a log steers the model or leaks personal data: `personal-data`.
- The API key or a platform password in a log, trace or error: `secrets`.
