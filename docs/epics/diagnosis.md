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

With the plan of POA-7, also of 2026-12-26:

- **One spending record for all worktrees,** `~/.local/share/pipeline-oncall-agent/spending.jsonl`. In the repo, each worktree would count only its own runs. It is not in git, so a wiped disk loses it; the Console limit of the key's workspace, set in POA-11, is the second stop.
- **A request with no known outcome counts at the most it could cost.** Anthropic does not bill a request it turns down, but does bill one that the client gave up on. So a stage can stop a little early, and never late.

With the plan of POA-9, of 2026-12-27:

- **One class hands out all evidence,** `Collectors` in `collectors/base.py`. The backends only yield raw records and lines. It cleans, then searches and cuts, so a cut cannot leave half of a value that the redaction (POA-10) would have recognised. The recorder gets its uncut records and lines from it too.
- **The first error of a log is found by its text.** Airflow marks everything on stderr as an error, and Spark writes its normal output there. The rule can pick a harmless line or miss an odd one, so the end of the log and the failure lines are always beside it.
- **POA-9 is two PRs:** the interface, the log reader and recordings first; then the gate's new names and the live side, with `boto3` as a new dependency for MinIO.
- **"Not there" and "cannot be read" are different answers.** A run or log that the platform does not have is `missing` in the result. A refused login, a server that is down or an answer cut short raises `SourceError`, so an outage of the platform's API never looks like a run without logs.
- **A live id names the thing, not its place in a list:** `airflow_tasks:<dag>/<run>/<task>/<try>`, `logs:<service>/<start>/<hour>:<line>`. The ids of a stream's log stay the same when its oldest hours are deleted.
- **Both backends give the same fields.** A start of a service is only its source, without the line count that a recording has, because counting live would mean reading every file.
- **The live side is tested against stand-ins** (`tests/platform_standin.py`), filled from the recorded incidents, so both backends have to give the same content. POA-14 has the checks for the real stack.

With the plan of POA-12, of 2026-12-27:

- **POA-12 is two PRs:** the methods and the recorded side first; then the live side, with `psycopg[binary]` as a new dependency for PostgreSQL. Trino gets a small client of our own over `httpx2`, because it only has to run eight fixed statements.
- **A gap has the id of the row before it.** A missing date or hour has no record of its own, and a claim needs an id to cite.
- **A missing date is not called late.** When a landing is due is not in the run log, so the result says that the window ended and did not land.
- **A question that makes no sense is an error before any source is asked,** with the allowed values, so a recording and the live platform refuse the same ones.
- **A check, reason or table of a finding is a plain code or `not_a_code`.** The platform copies some reasons from files, so they are free text. A single lower-case word still passes: a closed list would break when the platform adds a reason.
- **An SQL statement in an error is cut out,** with the rest of that text, because nothing says where a statement ends.

## Reports

None yet.

## User feedback

None yet.

## Contributing factors

- The platform's log format changed with ODP-54 and changes again with ODP-219 and ODP-220. Its lineage arrives with ODP-57. The runbooks are ODP-217 and the read-only accounts ODP-218.

## Limitations

- A failure that leaves no trace in the allowed sources can only get `unknown`.
- The platform stops at the first broken file of a drop, so a second one appears in no evidence.

## Risks

- Text in a log steers the model or leaks personal data: `personal-data`.
- The API key or a platform password in a log, trace or error: `secrets`.
