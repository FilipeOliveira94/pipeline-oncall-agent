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

With the plan of POA-10, of 2026-12-27:

- **A quoted text is taken out unless it is known to be a name,** such as a table, a type, a date or a path. Spark, Trino, dbt and PostgreSQL quote row values, so a list of bad words would keep falling behind. The price is that a harmless quoted word is sometimes lost.
- **The marker says the kind and stands in place:** `[removed:cpf]`.
- **An id or a link is checked, never changed,** because a changed one leads nowhere. A record or log whose id holds a value is not shown, and the result says so.

## What the redaction does not catch

**Accepted by Filipe on 2026-12-27 only while all the data is synthetic.** Before a log with real personal data goes through the agent, these limits have to be decided again: the rules in `collectors/redact.py` are not enough on their own.

In each case the model, the trace and the recording get the value as it was, without a marker.

| Not caught | Example |
| --- | --- |
| A person's name without quotes, a known label or a row dump | `RuntimeException: <name>`, `operator <name> called` |
| A name written like an identifier | `'maria_souza'` |
| A login name after `user`, kept because a refused login needs it. The same for one quoted word after `table`, `column`, `host` and the like | `authentication failed for user "odp"` |
| A password in other words | `used hunter2 to log in` |
| One coordinate without a label, or a pair with 1 or 2 decimals | `-23.55, -46.63` |
| A landline of 10 digits without a separator, which looks like a Unix time | `9932345678` |
| An unquoted row value in a text that no rule knows | `[1,<name>,x]` |
| The rest of a quoted value after a line break in a plain-text log | the second line of a note |

The review of the finished code found these as well. They are not in the list that Filipe accepted with the plan, so accepting or refusing them is a decision on the PR:

| Not caught | Why |
| --- | --- |
| A date on its own, so also a birth date without a label (`born 1987-05-23`) | Most dates in a log are partitions and run dates, which a diagnosis needs |
| A name in a file name or path (`/data/maria_souza.csv`), or alone in a `message`, `error` or `detail` field (`{"error": "Maria Souza"}`) | A path names the table, and such a field holds the error itself |
| A quoted value with a word stuck to its front (`got'Maria Souza'`) | It looks like an apostrophe |
| A landline without its area code (`3234-5678`) or without brackets (`99 3234 5678`, `99-3234-5678`), and a mobile number in an odd grouping (`91234 5678`) | It looks like a range or two counts |
| A CNPJ of 14 digits without punctuation, unless `cnpj=` or `cnpj:` stands before it | It looks like a date and time |
| A label in another spelling (`fullName=Maria Souza`, `<full_name>`, `full_name%3D`) | The platform writes its column names as they are |
| A name after a column name with only a space or a word between them (`full_name Maria Souza`, `offender_name is Maria Souza`) | Most words after a column name in an error are not values, as in `full_name cannot be resolved` |
| A business key in lower case or without its hyphen (`stf-0000123`, `STF_0000123`) | File names, run ids and Spark's error codes look the same |
| A coordinate in degrees and minutes | The platform does not write any |
| A CPF with only spaces and no `cpf` before it (`111 444 777 35`) | It looks like a row of counts |
| A CPF or mobile number of 11 digits beside a word such as `bytes` or `rows` (`line 11144477735`) | It looks like a count |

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
