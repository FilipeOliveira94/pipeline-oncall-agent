# Incident format

The files of one recorded incident, the form the agent answers with, and the files of the answer key. The fields are defined in code, and this page says what the code cannot: where they come from and what may still change.

| What | Code |
| --- | --- |
| Evidence and its loader | [`evidence.py`](../src/pipeline_oncall_agent/evidence.py) |
| Answer form | [`answer.py`](../src/pipeline_oncall_agent/answer.py) |
| The 13 causes, with definitions, examples and tie-breaks | [`causes.py`](../src/pipeline_oncall_agent/causes.py) |
| Answer key and its loader | [`expected.py`](../evals/expected.py) |
| Changes to an answer, and the set that a run is scored with | [`incident_set.py`](../evals/incident_set.py) |
| Catalogue entry, before anything is recorded | [`catalogue.py`](../evals/catalogue.py) |
| The settings of each failure | [`settings.py`](../evals/settings.py) |
| Kept-aside split: draw, check, correct | [`split.py`](../evals/split.py) |
| The recorder: evidence, answer key, checks, saving | [`recorder/`](../evals/recorder/) |

## Files

```text
incidents/INC-3fa2/evidence/            what the agent may read
  incident.json                         id, format version, moment of the recording, platform version, absent tables
  airflow_runs.jsonl                    one line per run
  airflow_tasks.jsonl                   one line per task attempt
  logs.jsonl                            one line per log file: its task attempt or service, total lines
  logs/<name>.log                       the log text, line by line, with values taken out (see Rules)
  step_runs.jsonl  dataset_runs.jsonl  extract_coverage.jsonl
  telemetry_landing.jsonl  telemetry_offsets.jsonl
  manifest_nodes.jsonl  lineage.jsonl  finding_counts.jsonl
evals/answers/INC-3fa2/expected.json    cause, object at fault, affected tables
evals/answers/INC-3fa2/supporting.json  the facts that prove it, each with its evidence ids
evals/answers/INC-3fa2/about.json       question, origin and measured difficulty
evals/answers/INC-3fa2/changes.json     why an answer changed, only when one did
```

Two examples are in [`tests/fixtures/`](../tests/fixtures/README.md).

## Rules

- The incident id says nothing about the incident, and is the name of the folder.
- An evidence id is the file and the line: `step_runs:3`, `logs/dbt_build-1:4`. Live mode uses the same `<source>:<key>` shape.
- An empty file means that there was nothing. A missing file is an error, and so is an unknown file or field. A link is refused.
- `tables_absent` in `incident.json` names the tables of the run log and of the findings that the platform did not have. Without it, a table that was never built would look like one with nothing in it.
- A service start can have several log files, such as one per hour. They stand in `logs.jsonl` in the order of time, and are read as one log.
- An error names the file, line and field, never the value, which can be a row value. An unknown name is shown only when it looks like a field or file name.
- Any id of a fact in `supporting.json` proves that fact. So an answer that cites the log and one that cites the run record both count. This gives more generous numbers than a flat list of ids, and the report says so.
- Texts and log lines have markers such as `[removed:cpf]` where a personal, secret or row value stood. A text of a record, such as an error message, is only `[a text of 100,001 characters is not shown]`, with its own length, when it has over 100,000 characters, before or after the markers. A log line says `[a line of 100,001 characters is not shown]` in the same way, or `[a line of more than 1,048,576 characters is not shown]` when it was not even read. What the rules do not catch, and the condition that all data is synthetic, is in [`epics/diagnosis.md`](epics/diagnosis.md#what-the-redaction-does-not-catch).
- `about.json` is part of the answer key, because the origin and the difficulty help to guess the answer. The recorder (POA-14) writes it beside `expected.json`: for a kept-aside incident in the private folder, until the final run. The question and the origin are the ones of the catalogue entry. A pilot has no entry, so for a pilot this file is the only place that has them.
- `changes.json` has the date, the reason and the changed fields as they were, for each change to a question, an answer or a fact. The evaluation report stops when an answer is not the one that an earlier run had and this file does not say why. For a kept-aside incident it stays in the private folder until the final run. No hash of a single answer is published without a salt: with 13 causes it could be guessed.

## Recording

[`evals/recorder/`](../evals/recorder/) reads the evidence through the live collectors, makes the answer key from the entry and saves both only when two checks pass. The part that prepares a stack and makes the failure is not there yet (POA-14).

- **Every run, attempt and log is in the recording.** When a collector leaves something out, for example an id that may not be shown or an object that the gate refused, nothing is saved. A finding whose text is not a plain code stops it too.
- **A log file has the name of its task or service and a number,** `dbt_build-2.log`, never anything from the data.
- **A log line keeps its time** as a short Airflow record: `{"timestamp": "2026-12-20T05:41:02Z", "event": "dbt build started"}`. A line without a time is plain text.
- **Every lineage event of the stack is in `lineage.jsonl`,** in the order of the attempts, without the `START` of a dataset: the platform writes it together with the end, so it says nothing more. A full transform run adds about 160 lines. An input or output whose name has an unknown form stops the recording.
- **It is saved whole or not at all.** The files are built in `.recording/` and moved at the end: the old answers go first and the new ones come last, because the runner takes an incident as recorded when its answers are there. When a recording was stopped between the two, the next one first puts the older one back, so its `changes.json` is never lost.
- **A kept-aside recording goes to `recordings/<id>/` in the private folder.** The ids in `evals/kept_aside.json` decide that, not whoever starts the command.

The checks read every text that the recorder writes. An older `changes.json` is kept as it is.

| Check | Looks for |
| --- | --- |
| 1, values | Text that the redaction would still change. The stack's real passwords, also old ones, as they are, in an address, in base64 and inside JSON. Row values of that stack: every personal column, every business key, and every other column with more than 50 different values |
| 2, answer key | The names that the simulator gives its defects, `odp-evaluation` and `planted.json`. The telling words of the [settings contract](#the-settings-of-each-failure). Every sentence in the code of `evals/produce/`, such as an error text, read from that code. Parts of the commands and statements that the scripts send |

**Check 1 does not compare** values under 6 characters, dates, whole numbers that are neither personal nor a key, and any column with 50 or fewer different values that is neither personal nor a key (Filipe, 2027-01-01). They would match ordinary log lines. Only the redaction looks for these. A number counts only when it stands alone: inside a longer number it is not found, so a phone number logged with a country code directly before it, or an id with leading zeros, passes.

A failed check names a place and a kind for a public id, `INC-3fa2: check 1 failed: logs/land_drop-1:45: a password of the stack`, never the value. For a kept-aside id it is `INC-3fa2: check 1 failed` and nothing else.

`uv run python -m evals.recorder questions` needs no stack. It says for each public id whether its question can be asked as it is written, and gives one yes or no for the kept-aside half. A question or a fact fails when the redaction changes it or when it has a telling word. It also fails when its entry may have to move to the day of the recording and it has a date in words or in another usual form than `2026-12-19`, which a script cannot replace. That can happen to a failure in the stream, which runs on the real clock, and to an open check that holds back another source. No agent runs it on the real folder unless Filipe or the coordinator asks.

## The object at fault

| Problem | Object | Written as |
| --- | --- | --- |
| Files, contracts, records, transformations | The table. For a file, the Bronze one; otherwise the first table where the problem shows | `<schema>.<table>`, as in Trino |
| A check that is still open | The table whose check is open, not the one held back | `<schema>.<table>` |
| An outage, a refused login, the stream | The service | Its name in the platform's Compose file |
| A late drop, no memory or disk | The task; the service when no task is involved | `<dag_id>.<task_id>` |

The answer form refuses an object of a kind that the cause does not have, and a service that is not in the Compose file (`SERVICES` in `answer.py`). The answer then goes back, so a mistake of shape is not scored as a wrong object. A null object is accepted and scores as the cause alone.

## The catalogue

`evals/incidents/<id>.json` fixes an incident before it is recorded: the question, the right answer, what proves it and the settings that repeat it. The recorder (POA-14) turns its rules into the answer key, because nobody may open the kept-aside entries.

| Rule in the entry | What the recorder does with it |
| --- | --- |
| `facts` | Each search is a record search (an evidence file and field values) or a log search (a task or service and a regular expression). Every line that a search finds is an id of that fact |
| `names_cause`, `failing_task` | An incident is `direct` when an id of a fact that names the cause is within the last 200 lines of the failing task's log. Otherwise, or when no task failed, it is `indirect`. `expected_difficulty` is only the estimate from reading the platform's code |
| `affected_from` | The start of the list of affected tables, in any layer: see [Affected tables](#affected-tables) |
| `needs` | The Open Data Platform issues that have to be done before the recording |
| `settings` | The simulator seed, the date of the export (for the stream, the day of the incident) and the parameters of the fault |

### Affected tables

An affected table is every table that the failure left with missing, wrong or old data, in any layer, the one at fault included. A healthy run has none. The recorder makes the list in this order:

| Step | Rule |
| --- | --- |
| 1. Start | The tables that `affected_from` names, without those that the stopped export would not have changed |
| 2. Add Gold | Every Gold table downstream of them in the recorded dbt manifest |
| 3. Take out what is good | Only when the failing task is in `transform_lakehouse`: each Bronze or Silver table that a run of that DAG wrote after the stopped export of its source landed. It can be the failing run, an earlier one or a later one, because an open check fails again in each new run |
| 4. Put back the table at fault | When the object at fault is a table |
| 5. Only what can be found | A table counts only when the recorded manifest names it, the one at fault too. Models that start with `int_` never become a table and do not count. The platform's own bookkeeping does not count either: `silver_audit`, `gold_audit` and `gold_staging` |

- **The stopped export** is the one that the failure kept from reaching Gold, which may not be the one of `settings.export_date`. For an open check, it is the load that opened the check. For another source that the check holds back, it is that source's own waiting export. The stream has no exports, so step 1 leaves out no telemetry table.
- **An export would not have changed** two kinds of batch tables. The first is a table that is not due that day: `canopy_surveys` comes only on the 1st of a month. A file that was due and is missing does not count as this. The second is a Silver snapshot table when an export of a later day is already loaded, as with a corrected export of an earlier day. Silver never replaces a snapshot with an older one. These are the Silver tables `reserves`, `zones`, `staff`, `devices`, `species` and `citizen_reporters`, and the history table `devices_scd2`. In Bronze they stay on the list, because Bronze keeps every export.
- **A refused correction counts as a whole.** The other tables of that export are on the list even when the correction repeats their values, because their rows still come from the version that it replaces.
- **A run wrote a batch table** when `dataset_runs` has a `ran` row with its label. The Airflow run of the landing shows when the export landed. `devices_scd2` has no row of its own. It is good when such a run wrote Silver `devices`, and that run or a later one has a `silver-scd2` step that is `ran` in `step_runs`. The step alone proves nothing: it also says `ran` when it wrote nothing and a check was open.
- **No failing task, or one in another DAG:** step 3 takes nothing out. The export was refused or never landed, or the stream stopped, so later runs did not load the missing data. Or the fault is in a Gold table, and the list has only Gold tables. Telemetry writes no `dataset_runs`, and its failures are in other DAGs.

An outage or an open check affects what the run would have built from there on. Step 1 still leaves out the tables that the export would not have changed:

| Where it stops | On the list | Not on the list |
| --- | --- | --- |
| The landing | Bronze, Silver and Gold of that source | - |
| The stream | Telemetry in Bronze and Silver, and the Gold tables that read it | - |
| In the middle of the Bronze or Silver step | The tables not yet written, and Gold | Bronze and Silver tables written before that |
| At the Gold build | Gold | Bronze and Silver, which were already good |
| At an open Bronze check | The table with the open check, Silver and Gold | The other Bronze tables |
| At an open Silver check | The table with the open check, and Gold | Bronze and the other Silver tables |

The agent can find every table on the list. The manifest names them and links Silver to Gold. It has no link from Bronze to Silver, because Spark does that step, but a Silver table has the name of its Bronze table, sometimes with an ending (`readings`, `readings_device_hour`). The evidence does not say which tables are monthly or snapshots, so an answer may name a few tables too many. Five tables that a failure can leave old are not in the manifest, so they never count: four of the five `_scd2` tables and `silver.bioguardia_telemetry__alerts_quarantine`.

### The 24 scenarios

Two of each kind of failure and four healthy runs. A draw put one of each pair and two healthy runs aside, with 4 of what were then 7 hard failures among them. "Hard" means that we expect `indirect`.

| Scenario | What happens | Cause | Expected |
| --- | --- | --- | --- |
| 1 | A truncated file | `file_corrupt` | easy |
| 2 | A file that the manifest lists is not delivered | `file_missing` | easy |
| 3 | The operations drop is 12 hours overdue | `drop_not_delivered` | easy |
| 4 | The finance drop is overdue and the operations one landed | `drop_not_delivered` | easy |
| 5 | The corrected export of an earlier day has an undeclared column | `contract_mismatch` | hard |
| 6 | A contract type changes and the tables are not rebuilt | `contract_mismatch` | easy |
| 7 | The corrected export of an earlier day has fewer records than declared | `invalid_records` | hard |
| 8 | A table that others refer to arrives without ids | `invalid_records` | easy |
| 9 | MinIO is down during the landing | `service_unavailable` | easy |
| 10 | Kafka is down while the stream runs | `service_unavailable` | hard |
| 11 | The stream service runs out of memory | `resource_exhausted` | retired |
| 12 | The work volume is full | `resource_exhausted` | retired |
| 13 | PostgreSQL refuses the stream service's login after a rotation | `credential_rejected` | hard |
| 14 | The Trino password was rotated | `credential_rejected` | easy |
| 15 | A logic change drops rows from a Gold mart and no test notices | `transform_defect` | hard |
| 16 | A logic change that a dbt test catches | `transform_defect` | easy |
| 17 | A failed Bronze check holds Silver | `blocked_by_open_check` | easy |
| 18 | One failed Silver check holds all of Gold | `blocked_by_open_check` | easy |
| 19 | The stream consumer is stopped | `stream_stopped` | easy |
| 20 | The consumer was down for longer than Kafka keeps events | `stream_data_expired` | hard |
| 21 to 24 | A normal day; version 2 replaces version 1; `devices` schema 2; records quarantined as the contract says | `healthy` | - |

Scenarios 11 and 12 are retired (Filipe, 2026-12-28): they are never made, recorded or run. Their entries stay, so the hashes and the draw can still be checked. The reason is in the [decisions](epics/evals.md#decisions).

### The settings of each failure

What `settings.parameters` holds. The contract is code, in [`settings.py`](../evals/settings.py), and covers all 20 failures in the same way. It was written from the public entries, the list above and the platform's code, so it says nothing about the kept-aside half. The entry of a failure has every setting of its scenario and no other, and an `export_date`. Healthy runs are not in the contract, because nothing is done to them.

| Scenario | Settings |
| --- | --- |
| 1, 2, 8 | `table` |
| 3, 4 | `source`, `hours_past_the_deadline` |
| 5 | `corrected_date`, `table`, `extra_column` |
| 6 | `table`, `column`, `new_type`, `schema`, `model`, and `model_column` when the mart has another name for the column |
| 7 | `corrected_date`, `table`, `records_missing` |
| 9 | `source` |
| 10, 13 | `hours_down` |
| 11 | `hours_down`, `heap_mb` |
| 12 | `task`, `full` |
| 14 | `rotated_after_task` |
| 15, 16 | `schema`, `model`, `source_table`, `change`, `good_builds_before` |
| 17 | `layer`, `table`, `rows_removed`, and optionally `other_source`, `other_mart` |
| 18 | `layer`, `table`, `rows_repeated`, and optionally `other_source`, `other_mart` |
| 19 | `stopped_hours`, `signal` |
| 20 | `stopped_hours`, `retention_hours` |

| Setting | Form |
| --- | --- |
| `table`, `source_table` | A table of a BioGuardia source, without schema or source: `planting_lots`. In scenario 8, `species` or `zones`, the two that other tables refer to |
| `column`, `model_column`, `extra_column` | A column name. `extra_column` is the one that no contract declares |
| `source` | The source whose drop or landing it is: `bioguardia_ops` or `bioguardia_finance` |
| `corrected_date` | The day that version 2 corrects, 1 to 7 days before `export_date`: `2026-12-14` |
| `records_missing`, `rows_removed`, `rows_repeated` | A number, at least 1. `records_missing` is how many fewer records the file has than the manifest declares |
| `hours_past_the_deadline`, `hours_down`, `stopped_hours`, `retention_hours` | Whole hours, 1 to 336. `hours_down` is how long the service at fault stays down or refused. `retention_hours` is how long Kafka keeps events, and less than `stopped_hours` |
| `heap_mb` | The memory that the stream's Java process gets, 64 to 2048 |
| `new_type` | A type of the platform's contracts: `string`, `integer`. For a decimal, with precision and scale: `decimal(12,2)` |
| `schema`, `model` | A Gold schema and a dbt model in it |
| `change` | `<old text> => <new text>`, with one ` => `. The old text is in the model's SQL exactly once |
| `good_builds_before` | How many good Gold builds come before the change, at least 1 |
| `task`, `rotated_after_task` | `<dag_id>.<task_id>` |
| `full` | `work volume` |
| `layer` | `bronze` in scenario 17, `silver` in 18 |
| `other_source`, `other_mart` | Another source, and a mart of it (`<schema>.<table>`), that the open check holds back too. Both or neither |
| `signal` | `SIGTERM` or `SIGKILL` |

A setting can end up in a file, a table or a log, so none may have a word that tells what was done, such as "injected".

`uv run python -m evals.produce ready` checks the names and forms, without a stack. Where the `check` of a scenario compares `failing_task` (6, 9, 10 and 13 to 20), it also wants the value that `check` accepts: that task or none. Otherwise a stream failure would be refused only after its hours. It does not check that a table, column, model or old text exists in the platform. It answers for each public id, and with one yes or no for the whole kept-aside half. After a "no", the thread that wrote the entries corrects them. Nobody changes the contract or the check to find out which entry it is.

### Making a failure

The scripts in [`evals/produce/`](../evals/produce/) repeat a failure on a throwaway stack of the platform. They have the file and delivery failures (scenarios 1 to 5, 7 and 8), the ones of the batch steps (6, 9 and 14 to 18) and the ones of the stream (10, 13, 19 and 20). A healthy run (21 to 24) has a script that changes nothing.

| Command (`uv run python -m evals.produce …`) | Does |
| --- | --- |
| `up [--commit <commit>]` | Starts a fresh stack on a commit of the platform (default `origin/main`). Refuses while another stack of the platform runs |
| `start <id>` | Makes the failure and checks that it took effect. For a defect that the simulator planted, it changes nothing and only checks. If it stops halfway, it undoes itself |
| `check <id>` | Says whether the failure is in place, and no other problem in the same drops. In the batch steps and the stream, also whether the run ended the way the entry says |
| `undo <id>` | Puts back what `start` changed and compares the hashes |
| `down` | Removes the stack and its data |

- **Only the throwaway stack.** Its Compose project is always `odp-lab`. Before each action, the scripts look at the project, the label and the volumes of the container, and refuse anything that is not theirs.
- **Neutral traces.** Names, columns, manifests and commands say nothing about a failure that was made. `start` refuses a change with a telling word.
- **One failure at a time.** The originals are saved outside the repo before the first change, so a killed `start` can be undone too.
- **The export service must not run** (`bioguardia-ops-export` with `serve`). It would publish again a drop that has no `_SUCCESS`. The recorder publishes the days that it needs.
- **A kept-aside id prints only** the id and `ok`, `failed` or `retired`. The reason, the note and the saved originals go to the private folder. When that folder is missing, the id is refused and the answer says so. "The kept-aside half on a stack" below says how to keep the answers from telling more.

**In the batch steps.** Most of these failures happen between two tasks of one run. `start` holds the run there: it pauses the DAG while the task before the failure runs, waits for that task to end, makes the change and lets the run go on. The states of the run and its tasks do not show the hold, but the times do, a little: in the live run, the next task was queued 2 to 5 seconds after the held one, against 1 second or less where nothing was held. For scenario 9, that is without the minute that the test itself waits.

| Scenario | Before `start` | Held after | What `start` changes | What `check` wants from the run |
| --- | --- | --- | --- | --- |
| 6 | A refresh of the day waits | `silver_checks` | The type in the contract and in the mart's type test, in the stack's own copy of the platform | `dbt_build` fails, and only in the type test of that mart |
| 9 | The day is in the landing bucket, and its ingestion waits | `wait_for_drop` | MinIO stops, after the log of that task is saved | `land_drop` fails in all 3 tries, with MinIO down all the time |
| 14 | A refresh of the day waits | `silver_checks` or `stage_quarantine` | Trino's server gets a new password. Its clients keep the old one | `dbt_build` fails, refused by Trino |
| 15 | At least `good_builds_before` good builds of the mart, and no unfinished refresh | Not held | The mart's SQL | The next refresh succeeds, and the mart has fewer rows than the old SQL gives |
| 16 | The same | Not held | The mart's SQL | The next refresh fails, only in dbt tests that read the mart |
| 17 | A refresh of the day waits | `bronze` | The last rows of the day's newest export go from the Bronze table | `bronze_checks` fails, for that table alone |
| 18 | A refresh of the day waits | `silver_scd2` | The first rows of the day's newest export are twice in the Silver table | `silver_checks` fails, for that table alone |

- **The run comes first.** Where a run waits, the DAG has to be paused with that one run queued and no other unfinished run: `airflow dags trigger transform_lakehouse`, or `airflow backfill create` with one day for an ingestion. In 15 and 16, whoever records starts the refresh after `start`. In 15, `check` refuses once the weekly `reconcile_gold` has run, because it would show the change.
- **A DAG is resumed as draining.** Airflow then ends the runs that it has, makes no new one and pauses the DAG again. A plain resume would make an ingestion catch up on every day.
- **`undo` puts the change back, not what the run did.** It starts MinIO, gives the clients the new password, rolls the table back to its snapshot or restores the files. A DAG that `start` held stays paused. After 15, the mart keeps what the changed SQL built until a refresh that has new data for it, so do not record another incident of that mart before one.
- **Two refusals need a new stack** (`down`, then `up`). In 17 and 18, `undo` does not roll back a table that somebody wrote after the change. It also refuses when a killed `start` had sent its statement and the table does not show it yet, because it could still arrive.
- **Scenario 6 cannot use `species.species_id` or `zones.zone_id`.** Other contracts refer to these two, and the platform does not load a contract that refers to a field of another type.
- **The scripts do not use `source_table`, `other_source` and `other_mart`.** Whoever records (POA-14) uses them to prepare the data around the failure.
- **A log that the stack could not save.** While MinIO is down, the logs of the failed task are only in the scheduler's container.

**In the stream.** These failures last for the entry's hours, in real time. `start` returns when they have passed.

| Scenario | What `start` changes | What `check` wants, beside the failed hourly check | What `undo` does |
| --- | --- | --- | --- |
| 10 | Kafka stops | Kafka is down since then, and the stream fails with `kafka_unavailable` | Starts Kafka |
| 13 | PostgreSQL gets a new password. Airflow and Trino are created again with it. The stream keeps the old one, and its open sessions are closed | Airflow and Trino log in, the stream has no session and fails with `postgres_login` | Creates the stream again with the new password |
| 19 | The stream is stopped with the signal of the entry | It is down since then, with the exit code of that signal | Starts the stream |
| 20 | The topics get the entry's retention, in segments of a sixth of an hour. The stream is stopped for the entry's hours and started again | In at least one partition, the first event that Kafka has is past the next one that the stream needs, and the stream fails with `kafka_data_loss` | The steps of the platform's runbook: stop, the old retention, `drain --allow-data-loss`, start |

- **The hourly check.** In all four, `check` wants that the newest run of `telemetry_bronze_hourly` started after the failure, failed once with `stream_stale` and stored its offsets, which proves that it logged in. It also wants that no other service was stopped or created again. In 10, 13 and 20, the stream and the producer may have started again by themselves.
- **Before `start`:** the stream is up (`Stack.start_stream`, with the seed of the incident), it has read in the last 5 minutes, the newest hourly check succeeded and no run of any DAG is unfinished. `telemetry_bronze_hourly` is resumed. It has no catch-up and one active run, so a resume starts one run, for the last full hour. Each good hourly check also starts `telemetry_silver_hourly` and then `watershed_gold_hourly`, if those are resumed.
- **The time it takes:** the entry's hours and about 1.5 to 2 hours more. `start` first waits for minute 5 to 40 of the hour, so that an outage of one hour has an hourly check in it. If the stream does not show the expected error within 10 minutes, `start` undoes itself. In 20 that error comes only after the hours. The PC must not sleep: a gap of more than 10 minutes ends the `start`.
- **The day.** The producer and the hourly check use the real clock, so these failures happen on the day they are made. The scripts do not compare it with the entry's `export_date`. For a public incident, whoever records sets the day first, with `evals.split amend`. For the kept-aside half see below.
- **The retention of 20 is a setting of the stack, and no evidence file shows it.** For a public incident, `start` prints it as read from Kafka: `<id>: ok, Kafka keeps events for 24 hours in segments of 10 minutes`. Whoever records writes it in the entry.
- **After 20, Bronze has a gap** where the lost events were, also after `undo`. Do not record another incident of the stream's tables on that stack.
- **`undo` ends when the stream has read again**, which can take up to 30 minutes after a long outage.
- **A stream that fails again and again writes a lot.** With Kafka down for 20 minutes, the stream's log and the one of the hourly check had 21 million characters together. An outage of hours has many times that.

**The kept-aside half on a stack.** The commands print only the id, but other things could tell what an incident is:

- **The whole stack is ready before every kept-aside id**, with the stream and a good hourly check. On half a stack some kinds answer `failed` and others `ok`.
- **The recorder (POA-14) runs this half in one go** and shows the results at the end, without times. A healthy run takes no time, a step minutes and the stream hours.
- **The recorder sets the day of an entry by itself, in that run, and shows nothing about it.** Nobody amends the day of a kept-aside entry by hand: if only some got a new day, that would tell which ones are of the stream.
- **Nobody looks into the stack during a kept-aside failure.** The containers, tables and files show what was done.

### The kept-aside half

`evals/kept_aside.json` has 12 ids, each with the SHA-256 of a salt followed by the entry's file. The entries, the 24 prepared scenarios, the script that prepared them, the random seeds and the salt are only in the private folder. It is all published with the final run, so anyone can repeat the draw.

| Command | Does |
| --- | --- |
| `uv run python -m evals.split check` | Says whether the hidden files are the committed ones and follow the rules of the split. Shows an id at most |
| `uv run python -m evals.split amend --scenario <N> --set <file> --reason "<text>"` | Corrects an entry in either half, without showing it. Every hash changes, so the new ones do not show which entry did. The old files stay in the private folder, and the old hashes in `kept_aside.json` |
| `uv run python -m evals.split rewrite --rules <file> --reason "<text>"` | Gives the settings of all failure entries the form of the contract, in both halves at once. It changes nothing else, and nothing at all when one entry does not fit. It says only that it worked or that it failed, never why |

- The rules file of `rewrite` says where each setting comes from. [`rules.py`](../evals/rules.py) has its form. The file is not public: it has names and values that settings could have had. The command puts a copy next to the old files.
- The reason of a correction is public. It must not name a scenario, a cause or an object.
- `--set` is a JSON file of field and new value, such as `{"facts.2": {...}, "settings.parameters.stopped_hours": 3}`. `{export_date}`, `{table}` or another parameter in a value stands for the entry's own. The id, scenario, kind and seed cannot be corrected.
- `draw` runs once. It refuses when a split exists.

If a correction is not merged, Filipe puts the old files back. `<n>` is the number of corrections in the `kept_aside.json` that is not merged. No agent runs this, because it names the private folder. No line shows an entry:

<!-- way back -->

```bash
cd ~/.local/share/pipeline-oncall-agent/heldout &&
test -f before-<n>/secret.json &&
refused=$(mktemp -d refused-XXXXXX) &&
mv incidents "$refused/" &&
mv before-<n>/incidents . &&
mv -f before-<n>/secret.json . &&
mv before-<n> "$refused/"
```

A run that fails puts everything back by itself. A run that is killed cannot, and `check` may not notice. After one, Filipe first restores `evals/incidents` and `evals/kept_aside.json` with git. Then, if there is a `before-<n>` with `<n>` one more than the corrections in `kept_aside.json`, he uses the commands above with that `<n>`. If they stop because it has no `secret.json`, no hidden file was changed, and he only moves that folder away.

## Settled and open fields

Checked on 2026-12-26 against the Open Data Platform: v0.4.0, the ODP-54 branch at `eef9e5e` and the issues of v0.5.0. The rows about logs were checked again on 2026-12-27, on `main` at `e8713e2`, with ODP-54 merged.

| Evidence | State | Detail |
| --- | --- | --- |
| Airflow runs and tasks | Settled | A run is `dag_id` and `run_id`, because run ids repeat between DAGs |
| `dataset_runs`, `extract_coverage`, `telemetry_landing`, `telemetry_offsets`, `step_runs` without the fields below | Settled | A `step_runs` row does not name its DAG or source |
| `manifest_nodes` | Settled | `manifest_nodes()` in [`gate.py`](../src/pipeline_oncall_agent/gate.py) takes these fields from the raw manifest and drops the rest |
| `finding_counts` | Settled | `check` is the finding table's `check_name`, or its `issue_class` where it has none. `table` is its `source_dataset`. Some tables have no date. Check and reason are plain codes, and the table is `<source>.<table>`, or exactly `bioguardia_telemetry` for a finding about the whole telemetry stream. Any other text could be a row value, so it is written as `not_a_code` and still counts |
| `run_label` | Settled | The Airflow run id, unchanged. Older rows have `_` for `:` and `+` |
| `error_type`, `error_message` | May change | ODP-219 uses more of the values. The schema checks the shape, not the list |
| The failure line | May change | Log text here; [`collectors/logs.py`](../src/pipeline_oncall_agent/collectors/logs.py) takes it apart. `event=step_failed …` is settled (ODP-54). `stage=failed error_type=<class> message=…` is what the landings and the coverage report still write, also for a corrected file that a landing turned down while it succeeded. Check after ODP-219: which lines keep the old form, the `run_id` of the stream service, and any new field |
| The stream service's log | May change | ODP-220: one file per hour, by service start. Check with the first recording: how the start and the hour are written in the key, and the time at the start of each line |
| `lineage` | Settled | ODP-57, checked on 2027-01-01 against `main` at `8191a09`. `lineage_event()` in [`gate.py`](../src/pipeline_oncall_agent/gate.py) takes our short form out of an OpenLineage event and drops the rest. An input or output is a landed file (`odp-landing/…`), a raw dataset with or without its delivery (`raw/<source>/<table>/dt=…/execution_id=…`, also `quarantine/`) or a table. Any other name could be a value, so it is written as `not_a_name` and still counts |
| Runbook ids | Settled | ODP-217. No evidence and no answer has one: code picks the runbook from the cause ([`next_step.py`](../src/pipeline_oncall_agent/diagnosis/next_step.py)) |

When one of them changes, validation fails and names the field. One PR then changes the schema, the fixtures and `format_version`. An incident of another version is refused. One exception: the form of `lineage` changed with POA-15 and the version stayed 1, because no incident had been recorded yet. The 22 incidents are recorded after the platform issues that they need, so none of them has to be converted.
