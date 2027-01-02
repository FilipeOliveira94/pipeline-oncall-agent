# Evaluations

Epic issue: [POA-3](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/3) · Slug: `evals`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

The recorded incidents, answers and runs that measure the agent's accuracy.

## Decisions

All of 2026-12-26, approved by Filipe with the plan of the repository setup PR. The plan of POA-6 changed two of them, as marked.

- **Scoring by plain code, no model as judge.** The cause comes from a closed list, so a comparison settles it. A judge would need its own evaluation first.
- **24 incidents: two of each of ten failure kinds, and four healthy runs.** Half are for development and half are kept aside. Nothing is trained, so development needs one of each kind, and the half with the published number should not be the small one. Since POA-55, two are retired (below).
- **Some failures are `indirect`:** the last 200 lines of the failing task do not name the cause. The platform's rejection messages already name the broken file, so a benchmark made only of those would prove that the log is good, not the agent. The first target was 10 of the 20 failures. Since POA-6 we expected 7, and since POA-55 it is 6 of 18 (below). The report gives the number that the recordings measure.
- **Kept-aside incidents stay out of the repo until the final run.** The repo holds their ids and salted hashes. They run once. Their files are then committed, so CI can score the published number again. From then on the set is public, and a later version needs new incidents for a comparable number.
- **Their supporting evidence is found by a script.** The catalogue has a rule for each incident, and the recorder turns it into evidence ids, so no agent has to read the folder.
- **Recording waited for ODP-54 and ODP-57,** because both changed what a log and a lineage event look like. Both are merged. Since POA-6, the landing incidents also wait for ODP-219, and the stream ones for ODP-219 and ODP-220. Three pilot incidents, outside the 24, come first.
- **Recording uses its own Compose stack** on fresh volumes, scale 0.1, with seeds other than 7: the dates and tables that seed 7 breaks are in the platform's public docs. Never the history stack of `governed-metrics-mcp`.
- **Two baselines:** regex rules over the last 200 log lines, and the same model with those lines and no tools.
- **Three runs per incident in the final run.** The report shows each run, the mean and the worst, and writes "9 of 11", not only a percentage.
- **The harness starts from `governed-metrics-mcp`** (`evals/harness/`, commit `e1dbbde`), copied with the source noted. Two users with different answer forms do not justify a shared package yet.
- **$60 is a hard ceiling for v0.1, not a target:** $5 dry runs, $35 development, $20 final run. Spending is reported to Filipe after each stage, and raising any limit is Filipe's decision. Before tuning starts, its issue proposes the cheapest design that still answers the question.

With the plan of POA-4, also approved by Filipe on 2026-12-26 ([incident format](../incident-format.md)):

- **The object at fault is what has to be fixed:** the table for data problems (for an open check, the table whose check is open), the service for outages, refused logins and the stream, the task for a late drop and for a lack of memory or disk. A failed task is easy to read from the log, so accepting it for a data problem would raise the score.
- **One fact may have several accepted evidence ids,** such as the failure line in the log and its `step_runs` row. Recall counts facts and precision counts ids. This gives more generous numbers than a flat list, and the report says so.
- **The causes have tie-breaks,** because two can fit. They are in `causes.py` and go into the agent's prompt with the list.
- **The agent may guess when a line of the evidence points at a cause,** and then says `low` confidence. It answers `unknown` only when no line points at a cause, or when two causes fit equally well. Filipe decided this on 2026-12-27 (POA-39). Everything that is scored is asked for in [one text](../../src/pipeline_oncall_agent/diagnosis/instructions.py), and a test fails for a measure without its sentence.

With the plan of POA-6, also approved by Filipe on 2026-12-26 ([the 24 scenarios](../incident-format.md#the-catalogue)):

- **4 of the 12 kept-aside incidents are hard,** so the published number says something about more than easy logs. Reading the platform's code showed that most of the first 20 failures were easy, so six scenarios were replaced. This is a fact of the draw, from before POA-55 (below).
- **The draw is random within rules:** one of each pair of failures and two healthy runs per half, and exactly 4 of the 7 hard failures aside. Each half has its own simulator seed. The draw stays as it was after POA-55 (below).
- **An affected table is every table that the failure left with missing, wrong or old data,** in any layer, the one at fault included. For a healthy run there are none. Filipe decided this on 2026-12-27, in place of "Gold tables only", and approved [how the list is made](../incident-format.md#affected-tables) with the plan of POA-30. The platform's own bookkeeping tables never count. The report also shows the overlap on the Gold tables alone, beside the main score over all layers, because the Bronze and Silver tables can outnumber the Gold ones.
- **When a contract type changes and nothing is rebuilt, the object is the Gold mart whose type test fails.** It is the first table where the problem shows.
- **A rejected drop has the cause of its rejection, also when the landing succeeds.** The new tie-break in `causes.py` says so. Without it, "healthy" could be a right answer to a corrected export that never landed.

With the plan of POA-5, also approved by Filipe on 2026-12-26:

- **The gate names what is allowed and has no list of what is forbidden.** The names are in `gate.py`, and a source that does not exist yet (the lineage bucket; the Airflow API paths and the stream log came with POA-9) is refused until its collector adds it.
- **POA-9 and POA-15 may add names for sources that `AGENTS.md` already lists,** each with its place in the canary test. Both are Hi risk for that reason.
- **The agent may count the findings of all eight BioGuardia finding tables,** `fct_bioguardia_watershed_findings` included, whose name the grant pattern of ODP-218 misses.
- **The gate has no off switch in `src/`.** "Gate off" is a class in `tests/`, which shows that the canary test can fail.

With the plan of POA-13, approved by Filipe on 2026-12-27:

- **The settings of the 20 failures follow one public contract** ([names and forms](../incident-format.md#the-settings-of-each-failure), POA-36). The scripts have to follow entries that nobody may open. A list taken from the entries would have said something about the kept-aside half, so it goes the other way: the contract is written from the public entries, the list of scenarios and the platform's code, and the kept-aside entries are made to follow it. Whether they do is one yes or no for the whole half.
- **The fault injection is three PRs:** files and delivery (POA-13), the batch steps (POA-33) and the stream (POA-34). The scripts refused every kept-aside id until the 18 failures that are not retired existed, which is so since POA-34. With only some of them, a refusal of one id and not of another would have said which kind it is.
- **The scripts bring their own stack,** `odp-lab`, unpacked from a commit of the platform into a folder outside both repos. The name is fixed in the code and neutral, because container names reach Java's error texts.

With the plan of POA-33, approved by Filipe on 2026-12-28:

- **A failure between two tasks holds the run by pausing its DAG.** Airflow gives a paused DAG no new task and leaves no trace of it in the states, so there is no race with the scheduler and no change in the platform.
- **Scenario 6 changes the type in the middle of a run,** after Silver is written and checked. With a change before the run, Silver would be built with the new type. The mart's type test would then pass, or the run would fail in Silver, which is another failure.
- **The undo of 15 and 16 restores the SQL and does not build Gold again.** The recording is made before the undo. The mart is right again after the next refresh that has new data for it.

With the plan of POA-34, approved by Filipe on 2027-01-01:

- **A stream failure takes its real hours, and `start` waits for them.** A `start` that returned at once would need a third command in the middle of 20, and the recorder would have to know the hours of the entry.
- **A healthy run has a script that changes nothing.** Without one, a kept-aside healthy run would always print `failed`, which tells that it is healthy.
- **The recorder runs the kept-aside half in one go,** and shows the results at the end without times, because the time of a `start` tells the kind of failure.
- **The scripts do not compare the day of a stream failure with the entry.** Whoever records sets the day of a public entry first. For the kept-aside half the recorder does it by itself and shows nothing, because a correction by hand of only some entries would tell which ones they are.
- **The agent does not see the shortened retention of 20.** No evidence file has a place for it. The script reports it, and the entry and the published report say it.
- **All four ran on a real stack on 2027-01-01 and 02,** with made-up entries, an "hour" of 20 minutes and without the wait for minute 5 to 40. Both signals of 19 were tried. That run found that Compose refuses to create the stream again by itself, because Kafka is in another profile. The commands now name all profiles.

With the plan of POA-8, approved by Filipe on 2026-12-27:

- **"9 of 11" counts only answers with the right cause and object.** The right cause alone scores 0.5 and has a column of its own.
- **Confident and wrong is high confidence in a wrong cause or in a named object that is wrong,** because the on-call person would restart the wrong service. An answer that names no object is not counted.
- **A mistake of shape is not a wrong diagnosis.** In the first full run of `governed-metrics-mcp`, two of three "wrong" answers had the right values in another shape. Here the form goes back, and a conversation without a valid form is "no valid answer", apart from the wrong ones.
- **A run keeps its own copy of the answers and the prices.** Its score and cost stay the same when an answer, a recording or a price changes later.
- **The table overlap leaves out incidents with no affected table.** Two empty lists would count as a full overlap and raise the mean.
- **The overlap on the Gold tables alone is shown beside the one over all layers.** A missing operations drop puts about 45 Bronze and Silver tables on the list next to at most 31 Gold ones, which would hide how the Gold ones went. An incident with no expected Gold table has no value there. A table is Gold by its schema (`GOLD_SCHEMAS` in `incident_set.py`), and an expected table in a schema that is neither Bronze, Silver nor Gold is refused.
- **The issue was split in three:** the scorer (POA-8), the runner (POA-28) and the report (POA-29). POA-28 was split again: the answer instructions are POA-39.

With the plan of POA-28, approved by Filipe on 2026-12-27:

- **An arm gets the question, the gate of its incident and the way to the model, and nothing else.** The way to the model (`Draft` in `conversation.py`) holds the prompt and the tools that the run records, so no arm can send another prompt or leave out a request.
- **A run keeps its own total from the spending record.** The record is on one PC, and CI and the report cannot read it. What is known to be paid and what may have been paid (a timeout) stay apart.
- **Resume refuses any change to a committed file outside `evals/runs/` and `evals/reports/`,** docs included. That is stricter than needed, and simple. POA-29 added the second folder, because the report of one run stopped another from starting or going on.
- **A development run needs a recording for every entry** and leaves the pilots out, so a run on a part cannot pass for one on the whole set.
- **The `final` stage is refused until POA-22.** A run holds the right answers, so that issue first decides where the final one is made.

With the plan of POA-29, approved by Filipe on 2026-12-27:

- **Only counts of incidents get a 95% range.** The facts, ids and tables of one incident are not independent, so a range on their counts would promise too much.
- **Two arms differ only when a two-sided sign test over the incidents gives p < 0.05.** An arm is better on an incident when a larger share of its repetitions is right, so 3 of 3 beats 2 of 3. With 11 incidents this still needs at least 6 to 0.
- **A request with no known cost does not stop a report.** After a timeout nobody knows what was billed. The report lists such a request with the most it can have cost. The known cost has to match the spending record exactly.
- **The report prints no text of a model.** It shows the names of causes, objects and tables, and evidence ids, each only when it is on a list from the recorded evidence, and it links the transcript. A value quoted from a log cannot reach the published page through it.
- **The reason for a changed answer is read from the repo, not from the run.** A forgotten one can still be written after a run that cost money.

With the plan of POA-55, approved by Filipe on 2026-12-28:

- **Scenarios 11 and 12 are retired: never made, recorded or run.** Four attempts could not make the memory failure of 11 happen reliably on the real stack. The full disk of 12 was never tried. It goes because it is the pair of 11, and one of each pair is in each half. What remains is 22 incidents, 11 in each half: 18 failures of nine kinds, 6 of them expected to be hard, and four healthy runs.
- **This is a weakness of the benchmark, and every report says so.** It leaves out a kind of failure because it was hard to make, not because it is rare. No answer of a model played a part, because nothing was recorded yet. `resource_exhausted` stays in the agent's list of causes: it is a common real failure, and taking it out would fit the agent to the benchmark.
- **A public list of the two scenario numbers does it** (`RETIRED` in [`catalogue.py`](../../evals/catalogue.py)). The entries, the hashes, the draw and the settings contract stay as they were, so all of them can still be checked.
- **The retired kept-aside id may become public before the final run,** when a script first prints `<id>: retired` for it. Hiding it would take false output and a made-up hash. No run asks about that id, so knowing it helps no answer, and it says nothing about the other 11 except that none of them is one of these two scenarios.

With the plan of POA-14, approved by Filipe on 2027-01-01:

- **The recorder is three PRs:** the recording itself, tried on stand-ins; the pilots on a real stack; the kept-aside half. Each part can be checked alone.
- **Every incident gets a fresh stack with everything running,** the stream included. On a shared stack, the failed runs of one incident would be in the evidence of the next. With the stream in one half only, the halves would differ in more than their incidents.
- **Check 1 compares a recording with the stack's real passwords and rows,** not only with patterns, because the development recordings are public. [What it leaves to the redaction](../incident-format.md#recording) was accepted with the plan: comparing those values would stop nearly every recording.
- **For a kept-aside id more may be printed than the two checks:** "not made", "evidence not read" and the number of a fact that found nothing. Without them nobody knows where to look. "Not made" covers the stack and the failure together, because a failure that was not made says that the id is not a healthy run.
- **When nothing else helps, Filipe reads the reason in the private folder himself.** No agent does.
- **The kept-aside half is recorded in one go,** after the development half, in an issue of its own (POA-68). The number of `indirect` failures is reported for the development half only. The one of the kept-aside half comes with the final run.

## Making a run

```sh
uv run python -m evals.run run --stage dry --model <model> --effort <effort>
```

It asks each recorded incident in each arm of [`arms.py`](../../evals/arms.py) and writes `evals/runs/<id>/`. The only arm so far is the agent; POA-21 adds the baselines. It needs committed code and, when an arm asks a model, a key in `PIPELINE_ONCALL_API_KEY`. `--arm agent=3` asks three times, and `--incident <id>` picks incidents.

A run that stopped goes on with the same command and `--resume <id>`. What had ended by itself is not asked again. An attempt that a person, a failure or the spending limit stopped is in `failed/` with its cost. After `kill -9` or a power cut there is no such file, and the cost shows only in the total in `spending.json`, once the run is resumed. A resume needs the spending record of the PC that made the run.

## Scoring a run

```sh
uv run python -m evals.run score evals/runs/<id>
```

It writes `scores.json` into the run and needs no key. CI scores every run in `evals/runs/` again and fails when a score or cost differs. The files of a run are listed in [`record.py`](../../evals/record.py) and the rules are in [`score.py`](../../evals/score.py).

## Writing its report

```sh
uv run python -m evals.run report evals/runs/<id>
```

It writes `evals/reports/<id>.md`, or says why the run gets none, and then writes nothing. The rules are in [`publish.py`](../../evals/publish.py):

- **What gets a report:** a development or final run that asked all 11 incidents of its half that are not retired, is complete, ran on committed code, and whose cost is the settled total in its `spending.json`.
- **Changed answers:** this run and every earlier one on the same incidents, dry and stopped ones too, are compared with the answers in the repo. A difference that `changes.json` does not explain stops the report. For a run with kept-aside incidents, the corrections in `kept_aside.json` are listed too.
- **A final run** gets its report after its answers and evidence are committed, because the comparison needs them.
- **A later run changes the text** of an older report, because it lists the other runs. So CI does not compare reports.

## Cost estimate

Worked out on 2026-12-26 from the [official prices](https://platform.claude.com/docs/en/about-claude/pricing) and the heaviest conversation of the `governed-metrics-mcp` dry run (7 requests, 45,853 tokens written to the cache, 149,721 read from it, 6,520 output). It assumes that an incident looks like that conversation, and that a baseline run has 12,000 input and 2,000 output tokens. It can be off by a factor of two.

| Model | Agent, per incident | Baseline, per incident |
| --- | --- | --- |
| Haiku 5.5 | $0.010 | $0.002 |
| Sonnet 5.6 | $0.19 | $0.04 |
| Opus 5.6 | $0.39 | $0.09 |

| Stage | Upper design | Expected | Limit |
| --- | --- | --- | --- |
| Dry runs | 15 runs on Sonnet | $3 | $5 |
| Development | 4 tuning rounds, 3 models compared, model baseline | $25 | $35 |
| Final run | 11 incidents, 3 times, agent and baseline | $8 with Sonnet, $16 with Opus | $20 |

The development row is the most expensive design considered, not the one to run. POA-21 proposes a cheaper one first.

## Reports

None yet. Reports go to `evals/reports/`.

## User feedback

None yet.

## Contributing factors

- Only one Open Data Platform stack runs at a time, so recording waits its turn with the platform's own work and with `governed-metrics-mcp`'s evaluation run.

## Limitations

- Most failures are planted or injected, by the same person and the same kind of coding agent that built the benchmark. Reports say so and show every wrong diagnosis.
- The hashes prove that a kept-aside answer did not change. They do not make it secret: POA-6 lists all 24 scenarios, so once the development half is committed, anyone can work out which ones are kept aside, the thread that tunes the agent included. The cause, and often the object at fault, follow from the scenario. What stays hidden is the evidence, the dates and the settings. The final README says so. For one kept-aside id, the retired one, a script may also say that it is retired.
- Only the exact lines that prove a fact count as evidence, so citing the line beside one lowers recall and precision. It does not change the root-cause score.
- With 11 kept-aside incidents, one answer moves the result by 9 points.
- No incident tests `resource_exhausted`, so the result says nothing about how well the agent finds it.
- Four incidents fail in the same hourly check with the same words, and three of the six hard ones depend on the stream. A weakness there weighs more than one incident.
- What each scenario looks like comes from reading the platform's code, not from a run. The recordings may correct an entry, always with a public reason.
- The private folder is on one PC and has no copy. If it is lost, a new half has to be written and drawn.

## Risks

- The agent, or a thread that tunes it, sees an answer: `eval-leak`.
- A number published without a recorded run: `published-numbers`.
- Recorded evidence is committed to a public repo, so a leaked value would be public: `personal-data`.
