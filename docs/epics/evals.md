# Evaluations

Epic issue: [POA-3](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/3) · Slug: `evals`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

The recorded incidents, answers and runs that measure the agent's accuracy.

## Decisions

All of 2026-12-26, approved by Filipe with the plan of the repository setup PR.

- **Scoring by plain code, no model as judge.** The cause comes from a closed list, so a comparison settles it. A judge would need its own evaluation first.
- **24 incidents: two of each of ten failure kinds, and four healthy runs.** Half are for development and half are kept aside. Nothing is trained, so development needs one of each kind, and the half with the published number should not be the small one.
- **At least 10 of the 20 failures are `indirect`:** the last 200 lines of the failing task do not name the cause. The platform's rejection messages already name the broken file, so a benchmark made only of those would prove that the log is good, not the agent.
- **Kept-aside incidents stay out of the repo until the final run.** The repo holds their ids and salted hashes. They run once. Their files are then committed, so CI can score the published number again. From then on the set is public, and a later version needs new incidents for a comparable number.
- **Their supporting evidence is found by a script.** The catalogue has a rule for each incident, and the recorder turns it into evidence ids, so no agent has to read the folder.
- **Recording waits for ODP-54 and ODP-57,** because both change what a log and a lineage event look like. Three pilot incidents, outside the 24, come first.
- **Recording uses its own Compose stack** on fresh volumes, scale 0.1, with seeds other than 7: the dates and tables that seed 7 breaks are in the platform's public docs. Never the history stack of `governed-metrics-mcp`.
- **Two baselines:** regex rules over the last 200 log lines, and the same model with those lines and no tools.
- **Three runs per incident in the final run.** The report shows each run, the mean and the worst, and writes "9 of 12", not only a percentage.
- **The harness starts from `governed-metrics-mcp`** (`evals/harness/`, commit `e1dbbde`), copied with the source noted. Two users with different answer forms do not justify a shared package yet.
- **$60 is a hard ceiling for v0.1, not a target:** $5 dry runs, $35 development, $20 final run. Spending is reported to Filipe after each stage, and raising any limit is Filipe's decision. Before tuning starts, its issue proposes the cheapest design that still answers the question.

With the plan of POA-4, also approved by Filipe on 2026-12-26 ([incident format](../incident-format.md)):

- **The object at fault is what has to be fixed:** the table for data problems (for an open check, the table whose check is open), the service for outages, refused logins and the stream, the task for a late drop and for a lack of memory or disk. A failed task is easy to read from the log, so accepting it for a data problem would raise the score.
- **One fact may have several accepted evidence ids,** such as the failure line in the log and its `step_runs` row. Recall counts facts and precision counts ids. This gives more generous numbers than a flat list, and the report says so.
- **The causes have tie-breaks,** because two can fit. They are in `causes.py` and go into the agent's prompt with the list.

With the plan of POA-5, also approved by Filipe on 2026-12-26:

- **The gate names what is allowed and has no list of what is forbidden.** The names are in `gate.py`, and a source that does not exist yet (the Airflow API paths, the stream log and lineage buckets) is refused until its collector adds it.
- **POA-9 and POA-15 may add names for sources that `AGENTS.md` already lists,** each with its place in the canary test. Both are Hi risk for that reason.
- **The agent may count the findings of all eight BioGuardia finding tables,** `fct_bioguardia_watershed_findings` included, whose name the grant pattern of ODP-218 misses.
- **The gate has no off switch in `src/`.** "Gate off" is a class in `tests/`, which shows that the canary test can fail.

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
| Final run | 12 incidents, 3 times, agent and baseline | $9 with Sonnet, $17 with Opus | $20 |

The development row is the most expensive design considered, not the one to run. POA-21 proposes a cheaper one first.

## Reports

None yet. Reports go to `evals/reports/`.

## User feedback

None yet.

## Contributing factors

- Only one Open Data Platform stack runs at a time, so recording waits its turn with the platform's own work and with `governed-metrics-mcp`'s evaluation run.

## Limitations

- Most failures are planted or injected, by the same person and the same kind of coding agent that built the benchmark. Reports say so and show every wrong diagnosis.
- The hashes prove that a kept-aside answer did not change. They do not make it secret: POA-6 lists all 24 scenarios, so once the development half is committed, anyone can work out which ones are kept aside, the thread that tunes the agent included. The cause, and often the object at fault, follow from the scenario. What stays hidden is the evidence, the dates and the settings. The final README says so.
- With 12 kept-aside incidents, one answer moves the result by 8 points.

## Risks

- The agent, or a thread that tunes it, sees an answer: `eval-leak`.
- A number published without a recorded run: `published-numbers`.
- Recorded evidence is committed to a public repo, so a leaked value would be public: `personal-data`.
