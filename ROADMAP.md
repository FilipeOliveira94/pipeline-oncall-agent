# Roadmap

Attributes only. Scope and acceptance live in each GitHub issue; order lives in milestones and issue dependencies (within a milestone: dependencies first, then issue number). Rules: `~/.agents/claude/frameworks/epics.md`.

## Epics

| Epic | Issue | Doc |
| --- | --- | --- |
| diagnosis | [POA-1](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/1) | [docs/epics/diagnosis.md](docs/epics/diagnosis.md) |
| document-index | [POA-2](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/2) | [docs/epics/document-index.md](docs/epics/document-index.md) |
| evals | [POA-3](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/3) | [docs/epics/evals.md](docs/epics/evals.md) |

## v0.1.0 Cited diagnosis with measured accuracy

Value: the agent names the cause of a pipeline failure with cited evidence, and its accuracy on 11 incidents nobody tuned on is published from a recorded run.

| ID | Title | Epic | Type | Milestone | Expected/Seen Risk | Expected/Seen Size | Status |
| --- | --- | --- | --- | --- | --- | --- | --- |
| [POA-4](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/4) | Incident format, answer form and cause list | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Med/- | Md/- | Planned |
| [POA-5](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/5) | Allowlist gate with a canary for the answer key | evals | security | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-6](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/6) | Incident catalogue, answers and the kept-aside split | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-7](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/7) | Model client with key, spending limit and cost | diagnosis | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-8](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/8) | Scorer and run records | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Lg/- | Planned |
| [POA-9](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/9) | Collector interface, with Airflow runs and logs | diagnosis | planned | v0.1.0 Cited diagnosis with measured accuracy | Med/- | Md/- | Planned |
| [POA-10](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/10) | Redaction before the model and in traces | diagnosis | security | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-11](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/11) | Agent loop, answer form, citation check and command line | diagnosis | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-12](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/12) | Run-log, stream progress, dbt and findings collectors | diagnosis | planned | v0.1.0 Cited diagnosis with measured accuracy | Med/- | Md/- | Planned |
| [POA-13](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/13) | Fault injection with neutral traces | evals | infrastructure | v0.1.0 Cited diagnosis with measured accuracy | Med/- | Md/- | Planned |
| [POA-14](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/14) | Incident recorder, tried on three pilots | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Lg/- | Planned |
| [POA-15](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/15) | OpenLineage collector | diagnosis | planned | v0.1.0 Cited diagnosis with measured accuracy | Med/- | Sm/- | Planned |
| [POA-16](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/16) | Next step from the runbook | diagnosis | planned | v0.1.0 Cited diagnosis with measured accuracy | Lo/- | Sm/- | Planned |
| [POA-17](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/17) | Live mode with the agent's own read-only accounts | diagnosis | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-18](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/18) | Record the development incidents, part 1 of 3 | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-19](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/19) | Record the development incidents, part 2 of 3 | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-20](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/20) | Record the development incidents, part 3 of 3 | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-21](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/21) | Baselines, tuning and the choice of model | evals | research | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-22](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/22) | Final run on the kept-aside incidents, README and demo | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-28](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/28) | Evaluation runner | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-29](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/29) | Evaluation report | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-30](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/30) | Affected tables count in every layer | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-33](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/33) | Fault injection in the batch steps | evals | infrastructure | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-34](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/34) | Fault injection in the stream | evals | infrastructure | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-36](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/36) | Settings contract of the 20 failures | evals | infrastructure | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-35](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/35) | The settings of every entry follow the public contract | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-42](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/42) | One command gives every entry the contract's settings, unseen | evals | infrastructure | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Md/- | Planned |
| [POA-39](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/39) | Answer instructions | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-48](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/48) | Secret forms outside the list | diagnosis | security | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-53](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/53) | Two defects in the cleaning of a log line | diagnosis | security | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-59](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/59) | A value that runs over several log lines | diagnosis | security | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-55](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/55) | Scenarios 11 and 12 are retired | evals | infrastructure | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-60](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/60) | A verify skill and the rules from open lessons | evals | infrastructure | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-62](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/62) | The private folder is a required argument of Places | evals | security | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |
| [POA-63](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/63) | The throwaway stack refuses another project's volumes | evals | infrastructure | v0.1.0 Cited diagnosis with measured accuracy | Med/- | Sm/- | Planned |
| [POA-65](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/65) | The throwaway stack and its saved changes are required arguments | evals | maintenance | v0.1.0 Cited diagnosis with measured accuracy | Med/- | Sm/- | Planned |
| [POA-68](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/68) | Record the kept-aside half in one go | evals | planned | v0.1.0 Cited diagnosis with measured accuracy | Hi/- | Sm/- | Planned |

## v0.2.0 Document index with a quality gate

Value: the agent searches the platform's documents through an index that a failed check blocks, and the release reports whether it beat v0.1.

No issues yet. They are written when v0.1.0 is close to done.

## v0.3.0 Draft fixes for known causes

Value: draft PRs for a short list of causes, only if v0.1 is accurate on them. The agent never merges.

No issues yet.
