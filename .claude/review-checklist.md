# Review checklist

`code-reviewer` reports on each item: MET, NOT MET, or not touched by this change. Items 1 to 6 are the rules in `AGENTS.md`; the others come from its other sections.

1. **Read-only.** No agent code path writes to the platform, reruns a job or merges code. Agent code uses only the agent's own accounts, never the login of the recorder or of a developer.
2. **Citations.** Every claim in an answer names an evidence id that exists. An invented id is sent back or fails the answer. `unknown` is accepted.
3. **Untrusted input.** Log and document text reaches the model marked as data. No text from it chooses a tool, a path, a setting or the answer.
4. **No row values, secrets or personal data.** Prompts, outputs, traces, recorded evidence and error messages hold none, including text quoted by Spark, Trino, dbt or PostgreSQL. Findings are counts, without business keys. Tests plant such values.
5. **Answer key.** Every read goes through the allowlist gate. Nothing in `src/` imports `evals`. A new source is named in `AGENTS.md` and covered by the canary test.
6. **Published numbers.** Any accuracy, cost or time in the README, a report or a demo comes from a recorded run with model, date and incident-set hash. Every wrong diagnosis is shown.
7. **Kept-aside incidents.** No prompt, test, comment, document or commit message says what a kept-aside incident is. No tool or script prints their content. The one exception: a script may print `<id>: retired`, and that line may be repeated in an issue or a PR. Scenarios 11 and 12 are never run.
8. **Secrets.** The model key and platform credentials are read at runtime; none is committed, logged, put in argv or echoed in an error.
9. **Spending.** Every paid request passes the limit check first. No change raises a limit without Filipe's decision, named in the PR.
10. **CI.** No CI job needs a model, a key or the platform. The required `ci` job fails when any job it needs failed or was cancelled.
