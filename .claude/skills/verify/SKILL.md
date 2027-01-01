---
name: verify
description: "Finds the bugs in your own change before the review gates do: runs the matching checks, uses the change as an operator would, and tries to break it. Use before review, for any change to code, tests, settings or a command. Not for docs-only changes."
---

# Verify your own change

Goal: a reviewer finds nothing you could have found by using the change. Green checks are the start: they cover the cases you thought of.

**Never here:** a paid call, a read of the kept-aside folder, or the login of a stack that is not your own. That rules out typing `pipeline-oncall diagnose`, `python -m evals.run run`, and any `python -m evals.produce`, `python -m evals.split` or `python -m evals.recorder` command: typed like that, the last three use the real private folder.

## 1. Run the checks that fit

Run each on its own and read its exit status, not the tail of its output.

| Change | Run |
| --- | --- |
| Any code | `uv run ruff check .`, `uv run ruff format --check .`, `uv run pytest` |
| A test that depends on a random draw, on time or on order | It alone, many times, before the first review (loop below). One pass proves nothing |
| A parser or cleaner of untrusted text | A random round-trip test and a size test on long hostile lines, before the first review (the pattern is in `tests/test_redact.py`) |
| A list of forbidden words | Search each word in the platform's own names (tables, columns, DAGs, tasks, services) before the first review: a match hides what the agent needs |
| A rule that looks up an older version of something | A value that changed and then came back |
| A documented recovery command | Run it twice in a row |
| Code that needs the platform | `uv run pytest -m integration <file>`, only on a stack of your own ("Shared resources" in `AGENTS.md`); without one, report it as not run |

The loop for a test that must run many times:

```sh
(for i in $(seq 200); do uv run pytest -q <file>::<test> >/dev/null || exit 1; done)
```

## 2. Use it as an operator would

- **A saved diagnosis or transcript:** `uv run pipeline-oncall show <file>`; `tests/fixtures/eval_run/transcripts/` has some. `uv run pipeline-oncall spending` costs nothing.
- **`diagnose`:** write a throwaway test under `tests/` like the `diagnose` fixture in `tests/test_diagnose_command.py`: stand-in model, fake key, incident and output in `tmp_path`. The fixture captures the command's output, so print the text it returns, run with `-s`, read it and the saved file, then delete the test. Under `tests/` the spending record is a temporary one.
- **`evals.split` and `evals.recorder`:** call `main(argv, places=...)` with every path of `Places` temporary.
- **`evals.produce`:** `places` is not enough: `stack` and `incidents` default to the real throwaway stack and its saved changes, and `down` removes both. Pass all three, with a stand-in Docker and temporary folders (`tests/test_produce_stack.py` has the stand-ins).
- **`evals.run score`:** on a copy of a run, never on a recorded one. **`report`** reads a whole repository: build one in `tmp_path` with `build_repo` of `tests/eval_repo.py`, as `tests/test_eval_report.py` does.

Read what the command prints as the person would: does each sentence hold for this data, and does doing what it says work?

## 3. Try to break it

Take each class the change touches and try the cases its tests do not have. Write what you expect before you look. Use made-up values only.

- **Log and document text:** instructions to the model, terminal control characters, a fake citation, a value split over two lines, a very long line, bytes that are not UTF-8.
- **Redaction:** the secret or value in other forms (quoted, URL-encoded, inside JSON, cleaned twice), and ordinary lines that must stay.
- **Gate:** a name that differs by case, a slash, `..`, a link or a prefix; a source not in the list.
- **Citations and answers:** an id that does not exist, no evidence at all, `unknown`.
- **Spending:** a request that would pass the limit, a failure half way, a run resumed. What was paid for is kept.
- **Fault injection:** `start` twice, `undo` twice, `undo` with no `start`, a kill between the change and its record.
- **Results and reports:** a missing, repeated or edited file in a run; a number with nothing behind it.
- **Nothing there:** a missing or empty input. A failed read never looks like "nothing new".
- **Your own check:** break the code on purpose and watch the test fail.

A bug in your change gets a test that fails without the fix. A bug that was there before becomes its own issue.

## 4. Report

In the PR's Checks: each command with its exit status and the commit, then a table of what you tried, what you expected and what happened, then what you did not try and why. "Tried everything, all fine" is not evidence.

Before the acceptance review, read `PROJECT_STATUS.md` and fix each line that this PR makes false.
