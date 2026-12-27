# Fixtures

Two hand-made incidents in the format of [docs/incident-format.md](../../docs/incident-format.md). They are not recordings and are not among the 24 incidents of the benchmark.

| Incident | What it shows |
| --- | --- |
| `INC-0001` | A failure: Trino stops the Gold build at its memory limit |
| `INC-0002` | A healthy run: the refresh is skipped because no new file arrived |

`eval_run/` is a run on these two, written by hand: the agent twice, the rules baseline once, and one attempt that the API ended. No model was asked. CI scores it again and compares every score and cost with `scores.json`.
