"""The report of a run, in Markdown. Every number is worked out from the run's files.

Adapted from `evals/harness/report.py` of governed-metrics-mcp at e1dbbde. New here: repetitions,
ranges, the sign test, and that no text of a model is printed, only names from closed lists.
"""

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from decimal import Decimal
from fractions import Fraction
from itertools import combinations
from operator import itemgetter
from typing import Any

from evals.incident_set import SetEntry
from evals.publish import Repo, Surroundings, check
from evals.record import Arm, Run, Transcript
from evals.results import cost, scores, usage
from evals.score import Outcome, Score
from evals.statistics import differs, exact_range, sign_test
from pipeline_oncall_agent.answer import SERVICES, FaultObject
from pipeline_oncall_agent.causes import UNKNOWN, Cause
from pipeline_oncall_agent.evidence import load_evidence
from pipeline_oncall_agent.model.limits import Stage

_ARMS = {
    Arm.AGENT: "Agent",
    Arm.MODEL_BASELINE: "Model baseline",
    Arm.RULES_BASELINE: "Rules baseline",
}
_MOST_NAMES = 20
_UNLISTED = "a name that is not in the evidence"
_ABOUT_THE_NUMBERS = """\
How to read the numbers:

- An answer is right only with the right cause and the right object at fault. The right cause \
alone has a column of its own and scores half a point.
- The incidents were chosen, not drawn at random. Most failures are planted or injected, by the \
same person and the same kind of coding agent that built the benchmark.
- A range in brackets holds the true rates that fit the count (exact, 95%). It is for counts of \
incidents only: the facts, ids and tables of one incident are not independent.
- Repetitions are not more evidence. They show how much the answers vary.
- Several evidence ids may prove one fact, which gives more generous numbers than a flat list of \
ids.
- Worst takes each column by itself. A dash means that a column has no worst or no value."""
_ABOUT_THE_RETIRED = """\
Two of the first 24 scenarios, a process out of memory and a full disk, were retired before \
anything was recorded: we could not make the memory failure happen reliably, and the disk failure \
was its pair in the other half. No incident tests `resource_exhausted`, so this result says \
nothing about how well the agent finds it."""

# One conversation with its score.
Scored = tuple[Transcript, Score]


@dataclass(frozen=True, slots=True)
class _Count:
    """A column that counts incidents."""

    name: str
    counts: Callable[[Score], bool]
    # `min` when more is better. Null when neither is worse.
    worst: Callable[[Iterable[int]], int] | None

    def in_each(self, repetitions: Sequence[Sequence[Scored]]) -> list[int]:
        return [sum(self.counts(score) for _, score in found) for found in repetitions]


_RIGHT = _Count("Right", lambda s: s.outcome is Outcome.RIGHT, min)
_ALONE = _Count("Cause alone", lambda s: s.outcome is Outcome.CAUSE_ALONE, None)
_WENT_WRONG = (
    _Count("Wrong", lambda s: s.outcome is Outcome.WRONG, max),
    _Count("Unknown", lambda s: s.outcome is Outcome.UNKNOWN, None),
    _Count("No valid answer", lambda s: s.outcome is Outcome.NO_VALID_ANSWER, max),
    _Count("Confident and wrong", lambda s: s.confident_and_wrong, max),
)
_FALSE_ALARMS = _Count("False alarms, of the healthy runs", lambda s: s.false_alarm, max)
_KINDS: tuple[tuple[str, Callable[[SetEntry], bool]], ...] = (
    ("Direct failures", lambda e: e.difficulty == "direct"),
    ("Indirect failures", lambda e: e.difficulty == "indirect"),
    ("Planted failures", lambda e: e.origin == "planted"),
    ("Injected failures", lambda e: e.origin == "injected"),
    ("Real failures", lambda e: e.origin == "real"),
    ("Healthy runs", lambda e: e.origin == "normal"),
)


def report(run: Run, repo: Repo) -> str:
    """Raises `NoReport` before it works anything out."""
    return _Report(run, check(run, repo), _Names(run, repo)).text()


# --- Text


def _table(header: Sequence[str], rows: Iterable[Sequence[object]]) -> str:
    def line(cells: Sequence[object]) -> str:
        clean = (" ".join(str(c).split()).replace("|", "\\|").replace("<", "&lt;") for c in cells)
        return f"| {' | '.join(clean)} |"

    return "\n".join([line(header), line(["---"] * len(header)), *map(line, rows)])


def _of(count: int, of: int) -> str:
    low, high = exact_range(count, of)
    return f"{count} of {of} ({low:.0%} to {high:.0%})"


def _share(part: int, whole: int) -> str:
    return f"{part} of {whole} ({part / whole:.0%})" if whole else "0 of 0"


def _mean(values: Sequence[Any]) -> Any:
    return sum(values) / len(values)


def _some(names: Iterable[str]) -> str:
    names = list(names)
    left = len(names) - _MOST_NAMES
    return ", ".join(names[:_MOST_NAMES]) + (f" and {left} more" if left > 0 else "") or "none"


def _plural(count: int, name: str) -> str:
    return f"{count} {name}{'' if count == 1 else 's'}"


# --- What a model named


class _Names:
    """The names that may be printed when a model gives them. A row value can look like a table, so
    the shape of a name is not enough."""

    def __init__(self, run: Run, repo: Repo) -> None:
        recordings = [load_evidence(repo.incidents, i) for i in run.info.incidents]
        expected = [run.incidents[i].expected for i in run.info.incidents]
        nodes = [node for recording in recordings for node in recording.manifest_nodes]
        tasks = [task for recording in recordings for task in recording.airflow_tasks]
        self._known = {
            "table": {f"{node.schema_name}.{node.name}" for node in nodes}
            | {table for answer in expected for table in answer.affected_tables},
            "task": {f"{task.dag_id}.{task.task_id}" for task in tasks},
            "service": set(SERVICES),
        }
        for thing in (answer.object for answer in expected):
            if thing:
                self._known[thing.kind].add(thing.name)

    def tables(self, given: Iterable[str]) -> list[str]:
        known = self._known["table"]
        return list(dict.fromkeys(name if name in known else _UNLISTED for name in given))

    def object(self, given: Any) -> str:
        """`given` can be anything: a form that went back was never checked."""
        if given is None:
            return "none"
        kind, name = (given.get("kind"), given.get("name")) if isinstance(given, dict) else ("", "")
        if not isinstance(kind, str) or kind not in self._known:
            return "not a table, a task or a service"
        listed = isinstance(name, str) and name in self._known[kind]
        return f"{kind} {name}" if listed else f"{kind}: {_UNLISTED}"

    @staticmethod
    def cause(given: Any) -> str:
        known = isinstance(given, str) and given in {*Cause, UNKNOWN}
        return str(given) if known else "not one of the causes"


# --- The report


class _Report:
    def __init__(self, run: Run, around: Surroundings, names: _Names) -> None:
        self.run, self.around, self.names = run, around, names
        self.found = {(t.arm, t.repetition, t.incident_id): (t, s) for t, s in scores(run)}
        self.arms = [arm for arm in Arm if arm in run.info.repetitions]
        self.ids = sorted(run.info.incidents)

    def text(self) -> str:
        opening = ["**The agent was tuned on these incidents.**"]
        parts = [
            f"# Evaluation run {self.run.info.id}",
            *(opening if self.run.info.stage is Stage.DEVELOPMENT else []),
            self._about(),
            _ABOUT_THE_NUMBERS,
            _ABOUT_THE_RETIRED,
            *self._right(),
            *self._by_kind(_RIGHT, "Right answers by kind of incident"),
            *self._by_kind(_ALONE, "Cause alone by kind of incident"),
            *self._went_wrong(),
            *self._evidence(),
            *self._differences(),
            *self._incidents(),
            *self._misses("Every wrong diagnosis", Outcome.WRONG),
            *self._misses("Every right cause without the right object", Outcome.CAUSE_ALONE),
            *self._misses("Every conversation without a valid answer", Outcome.NO_VALID_ANSWER),
            *self._cost(),
            *self._changed(),
            *self._others(),
        ]
        return "\n\n".join(parts) + "\n"

    def _repetitions(self, arm: Arm, ids: Sequence[str]) -> list[list[Scored]]:
        numbers = range(1, self.run.info.repetitions[arm] + 1)
        return [[self.found[arm, n, i] for i in ids] for n in numbers]

    def _about(self) -> str:
        info = self.run.info
        model = info.model
        asked = ", ".join(f"{_ARMS[arm]} {info.repetitions[arm]}" for arm in self.arms)
        return _table(
            ["Run", "Detail"],
            [
                ["Model", f"{model.name}, {model.effort} effort" if model else "none"],
                ["Date", info.started_at.date()],
                ["Stage", info.stage],
                ["Incidents", f"{len(self.ids)} incidents, sha256 {info.incident_set_sha256}"],
                ["Repetitions", asked],
                ["Code", info.commit],
            ],
        )

    def _right(self) -> list[str]:
        rows = []
        for arm in self.arms:
            repetitions = self._repetitions(arm, self.ids)
            points = [sum((s.points for _, s in found), Decimal(0)) for found in repetitions]
            rows += self._rows(arm, self.ids, (_RIGHT, _ALONE), points)
        header = ["Arm", "Repetition", _RIGHT.name, _ALONE.name, "Points"]
        return ["## Right answers", _table(header, rows)]

    def _rows(
        self,
        arm: Arm,
        ids: Sequence[str],
        columns: Sequence[_Count],
        points: Sequence[Decimal] = (),
        healthy: Sequence[str] = (),
    ) -> list[list[object]]:
        """A row for each repetition, one for the mean and one for the worst."""
        repetitions = self._repetitions(arm, ids)
        counted = [(column, column.in_each(repetitions), len(ids)) for column in columns]
        if healthy:
            alarms = _FALSE_ALARMS.in_each(self._repetitions(arm, healthy))
            counted.append((_FALSE_ALARMS, alarms, len(healthy)))
        rows: list[list[object]] = [
            [_ARMS[arm], f"Repetition {n + 1}", *(_of(each[n], of) for _, each, of in counted)]
            for n in range(len(repetitions))
        ]
        if len(repetitions) > 1:
            means = [f"{_mean(each):.1f} of {of}" for _, each, of in counted]
            worst = [_of(c.worst(each), of) if c.worst else "-" for c, each, of in counted]
            rows += [[_ARMS[arm], "Mean", *means], [_ARMS[arm], "Worst", *worst]]
        if points:
            shown = [f"{amount.normalize():f}" for amount in points]
            if len(points) > 1:
                shown += [f"{_mean(points):.1f}", f"{min(points).normalize():f}"]
            rows = [[*row, amount] for row, amount in zip(rows, shown, strict=True)]
        return rows

    def _by_kind(self, column: _Count, title: str) -> list[str]:
        most = max(self.run.info.repetitions.values())
        rows, absent = [], []
        for kind, belongs in _KINDS:
            ids = [i for i in self.ids if belongs(self.run.incidents[i])]
            if not ids:
                absent.append(kind.lower())
                continue
            for arm in self.arms:
                each = column.in_each(self._repetitions(arm, ids))
                cells = [_of(count, len(ids)) for count in each] + ["-"] * (most - len(each))
                several = len(each) > 1
                cells.append(f"{_mean(each):.1f} of {len(ids)}" if several else "-")
                if column.worst:
                    cells.append(_of(column.worst(each), len(ids)) if several else "-")
                rows.append([f"{kind} ({len(ids)})", _ARMS[arm], *cells])
        header = ["Kind", "Arm", *(f"Repetition {n + 1}" for n in range(most)), "Mean"]
        out = [f"## {title}", _table([*header, *(["Worst"] if column.worst else [])], rows)]
        if column is _RIGHT:
            out.append(
                "Direct: the last 200 log lines of the failing task hold a line that names the"
                " cause. Indirect: they do not, or no task failed."
            )
        return [*out, f"None in this set: {', '.join(absent)}."] if absent else out

    def _went_wrong(self) -> list[str]:
        healthy = [i for i in self.ids if self.run.incidents[i].origin == "normal"]
        columns = [*_WENT_WRONG, *([_FALSE_ALARMS] if healthy else [])]
        rows = [
            row
            for arm in self.arms
            for row in self._rows(arm, self.ids, _WENT_WRONG, healthy=healthy)
        ]
        return [
            "## What went wrong",
            _table(["Arm", "Repetition", *(column.name for column in columns)], rows),
            "Confident and wrong is high confidence in a wrong cause, or in a named object that is"
            " wrong. A false alarm is a healthy run diagnosed as a failure.",
        ]

    def _evidence(self) -> list[str]:
        rows = []
        for arm in self.arms:
            each = [_measures(found) for found in self._repetitions(arm, self.ids)]
            for n, measures in enumerate(each, start=1):
                rows.append([_ARMS[arm], f"Repetition {n}", *(shown for shown, _ in measures)])
            if len(each) > 1:
                # A repetition that cited nothing has no precision, so then there is no mean.
                columns = [
                    [] if any(value is None for _, value in column) else column
                    for column in zip(*each, strict=True)
                ]
                rates, returns = columns[:4], columns[4:]
                means = [_rate(_mean([v for _, v in c]) if c else None) for c in rates]
                means += [f"{_mean([v for _, v in c]):.1f}" for c in returns]
                worst = [min(c, key=itemgetter(1))[0] if c else "-" for c in rates]
                worst += [max(c, key=itemgetter(1))[0] for c in returns]
                rows += [[_ARMS[arm], "Mean", *means], [_ARMS[arm], "Worst", *worst]]
        [first] = self._repetitions(self.arms[0], self.ids)[:1]
        covered = sum(s.tables_either is not None for _, s in first)
        gold_covered = sum(s.gold_tables_either is not None for _, s in first)
        header = [
            "Arm",
            "Repetition",
            "Facts found (recall)",
            "Cited ids that prove a fact (precision)",
            f"Tables, all layers ({_plural(covered, 'incident')})",
            f"Gold tables ({_plural(gold_covered, 'incident')})",
            "Forms sent back for their shape",
            "Forms sent back for an invented id",
        ]
        return [
            "## Evidence and affected tables",
            _table(header, rows),
            "The overlap of the affected tables is the tables in both lists, of those in either. It"
            " is a mean over the incidents that have an expected table, or an expected Gold table;"
            " the number is in the header.",
        ]

    def _differences(self) -> list[str]:
        title = "## Do the arms differ?"
        if len(self.arms) < 2:
            return [title, "The run has one arm, so there is nothing to compare."]
        right = {
            (arm, i): Fraction(sum(_RIGHT.in_each(repetitions)), len(repetitions))
            for arm in self.arms
            for i in self.ids
            if (repetitions := self._repetitions(arm, [i]))
        }
        rows = []
        for one, other in combinations(self.arms, 2):
            better = sum(right[one, i] > right[other, i] for i in self.ids)
            worse = sum(right[one, i] < right[other, i] for i in self.ids)
            p = sign_test(better, worse)
            winner = _ARMS[one if better > worse else other]
            said = (
                f"They differ: {winner} is better" if differs(p) else "The difference can be chance"
            )
            same = len(self.ids) - better - worse
            rows.append([_ARMS[one], _ARMS[other], better, worse, same, f"{p:.3f}", said])
        header = ["Arm", "Against", "Better on", "Worse on", "The same on", "p", "Result"]
        return [
            title,
            _table(header, rows),
            "A two-sided sign test over the incidents. An arm is better on an incident when a"
            " larger share of its repetitions is right. Two arms are said to differ only with"
            f" p < 0.05. {_plural(len(rows), 'pair')} {'was' if len(rows) == 1 else 'were'}"
            " compared, with no correction for that.",
        ]

    def _incidents(self) -> list[str]:
        rows = []
        for i in self.ids:
            entry = self.run.incidents[i]
            kind = ", ".join(filter(None, (entry.origin, entry.difficulty)))
            for arm in self.arms:
                found = [each[0] for each in self._repetitions(arm, [i])]
                answers = ", ".join(score.outcome for _, score in found)
                rows.append([i, kind, _ARMS[arm], answers, *self._each([t for t, _ in found])])
        header = ["Incident", "Kind", "Arm", "Each repetition", "USD, mean", "Seconds, mean"]
        return ["## Each incident", _table(header, rows)]

    def _each(self, transcripts: Sequence[Transcript]) -> list[str]:
        usd = cost(self.run, transcripts) / len(transcripts)
        return [f"{usd:.4f}", f"{_mean([t.conversation.seconds for t in transcripts]):.1f}"]

    def _misses(self, title: str, outcome: Outcome) -> list[str]:
        out = [f"## {title}"]
        for i in self.ids:
            for arm in self.arms:
                for [(transcript, score)] in self._repetitions(arm, [i]):
                    if score.outcome is outcome:
                        out += self._miss(transcript, score)
        return out if len(out) > 1 else [*out, "None."]

    def _miss(self, transcript: Transcript, score: Score) -> list[str]:
        entry, talk = self.run.incidents[transcript.incident_id], transcript.conversation
        expected = entry.expected
        if score.outcome is Outcome.NO_VALID_ANSWER:
            sent = talk.forms[-1].input if talk.forms else None
            form = sent if isinstance(sent, dict) else {}
            shape, invented = talk.refusals("form"), talk.refusals("invented_id")
            ended = f"forms sent back: {shape} for its shape, {invented} for an invented id"
            rows = [["How it ended", "-", f"{talk.ended}; {ended}"]]
            cause = self.names.cause(form.get("cause")) if talk.forms else "no form"
            thing = self.names.object(form.get("object")) if talk.forms else "no form"
        else:
            rows = []
            cause, thing = self.names.cause(talk.answer.cause), self._object(talk.answer.object)
        rows += [
            ["Cause", expected.cause, cause],
            ["Object", _written(expected.object), thing],
        ]
        if score.outcome is not Outcome.NO_VALID_ANSWER:
            rows += self._tables_and_proof(entry, transcript)
        where = f"{_ARMS[transcript.arm]}, repetition {transcript.repetition}"
        note = f": {score.note}" if score.note else ""
        file = f"../runs/{self.run.info.id}/transcripts/{transcript.name}.json"
        return [
            f"### {transcript.incident_id}, {where}{note}",
            f"{entry.question} ([transcript]({file}))",
            _table(["Part", "Expected", "Given"], rows),
        ]

    def _object(self, given: FaultObject | None) -> str:
        return self.names.object(given.model_dump() if given else None)

    def _tables_and_proof(self, entry: SetEntry, transcript: Transcript) -> list[list[object]]:
        answer = transcript.conversation.answer
        expected, given = set(entry.expected.affected_tables), set(answer.affected_tables)
        cited = {i: None for claim in answer.claims for i in claim.evidence_ids}
        proofs = {i for fact in entry.facts for i in fact.evidence_ids}
        shown = f"{len(given)}, of them {len(expected & given)} right" if given else 0
        missing = _some(sorted(expected - given))
        extra = _some(self.names.tables(sorted(given - expected)))
        return [
            ["Affected tables", len(expected), shown],
            ["Tables only here", missing, extra],
            ["Confidence", "-", answer.confidence],
            *(
                [
                    "Evidence",
                    f"{fact.fact} ({_some(fact.evidence_ids)})",
                    _some(i for i in fact.evidence_ids if i in cited),
                ]
                for fact in entry.facts
            ),
            # The scorer has checked that each id is a line of the recording.
            ["Other evidence", "-", _some(i for i in cited if i not in proofs)],
        ]

    def _cost(self) -> list[str]:
        run = self.run
        parts = {_ARMS[arm]: [t for t in run.transcripts if t.arm is arm] for arm in self.arms}
        rows = []
        for name, transcripts in (
            *parts.items(),
            ("Failed attempts", run.failed),
            ("Total", [*run.transcripts, *run.failed]),
        ):
            used = usage(transcripts)
            tokens = (
                used.input_tokens,
                used.output_tokens,
                used.cache_read_input_tokens,
                used.cache_creation_input_tokens,
            )
            each = self._each(transcripts) if name in parts else ["-", "-"]
            usd = f"{cost(run, transcripts):.4f}"
            rows.append([name, len(transcripts), *(f"{n:,}" for n in tokens), usd, *each])
        header = ["Part", "Conversations", "Input", "Output", "Cache read", "Cache write", "USD"]
        out = [
            "## Tokens, cost and time",
            _table([*header, "USD per diagnosis", "Seconds per diagnosis"], rows),
        ]
        if model := run.info.model:
            out.append(f"At the prices that the provider listed on {model.prices_read_on}.")
        if count := run.spending.unsettled_requests:
            out.append(
                f"{_plural(count, 'request')} with no known cost, at most"
                f" {run.spending.unsettled_usd} USD, not in the table: after a timeout nobody"
                " knows what was billed."
            )
        return out

    def _changed(self) -> list[str]:
        out, around = ["## Changed answers"], self.around
        rows = []
        for listed in around.changes:
            for name, before in listed.before.items():
                old, new = _only_what_differs(before, listed.after[name])
                about = [listed.incident_id, listed.change.date, listed.change.reason, name]
                rows.append([*about, old, new, ", ".join(listed.runs_before) or "none"])
        if rows:
            header = ["Incident", "Date", "Reason", "Part", "Before", "After"]
            out += [
                "Against this run and every earlier one on the same incidents, dry and stopped ones"
                " too. Of a list, only what differs is shown.",
                _table([*header, "Runs recorded before it"], rows),
            ]
        else:
            out.append("None of the answers of these incidents ever changed.")
        if around.outdated:
            ids = ", ".join(around.outdated)
            out.append(f"This run was scored with an older answer than the repo's on: {ids}.")
        out += [
            f"Run {run_id} used another recording of {i} than the one in the repo."
            for run_id, i in around.other_recordings
        ]
        if around.corrections is not None:
            corrections = [[c.date, c.reason] for c in around.corrections]
            out += [
                "### Corrections since the split",
                "Made to the catalogue before the incidents were recorded. A reason does not say"
                " which incident it is about, and it can be one of the development half.",
                _table(["Date", "Reason"], corrections) if corrections else "None.",
            ]
        return out

    def _others(self) -> list[str]:
        rows = []
        for other in self.around.others:
            info, missing = other.info, len(other.missing)
            asked = len(info.incidents) * sum(info.repetitions.values())
            state = [f"stopped, {missing} of {asked} answers missing"] if missing else []
            state += ["uncommitted code"] if info.uncommitted_changes else []
            model = f"{info.model.name}, {info.model.effort} effort" if info.model else "none"
            shared = len(set(info.incidents) & set(self.ids))
            about = [info.id, info.stage, info.started_at.date(), model, shared]
            rows.append([*about, ", ".join(state) or "complete"])
        header = ["Run", "Stage", "Date", "Model", "Shared incidents", "State"]
        return [
            "## Other runs",
            "Every other run that asked one of these incidents. It sees only the runs that are in"
            " `evals/runs/` when the report is written.",
            _table(header, rows) if rows else "None.",
        ]


def _measures(found: Sequence[Scored]) -> list[tuple[str, Fraction | int | None]]:
    """What is shown and its value: recall, precision, both overlaps and the forms sent back."""
    each = [score for _, score in found]
    facts = sum(s.facts_found for s in each), sum(s.facts for s in each)
    cited = sum(s.ids_right for s in each), sum(s.ids_cited for s in each)
    every = _overlap((s.tables_shared, s.tables_either) for s in each)
    gold = _overlap((s.gold_tables_shared, s.gold_tables_either) for s in each)
    shape = sum(t.conversation.refusals("form") for t, _ in found)
    invented = sum(t.conversation.refusals("invented_id") for t, _ in found)
    return [
        *((_share(*pair), Fraction(*pair) if pair[1] else None) for pair in (facts, cited)),
        *((_rate(overlap), overlap) for overlap in (every, gold)),
        *((str(count), count) for count in (shape, invented)),
    ]


def _overlap(pairs: Iterable[tuple[int | None, int | None]]) -> Fraction | None:
    """The mean over the incidents that have a value."""
    rates = [Fraction(shared, either) for shared, either in pairs if either]
    return _mean(rates) if rates else None


def _rate(value: Fraction | None) -> str:
    return "-" if value is None else f"{float(value):.0%}"


def _written(thing: Any) -> str:
    if thing is None:
        return "none"
    if isinstance(thing, FaultObject):
        return f"{thing.kind} {thing.name}"
    if isinstance(thing, dict):
        if "evidence_ids" in thing:
            return f"{thing.get('fact')} ({_some(map(str, thing['evidence_ids']))})"
        return " ".join(str(part) for part in thing.values())
    return str(thing)


def _only_what_differs(before: Any, after: Any) -> tuple[str, str]:
    """The answers are ours, so their text is printed as it is."""
    if not (isinstance(before, list) and isinstance(after, list)):
        return _written(before), _written(after)
    gone = [_written(part) for part in before if part not in after]
    return _some(gone), _some(_written(part) for part in after if part not in before)
