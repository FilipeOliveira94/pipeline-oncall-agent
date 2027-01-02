"""How many findings each table has, counted by Trino. No row of a finding leaves it.

The protocol is the one of Trino's own clients: a POST with the statement, then a GET for
each next part (https://trino.io/docs/484/develop/client-protocol.html).
"""

import json
import ssl
import time
from collections import Counter
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import httpx2
from pydantic import ValidationError

from pipeline_oncall_agent.collectors.errors import without_login
from pipeline_oncall_agent.collectors.web import Web
from pipeline_oncall_agent.evidence import NOT_A_CODE, FindingCount
from pipeline_oncall_agent.gate import Gate, Source
from pipeline_oncall_agent.schema import parse

CATALOG = "iceberg_readonly"
# The finding tables not listed here have an `issue_class` and no date.
_CHECK_AND_DATE = {
    "bioguardia_reconciliation.fct_bioguardia_reconciliation_findings": (
        "check_name",
        "export_date",
    ),
    "bioguardia_reconciliation.fct_bioguardia_stream_findings": ("check_name", "utc_date"),
}
_NOT_THERE = {"TABLE_NOT_FOUND", "SCHEMA_NOT_FOUND"}
_LONGEST = 120  # Seconds for one statement, with its waiting.
# What the protocol says to send again, and after how many seconds.
_AGAIN = {429: 1.0, 502: 0.1, 503: 0.1, 504: 0.1}


class Trino:
    def __init__(
        self,
        gate: Gate,
        address: str,
        user: str,
        password: str,
        certificate: Path | None = None,
        transport: httpx2.BaseTransport | None = None,
    ) -> None:
        """The platform's certificate is its own, so its file is given here."""
        self.address = without_login(address).rstrip("/")
        if not self.address.startswith("https://"):  # The password goes with every request.
            raise ValueError("the address of Trino must start with https://")
        self._gate = gate
        self._user = user
        trusted = ssl.create_default_context(cafile=certificate)
        self._web = Web("Trino", transport, verify=trusted, auth=(user, password))

    def finding_counts(self, table: str) -> list[FindingCount] | None:
        """By check, reason, table and date. None when the finding table is not there."""
        table = self._gate.check(Source.TABLES, table)
        check, date = _CHECK_AND_DATE.get(table, ("issue_class", None))
        columns = [check, "reason", "source_dataset", *([date] if date else [])]
        by = ", ".join(columns)
        rows = self._run(f"select count(*), {by} from {table} group by {by}")  # noqa: S608
        if rows is None:
            return None
        counts: Counter[FindingCount] = Counter()
        for row in rows:
            if not isinstance(row, list) or len(row) != len(columns) + 1:
                raise self._web.error("the answer has an unknown form")
            found = _count(row)
            # Two texts that are no code can become the same row.
            counts[found.model_copy(update={"count": 0})] += found.count
        return [found.model_copy(update={"count": n}) for found, n in counts.items()]

    def _run(self, statement: str) -> list[Any] | None:
        end = time.monotonic() + _LONGEST
        first = f"{self.address}/v1/statement"
        headers = {"X-Trino-User": self._user, "X-Trino-Catalog": CATALOG}
        answer = self._answer(end, "POST", first, content=statement, headers=headers)
        rows: list[Any] = []
        while True:
            if (error := answer.get("error")) is not None:
                name = error.get("errorName") if isinstance(error, dict) else None
                if name in _NOT_THERE:
                    return None
                refused = name == "PERMISSION_DENIED"
                raise self._web.error("refused the read" if refused else "the statement failed")
            rows += answer.get("data") or []
            following = answer.get("nextUri")
            if following is None:
                stats = answer.get("stats")
                if not isinstance(stats, dict) or stats.get("state") != "FINISHED":
                    raise self._web.error("the answer breaks off")
                return rows
            # The login goes with every request, so never to another address.
            if not str(following).startswith(f"{first}/"):
                raise self._web.error("the next part of the answer is at another address")
            answer = self._answer(end, "GET", str(following))

    def _answer(self, end: float, method: str, url: str, **options: Any) -> dict[str, Any]:
        while time.monotonic() < end:
            answer = self._web.send(method, url, **options)
            if answer.status_code not in _AGAIN:
                found = self._web.json(answer)
                if not isinstance(found, dict):
                    raise self._web.error("the answer has an unknown form")
                return found
            time.sleep(_AGAIN[answer.status_code])
        raise self._web.error("takes too long")


def _count(row: Sequence[object]) -> FindingCount:
    """A text that is no code can be a value: the finding counts, and its text stays behind."""
    count, check, reason, table, *date = row
    fields = {
        "check": check, "reason": reason, "table": table,
        "date": date[0] if date else None, "count": count,
    }  # fmt: skip
    try:
        return FindingCount.model_validate_json(json.dumps(fields))
    except ValidationError as error:
        odd = {str(problem["loc"][0]) for problem in error.errors(include_input=False)}
    fields |= dict.fromkeys(odd & {"check", "reason", "table"}, NOT_A_CODE)
    return parse(FindingCount, json.dumps(fields), "Trino's answer")
