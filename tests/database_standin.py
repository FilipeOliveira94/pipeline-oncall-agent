"""PostgreSQL and Trino without a server: SQLite in memory runs the real statements.

It shows what a statement asks for, not that each server accepts it (that is POA-14).
"""

import base64
import datetime as dt
import re
import sqlite3
from collections.abc import Iterable, Mapping
from decimal import Decimal

import httpx2
import psycopg

from pipeline_oncall_agent.collectors.trino import CATALOG

FAR = dt.timezone(dt.timedelta(hours=-3))  # A server's own time zone.
_TIME = re.compile(r".*_at|hour_start|window_(start|end)")


class Database:
    def __init__(self, schemas: Iterable[str]) -> None:
        self._sqlite = sqlite3.connect(":memory:", autocommit=True)
        self._sqlite.create_collation("C", lambda a, b: (a > b) - (a < b))
        for schema in schemas:
            self._sqlite.execute(f"attach ':memory:' as {schema}")
        self.statements: list[tuple[str, list[object]]] = []

    def fill(self, table: str, columns: Iterable[str], rows: list[Mapping[str, object]]) -> None:
        """The table with these rows and no others."""
        self.drop(table)
        self._sqlite.execute(f"create table {table} ({', '.join(columns)})")
        places = ", ".join("?" * len(list(columns)))
        values = [[_stored(value) for value in row.values()] for row in rows]
        self._sqlite.executemany(f"insert into {table} values ({places})", values)  # noqa: S608

    def drop(self, table: str) -> None:
        self._sqlite.execute(f"drop table if exists {table}")

    def run(self, statement: str, values: Iterable[object] = ()) -> list[tuple[str, tuple]]:
        self.statements.append((statement, list(values)))
        cursor = self._sqlite.execute(
            statement.replace("%s", "?"), [_stored(value) for value in values]
        )
        names = [column[0] for column in cursor.description]
        return [(names, row) for row in cursor.fetchall()]


def _stored(value: object) -> object:
    if isinstance(value, dt.datetime):
        return value.astimezone(dt.UTC).isoformat(timespec="microseconds")
    return value


class PostgresStandin(Database):
    """What ``psycopg.connect`` gives, as far as the reader uses it."""

    fails: Exception | None = None

    @staticmethod
    def zone(time: dt.datetime) -> dt.datetime:
        return time.astimezone(FAR)

    def connect(self, **login: object) -> "PostgresStandin":
        assert "default_transaction_read_only=on" in login["options"], "the agent only reads"
        assert login["host"] == "postgres.test" and login["password"]
        if self.fails:
            raise self.fails
        return self

    def __enter__(self) -> "PostgresStandin":
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def execute(self, statement: str, values: list[object]) -> "PostgresStandin":
        try:
            self._found = self.run(statement, values)
        except sqlite3.OperationalError as error:
            kind = psycopg.errors.UndefinedTable if "no such table" in str(error) else psycopg.Error
            raise kind(str(error)) from None
        return self

    def fetchall(self) -> list[tuple[object, ...]]:
        def typed(name: str, value: object) -> object:
            if value is not None and _TIME.fullmatch(name):
                return self.zone(dt.datetime.fromisoformat(value))
            if name == "full_rebuild":
                return bool(value)
            return Decimal(str(value)) if name == "seconds" else value

        return [tuple(map(typed, names, row)) for names, row in self._found]


class TrinoStandin(Database):
    """Trino's protocol: the first answer has no row, and then come pages of two."""

    address = "https://trino.test:8443"

    def __init__(self, schemas: Iterable[str], password: str) -> None:
        super().__init__(schemas)
        self._login = "Basic " + base64.b64encode(f"viewer:{password}".encode()).decode()
        # Sent before the real answers, one for each request: a status, a text, a JSON or an error.
        self.first: list[int | str | dict | Exception] = []
        self.requests: list[str] = []

    def answer(self, request: httpx2.Request) -> httpx2.Response:
        self.requests.append(f"{request.method} {request.url}")
        assert request.headers["authorization"] == self._login
        if self.first:
            match self.first.pop(0):
                case Exception() as error:
                    raise error
                case int(status):
                    there = {"location": f"{self.address}/v1/statement/x/1"}
                    return httpx2.Response(status, text="CANARY-planted", headers=there)
                case str(text):
                    return httpx2.Response(200, text=text)
                case body:
                    return httpx2.Response(200, json=body)
        if request.method == "POST":
            assert request.headers["x-trino-catalog"] == CATALOG
            assert request.headers["x-trino-user"] == "viewer"
            try:
                self._rows = [list(row) for _, row in self.run(request.content.decode())]
            except sqlite3.OperationalError as error:
                names = {"no such table": "TABLE_NOT_FOUND", "no such column": "COLUMN_NOT_FOUND"}
                (name,) = [name for text, name in names.items() if text in str(error)]
                return httpx2.Response(200, json=failed(name))
            return httpx2.Response(200, json=self._part(0) | {"data": None})
        return httpx2.Response(200, json=self._part(int(request.url.path.rsplit("/", 1)[1])))

    def _part(self, n: int) -> dict[str, object]:
        """Part 1 is empty, as when Trino has no row yet."""
        start = (n - 2) * 2
        part: dict[str, object] = {"stats": {"state": "RUNNING"}}
        if n >= 2:
            part["data"] = self._rows[start : start + 2]
        if n >= 2 and start + 2 >= len(self._rows):
            return part | {"stats": {"state": "FINISHED"}}
        return part | {"nextUri": f"{self.address}/v1/statement/executing/q1/{n + 1}"}


def failed(name: str) -> dict[str, object]:
    return {"stats": {"state": "FAILED"}, "error": {"errorName": name, "message": "CANARY-planted"}}
