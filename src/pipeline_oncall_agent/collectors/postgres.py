"""The run log, the landings and the stream's progress, from the platform's PostgreSQL."""

import datetime as dt
import json
from collections.abc import Callable
from decimal import Decimal
from typing import Any
from urllib.parse import urlsplit

import psycopg
from pydantic import AwareDatetime

from pipeline_oncall_agent.collectors.base import Where
from pipeline_oncall_agent.collectors.errors import SourceError, without_login
from pipeline_oncall_agent.collectors.tables import Table
from pipeline_oncall_agent.gate import Gate, Source
from pipeline_oncall_agent.schema import Strict, parse

# The server refuses a write, also when the account could do one.
_SESSION = "-c default_transaction_read_only=on -c statement_timeout=30000"


class Postgres:
    """``address`` is ``<host>:<port>/<database>``."""

    def __init__(
        self,
        gate: Gate,
        address: str,
        user: str,
        password: str,
        connect: Callable[..., Any] = psycopg.connect,
    ) -> None:
        self.address = without_login(address)
        self._gate, self._connect = gate, connect
        parts = urlsplit(f"//{address}")
        self._login = {
            "host": parts.hostname, "port": parts.port, "dbname": parts.path.strip("/"),
            "user": user, "password": password,
        }  # fmt: skip
        if not all(self._login.values()):  # libpq would look for them on this computer.
            raise ValueError("PostgreSQL needs <host>:<port>/<database>, a user and a password")
        # Empty, or the address in PGHOSTADDR would get the password.
        self._login |= {"hostaddr": "", "connect_timeout": 5, "options": _SESSION}

    def rows(
        self, table: Table, where: Where, before: dt.datetime | None, most: int | None
    ) -> tuple[int, list[Any]] | None:
        """How many there are, and at most ``most`` of them. None when the table is not there."""
        name = self._gate.check(Source.TABLES, table.name)
        statement, values = _select(name, table, where, before, most)
        found = self._read(statement, values)
        if found is None:
            return None
        return found[0][0] if found else 0, [_parsed(table.model, row[1:]) for row in found]

    def _read(self, statement: str, values: list[object]) -> list[tuple[Any, ...]] | None:
        try:
            with self._connect(**self._login) as connection:
                return connection.execute(statement, values).fetchall()
        except psycopg.errors.UndefinedTable:
            return None
        except psycopg.errors.InsufficientPrivilege:
            what = "refused the read"
        except psycopg.errors.QueryCanceled:  # By the time limit of the session.
            what = "stopped the read, which took too long"
        except psycopg.OperationalError:
            what = "refused the login or does not answer"
        except psycopg.Error:
            what = "returned an error"
        # Outside the except block: the original error, which can quote a value, is not chained.
        raise SourceError(f"PostgreSQL: {what}")


def _select(
    name: str, table: Table, where: Where, before: dt.datetime | None, most: int | None
) -> tuple[str, list[object]]:
    """In the order of ``in_order``. The names come from ``TABLES``, and all else is a parameter."""
    fields = table.model.model_fields

    def in_bytes(column: str) -> str:
        # As Python sorts text. The database has the order of its own language.
        text = fields[column].annotation not in (int, AwareDatetime)
        return f'{column} collate "C"' if text else column

    order = [f"{table.time} desc", *map(in_bytes, table.key)]
    newest = f"row_number() over (partition by {', '.join(table.series)} order by "
    if table.series:
        order.insert(0, f"{newest}{', '.join(order)}) > 1")
    if table.failed_first:
        order.insert(0, "status <> 'failed'")
    tests = [f"{column} in ({', '.join(['%s'] * len(some))})" for column, some in where.items()]
    values: list[object] = [value for some in where.values() for value in some]
    if before is not None:
        tests.append(f"{table.time} < %s")
        values.append(before)
    statement = f"select count(*) over (), {', '.join(fields)} from {name}"  # noqa: S608
    if tests:
        statement += f" where {' and '.join(tests)}"
    statement += f" order by {', '.join(order)}"
    if most is not None:
        statement += " limit %s"
        values.append(most)
    return statement, values


def _parsed[M: Strict](model: type[M], row: tuple[Any, ...]) -> M:
    fields = dict(zip(model.model_fields, row, strict=True))
    return parse(model, json.dumps(fields, default=_plain), "PostgreSQL's answer")


def _plain(value: object) -> object:
    match value:
        case dt.datetime() if value.tzinfo:
            return value.astimezone(dt.UTC).isoformat()
        case Decimal():
            return float(value)
    raise SourceError("PostgreSQL: the answer has an unknown form")
