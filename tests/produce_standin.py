"""Stand-ins for the throwaway stack: a bucket in memory, with sound drops in it."""

import csv
import datetime as dt
import gzip
import hashlib
import io
import json
from typing import Any

ROW = "rowvalue"  # In the records of every file: no output may repeat it.
DAY = dt.date(2026, 12, 5)
TABLES = {
    "bioguardia_ops": {"species": "species_id", "planting_lots": "lot_id"},
    "bioguardia_finance": {"fine_payments": "payment_id"},
}


class Bucket(dict[str, bytes]):
    """Stops after ``limit`` changes, as a killed connection does."""

    limit: int | None = None

    def read(self, prefix: str) -> dict[str, bytes]:
        return {key: body for key, body in sorted(self.items()) if key.startswith(prefix)}

    def write(self, changes: dict[str, bytes | None]) -> None:
        for number, (key, body) in enumerate(changes.items()):
            if number == self.limit:
                self.limit = None
                raise ConnectionError(ROW)
            if body is None:
                self.pop(key, None)
            else:
                self[key] = body


def bucket(days: int = 4) -> Bucket:
    made = Bucket()
    for back in range(days):
        for source in TABLES:
            add_drop(made, source, DAY - dt.timedelta(days=back))
    return made


def add_drop(to: Bucket, source: str, day: dt.date, version: int = 1) -> str:
    """As the platform's simulator writes one. Returns the drop's prefix."""
    prefix = f"{source}/export_date={day}/export_version={version}/"
    tables: list[dict[str, Any]] = []
    for name, key in TABLES[source].items():
        text = io.StringIO(newline="")
        rows = [[f"{name}-{number}", f"{ROW}, {number}"] for number in range(20)]
        csv.writer(text, lineterminator="\n").writerows([[key, "note"], *rows])
        body = gzip.compress(text.getvalue().encode(), mtime=0)
        to[f"{prefix}{name}.csv.gz"] = body
        tables.append(
            {
                "table": name,
                "file": f"{name}.csv.gz",
                "format": "csv",
                "key": [key],
                "rows": len(rows),
                "bytes": len(body),
                "uncompressed_bytes": len(text.getvalue()),
                "sha256": hashlib.sha256(body).hexdigest(),
                "columns": [{"name": key, "type": "string"}, {"name": "note", "type": "string"}],
            }
        )
    about = {"source_id": source, "export_date": str(day), "export_version": version}
    manifest = {**about, "released_at": f"{day + dt.timedelta(days=1)}T02:00:00-03:00"}
    text_ = json.dumps({**manifest, "table_count": len(tables), "tables": tables}).encode()
    to[f"{prefix}_manifest.json"] = text_
    marker = {**about, "manifest_sha256": hashlib.sha256(text_).hexdigest()}
    to[f"{prefix}_SUCCESS"] = json.dumps(marker).encode()
    return prefix
