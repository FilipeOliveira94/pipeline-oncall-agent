"""Reading the platform's buckets in MinIO. There is no way to write in here."""

from collections.abc import Callable, Iterator
from typing import Any

from boto3.session import Session
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from pipeline_oncall_agent.collectors.base import MAX_RAW_LINE
from pipeline_oncall_agent.collectors.errors import NoBucket, SourceError, without_login
from pipeline_oncall_agent.gate import Gate, Refused, Source

_CHUNK = 1 << 16
# A longer line is cut, so a log without line breaks does not fill the memory. A character has
# 4 bytes at most, so what is left is over ``MAX_RAW_LINE`` and no part of it is shown.
_LONGEST_LINE = 4 * MAX_RAW_LINE + 1
_LARGEST_TEXT = 1 << 27  # The platform's dbt manifest has a few megabytes.
_REFUSED = {"AccessDenied", "InvalidAccessKeyId", "SignatureDoesNotMatch"}


class Buckets:
    """Names are ``<bucket>/<key>``, as in the gate."""

    def __init__(self, gate: Gate, address: str, access_key: str, secret_key: str) -> None:
        self._gate = gate
        # With its own login, or boto3 would look for one on this computer.
        self._client = self._call(
            Session().client,
            "s3",
            endpoint_url=without_login(address),
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name="us-east-1",
            config=Config(
                proxies={},
                s3={"addressing_style": "path"},
                retries={"mode": "standard", "total_max_attempts": 3},
                connect_timeout=5,
                read_timeout=60,
            ),
        )

    def has(self, name: str) -> bool:
        bucket, key = self._checked(name)
        # Not a HEAD: its 404 has no text, so a missing bucket would be a missing object.
        answer = self._call(self._client.get_object, Bucket=bucket, Key=key)
        if answer is not None:
            answer["Body"].close()  # Unread.
        return answer is not None

    def names(self, prefix: str) -> tuple[list[str], int]:
        """The names below a prefix, sorted, and how many the gate refused."""
        bucket, start = self._checked(prefix)
        allowed: list[str] = []
        refused = 0
        more: dict[str, str] = {}
        while True:
            page = self._call(self._client.list_objects_v2, Bucket=bucket, Prefix=start, **more)
            if not page or "Name" not in page:  # Another server's page is not an empty bucket.
                raise SourceError("MinIO: the answer has an unknown form")
            for item in page.get("Contents", ()):
                try:
                    allowed.append(self._gate.check(Source.BUCKETS, f"{bucket}/{item['Key']}"))
                except Refused:
                    refused += 1
            if not page.get("NextContinuationToken"):
                return sorted(allowed), refused
            more = {"ContinuationToken": page["NextContinuationToken"]}

    def text(self, name: str) -> str | None:
        """A whole object. None when it is not there."""
        bucket, key = self._checked(name)
        answer = self._call(self._client.get_object, Bucket=bucket, Key=key)
        if answer is None:
            return None
        body = self._call(answer["Body"].read, _LARGEST_TEXT + 1)
        if len(body) > _LARGEST_TEXT:
            raise SourceError("MinIO: the object is too large to be read whole")
        return body.decode("utf-8", errors="replace")

    def lines(self, name: str) -> Iterator[str] | None:
        """The lines of an object, as they arrive. None when it is not there."""
        bucket, key = self._checked(name)
        answer = self._call(self._client.get_object, Bucket=bucket, Key=key)
        return None if answer is None else self._lines(answer["Body"])

    def _lines(self, body: Any) -> Iterator[str]:
        line = b""
        while chunk := self._call(body.read, _CHUNK):
            first, *others = chunk.split(b"\n")
            line += first[: _LONGEST_LINE - len(line)]
            for other in others:
                yield line.decode("utf-8", errors="replace")
                line = other
        if line:
            yield line.decode("utf-8", errors="replace")

    def _checked(self, name: str) -> tuple[str, str]:
        bucket, _, key = self._gate.check(Source.BUCKETS, name).partition("/")
        return bucket, key

    def _call(self, function: Callable[..., Any], *args: Any, **options: Any) -> Any:
        """None when the object is not there. Any other failure is a ``SourceError``."""
        try:
            return function(*args, **options)
        except ClientError as error:
            code = str(error.response.get("Error", {}).get("Code"))
        except BotoCoreError:
            code = ""
        except Exception:  # boto3 lets some through, with the address or a part of the answer.
            code = "unknown"
        # Outside the except block: the original error is not chained.
        if code == "NoSuchKey":
            return None
        if code in _REFUSED:
            raise SourceError("MinIO: refused the login or the read")
        if code == "NoSuchBucket":
            raise NoBucket("MinIO: has no such bucket")
        raise SourceError("MinIO: returned an error" if code else "MinIO: does not answer")
