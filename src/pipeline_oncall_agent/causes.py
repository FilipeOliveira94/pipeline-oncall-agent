"""The closed list of causes. The texts are for the agent's prompt and for people.

The examples avoid the scenarios of the benchmark where the cause allows it.
A change here changes what counts as a right answer.
"""

from dataclasses import dataclass
from enum import StrEnum
from typing import Literal

ObjectKind = Literal["table", "task", "service"]


class Cause(StrEnum):
    FILE_CORRUPT = "file_corrupt"
    FILE_MISSING = "file_missing"
    DROP_NOT_DELIVERED = "drop_not_delivered"
    CONTRACT_MISMATCH = "contract_mismatch"
    INVALID_RECORDS = "invalid_records"
    SERVICE_UNAVAILABLE = "service_unavailable"
    RESOURCE_EXHAUSTED = "resource_exhausted"
    CREDENTIAL_REJECTED = "credential_rejected"
    TRANSFORM_DEFECT = "transform_defect"
    BLOCKED_BY_OPEN_CHECK = "blocked_by_open_check"
    STREAM_STOPPED = "stream_stopped"
    STREAM_DATA_EXPIRED = "stream_data_expired"
    HEALTHY = "healthy"


# An answer, not a cause: no line of the evidence points at a cause, or two causes fit equally well.
# When a line points at one and does not settle it, the answer is that cause with low confidence.
UNKNOWN = "unknown"


@dataclass(frozen=True, slots=True)
class CauseInfo:
    definition: str
    fits: str
    does_not_fit: str
    object_kinds: tuple[ObjectKind, ...]
    """Kinds that the object at fault may have. Empty: no object."""


CAUSES: dict[Cause, CauseInfo] = {
    Cause.FILE_CORRUPT: CauseInfo(
        "A delivered file is damaged: it cannot be read, or its size or checksum is not the one "
        "in its manifest.",
        "A compressed file with a damaged header.",
        "A readable file with an impossible date in one record: invalid_records.",
        ("table",),
    ),
    Cause.FILE_MISSING: CauseInfo(
        "A drop arrived without a file that its manifest lists.",
        "The manifest lists two files for a table and one is there.",
        "No file of the drop is there: drop_not_delivered.",
        ("table",),
    ),
    Cause.DROP_NOT_DELIVERED: CauseInfo(
        "A whole expected drop had not arrived by its deadline.",
        "A source's drop for one day is absent after the deadline.",
        "The drop is absent and its deadline has not passed: healthy.",
        ("task",),
    ),
    Cause.CONTRACT_MISMATCH: CauseInfo(
        "The structure of the data or of a stored table (columns, names, types) differs from its "
        "current contract, whichever of the two changed.",
        "A required column arrives under another name.",
        "The columns are right and a value is out of range: invalid_records.",
        ("table",),
    ),
    Cause.INVALID_RECORDS: CauseInfo(
        "The file is intact and its structure is right, but its records break a rule on values, "
        "keys or counts (the declared count included), and a step fails or the drop is rejected "
        "for it.",
        "Two records with the same primary key stop the load.",
        "A number column arrives as text: contract_mismatch.",
        ("table",),
    ),
    Cause.SERVICE_UNAVAILABLE: CauseInfo(
        "A service that the step needs does not answer.",
        "PostgreSQL refuses connections while a step saves its result.",
        "The service answers and refuses the login: credential_rejected.",
        ("service",),
    ),
    Cause.RESOURCE_EXHAUSTED: CauseInfo(
        "A step or service reached a limit of memory, disk or another resource.",
        "Trino stops a query at its memory limit.",
        "The service was stopped, with resources to spare: service_unavailable.",
        # The service only when no task is involved, as in the stream.
        ("task", "service"),
    ),
    Cause.CREDENTIAL_REJECTED: CauseInfo(
        "A service answers and refuses the identity or its permission.",
        "PostgreSQL refuses the password of a role.",
        "The login gets no answer: service_unavailable.",
        ("service",),
    ),
    Cause.TRANSFORM_DEFECT: CauseInfo(
        "The platform's own transformation code is wrong, and its input follows the contract.",
        "A Silver script divides by a column that may be zero.",
        "A model fails because the source lacks a declared column: contract_mismatch.",
        ("table",),
    ),
    Cause.BLOCKED_BY_OPEN_CHECK: CauseInfo(
        "The table in question has no problem of its own and is held back by a check that is "
        "still open on another table.",
        "A history table is not updated because a check of its Bronze table is open.",
        "The question is about the table whose check failed: the cause of that failure.",
        # The table whose check is open, not the one held back.
        ("table",),
    ),
    Cause.STREAM_STOPPED: CauseInfo(
        "The stream consumer is not running or not advancing, and Kafka still has the unread "
        "events.",
        "The consumer died two hours ago and its lag grows.",
        "Few events arrive and the lag is zero: healthy.",
        ("service",),
    ),
    Cause.STREAM_DATA_EXPIRED: CauseInfo(
        "The consumer was behind for longer than Kafka keeps events, so some are lost.",
        "The next event to read is older than the oldest one in Kafka.",
        "The consumer is stopped and its next event is still there: stream_stopped.",
        ("service",),
    ),
    Cause.HEALTHY: CauseInfo(
        "The run did what it should, or what looks odd is declared behaviour.",
        "A step is skipped because no new file arrived.",
        "The run succeeded and a day is missing from a table: the cause of the missing day.",
        (),
    ),
}

# Which cause wins when two fit.
TIE_BREAKS: tuple[str, ...] = (
    "blocked_by_open_check wins over the reason why that check failed, when the question is about "
    "the held table.",
    "stream_data_expired wins over stream_stopped: data is already lost, so restarting is not "
    "enough.",
    "stream_stopped is for a stop without a visible reason. If the evidence shows one (Kafka "
    "down, a refused login, no memory), that cause wins. A plain stop signal is not a reason.",
    "contract_mismatch wins over transform_defect when the code would work on data that follows "
    "the contract.",
    "A rejected drop has the cause of its rejection, also when the landing task succeeds. It is "
    "not healthy.",
)
