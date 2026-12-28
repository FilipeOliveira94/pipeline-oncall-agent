"""The arms that exist. A new arm is one entry in `ARMS`."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

from evals.record import Arm
from pipeline_oncall_agent.conversation import Draft, Ended
from pipeline_oncall_agent.diagnosis.agent import MAX_REQUESTS, SYSTEM, TOOLS, diagnose
from pipeline_oncall_agent.gate import Gate


class Ask(Protocol):
    def __call__(self, question: str, gate: Gate, draft: Draft) -> Ended:
        """Answers one question. Never give an arm more than this: the rest is the answer key.

        The arm adds each step to `draft.steps`, asks the model with `draft.ask`, and returns how
        it ended. It lets an error through, and the runner records it.
        """
        ...


@dataclass(frozen=True, slots=True)
class ArmSetup:
    ask: Ask
    # The same for every incident, because the run records its hash. Null: the arm has no model.
    system: str | None = None
    tools: tuple[dict[str, Any], ...] = ()
    # What the arm stops at, for the record: {"max_requests": 20}
    limits: Mapping[str, int] = field(default_factory=dict)


# POA-21 adds the two baselines.
ARMS: dict[Arm, ArmSetup] = {
    Arm.AGENT: ArmSetup(diagnose, SYSTEM, TOOLS, {"max_requests": MAX_REQUESTS})
}
