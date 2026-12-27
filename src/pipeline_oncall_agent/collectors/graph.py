"""What a table reads and what reads it, from the nodes of the dbt manifest."""

from collections import defaultdict, deque
from collections.abc import Sequence, Set
from typing import Literal

from pipeline_oncall_agent.evidence import ManifestNode

# A test or an analysis is not a table, and nothing is built from it.
TABLE_TYPES = frozenset({"model", "source", "seed", "snapshot"})


def table_of(node: ManifestNode) -> str:
    return f"{node.schema_name}.{node.name}"


def related(
    nodes: Sequence[ManifestNode], start: Set[str], direction: Literal["upstream", "downstream"]
) -> dict[str, int]:
    """The ids of the nodes in that direction, each with its shortest distance."""
    beside: dict[str, set[str]] = defaultdict(set)
    known = {node.unique_id for node in nodes}
    for node in nodes:
        for parent in known.intersection(node.depends_on):
            if direction == "upstream":
                beside[node.unique_id].add(parent)
            else:
                beside[parent].add(node.unique_id)
    distance = dict.fromkeys(start, 0)
    waiting = deque(start)
    while waiting:
        here = waiting.popleft()
        for other in beside[here]:
            if other not in distance:
                distance[other] = distance[here] + 1
                waiting.append(other)
    return {id_: steps for id_, steps in distance.items() if id_ not in start}
