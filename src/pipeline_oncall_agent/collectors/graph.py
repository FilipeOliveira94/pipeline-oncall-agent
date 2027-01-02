"""What a table reads and what reads it, from the nodes of the dbt manifest."""

from collections import defaultdict, deque
from collections.abc import Collection, Mapping, Sequence, Set

from pipeline_oncall_agent.evidence import ManifestNode

# A test or an analysis is not a table, and nothing is built from it.
TABLE_TYPES = frozenset({"model", "source", "seed", "snapshot"})


def table_of(node: ManifestNode) -> str:
    return f"{node.schema_name}.{node.name}"


def related(nodes: Sequence[ManifestNode], start: Set[str], direction: str) -> dict[str, int]:
    """The ids of the nodes ``upstream`` or ``downstream``, each with its shortest distance."""
    known = {node.unique_id for node in nodes}
    reads = {node.unique_id: known.intersection(node.depends_on) for node in nodes}
    return distances(reads, start, direction)


def distances(
    reads: Mapping[str, Collection[str]], start: Set[str], direction: str
) -> dict[str, int]:
    """The same for any names, from what each one reads."""
    beside: Mapping[str, Collection[str]] = reads
    if direction == "downstream":
        beside = defaultdict(set)
        for name, parents in reads.items():
            for parent in parents:
                beside[parent].add(name)
    distance = dict.fromkeys(start, 0)
    waiting = deque(start)
    while waiting:
        here = waiting.popleft()
        for other in beside.get(here, ()):
            if other not in distance:
                distance[other] = distance[here] + 1
                waiting.append(other)
    return {name: steps for name, steps in distance.items() if name not in start}
