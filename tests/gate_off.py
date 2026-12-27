"""The gate, switched off. Only for tests: it shows that a canary test can fail."""

from urllib.parse import unquote

from pipeline_oncall_agent.gate import Gate, Source


class GateOff(Gate):
    """Reads what it is asked for, as a reader without the allowlist would."""

    def check(self, source: Source, name: str) -> str:
        return name

    def read(self, source: Source, path: str) -> str:
        while (decoded := unquote(path)) != path:
            path = decoded
        return (self._folders[source] / path).read_text()
