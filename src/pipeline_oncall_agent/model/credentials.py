"""The API key: read once from its own variable, then kept out of everything that is written.

Adapted from `evals/harness/credentials.py` and `record.py` of governed-metrics-mcp at e1dbbde.
"""

from __future__ import annotations

import json
import logging
import re
from collections.abc import MutableMapping

from pipeline_oncall_agent.model.errors import PaidRunError

# Not ANTHROPIC_API_KEY: Claude Code would pick that one up and bill its sessions to this key.
KEY_VARIABLE = "PIPELINE_ONCALL_API_KEY"
_SDK_LOGGERS = ("anthropic", "httpx2", "httpcore2")
_ANY_KEY = re.compile(r"sk-ant-[A-Za-z0-9_-]+")
# The secrets this process has read. See `keep_out`.
_kept_out: set[str] = set()


def take_key(environ: MutableMapping[str, str]) -> str:
    """The key, removed from the environment, so that no child process finds it there.

    Every `ANTHROPIC_*` variable goes too: they can set another address, more headers, another
    credential or debug logs. There is no other source for the key.
    """
    key = environ.pop(KEY_VARIABLE, "").strip()
    for name in [name for name in environ if name.startswith("ANTHROPIC_")]:
        del environ[name]
    if not key:
        raise PaidRunError(f"set {KEY_VARIABLE} to an API key; no other credential is used")
    # The HTTP client quotes a header that it cannot send.
    if not re.fullmatch(r"[!-~]{20,}", key):
        raise PaidRunError(f"{KEY_VARIABLE} does not hold an API key")
    keep_out(key)
    for name in _SDK_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)
    return key


def keep_out(secret: str) -> None:
    """From here on `redacted` removes this value, as it is and as JSON and Python write it."""
    quoted = (json.dumps(secret), json.dumps(secret, ensure_ascii=False), repr(secret))
    _kept_out.update((secret, *(form[1:-1] for form in quoted)))


def redacted(text: str) -> str:
    """For the terminal and for files, where an error of a library can quote anything."""
    for secret in sorted(_kept_out, key=len, reverse=True):
        text = text.replace(secret, "[removed]")
    return _ANY_KEY.sub("[removed]", text)
