"""POA-7: the client reserves before it sends, and the API key is in nothing that is written."""

from __future__ import annotations

import json
import logging
import os
import socket
import subprocess
import sys
import traceback
from decimal import Decimal

import httpx2
import pytest
from model_standin import HAIKU, KEY, OPUS, SONNET, Model, fails, says

from pipeline_oncall_agent import cli
from pipeline_oncall_agent.model import client as client_module
from pipeline_oncall_agent.model import credentials, spending
from pipeline_oncall_agent.model.client import ModelClient, start_paid_run
from pipeline_oncall_agent.model.credentials import KEY_VARIABLE, keep_out, redacted, take_key
from pipeline_oncall_agent.model.errors import ApiFailure, PaidRunError, SpendingLimit
from pipeline_oncall_agent.model.limits import Stage
from pipeline_oncall_agent.model.spending import Spending, spending_by_stage

QUESTION = [{"role": "user", "content": "Why did it fail?"}]
TOOL = {"name": "read_log", "description": "A log.", "input_schema": {"type": "object"}}


def _ask(transport: Model | None, model: str = SONNET, tools=(), messages=QUESTION, waits=None):
    run = Spending(Stage.DRY, "r")
    wait = (waits if waits is not None else []).append
    with ModelClient(KEY, run, model, "medium", transport, wait) as client:
        return client.ask("You read logs.", list(tools), messages)


def _spent() -> Decimal:
    return spending_by_stage()[Stage.DRY].spent


def _lines(record) -> list[dict]:
    return [json.loads(line) for line in record.read_text().splitlines()]


# --- reading the key


def test_the_key_is_taken_out_of_the_environment() -> None:
    environ = {
        KEY_VARIABLE: f" {KEY}\n",
        "ANTHROPIC_API_KEY": "another",
        "ANTHROPIC_AUTH_TOKEN": "another",
        "ANTHROPIC_BASE_URL": "https://elsewhere.example",
        "ANTHROPIC_CUSTOM_HEADERS": "x: y",
        "ANTHROPIC_LOG": "debug",
        "PATH": "/bin",
    }
    assert take_key(environ) == KEY
    assert environ == {"PATH": "/bin"}
    assert redacted(f"x {KEY} y") == "x [removed] y"
    assert logging.getLogger("anthropic").level == logging.WARNING


@pytest.mark.parametrize("value", [None, "", "  ", "two words that are long enough", "short"])
def test_without_a_key_there_is_no_run(value, monkeypatch, record) -> None:
    monkeypatch.setenv("ANTHROPIC_API_KEY", KEY)
    monkeypatch.delenv(KEY_VARIABLE, raising=False)
    if value is not None:
        monkeypatch.setenv(KEY_VARIABLE, value)
    with pytest.raises(PaidRunError, match=KEY_VARIABLE) as error:
        start_paid_run(Stage.DRY, "r", SONNET, "medium")
    assert not (value or "").strip() or value not in str(error.value)
    assert KEY not in str(error.value)
    assert not record.parent.exists()


START = """
import pathlib, socket, subprocess, sys
def no(*a, **k): sys.exit("the network was used")
socket.socket.connect = no; socket.getaddrinfo = no
from pipeline_oncall_agent.model import spending
from pipeline_oncall_agent.model.client import start_paid_run
from pipeline_oncall_agent.model.errors import PaidRunError
spending.record_path = lambda: pathlib.Path(sys.argv[1])
try:
    start_paid_run("dry", "r", "claude-sonnet-5-6", "medium")
except PaidRunError as exc:
    sys.exit(str(exc))
child = "import os; print('child:', sorted(os.environ), os.environ)"
subprocess.run([sys.executable, "-c", child], check=True)
print("arguments:", sys.argv, pathlib.Path("/proc/self/cmdline").read_bytes())
"""


def _start(record, **env: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603
        [sys.executable, "-c", START, str(record)],
        env={"PATH": os.environ["PATH"], "HOME": "/x", "ANTHROPIC_API_KEY": KEY, **env},
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def test_a_real_process_without_a_key_stops_with_a_clear_message(record) -> None:
    done = _start(record)
    assert done.returncode == 1
    assert done.stderr.strip() == (f"set {KEY_VARIABLE} to an API key; no other credential is used")
    assert done.stdout == "" and not record.exists()


def test_a_child_process_and_the_arguments_do_not_have_the_key(record) -> None:
    done = _start(record, **{KEY_VARIABLE: KEY})
    assert (done.returncode, done.stderr) == (0, "")
    assert "child:" in done.stdout and "arguments:" in done.stdout and "PATH" in done.stdout
    assert not any(form in done.stdout for form in _forms())
    assert KEY_VARIABLE not in done.stdout and "ANTHROPIC" not in done.stdout


def test_a_run_does_not_start_without_a_price_or_a_readable_record(monkeypatch, record) -> None:
    monkeypatch.setenv(KEY_VARIABLE, KEY)
    with pytest.raises(PaidRunError, match="claude-sonnet-5-5 has no price"):
        start_paid_run(Stage.DRY, "r", "claude-sonnet-5-5", "medium")
    assert KEY_VARIABLE not in os.environ

    record.parent.mkdir()
    record.write_text("{")
    monkeypatch.setenv(KEY_VARIABLE, KEY)
    with pytest.raises(PaidRunError, match="what was spent is not known"):
        start_paid_run(Stage.DRY, "r", SONNET, "medium")
    record.unlink()
    monkeypatch.setenv(KEY_VARIABLE, KEY)
    with start_paid_run(Stage.DRY, "r", HAIKU, "low") as client:
        assert (client.model, client.effort) == (HAIKU, "low")


# --- sending


def test_what_is_sent(monkeypatch) -> None:
    """One address and one key, whatever the environment says when the client is made."""
    for name, value in {
        "ANTHROPIC_BASE_URL": "https://elsewhere.example",
        "ANTHROPIC_API_KEY": "another",
    }.items():
        monkeypatch.setenv(name, value)
    model = Model(says("Because.", OPUS))
    message, usage = _ask(model, OPUS, [TOOL])
    assert message.content[0].text == "Because." and usage.output_tokens == 100
    [request], [body] = model.requests, model.bodies
    assert request.url == "https://api.anthropic.com/v1/messages"
    sent = " ".join(request.headers.values())
    assert KEY in sent and "another" not in sent
    assert body["model"] == OPUS and body["output_config"] == {"effort": "medium"}
    assert body["max_tokens"] == 16_000 and body["inference_geo"] == "global"
    assert body["messages"] == QUESTION and body["tools"] == [TOOL]
    markers = (body["cache_control"], body["system"][0]["cache_control"])
    assert markers == ({"type": "ephemeral"}, {"type": "ephemeral"})
    assert not {"fallbacks", "thinking", "tool_choice", "speed"} & set(body)


def test_no_proxy_is_used(monkeypatch) -> None:
    """On the client's own transport, stopped where it looks up the address."""
    asked = []

    def look_up(host, *_: object, **__: object) -> None:
        asked.append(host)
        raise OSError("no network in a test")

    monkeypatch.setattr(socket, "getaddrinfo", look_up)
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example:1")
    monkeypatch.setenv("ALL_PROXY", "http://proxy.example:1")
    with pytest.raises(ApiFailure, match="APIConnectionError"):
        _ask(None)
    assert asked == ["api.anthropic.com"] * 3
    assert _spent() == 0


def test_a_redirect_is_not_followed() -> None:
    moved = httpx2.Response(307, headers={"location": "https://elsewhere.example/v1/messages"})
    model = Model(moved, says())
    with pytest.raises(ApiFailure, match="307"):
        _ask(model)
    assert [request.url.host for request in model.requests] == ["api.anthropic.com"]


def test_another_model_stops_the_run(record) -> None:
    """Nobody knows its price, so the reservation stays."""
    with pytest.raises(PaidRunError, match="another model answered"):
        _ask(Model(says(model=OPUS)))
    [reserved] = _lines(record)
    assert _spent() == Decimal(reserved["usd"]) > Decimal("0.16")


# --- the reservation


def test_a_request_that_could_pass_the_limit_is_not_sent(record) -> None:
    """The most one request can cost is over 0.16: 16,000 output tokens at $10 per million."""
    earlier = Spending(Stage.DRY, "earlier")
    earlier.settle(earlier.reserve(Decimal("4.84"), SONNET), Decimal("4.84"))
    before = record.read_text()
    model = Model(says())
    with pytest.raises(SpendingLimit, match="the dry stage has 0.1600 left of 5"):
        _ask(model)
    assert model.requests == [] and record.read_text() == before


def test_the_reservation_is_on_the_disk_before_the_request(record) -> None:
    def looks(_body) -> httpx2.Response:
        [line] = _lines(record)
        assert line["event"] == "reserved" and Decimal(line["usd"]) > Decimal("0.16")
        return says()

    _ask(Model(looks))
    # 1,000 x $2 + 100 x $10, per million.
    assert _spent() == Decimal("0.003")


def test_the_cost_of_a_request_is_what_it_used() -> None:
    """1,000 x $2 + 100 x $10 + 5,000 x $0.10 + 400 x $2.50, per million."""
    _ask(Model(says(cache_read_input_tokens=5_000, cache_creation_input_tokens=400)))
    assert _spent() == Decimal("0.0045")


# The rest of the request is about 500 bytes, and the client adds 3,000 for the API's own text.
@pytest.mark.parametrize("size", [10, 96_000, 97_500, 300_000])
@pytest.mark.parametrize("model", [HAIKU, SONNET, OPUS])
def test_the_reservation_is_never_below_the_cost(model, size, record) -> None:
    """One token per byte, all written to the cache, and every output token used."""

    def dearest(body) -> httpx2.Response:
        tokens = len(json.dumps(body, ensure_ascii=False).encode()) + 2_000
        counts = {"input_tokens": 0, "cache_creation_input_tokens": tokens}
        return says(model=model, output_tokens=16_000, **counts)

    # Characters of several bytes, which can be several tokens.
    messages = [{"role": "user", "content": "é" * (size // 2)}]
    _ask(Model(dearest), model, [TOOL], messages)
    reserved, settled = _lines(record)
    assert Decimal(reserved["usd"]) >= Decimal(settled["usd"]) > 0


def test_haiku_reserves_the_higher_price_for_a_long_prompt(record) -> None:
    for size in (90_000, 100_000):
        _ask(Model(says(model=HAIKU)), HAIKU, messages=[{"role": "user", "content": "x" * size}])
    short, _, long, _ = (Decimal(line["usd"]) for line in _lines(record))
    # The output alone is 16,000 x $0.50 or $2.50 per million; the prompt is 90,000 or 100,000
    # tokens and up to 5,000 more, x $0.125 or $0.625.
    assert Decimal("0.01925") < short < Decimal("0.0199")
    assert Decimal("0.1025") < long < Decimal("0.1057")


IMAGE = {"type": "image", "source": {"type": "url", "url": "https://a.example/b.png"}}
MARKER = {"cache_control": {"type": "ephemeral", "ttl": "1h"}}
RESULT = {"type": "tool_result", "tool_use_id": "toolu_1"}
NOT_COUNTABLE = {
    "an image": ([], [IMAGE]),
    "a document": ([], [{"type": "document", "source": {"type": "file", "file_id": "f"}}]),
    "an image in a tool result": ([], [RESULT | {"content": [IMAGE]}]),
    "a server tool": ([{"type": "web_search_20260318", "name": "web_search"}], "?"),
    "a marker on a tool": ([TOOL | MARKER], "?"),
    "a marker on a block": ([], [{"type": "text", "text": "?"} | MARKER]),
    "a marker in a tool result": ([], [RESULT | {"content": [{"type": "text"} | MARKER]}]),
}


@pytest.mark.parametrize(("tools", "content"), NOT_COUNTABLE.values(), ids=NOT_COUNTABLE)
def test_what_could_cost_more_than_its_bytes_is_refused(tools, content, record) -> None:
    model = Model(says())
    with pytest.raises(PaidRunError, match="cost"):
        _ask(model, tools=tools, messages=[{"role": "user", "content": content}])
    assert model.requests == [] and not record.exists()


def test_a_conversation_of_our_own_tools_is_sent_as_it_is() -> None:
    """The control of the test above. What a tool call holds is only text to the model."""
    messages = [
        *QUESTION,
        {
            "role": "assistant",
            "content": [
                {"type": "thinking", "thinking": "", "signature": "abc"},
                {"type": "text", "text": "Looking."},
                {"type": "tool_use", "id": "toolu_1", "name": "read_log", "input": IMAGE | MARKER},
            ],
        },
        {"role": "user", "content": [RESULT | {"content": [{"type": "text", "text": "ok"}]}]},
        {"role": "assistant", "content": [{"type": "text", "text": "One more."}]},
        {"role": "user", "content": [RESULT, RESULT | {"content": "ok"}]},
    ]
    model = Model(says())
    _ask(model, tools=[TOOL, TOOL | {"type": "custom"}], messages=messages)
    assert model.bodies[0]["messages"] == messages


# --- failures


def _outcome(*answers, again=False) -> tuple[int, list[float], str]:
    """How many requests were made, the waits between them, and how it ended."""
    model, waits = Model(*answers, again=again), []
    try:
        _ask(model, waits=waits)
    except ApiFailure as exc:
        return len(model.requests), waits, str(exc)
    return len(model.requests), waits, "answered"


@pytest.mark.parametrize("status", [400, 401, 403, 404, 413, 429, 529])
def test_a_request_the_api_turned_down_costs_nothing(status) -> None:
    requests, _, ended = _outcome(fails(status), again=True)
    assert requests == (3 if status in (429, 529) else 1)
    assert ended.endswith(f"{status} req_failed1")
    assert _spent() == 0


@pytest.mark.parametrize(
    "answer",
    [
        *(fails(status) for status in (408, 499, 500, 502, 503, 504)),
        httpx2.ReadTimeout("slow"),
        httpx2.RemoteProtocolError("closed"),
        httpx2.Response(200, content=b"not JSON", headers={"content-type": "application/json"}),
    ],
    ids=lambda answer: str(getattr(answer, "status_code", answer)),
)
def test_a_request_with_an_unknown_end_counts_in_full(answer, record) -> None:
    requests, _, _ = _outcome(answer, again=True)
    lines = _lines(record)
    assert [line["event"] for line in lines] == ["reserved"] * requests
    assert _spent() == sum(Decimal(line["usd"]) for line in lines) > Decimal("0.16")


def test_an_answer_without_token_counts_counts_in_full() -> None:
    for usage in ({"input_tokens": None}, {"output_tokens": -5}):
        with pytest.raises(PaidRunError, match="cost is not known"):
            _ask(Model(says(**usage)))
    assert _spent() > Decimal("0.32")


@pytest.mark.parametrize(
    "answer",
    [httpx2.Response(200, html="<p>Hello</p>"), httpx2.Response(200, json=[1])],
    ids=["a web page", "a list"],
)
def test_something_else_than_an_answer_counts_in_full(answer) -> None:
    with pytest.raises(PaidRunError, match="not an answer"):
        _ask(Model(answer))
    assert _spent() > Decimal("0.16")


def test_an_answer_can_be_sent_back() -> None:
    """The way the docstring says, with what the API gave unchanged."""
    message, _ = _ask(Model(says("Because.")))
    back = [block.to_dict(mode="json") for block in message.content]
    model = Model(says())
    _ask(model, messages=[*QUESTION, {"role": "assistant", "content": back}, *QUESTION])
    assert model.bodies[0]["messages"][1]["content"] == [{"type": "text", "text": "Because."}]


@pytest.mark.parametrize("error", [httpx2.ConnectError("no"), httpx2.ConnectTimeout("no")])
def test_a_request_that_was_never_sent_costs_nothing(error) -> None:
    assert _outcome(error, again=True)[0] == 3
    assert _spent() == 0


def test_what_is_tried_again() -> None:
    assert _outcome(fails(529), httpx2.ReadTimeout("slow"), says()) == (3, [5, 30], "answered")
    assert _outcome(fails(429, **{"retry-after": "20"}), says()) == (2, [20], "answered")
    assert _outcome(fails(429, **{"retry-after": "9000"}), says())[1] == [60]
    assert _outcome(fails(429, **{"retry-after": "soon"}), says())[1] == [5]
    assert _outcome(fails(500, **{"x-should-retry": "false"}))[0] == 1


def test_each_attempt_has_its_own_reservation() -> None:
    """At 4.50 of 5.00, there is room for two attempts of unknown cost and not for a third."""
    earlier = Spending(Stage.DRY, "earlier")
    earlier.settle(earlier.reserve(Decimal("4.5"), SONNET), Decimal("4.5"))
    model = Model(httpx2.ReadTimeout("slow"), again=True)
    with pytest.raises(SpendingLimit):
        _ask(model, messages=[{"role": "user", "content": "x" * 12_000}])
    assert len(model.requests) == 2


KILLED = """
import os, pathlib, signal, sys
import httpx2
from pipeline_oncall_agent.model import spending
from pipeline_oncall_agent.model.client import ModelClient
spending.record_path = lambda: pathlib.Path(sys.argv[1])
class Dies(httpx2.BaseTransport):
    def handle_request(self, request):
        os.kill(os.getpid(), signal.SIGKILL)
run = spending.Spending("dry", "killed")
client = ModelClient("k" * 30, run, "claude-sonnet-5-6", "medium", Dies())
client.ask("s", [], [{"role": "user", "content": "?"}])
"""


def test_a_process_killed_during_a_request_counts_in_full(record) -> None:
    done = subprocess.run([sys.executable, "-c", KILLED, str(record)], check=False, timeout=60)  # noqa: S603
    assert done.returncode == -9
    found = spending_by_stage()[Stage.DRY]
    assert found.spent == found.unsettled > Decimal("0.16")
    assert found.unsettled_requests == 1


# --- keeping the key out


def _forms() -> set[str]:
    """The ways the key could be written."""
    return {KEY, json.dumps(KEY)[1:-1], repr(KEY)[1:-1]}


def _explodes(_body) -> httpx2.Response:
    raise RuntimeError(f"a library quoted {KEY}")


PLANTED = {
    "an API error": fails(400, f"bad key {KEY}"),
    "an API error that is tried again": fails(529, f"bad key {KEY}"),
    "a request id": fails(400, "no", **{"request-id": f"req_1 {KEY}"}),
    "a connection error": httpx2.ConnectError(f"cannot send {KEY}"),
    "an exception inside the SDK": _explodes,
}


@pytest.mark.parametrize("where", PLANTED)
def test_a_planted_key_is_nowhere(where, tmp_path, monkeypatch, capsys, caplog) -> None:
    caplog.set_level(logging.DEBUG)
    monkeypatch.setenv(KEY_VARIABLE, KEY)
    monkeypatch.setenv("ANTHROPIC_LOG", "debug")
    model = Model(PLANTED[where], again=True)
    key = take_key(os.environ)
    run = Spending(Stage.DRY, "r")
    with pytest.raises(ApiFailure) as error:
        with ModelClient(key, run, SONNET, "medium", model, lambda _: None) as client:
            client.ask("s", [], QUESTION)
    # It was there to be found: in what the client sent.
    assert KEY in " ".join(model.requests[0].headers.values())
    out, err = capsys.readouterr()
    places = {"stdout": out, "stderr": err, "log": caplog.text}
    # With the errors it came from, which a crash would print.
    places["error"] = "".join(traceback.format_exception(error.value))
    places |= {str(f): f.read_text() for f in tmp_path.rglob("*") if f.is_file()}
    assert any(name.endswith("spending.jsonl") for name in places)
    assert [n for n, text in places.items() if any(form in text for form in _forms())] == []


def test_the_test_above_would_find_the_key(monkeypatch) -> None:
    """The control: the SDK's own error does hold it."""
    seen = []
    described = client_module._described
    monkeypatch.setattr(
        client_module, "_described", lambda exc: seen.append(str(exc)) or described(exc)
    )
    with pytest.raises(ApiFailure):
        _ask(Model(PLANTED["an API error"]))
    assert any(form in seen[0] for form in _forms())


@pytest.mark.parametrize("guarded", [True, False])
def test_a_key_is_never_written_to_the_record(guarded, monkeypatch, record) -> None:
    """With its control: without the guard the line does hold it."""
    keep_out(KEY)
    if not guarded:
        monkeypatch.setattr(spending, "redacted", lambda text: text)
    run = Spending(Stage.DRY, "r")
    if guarded:
        for value in (KEY, "sk-ant-" + "api03-not-a-real-key"):
            with pytest.raises(PaidRunError, match="holds an API key") as error:
                run.reserve(Decimal(1), value)
            assert value not in str(error.value)
        assert record.read_text() == ""
    else:
        run.reserve(Decimal(1), KEY)
        assert any(form in record.read_text() for form in _forms())


def test_a_key_given_as_an_argument_is_not_repeated(capsys) -> None:
    key = "sk-ant-" + "api03-not-a-real-key"
    for arguments in ([key], ["spending", key], ["spending", "--key", key]):
        with pytest.raises(SystemExit):
            cli.main(arguments)
        err = capsys.readouterr().err
        assert "[removed]" in err and key not in err


@pytest.mark.parametrize("guarded", [True, False])
@pytest.mark.parametrize("kind", [RuntimeError, PaidRunError])
def test_an_error_of_the_command(kind, guarded, monkeypatch, capsys) -> None:
    """With its control: the output does quote the key when nothing removes it."""

    def broken() -> str:
        raise kind(f"a library quoted {KEY!r}") from ValueError(KEY)

    keep_out(KEY)
    monkeypatch.setattr(cli, "_spending", broken)
    if not guarded:
        monkeypatch.setattr(cli, "redacted", lambda text: text)
    assert cli.main(["spending"]) == 1
    out, err = capsys.readouterr()
    assert "a library quoted" in err
    assert any(form in out + err for form in _forms()) is not guarded


def test_the_tests_have_no_key() -> None:
    assert KEY_VARIABLE not in os.environ
    assert credentials.KEY_VARIABLE == "PIPELINE_ONCALL_API_KEY"
