"""Takes personal data, secrets and row values out of a text, and says where.

These rules are accepted only while all the data is synthetic (Filipe, 2026-12-27). What they
cannot catch, and what has to happen before real data, is in `docs/epics/diagnosis.md`.

A quoted text goes unless it is known to be a name, because Spark, Trino, dbt and PostgreSQL
quote row values. The other rules look for a shape or for what stands before the value. The
column names are those of the platform's contracts, read on 2026-12-27.

Secrets go in every form of the numbered list in that document, which the tests read.
"""

import json
import re
from collections.abc import Callable

from pipeline_oncall_agent.collectors.logs import FAILURE_FIELD, FAILURE_LINE
from pipeline_oncall_agent.model.credentials import redacted

_MOST_ROUNDS = 6
_DONE = r"\[removed(?::\w+)?\]"
# A character that is written as an escape, such as \u00a0, or one that is not visible.
_ODD = r"\\u[0-9a-fA-F]{4}|\\x[0-9a-fA-F]{2}|[\u00a0\u200b-\u200d\u2060\ufeff]"
_GAP = rf"(?:[ -]|{_ODD})?"
_POINT = rf"(?:[.-]|{_ODD})?"
# An underscore is no part of a value: a run id can be `manual__STF-0000123`.
_LETTER = r"[^\W_]"
_ESCAPE_BEFORE = r"(?<=\\u[0-9a-fA-F]{4})|(?<=\\x[0-9a-fA-F]{2})|(?<=\\[nrt])|(?<=%[0-9a-fA-F]{2})"
_NO_LETTER_BEFORE = rf"(?:(?<!{_LETTER})|{_ESCAPE_BEFORE})"
_START = rf"(?:(?<!{_LETTER})(?<![.-])|{_ESCAPE_BEFORE})"
# Spark writes a bigint as `11144477735L` and a decimal as `11144477735BD`.
_END = rf"(?:[LlDdFf]|BD)?(?!{_LETTER})"
# As Python, SQL and JSON write it. In a JSON text inside another one, a quote is `\"`.
_QUOTED = (
    r"(?:[bBrRuUeEnNfF]{0,2}(?:\"(?:[^\"\\]|\\.|\"\")*(?:\"|\Z)|'(?:[^'\\]|\\.|'')*(?:'|\Z))"
    r"|\\{1,3}\"(?:[^\"\\]|\\{3}\"|\\[^\"])*(?:\\?\"|\Z)"
    r"|\\{1,3}'(?:[^'\\]|\\{3}'|\\[^'])*(?:\\?'|\Z))"
)
_WORD = rf"(?:{_QUOTED}|(?:{_DONE}|[^\s,;|&)}}\]])+)"
_PHRASE = rf"(?:{_QUOTED}|(?:{_DONE}|[^,;|&)}}\]])+)"
_IS = r"\\{0,3}[\"'`]?\s{0,40}(?:=>|->|→|:=|==?|:)\s{0,40}+"
_CAPITALISED = r"[A-ZÀ-Ý][a-zà-ÿ']+"
# A schema in a log says `email: string`.
_NOT_A_TYPE = (
    r"(?!(?:optional |required )?(?:string|varchar|int|integer|long|bigint|double|float|decimal"
    r"|boolean|date|timestamp\w*)\s*(?:[,)>;(\]|]|\Z))"
)

_PERSON = (
    "full_name|first_name|last_name|offender_name|reporter_name|nome|cpf|cnpj|e_?mail"
    "|phone|phone_number|telefone|birth_?date|date_of_birth|municipality_code"
    "|offender_document|payer_document"
)
_ROW_KEY = (
    "(?:staff|citizen|patrol|incident|notice|payment|report|device|zone|reserve|species|lot"
    "|sample|survey|alert|hotspot|image|detection|recording|request|record|event)_id"
    "|bank_reference|amount_brl"
)
# The last part of a name says whether it holds a secret: `x.secret.key`, but not `business_key`.
# `pass` with a number is a count in a dbt log, and `tokens` are counts of a model.
_COUNT = r"\d+(?:[,;)]|[.:!\]}\"'\\`|]*(?:\s|\Z))"
_LABEL = (
    r"(?:password(?:\d{1,2}|_hash)?|passwd|passphrase|awsaccesskeyid|kaggle_key"
    # Kafka writes a number as `sessionId=`.
    rf"|(?<![^\W_])(?:secrets|creds|(?-i:sessionid|JSESSIONID)|pass(?!={_COUNT}))(?==\S)"
    r"|(?:(?<![^\W_])|(?-i:(?<=[a-z])(?=[A-Z])))"
    r"(?:pwd|pw|(?<=[_.a-z])pass|secret|token|credentials?|jwt|(?<=[-&?])signature"
    r"|(?:secret|access|api|private|fernet|encryption|signing|shared|keystore)[_. -]?key"
    r"(?:[_-]?id)?))"
)
_LABEL_IS = (
    r"(?:\\{0,3}[\"'`]?\s{0,40}(?:=>|->|→|:=|==?|:|%3D|\\{1,2}u003d|(?P<tag>>(?=[^<])))\s{0,40}"
    r"|\\{0,3}[\"']\s{0,9},\s{0,9}(?=\\{0,3}[bB]?[\"'])|\s{1,9}(?=[\"'])|(?P<wide>\s{2,}+(?=\S))"
    r"|(?P<xml></\w+>\s*<value>))"
)


# In `'a'b` and `'a'!b` the quotes belong to the value.
_WHOLE = rf"(?>{_QUOTED})(?=[.:!?]?(?:[\s\\\"'`]|\Z)|[,;&)}}\]<])"


def _until(end: str) -> str:
    """A quoted value, or all up to ``end``, because a password can have any character."""
    return rf"(?:{_WHOLE}|(?:(?!{end}|,\s{{0,9}}\\{{0,3}}[\"'])[^\n])+)"


_NEXT = r"[;,]?\s{1,9}[\w.-]{1,60}(?:=| ->)"  # The next `name=` or `name ->`.
# In a table of settings no `name=` follows, so there `Zm9v==` belongs to the value.
_FIELD = _until(rf"(?(wide)(?!)|{_NEXT})|(?(query)&|(?!))|(?(tag)</|(?!))|(?(xml)</|(?!))")
_SERVER = r"@[\w.-]{1,99}(?::\d|/)"
# `trino:8080/x?u=a@b` is a server and its port, not a login.
_QUERY = r"\?(?=[\w.-]{1,60}=)"
_PORT = rf"\d{{2,5}}(?:/(?!(?:(?!{_QUERY})\S){{0,300}}{_SERVER})|{_QUERY})"
_URL_PASSWORD = (
    rf"(?!{_PORT})(?:[^\s'\"]|['\"](?:(?![,:;}}\])\s]|\Z)|(?=[^\s'\"]{{0,300}}{_SERVER}))){{1,300}}"
)


def _rule(kind: str, pattern: str, flags: int = 0) -> tuple[re.Pattern[str], str]:
    """The group ``before`` stays, and all else that matches goes."""
    return re.compile(pattern, flags | re.DOTALL), f"[removed:{kind}]"


_I = re.IGNORECASE
# In this order: the shapes first, because a label takes only the start of `(99) 91234-5678`.
_RULES = (
    _rule(
        "row",
        r"(?P<before>\bkey \(.{1,300}?\)=(?=\())"
        r"(?:\(.*\)(?= (?:already exists|is not present|is still referenced|conflicts with))|.+)",
        _I,
    ),
    _rule(
        "row",
        r"(?P<before>\bfailing row contains |\bcannot be cast to \w+(?:\([\d, ]+\))?: "
        r"|\bfor input string: |\bmalformed (?:csv )?records?[^:]{0,60}: |\brecord parsing: ).+",
        _I,
    ),
    _rule("value", r"(?P<before>\bthe value )(?!\[removed|of ).{1,2000}?(?= of the type )", _I),
    _rule(
        "secret",
        r"(?P<before>\b[a-z][a-z0-9+.-]{1,20}://)"
        rf"(?:[^\s/'\":?]{{0,99}}:{_URL_PASSWORD}"
        r"|[^\s/'\":?]{1,300})(?=@)(?!@sha256:)",
    ),
    _rule(
        "secret",
        r"-----BEGIN [A-Z ]{0,30}PRIVATE KEY-----.*?(?:-----END [A-Z ]{0,30}-----|\Z)"
        r"|(?<![\w-])eyJ[\w-]{8,}\.[\w-]+(?:\.[\w-]*)?|\bAKIA[0-9A-Z]{16}\b"
        # Of GitHub, GitLab, Slack and Kaggle.
        r"|(?<![A-Za-z0-9])(?:gh[pousr]_[A-Za-z0-9]{20,}|github_pat_\w{20,}|glpat-[\w-]{20,}"
        r"|xox[a-z]-[\w-]{10,}|KGAT_\w{20,})",
    ),
    _rule(
        "secret",
        r"(?P<before>(?<![\w.-])(?:(?:proxy|set)-)?(?:authorization|cookie)\\{0,3}[\"']?\s{0,9}[=:]"
        rf"\s{{0,9}}|\([\w.-]{{0,99}}{_LABEL},|\bpassword for [^:\n\[]{{1,80}}: ?)"
        rf"(?!\[removed)(?:{_QUOTED}(?=[\s,}}\])]|\Z)|[^\n]+)",
        _I,
    ),
    _rule("secret", r"(?P<before>\bmc alias set )(?!\[removed)[^\n]+"),
    # Only with a quote in the brackets: `auth=HTTPBasicAuth(user, password)` is a line of code.
    _rule(
        "secret",
        rf"(?P<before>(?<![a-z])auth{_IS}(?:\w{{1,40}})?|BasicAuth(?:entication)?)"
        rf"(?=\([^)\n]{{0,300}}[\"'])\((?:{_QUOTED}|[^)\"'])*\)?",
        _I,
    ),
    _rule(
        "secret",
        r"(?P<before>\bBearer )(?!\[removed|realm="
        rf"|(?:token|scheme|auth\w*)(?![\w.~+/-]*[\w~+/=-])){_until(_NEXT)}",
    ),
    _rule(
        "secret",
        rf"(?P<before>(?P<query>[?&][\w.-]{{0,60}})?{_LABEL}{_LABEL_IS})(?!\[removed){_FIELD}",
        _I,
    ),
    _rule(
        "secret",
        rf"(?P<before>(?<!\S)--?(?:[\w.-]{{1,60}}[-.])?{_LABEL}\s+)(?![-\[])(?:{_WHOLE}|\S+)",
        _I,
    ),
    _rule(
        "email",
        r"(?:[^\s@'\"`<>()\[\]{}|\\=,;:%]|%(?!40)[0-9a-fA-F]{2}){1,64}(?:@|%40)"
        r"(?:[^\W_](?:[^\W_]|-){0,62}\.){1,8}[^\W\d_]{2,24}",
    ),
    _rule("cnpj", rf"{_START}\d{{2}}\.?\d{{3}}\.?\d{{3}}/\d{{4}}-?\d{{2}}{_END}"),
    _rule(
        "cpf",
        rf"(?:{_START}\d{{3}}{_POINT}\d{{3}}{_POINT}\d{{3}}{_POINT}"
        rf"|{_NO_LETTER_BEFORE}\d{{3}}[. ]\d{{3}}[. ]\d{{3}}-|(?<=\bcpf )\d{{3}} \d{{3}} \d{{3}} )"
        rf"\d{{2}}{_END}|{_START}\d\.\d{{8,12}}E1[0-2](?!{_LETTER})",
        _I,
    ),
    _rule(
        "phone",
        rf"{_START}(?:(?:\+?55{_GAP})?\(?\d{{2}}\)?{_GAP}9{_GAP}\d{{4}}{_GAP}\d{{4}}"
        rf"|(?:\+?55 ?)?\(\d{{2}}\){_GAP}\d{{4}}{_GAP}\d{{4}}"
        rf"|(?:\+?55 ?)?\d{{2}} \d{{4}}-\d{{4}}|9\d{{4}}-\d{{4}}){_END}(?!-)",
    ),
    _rule(
        "place",
        rf"{_NO_LETTER_BEFORE}(?<!\.)[-+]?\d{{1,3}}\.\d{{3,}}(?:, ?|; ?| )[-+]?\d{{1,3}}\.\d{{3,}}"
        rf"(?!{_LETTER}|\.\d| ?(?:s|ms|sec|seconds)\b)",
    ),
    # `INC-` and four characters is an incident of this repo.
    _rule(
        "key",
        _NO_LETTER_BEFORE
        + r"(?!(?:ADR|ISO|RFC|CVE|SHA|UTF|GMT|UTC|JDK|HIVE)-|INC-[0-9a-f]{4}(?![\w-]))"
        r"[A-Z]{2,4}-\d{4,}(?:-\w+)*",
    ),
    _rule(
        "text",
        rf"(?P<before>(?<!{_LETTER})(?:notes|description){_IS})(?!\[removed:text)(?:{_QUOTED}|.+)",
        _I,
    ),
    _rule(
        "person",
        rf"(?P<before>(?<!{_LETTER})(?:{_PERSON}){_IS})(?!\[removed:person){_NOT_A_TYPE}{_PHRASE}"
        rf"(?:, ?(?-i:{_CAPITALISED})(?!\s?[=:]))*",
        _I,
    ),
    _rule(
        "person",
        rf"(?P<before>\b(?i:name|owner|customer|author){_IS})"
        rf"{_CAPITALISED}(?: (?:d[aeo]s?|e))?(?: {_CAPITALISED})+",
    ),
    _rule("key", rf"(?P<before>(?<!{_LETTER})(?:{_ROW_KEY}){_IS}){_NOT_A_TYPE}{_WORD}", _I),
    _rule(
        "place",
        rf"(?P<before>(?<!{_LETTER})(?:lat|lon|lng|latitude|longitude)(?:{_IS}|[\"'`]? ))"
        r"[\"']?[-+]?\d{1,3}(?:\.\d+)?(?![\w.])[\"']?",
        _I,
    ),
)
# A count of 11 digits is not a CPF or a phone.
_COUNT_BEFORE = re.compile(
    r"(?:(?<![a-z])|(?-i:(?<=[a-z])(?=[A-Z])))"  # `rowCount`, but not `account`
    r"(?:row|file|record|line|byte|heap)?"
    r"(?:bytes|rows?|records?|lines?|sizes?|counts?|offsets?|lag|memory|length|requested|total|limit)"
    r"(?:_\w*|(?-i:[A-Z])\w*)?[\"']?\s?[=:]?\s?\Z",
    _I,
)
_COUNT_AFTER = re.compile(r"\s?(?:bytes|rows|records|lines)\b", _I)
_CLASS = re.compile(r"/?(?:[a-z][a-z0-9]*/){2,}[A-Za-z][A-Za-z0-9]*")  # org/apache/x/S3File
_TOKEN = re.compile(r"(?<![\w/+.-])[A-Za-z0-9+/]{40,}={0,2}(?![\w/+.-])")
# As the platform makes a password. A name of this length has words and few capitals or digits.
_GENERATED = re.compile(r"(?<![A-Za-z0-9_-])[A-Za-z0-9_-]{40,}+")

_QUOTE = re.compile(
    rf"(?:(?<![\w\\])|(?:(?<=\b[bBrRuUeEnNfF])|(?<=\b[bBrRfF]{{2}}))(?!'s\b)"
    rf"|{_ESCAPE_BEFORE})(?:"
    r"(?P<quote>['\"`])(?P<text>(?:(?!(?P=quote))[^\\]|\\.|(?P=quote){2})*)(?P=quote)(?!\w)"
    r"|\\{1,3}(?P<escaped>['\"])"
    r"(?P<inner>(?:(?!(?P=escaped))[^\\]|\\{3}(?P=escaped)|\\(?!(?P=escaped)).)*)"
    r"\\?(?P=escaped)"
    r"|(?:\\{1,3}['\"]|['\"`])(?=\S).*\Z"
    r"|(?<=[\s=:(\[,])['\"] ++(?=\S).*\Z)"  # Before a blank, only where a value can start.
    r"|(?P<curly>“[^“”]{1,2000}”|‘(?:[^‘’]|’(?=\w)){1,2000}’)",
    re.DOTALL,
)
# What is quoted after one of these is a value, whatever it looks like.
_VALUE_BEFORE = re.compile(
    r"\b(?:value|cast|string:|literal|text|token|data|10:|float:|syntax for type [\w ]+:"
    r"|input syntax:|input_value=) ?\Z",
    _I,
)
_NAME_BEFORE = re.compile(
    r"\b(?:table|column|schema|relation|view|model|catalog|database|constraint|index|function"
    r"|user|role|type|bucket|topic|module|module named|attribute|option|property|host|command"
    r"|task|dag|node|node named|test|source|macro|file|path|variable|step|layer|dataset|service"
    r"|container|operator|from|join|into):? \Z"
    r"|\b(?:host|dag_id|task_id|run_id|source_id|dataset|table|schema|step|layer)=\Z"
    r"|\blevel\\{0,3}\": ?\Z|[\"`]\.\Z",
    _I,
)
_MESSAGE_BEFORE = re.compile(
    r"\b(?:message|msg|error|detail)(?:=|\\{0,3}\": ?)\Z|\bevent\\{0,3}\": ?\Z", _I
)
# In this and the next one, only a dot starts another part. If a sign that a part can hold did
# too, there would be many ways to read `a____`, and trying them all could take years.
_NAME = re.compile(r"[A-Za-z_][\w$]*(?:[.-][\w$-]+(?:\.[\w$-]+)*)?")
_SAFE = re.compile(
    r"[a-z][a-z0-9]*[_.][a-z0-9_]+(?:\.[a-z0-9_]+)*"  # silver.bioguardia_ops__staff
    r"|[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+"  # an environment variable or an error code
    r"|(?i:string|int|integer|bigint|double|float|boolean|date|timestamp|varchar|decimal)"
    r"(?:\(\d+(?:, ?\d+)?\))?"
    r"|(?:\w+__)?\d{4}-\d\d-\d\d(?:[T ][\d:.]+(?:Z|[+-]\d\d:\d\d)?)?"  # also in a run id
    r"|(?:[a-z][a-z0-9]*:/)?/[\w.=+:-]+(?:/[\w.=+:$-]*)+"
    # A path from here has a file name or a partition in it, or it could be a date.
    r"|(?:[a-z][a-z0-9_-]*/)+[a-z][a-z0-9_-]*|[a-z][a-z0-9]*://[a-z][a-z0-9.-]*"
    r"|(?=[A-Za-z_])(?=.*(?:\.[a-z]|[a-z]=\w))[\w.=+:-]+(?:/[\w.=+:$-]*)+"
    r"|(?:localhost|minio|trino|postgres|kafka|debezium|airflow|spark)[a-z-]*:\d{2,5}"
    r"|(?:\w+\.)*\w+(?:Error|Exception)|NoneType"
    rf"|{_DONE}"
)


def redact(text: str) -> str:
    """Twice gives the same as once: a recording is cleaned when written and when read.

    What goes can bring a second value to light, so it runs until nothing changes. A text that
    still changes after some rounds goes as a whole, or a made-up line could keep it busy.
    """
    for _ in range(_MOST_ROUNDS):
        before, text = text, _once(text)
        if text == before:
            return text
    return "[removed:value]"


def _once(text: str) -> str:
    if line := FAILURE_LINE.fullmatch(text):
        start = line.start("fields")
        return _by_rules(text[:start]) + FAILURE_FIELD.sub(_field, text[start:])
    return _by_rules(text)


def _field(found: re.Match[str]) -> str:
    """A field of a failure line, cleaned as it reads and then written as JSON again."""
    name, written = found.groups()
    if (labelled := _by_rules(f"{name}=x")) != f"{name}=x":
        value, clean = "", labelled.partition("=")[2]
    else:
        try:
            value = json.loads(written) if written.startswith('"') else written
        except ValueError:
            return f" {name}=[removed:value]"
        clean = _by_rules(value)
    if clean == value:
        return found[0]
    letters = json.dumps(clean, ensure_ascii=False)
    return f" {name}=" + "".join(c if c.isprintable() else json.dumps(c)[1:-1] for c in letters)


def _by_rules(text: str) -> str:
    text = redacted(text)
    for pattern, marker in _RULES:
        text = pattern.sub(_put(marker), text)
    return _QUOTE.sub(_quoted, _GENERATED.sub(_generated, _TOKEN.sub(_token, text)))


def _put(marker: str) -> Callable[[re.Match[str]], str]:
    def put(found: re.Match[str]) -> str:
        if marker in ("[removed:cpf]", "[removed:phone]") and _is_count(found):
            return found[0]
        return (found.groupdict().get("before") or "") + marker

    return put


def _before(found: re.Match[str]) -> str:
    return found.string[max(0, found.start() - 40) : found.start()]


def _is_count(found: re.Match[str]) -> bool:
    after = _COUNT_AFTER.match(found.string, found.end())
    is_number = re.fullmatch(r"\d+(?:\.\d+E\d+)?", found[0])
    return bool(is_number and (after or _COUNT_BEFORE.search(_before(found))))


def _token(found: re.Match[str]) -> str:
    mixed = all(re.search(kind, found[0]) for kind in ("[a-z]", "[A-Z]", "[0-9]"))
    return "[removed:secret]" if mixed and not _CLASS.fullmatch(found[0]) else found[0]


def _generated(found: re.Match[str]) -> str:
    small, capital, digit = (len(re.findall(k, found[0])) for k in ("[a-z]", "[A-Z]", "[0-9]"))
    # A long run of digits is a counter or a time in a name.
    is_random = min(small, capital) >= 7 and digit and not re.search("[0-9]{8}", found[0])
    return "[removed:secret]" if is_random else found[0]


def _quoted(found: re.Match[str]) -> str:
    if found["curly"]:
        return found[0] if _SAFE.fullmatch(found["curly"][1:-1]) else "[removed:value]"
    quote, before = found["quote"] or found["escaped"], _before(found)
    if quote is None:  # It does not end here, so nothing says where the value does.
        return "[removed:value]"
    group = "text" if found["quote"] else "inner"
    text = found[group]
    if not text:
        return found[0]
    if _MESSAGE_BEFORE.search(before):
        inner = _by_rules(text.replace(f"\\{quote}", quote) if found["quote"] else text)
        inner = inner.replace(quote, f"\\{quote}") if found["quote"] else inner
        whole, (start, end) = found.string, found.span(group)
        return whole[found.start() : start] + inner + whole[end : found.end()]
    name = _NAME.fullmatch(text)
    after = found.string[found.end() : found.end() + 1]
    is_json_key = quote == '"' and text.islower() and after == ":"
    if _VALUE_BEFORE.search(before):
        known = re.fullmatch(_DONE, text)
    else:
        known = _SAFE.fullmatch(text) or (
            name and (quote == "`" or is_json_key or _NAME_BEFORE.search(before))
        )
    return found[0] if known else "[removed:value]"
