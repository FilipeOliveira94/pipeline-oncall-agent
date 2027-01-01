"""What the redaction takes out, and what it leaves. Every value here is made up."""

import json
import random
import re
import string
import time
from itertools import product
from pathlib import Path

import pytest

from pipeline_oncall_agent.collectors.logs import failure_fields
from pipeline_oncall_agent.collectors.redact import _NAME, _SAFE, redact
from pipeline_oncall_agent.model import credentials

NAME, PASSWORD, POINT = "Maria da Silva", "hunter2pw", "-23.55052"
CPF, EMAIL, PHONE = "111.444.777-35", "maria.s@mail.example", "(99) 91234-5678"
KEY = "STF-0000123"
# In pieces, because the secret scan of the CI looks for them.
PEM = "-----BEGIN " + "PRIVATE KEY-----"
VALUES = (NAME, PASSWORD, POINT, CPF, EMAIL, PHONE, KEY)

# How each system prints a value. The wordings of Spark, Trino and psycopg are those of the
# platform's own tests (ODP-54).
QUOTING = [
    '[CAST_INVALID_INPUT] The value \'{}\' of the type "STRING" cannot be cast to "INT"',
    " SELECT CAST('{}' AS INT)",
    'java.lang.NumberFormatException: For input string: "{}"',
    "[MALFORMED_RECORD_IN_PARSING] Malformed records are detected in record parsing: [1,{},x]",
    "java.time.format.DateTimeParseException: Text '{}' could not be parsed at index 0",
    "TrinoUserError(type=USER_ERROR, name=INVALID_CAST_ARGUMENT, "
    "message=\"Cannot cast '{}' to BIGINT\", query_id=q1)",
    "Value cannot be cast to date: {}",
    "Database Error in model mart_x (models/mart_x.sql) depends on '{}' which was not found",
    "psycopg.errors.UniqueViolation: DETAIL:  Key (email)=({}) already exists.",
    "DETAIL:  Failing row contains (1, {}, 2026-12-20, null).",
    'invalid input syntax for type integer: "{}"',
    'CONTEXT:  COPY staff, line 3, column cpf: "{}"',
    "LINE 1: SELECT 1 FROM staff WHERE full_name = '{}' AND x",
    "KeyError: b'{0}' in E'{0}' rb'{0}' f'{0}' ‘{0}’ “{0}”",
    "Map(x -> 1, full_name -> {0}, y -> 2)",
    r"args=(\'{0}\',) or \n'{0}'",
    r"body {{\"zone\": \"{0}\", \"offender_name\": \"{0}\"}}",
    "Key (lower(full_name::text))=({}) already exists.",
    "full_name  =  {}",
    "ValueError: invalid literal for int() with base 10: '{}'",
    "1 validation error [type=int_parsing, input_value='{}', input_type=str]",
    '{{"zone": "{}", "count": 3}}',
    "The value '{}",  # Cut before the quote closes.
    '{{"offender_name": "{}", "count": 3}}',
    "notes: called, {}, twice",
]


@pytest.mark.parametrize("wording", QUOTING)
@pytest.mark.parametrize("value", VALUES)
def test_a_value_that_a_system_quotes_is_taken_out(wording: str, value: str) -> None:
    clean = redact(wording.format(value))
    assert "[removed" in clean
    assert not [part for part in (value, *value.split()) if len(part) > 2 and part in clean]


PHONES = [
    PHONE, "+55 (99) 91234-5678", "+55 99 91234 5678", "99 91234-5678", "91234-5678",
    "99912345678", "5599912345678", "(99) 3234-5678",
]  # fmt: skip


@pytest.mark.parametrize(
    "wording",
    [
        "{}",
        "%2B{}",
        "call {} now",
        "phone={}",
        "phone: {}",
        "[{}]",
        "accountId={}",
        "flag {}",
        "a__{}_b",
    ],
)
@pytest.mark.parametrize(
    "value",
    [
        *PHONES, CPF, "11144477735", "111444777-35", "111 444 777-35", "11.222.333/0001-44", EMAIL,
        "11144477735BD", "1.1144477735E10", "maria%2Btag%40mail.example", "-23.550, -46.633",
        "-46.63331 -23.55052", KEY, "PTR-20261220-0001", "SMK-000123-20261220-7",
    ],
)  # fmt: skip
def test_a_shape_is_taken_out_wherever_it_stands(wording: str, value: str) -> None:
    clean = redact(wording.format(value)).removeprefix("%2B")
    assert "[removed:" in clean
    assert not any(c.isdigit() for c in clean) and "maria" not in clean


@pytest.mark.parametrize(
    ("text", "clean"),
    [
        (f"a.secret.key={PASSWORD} x b=1", "a.secret.key=[removed:secret] b=1"),
        ("x --db-password a --y", "x --db-password [removed:secret] --y"),
        ("PASSWORD 'a''b.c'.", "PASSWORD [removed:secret]."),
        (r"x --password \"a b\".", "x --password [removed:secret]."),
        (
            "<name>a.secret.key</name><value>a</value>",
            "<name>a.secret.key</name><value>[removed:secret]</value>",
        ),
        ("got “Maria D’Avila” ‘Maria D’Avila’", "got [removed:value] [removed:value]"),
        ("bad '" + "aB3/" * 10 + "'", "bad '[removed:secret]'"),
        (f"s3://odp:a@{PASSWORD}@minio:9000/x", "s3://[removed:secret]@minio:9000/x"),
        ("jwt eyJhbGciOiJI.eyJzdWIiOiIx.c2ln", "jwt [removed:secret]"),
        ("id AKIA" + "ABCDEFGHIJKLMNOP", "id [removed:secret]"),
        (f"{PEM}\nabc\ndef", "[removed:secret]"),
        (
            'The value 1L of the type "BIGINT" is',
            'The value [removed:value] of the type "BIGINT" is',
        ),
        ("cpf 11144477735L, cpf 111 444 777 35", "cpf [removed:cpf], cpf [removed:cpf]"),
        ('Unparseable date: "23/05/1987"', "Unparseable date: [removed:value]"),
        (f"run-{KEY} id-{CPF}.", "run-[removed:key] id-[removed:cpf]."),
        ("lat=-3.1, lon: -60", "lat=[removed:place], lon: [removed:place]"),
        ("name=Maria Souza, x", "name=[removed:person], x"),
        ("full_name=Souza, Maria, x=1", "full_name=[removed:person], x=1"),
        ("payment_id=77 patrol_id: a1", "payment_id=[removed:key] patrol_id: [removed:key]"),
        ("Key (cpf)=(1) is not present in x", "Key (cpf)=[removed:row] is not present in x"),
    ],
)
def test_the_marker_says_what_was_there(text: str, clean: str) -> None:
    assert redact(text) == clean


# The list that Filipe approved is in the document, so it and the tests cannot drift apart.
DOCUMENT = Path(__file__).parents[1] / "docs/epics/diagnosis.md"
LISTED = re.findall(r"^(\d\d) (?:P |G |S\d) (.+)$", DOCUMENT.read_text(encoding="utf-8"), re.M)
SECRETS = [
    "myhunter", "my_hunter_1", "to/hunter9==", "Zq!hunter,a;hunter", "hunter7L", "aB9hunter",
    "hunter hunter", "padhunter==", "P@hunter", "7/hunter", "a@b/hunter", "x;y=hunter",
    "12/a@hunter", "12/a?b/hunter",
]  # fmt: skip
ANY_SECRET = [line.replace("<301 blanks>", " " * 301) for _, line in LISTED if "<X>" in line]
# As the platform makes a password: 43 letters, digits, "-" and "_".
GENERATED = "".join(random.Random(10).choices(string.ascii_letters + string.digits + "-_", k=43))  # noqa: S311
SHAPES = {
    "87": GENERATED, "88": "aB3" * 12, "89": "aB3-x_" * 4, "90": "123456789012-abcDEF",
    "91": "0a1b" * 8, "92": "Maria da Silva",
}  # fmt: skip


def wrapped(text: str) -> tuple[str, str, str]:
    """As a line of its own, in a failure line and in a JSON log."""
    failure = f"event=step_failed error_type=x message={json.dumps(text)}"
    return text, failure, json.dumps({"event": text, "level": "info"})


def test_the_list_of_secret_forms_is_whole() -> None:
    assert [number for number, _ in LISTED] == [f"{n:02}" for n in range(1, 93)]
    assert len(ANY_SECRET) == 11 and [n for n, line in LISTED if "<V>" in line] == list(SHAPES)


@pytest.mark.parametrize("line", ANY_SECRET)
def test_a_secret_directly_after_its_name_is_taken_out(line: str) -> None:
    for secret in (*SECRETS, "it'hunter", '"it"hunter', "x&y=hunter", "7,hunter", "7)hunter"):
        for text in wrapped(line.replace("<X>", secret)):
            clean = redact(text)
            assert "[removed:" in clean and "hunter" not in clean and clean != "[removed:value]"
            assert redact(clean) == clean


@pytest.mark.parametrize("number", SHAPES)
def test_a_value_of_a_listed_shape_is_taken_out(number: str) -> None:
    value, line = SHAPES[number], dict(LISTED)[number]
    forms = [line.replace("' ", quote) for quote in ("' ", '" ', "'  ", "'\t")]
    for form in (*forms, line.replace("<V>", "run_20261220_<V>"), line.replace("got ", "got {")):
        for text in wrapped(form.replace("<V>", value)):
            clean = redact(text)
            assert "[removed:" in clean and redact(clean) == clean
            assert not [part for part in value.split() if part in clean]


@pytest.mark.parametrize(
    "form",
    """\
password X|password is X|password is: X|password (X)|password for admin is X|api key is X|token X
with password X|password was X|secretKey X|session_token X|aws_secret_access_key X
credentials odp/X|mysql -pX|docker login -p X|curl -u odp:X|keytool -storepass X|login odp:X
redis-cli -a X|mc admin user add m odp X|WITH PASSWORD X|IDENTIFIED BY X|x.secret.key X|a_pw X
auth: X|session=X|Basic X|bearer X|a://odp:a',b'X@host|a://odp:a'}X@host|a://odp:35/a?b=X@host
it was X.""".replace("\n", "|").split("|"),
)
def test_a_generated_secret_is_taken_out_of_a_form_without_a_rule(form: str) -> None:
    for text in wrapped(form.replace("X", GENERATED)):
        assert GENERATED[4:] not in redact(text)


@pytest.mark.parametrize("line", [line for _, line in LISTED[:75]])
def test_a_secret_in_a_listed_form_is_taken_out(line: str) -> None:
    secrets = SECRETS + (['hunter, "hunter', "hunter x=hunter"] if "'X'" in line else [])
    # A quote in the value, unless the line has quotes of that kind around it.
    quoted = [v for q in "'\"" if q not in line for v in (f"it{q}", f"{q}it{q}", f"{q}it{q}!")]
    secrets += [f"{value}hunter" for value in quoted]
    secrets += [] if "&" in line else ["x&y=hunter"]
    if ":X@" in line:  # A URL cannot have a blank in it.
        secrets.remove("hunter hunter")
    for secret in secrets:
        plain = re.sub(r"(?<![\w-])X(?![\w-])", lambda _: secret, line)  # noqa: B023
        assert plain != line
        failure = f"event=step_failed error_type=x message={json.dumps(plain)}"
        for text in (plain, failure, json.dumps({"event": plain, "level": "info"})):
            clean = redact(text)
            assert "[removed:" in clean and "hunter" not in clean and clean != "[removed:value]"
            assert redact(clean) == clean


# From the platform's code and its observed errors, and the forms of live ids and links.
KEPT = """\
26/12/26 20:53:39 ERROR Executor: Exception in task 0.0 in stage 0.0 (TID 0)
java.lang.RuntimeException: volume guard: bioguardia_ops.zones new execution has 100 rows, previous has 1200; min_row_ratio 0.5
java.lang.OutOfMemoryError: Java heap space
FATAL:  password authentication failed for user "odp"
PostgreSQL password is required, SQLSTATE 28P01
Database Error in model mart_x (models/marts/mart_x.sql)
23:47:54  Done. PASS=318 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=318
Got 3 results, configured to fail if != 0
Failure in test not_null_mart_bioguardia_patrol_coverage_zone_id (models/schema.yml)
[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column with name `patrol_id` cannot be resolved. Did you mean [`cpf`]?
[TABLE_OR_VIEW_NOT_FOUND] The table or view `silver`.`staff` cannot be found.
HTTPSConnectionPool(host='trino', port=8443): Max retries exceeded with url: /v1/statement
trino query failed: errorName=EXCEEDED_LOCAL_MEMORY_LIMIT errorType=INSUFFICIENT_RESOURCES errorCode=131079
mismatch bioguardia_ops.patrols silver_rows=4300 silver_keys=4299 snapshot 8112233445566778899
bioguardia_ops 2026-12-19 v2: staff.csv.gz has 98765432 records, the manifest says 98765433
query 20261220_054312_00012_abcde at 172.18.0.5:8080 offset 12345678 epoch 1766209392123
app-20261220054312-0001 wrote 98765432101 bytes, bytes_added=98765432101, 12,345,678 rows
wrote 12912345678 bytes, bytes=12912345678, rows 1000-1999, offsets 1000-2000, 0.123 0.456 seconds
ModuleNotFoundError: No module named 'pyspark', 'NoneType' object, Container 'trino' at 'minio:9000', GMT-0300
java.lang.NoClassDefFoundError: org/apache/hadoop/fs/s3a/auth/AWSCredentialProviderList, org/apache/iceberg/aws/s3/S3FileIOProperties
Stage B's tasks failed: OutOfMemoryError in 'bronze/bioguardia_ops/staff' at 's3a://odp-raw', rowCount=11144477735
the value of spark.sql.shuffle.partitions must be of the type int, secret.key could not be read
[_LEGACY_ERROR_TEMP_2097] Could not execute broadcast, BATCH_ID_20261220, ZoneId: UTC at 'airflow-webserver:8080'
TopicAuthorizationException: Not authorized to access topics, AuthorizationException: Access Denied
offsets 98765432101, rowcount=12345678901, filesize=12884901888, sizeInBytes=1.2884901888E10
{"level": "ERROR", "message": "Query failed: table not found", "file": "models/schema.yml"}
fe_sendauth: no password supplied. The password has expired, passwords do not match, password rejected by server
The password was not set. Password is missing! A password must be longer, password for user "odp" is wrong, password hash, password verification failed
{"message": "password is required"} (password not given) password and user
Login failed: session closed, SparkSession: created, login attempt 3 failed, mysql is down, mysql -h db --port 3306
at x.BasicAuthFilter.doFilter(BasicAuthFilter.java:12) auth type none, columns id,password,status, token expired
pulled http://registry:5000/x/spark@sha256:9f86d081, secret.key to use is missing, invalid credentials provided
line 1:8: Column 'full_name' cannot be resolved
relation "staff" does not exist, constraint "staff_pkey", FROM "silver"."staff"
schema: staff_id: string, email: varchar, 3: full_name: optional string
run_id="scheduled__2026-12-20T03:00:00+00:00" at 2026-12-20 05:43:12,123 is not ISO-8601 (ODP-219, ADR-0025)
FileNotFoundError: [Errno 2] No such file or directory: '/opt/airflow/dags/x.py'
KeyError: 'ODP_BIOGUARDIA_ROOT' in dt='2026-12-20', the task's log doesn't say
s3a://odp-raw/raw/bioguardia_ops/staff/dt=2026-12-19/execution_id=2026-12-19-v1/staff.csv.gz: AccessDenied
event=step_failed run_id="manual__2026-12-21T10:00:00+00:00" step=silver layer=silver source_id=bioguardia_ops dataset=incidents error_type=spark_bad_value message="spark run_silver.sh failed for bioguardia_ops__incidents.sql with status 1: Spark CAST_INVALID_INPUT"
Task exited | exit_code=137 | signal=SIGKILL
logs/dag_id=transform_lakehouse/run_id=scheduled__2026-12-20T03:00:00+00:00/task_id=dbt_build/attempt=1.log:412
airflow_tasks:transform_lakehouse/asset_triggered__2026-12-20T05:20:00+00:00/dbt_build/2
http://localhost:8080/dags/transform_lakehouse/runs/manual__2026-12-21T10%3A00%3A00%2B00%3A00/tasks/dbt_build?try_number=2
incidents/INC-4321/evidence/logs/dbt_build-1.log:2
s3a://odp-raw:9000/x/dt=2026-12-19/y@v1, GET http://trino:8080/v1/statement?x=1&u=a@b failed
POSTGRES_PASSWORD is required, missing password.db under ODP_TRINO_SECRETS_DIR; run make trino-auth
12 of 318 PASS not_null_staff_staff_id ... [PASS in 1.20s] passed=3 failed=0 bypass=1 compass: north
business_key=zone, primary_key: zone_id, unique_key=staff_id, partition key = dt, sort_key -> dt
	key.deserializer = class org.apache.kafka.common.serialization.StringDeserializer
	session.timeout.ms = 45000, sasl.login.refresh.window.factor = 0.8
spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
http-server.authentication.type=PASSWORD, password-authenticator.name=file
file.password-file=/etc/trino/odp-auth/password.db
hadoop.security.authorization=false, spark.ui.enabled=true, AIRFLOW__CORE__AUTH_MANAGER=fab
token expired, tokenizer=x, tokens: 3, max_tokens=4096, input_tokens -> 12, secretary: x
secret.key could not be read, access key, secret key and api key are set
Missing Bearer token, the Bearer token has expired, unsupported auth scheme Bearer, the bearer of x
WWW-Authenticate: Bearer realm=trino, Bearer authentication failed
    auth=HTTPBasicAuth(user, password), auth=(user, name), auth=None, self.auth = auth
at x.BasicAuthentication.apply(BasicAuthentication.java:12), new BasicAuthentication()
Silver 20/20, PASS=287. Then PASS=318 WARN=0, (PASS=5), pass=3, fail=0; PASS=4; and [PASS=6] PASS=7
{"event": "Done. PASS=318", "level": "info"} Result{fail=0, pass=10}, done
Node 1 sent a fetch response (sessionId=1503872, epoch=12), (sessionId=INVALID, epoch=INITIAL)
trino-auth: secrets in /run/odp-trino, trino-auth-init: secrets copied, password_hash and password2 are columns
Created GetTablesOperation with session=org.apache.spark.sql.SparkSession@1a2b3c4d, session: closed
auth: failed, ssl.client.auth=required, password SQLSTATE 28P01, encoded as %3D or \\u003d
asset_triggered__2026-12-20T03_00_00_00_00 manual__2026-12-21T10_00_00_123456_00_00_and_more
appId-KTABLE-FK-JOIN-SUBSCRIPTION-REGISTRATION-0000000003-changelog
not_null_mart_bioguardia_patrol_coverage_zone_id_2 00000-0-3f2b8c1e-5d47-4c0a-9b1e-7a6d5c4b3a21-00001.parquet
the tasks' log and the dags' state, xoxo, KGAT_ and ghp_ are prefixes"""  # noqa: E501


WIDE = [f"business_key{' ' * 301}zone", f"Reset the password{' ' * 301}"]


@pytest.mark.parametrize("text", [*KEPT.splitlines(), *WIDE])
def test_what_a_diagnosis_needs_stays(text: str) -> None:
    assert redact(text) == text


@pytest.mark.parametrize("space", [r"\u00a0", "\u00a0", r"\xa0"])
def test_a_value_that_an_escape_splits_is_taken_out(space: str) -> None:
    for text in (
        f"cpf 111{space}444{space}777{space}35",
        f"call (99){space}91234{space}5678",
        f"by{space}{KEY}",
        f"KeyError: 'Maria{space}Souza'",
    ):
        clean = redact(text)
        assert "[removed:" in clean
        assert not any(p in clean for p in ("111", "777", "91234", "5678", "0123", "ouza"))


def test_a_failure_line_is_cleaned_field_by_field() -> None:
    message = "Cannot cast 'Maria\u00a0D\"Ávila' to INT, cpf 111\u00a0444\u00a0777\u00a035\u00a0x"
    line = redact(
        f"2026-12-20T05:43:12Z event=step_failed step={KEY} full_name=maria error_type=x "
        f"message={json.dumps(message)}"
    )
    assert line == (
        '2026-12-20T05:43:12Z event=step_failed step="[removed:key]" full_name="[removed:person]" '
        r'error_type=x message="Cannot cast [removed:value] to INT, cpf [removed:cpf]\u00a0x"'
    )
    fields = failure_fields(line)
    assert fields["message"] == "Cannot cast [removed:value] to INT, cpf [removed:cpf]\u00a0x"
    assert (fields["step"], fields["error_type"]) == ("[removed:key]", "x")
    assert "maria" not in redact(r'event=step_failed error_type=x message="\q maria"')


def test_a_secret_that_this_process_has_read_is_taken_out() -> None:
    credentials.keep_out("made-up platform login")
    assert redact("with made-up platform login here") == "with [removed] here"


PIECES = [
    *VALUES, *PHONES, *KEPT.splitlines(), *(text.format(NAME) for text in QUOTING), "'", '"', "`",
    "\\", " ", "=", ":", ", ", "(", ")", "[removed:value]", "[removed", "message=", "user ",
    "value ", "password=", "notes=", "cpf", "key (a)=(", ") already exists", "\n", r"\u00a0", "@",
    "é", "9", "-", *(line for _, line in LISTED),
    "Bearer ", "password", "auth=(", "  ", "->", ">", "<",
    GENERATED, f"ghp_{SHAPES['88']}", "xoxb-", "' ", '" ', " ' a", "%3D", r"\u003d", "pass=",
    "aB3_",
]  # fmt: skip


def test_cleaning_twice_changes_nothing() -> None:
    draw = random.Random(10)  # noqa: S311
    for _ in range(6_000):
        text = "".join(draw.choice(PIECES) for _ in range(draw.randint(1, 9)))
        once = redact(text)
        assert redact(once) == once, text
    assert redact(KEY * 100) == "[removed:value]"


HOSTILE = [
    KEY, f"{KEY}'", "a", "1", " ", "'", "'a ", '"\\', "@", "a@", "a.", "1.", "9 ", "-", "--", "(",
    "\\", "\\u00a0", "AA-1", "a_", "/a", "aB3", "password", "password=", "lat=", "notes",
    "name=Aa ", "key (a", "55", "key (a)=(", "value cannot be cast to a", "malformed record",
    "eyJaaaaaaaa.", "[removed:x]", "message='", "eyJ-", "%40a.", "password  ", "the value ", PEM,
    "a://", "token%20", "secret_", "‘a", "-> ", "a/", "mysql -p ", f"{KEY * 6} {'eyJ-' * 30_000}",
    "cpf: optional ", "event=step_failed ", "password a=", "(a.token,", "token  ", "secret>",
    "a.b.c-", "--x-token ", "Bearer ", "Bearer auth", "auth=(", "BasicAuth('", "password for ",
    "cookie", "&a.b", "://a:12/", "a://b:'", "a://1:99/@", "password='a'", "&a=",
    "aB3_", "aB3-_", "ghp_", "glpat-a", "xoxb-", "' ", " ' a", "=' ", "password%3D", "password2",
    "pass=1", "pass=1.", "secrets=", f"password{' ' * 99_000}", f"a '{' ' * 99_000}", "JSESSIONID",
]  # fmt: skip


@pytest.mark.parametrize("piece", HOSTILE)
def test_a_long_line_takes_no_long_time(piece: str) -> None:
    text = (piece * (100_000 // len(piece) + 1))[:100_000]
    start = time.process_time()
    redact(text)
    redact(f'event=step_failed error_type=x message="{text}"')
    # 3 at most on a busy PC. A pattern that goes back over the line takes minutes.
    assert time.process_time() - start < 15


@pytest.mark.parametrize("sign", ["_", "-"])
def test_a_quoted_text_of_many_signs_takes_no_long_time(sign: str) -> None:
    start = time.process_time()
    assert redact(f"got 'a{sign * 10_000}!' here") == "got [removed:value] here"
    assert time.process_time() - start < 5  # 0.1 on a PC. It took longer than anyone can wait.


def test_the_faster_patterns_accept_the_same_names() -> None:
    old_safe = re.compile(r"[a-z][a-z0-9]*(?:[_.][a-z0-9_]+)+")
    old_name = re.compile(r"[A-Za-z_][\w$]*(?:[.-][\w$-]+)*")
    for pattern, old, letters, most in (
        (_SAFE, old_safe, "a1_.", 8),
        (_NAME, old_name, "a_$.-", 7),
    ):
        for size in range(most + 1):
            for text in map("".join, product(letters, repeat=size)):
                assert bool(pattern.fullmatch(text)) == bool(old.fullmatch(text)), text
    names = ("'a__'", "'demo.stage_name'", "'silver.bioguardia_ops__staff'", "`a--b.c-d`")
    for text in (f"got {name} here" for name in names):
        assert redact(text) == text
