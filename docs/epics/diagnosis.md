# Diagnosis

Epic issue: [POA-1](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/1) · Slug: `diagnosis`
Its issues are the epic issue's sub-issues on GitHub; this doc does not list them.

## Definition

The agent that reads the evidence of a pipeline failure and names its cause with citations.

## Decisions

All of 2026-12-26, approved by Filipe with the plan of the repository setup PR.

- **No agent framework.** The official Anthropic SDK and our own loop, about 100 lines, so that redaction, citation check, spending limit and recording sit at each step.
- **The answer is a form:** cause from a closed list, object at fault, evidence for each claim, affected tables, confidence. Current Sonnet and Opus models refuse a forced tool call, so the prompt asks for the form and the loop checks it.
- **Collectors have two backends, recorded and live,** behind one interface. The same agent runs on both.
- **Evidence has a stable id and a link.** An invented id sends the form back, at most twice.
- **Logs are cut, not returned whole.** One Silver log of the platform is 12 MB (measured), about 3 million tokens (estimate), more than any model takes.
- **Findings are counts.** A business key is a row value, and no cause needs one.
- **Lineage has a fallback.** The dbt manifest covers Gold when OpenLineage has a gap.
- **No fallback to another model** when one refuses or fails, because the result would then not belong to one model.

With the plan of POA-7, also of 2026-12-26:

- **One spending record for all worktrees,** `~/.local/share/pipeline-oncall-agent/spending.jsonl`. In the repo, each worktree would count only its own runs. It is not in git, so a wiped disk loses it; the Console limit of the key's workspace, set in POA-11, is the second stop.
- **A request with no known outcome counts at the most it could cost.** Anthropic does not bill a request it turns down, but does bill one that the client gave up on. So a stage can stop a little early, and never late.

With the plan of POA-9, of 2026-12-27:

- **One class hands out all evidence,** `Collectors` in `collectors/base.py`. The backends only yield raw records and lines. It cleans, then searches and cuts, so a cut cannot leave half of a value that the redaction (POA-10) would have recognised. The recorder gets its uncut records and lines from it too.
- **The first error of a log is found by its text.** Airflow marks everything on stderr as an error, and Spark writes its normal output there. The rule can pick a harmless line or miss an odd one, so the end of the log and the failure lines are always beside it.
- **POA-9 is two PRs:** the interface, the log reader and recordings first; then the gate's new names and the live side, with `boto3` as a new dependency for MinIO.
- **"Not there" and "cannot be read" are different answers.** A run or log that the platform does not have is `missing` in the result. A refused login, a server that is down or an answer cut short raises `SourceError`, so an outage of the platform's API never looks like a run without logs.
- **A live id names the thing, not its place in a list:** `airflow_tasks:<dag>/<run>/<task>/<try>`, `logs:<service>/<start>/<hour>:<line>`. The ids of a stream's log stay the same when its oldest hours are deleted.
- **Both backends give the same fields.** A start of a service is only its source, without the line count that a recording has, because counting live would mean reading every file.
- **The live side is tested against stand-ins** (`tests/platform_standin.py`), filled from the recorded incidents, so both backends have to give the same content. POA-14 has the checks for the real stack.

With the plan of POA-12, of 2026-12-27:

- **POA-12 is two PRs:** the methods and the recorded side first; then the live side, with `psycopg[binary]` as a new dependency for PostgreSQL. Trino gets a small client of our own over `httpx2`, because it only has to run eight fixed statements.
- **A gap has the id of the row before it.** A missing date or hour has no record of its own, and a claim needs an id to cite.
- **A missing date is not called late.** When a landing is due is not in the run log, so the result says that the window ended and did not land.
- **A question that makes no sense is an error before any source is asked,** with the allowed values, so a recording and the live platform refuse the same ones.
- **A check, reason or table of a finding is a plain code or `not_a_code`.** The platform copies some reasons from files, so they are free text. A single lower-case word still passes: a closed list would break when the platform adds a reason.
- **An SQL statement in an error is cut out,** with the rest of that text, because nothing says where a statement ends. The redaction and this cut both see the whole text, and only what both would show is kept. Not every form is found: `select price-cost from staff`, without a schema, stays.
- **A text of a record is cleaned as a whole or not shown at all.** Over 100,000 characters, only a note with its length is shown (Filipe, 2026-12-28), because a part of a text can hold half of a value that no rule recognises. The cut to 1,000 characters for the model comes after the cleaning. A log line follows the same rule since POA-53, and one of over 1,048,576 characters, as it stands in the log, is not even read. A search does not look into such a line, an error in it is not found as the first one, and the result says so.
- **A log line is read and cleaned until nothing changes** (POA-53, 2026-12-31), because a recording is read again: the text of an Airflow record can be such a record itself.
- **A whole log has no time limit yet** (Filipe, 2026-12-31). Ordinary lines take about 1 second per MB, the worst made-up ones about 34. POA-14 measures real logs, and POA-17 decides.
- **The database does the ordering and the cutting,** in the order that a recording has (`collectors/tables.py`), so both backends keep the same rows. Trino counts the findings, and no row of one leaves it.
- **An answer of Trino that stops before its end is an error,** never a smaller count. The login goes to one address only, which must start with `https://`.
- **The statements run on SQLite in the tests** (`tests/database_standin.py`). That shows what they ask for, not that PostgreSQL and Trino accept them: POA-14 tries that.

With the plan of POA-10, of 2026-12-27:

- **A quoted text is taken out unless it is known to be a name,** such as a table, a type, a date or a path. Spark, Trino, dbt and PostgreSQL quote row values, so a list of bad words would keep falling behind. The price is that a harmless quoted word is sometimes lost.
- **The marker says the kind and stands in place:** `[removed:cpf]`.
- **An id or a link is checked, never changed,** because a changed one leads nowhere. A record or log whose id holds a value is not shown, and the result says so.
- **Secrets have a fixed finish line:** the numbered list below, instead of every form a review can think of. After a name that holds a secret, the rest of the field goes, because a password can have any character. Rules for single wordings took ordinary text with them, such as Spark's error codes.

With the plan of POA-11, approved by Filipe on 2026-12-27:

- **An evidence id counts only when a tool has shown it in the same conversation,** and before the turn that cites it. An id that exists but was never read is a guess, so it goes back like an invented one.
- **15 requests for one diagnosis.** POA-21 may change it with measurements.
- **`pipeline-oncall diagnose` always spends from the $5 of the dry stage.** Development and final runs go through the evaluation, which records what they need.
- **The conversation only grows.** Sonnet and Opus refuse one whose earlier part has changed, so nothing is shortened or taken out on the way.
- **The arguments of a tool follow a strict schema and are checked again in code.** They are names, times and a text to search, never a path. A tool's result is JSON inside a tool result, and our own instructions never stand there.
- **A request may have 20 strict tools and 16 parameters that can be null,** the limits of Haiku 5.5. The agent has 14 and 15, so the next tools have to do with one more null or give something up. A test counts them.
- **An error of a tool reaches the model and the trace as a fixed text,** unless it is one of our own classes, which quote nothing.
- **A saved diagnosis is in `diagnoses/`, outside git.** It has the links of the evidence it cites. The model does not get links, because they cost tokens.
- **No tool reads live logs or databases yet.** A test holds that until POA-17, which needs POA-59 closed or decided first. POA-48 is decided ("Forms that stay").

With the plan of POA-16, approved by Filipe on 2026-12-28:

- **Code picks the runbook from the cause** (`diagnosis/next_step.py`) and prints its whole `Next step` with a link. It is never run and not saved with the diagnosis. The model gets no runbook text: it would cost tokens in every request, and the `Symptoms` tables nearly give the cause away. So the form has no field for a runbook.
- **`transform_defect` shows the dbt runbook,** also when the wrong code is a Bronze or Silver script. The platform has no runbook for that.
- **The runbooks are an unchanged copy of the platform's `docs/runbooks/` at one commit.** A section that disappears there is noticed when the copy is renewed. To renew it, delete `src/pipeline_oncall_agent/platform/docs`, run the command below, and set the new `COMMIT` in `next_step.py` and `TREE` in `tests/test_next_step.py`. Then read what changed: a text that mentions planted defects, the simulator or the benchmark goes to Filipe first.

```sh
git -C <platform checkout> archive <commit> docs/runbooks | tar -x -C src/pipeline_oncall_agent/platform
```

With the plan of POA-15, approved by Filipe on 2027-01-02:

- **A lineage event comes before the dbt manifest.** The manifest fills in only for a table that no event writes, or whose events name no input, and each record says which of the two it is from. So a view and a table that was never built still have a place in the chain.
- **The agent sees the names of landed files and deliveries, never the files.** A failed landing names nothing else. A name of another form is `not_a_name`.
- **Each table shows the newest event that wrote it or failed to,** and the last good one beside it when the newest failed, because a failure may name fewer inputs. A rejected manifest or a stopped landing has only an event of the whole step, and it counts for each table that it names. Two neighbours can therefore come from different runs, so each record has its run and time.
- **A question goes one way,** upstream or downstream. Both ways in one answer would pass the size limit. An answer that is cut names the tables to ask about next.
- **The name of an event says which one it is,** so only the events of the answer are opened. For a step, the datasets that went well are a number.
- **A model named `int_…` is no table.** The platform's three are ephemeral, so the walk goes through them. A table of that name would be missing from an answer.
- **What nobody knows is named:** a table without a source, a dbt step that was stopped while it worked, a step without an end, a run without events.

## What the redaction does not catch

**Accepted by Filipe on 2026-12-27 only while all the data is synthetic.** Before a log with real personal data goes through the agent, these limits have to be decided again: the rules in `collectors/redact.py` are not enough on their own.

In each case the model, the trace and the recording get the value as it was, without a marker.

| Not caught | Example |
| --- | --- |
| A person's name without quotes, a known label or a row dump | `RuntimeException: <name>`, `operator <name> called` |
| A name written like an identifier | `'maria_souza'` |
| A login name after `user`, kept because a refused login needs it. The same for one quoted word after `table`, `column`, `host` and the like | `authentication failed for user "odp"` |
| A password in other words | `used hunter2 to log in` |
| One coordinate without a label, or a pair with 1 or 2 decimals | `-23.55, -46.63` |
| A landline of 10 digits without a separator, which looks like a Unix time | `9932345678` |
| An unquoted row value in a text that no rule knows | `[1,<name>,x]` |
| The rest of a value after a line break, with or without quotes: in a plain-text log, and in a task's output where each line is an Airflow record of its own (corrected on 2026-12-31; [POA-59](https://github.com/FilipeOliveira94/pipeline-oncall-agent/issues/59) decides it before POA-17) | `KeyError: 'Maria`, then `<name>' in x` on the next line |
| A value after a quote that is followed by a space and never closed (accepted on 2026-12-28, on the same condition), since POA-48 only where the quote is at the start of a text, is a backtick, or follows a backslash or a sign other than `= : ( [ { ,`. There it often closes a value | `got -' <name> and more` |

The review of the finished code found these as well. They are not in the list that Filipe accepted with the plan, so accepting or refusing them is a decision on the PR:

| Not caught | Why |
| --- | --- |
| A date on its own, so also a birth date without a label (`born 1987-05-23`) | Most dates in a log are partitions and run dates, which a diagnosis needs |
| A name in a file name or path (`/data/maria_souza.csv`), or alone in a `message`, `error` or `detail` field (`{"error": "Maria Souza"}`) | A path names the table, and such a field holds the error itself |
| A quoted value with a word stuck to its front (`got'Maria Souza'`) | It looks like an apostrophe |
| A landline without its area code (`3234-5678`) or without brackets (`99 3234 5678`, `99-3234-5678`), and a mobile number in an odd grouping (`91234 5678`) | It looks like a range or two counts |
| A CNPJ of 14 digits without punctuation, unless `cnpj=` or `cnpj:` stands before it | It looks like a date and time |
| A label in another spelling (`fullName=Maria Souza`, `<full_name>`, `full_name%3D`) | The platform writes its column names as they are |
| A name after a column name with only a space or a word between them (`full_name Maria Souza`, `offender_name is Maria Souza`) | Most words after a column name in an error are not values, as in `full_name cannot be resolved` |
| A name in a table that a tool prints (`full_name \| Maria Souza`, `\| Maria Souza \|`) | Table and column names stand in the same place |
| A business key in lower case or without its hyphen (`stf-0000123`, `STF_0000123`) | File names, run ids and Spark's error codes look the same |
| A coordinate in degrees and minutes | The platform does not write any |
| A CPF with only spaces and no `cpf` before it (`111 444 777 35`) | It looks like a row of counts |
| A CPF or mobile number of 11 digits beside a word such as `bytes` or `rows` (`line 11144477735`) | It looks like a count |

## Secrets that the platform's tools print

Filipe approved lines 01 to 74 on 2026-12-27. Line 75 came later, from a real run. Each numbered line is a form in which a secret can stand in a log, with the secret as `X`. The rules in `collectors/redact.py` take it out of every one of them, and `tests/test_redact.py` reads this list and tests each line. Keep the numbers and the layout.

- **A form that is neither here nor in "Forms that stay"** is not an accepted limit. It gets an issue of its own, and one found before the agent first reads live logs (POA-17) has to be decided before that.
- **Accepted limit:** without quotes, nothing shows where a value ends. A password such as `ab x=1` leaves ` x=1`.
- `business_key`, `PASS=318`, `session.timeout.ms` and the like are no secrets and stay. The last part of a name decides.

The letter says where the form comes from. **S:** the tool's source or manual, read on 2026-12-27: S1 Spark 3.5.1, S2 Trino, S3 Kafka 3.9.0, S4 MinIO, S5 Airflow 3.4.0, S6 PostgreSQL 16. **P:** the platform's own settings and code, in the usual `name=value` form. **G:** a general form of the tool or a client library, not seen in a source or a real log.

**Spark**

```text
01 P  spark.hadoop.fs.s3a.secret.key=X
02 P  spark.hadoop.fs.s3a.access.key=X
03 P  spark.sql.catalog.local.jdbc.password=X
04 S1 Adding default property: spark.sql.catalog.local.jdbc.password=X
05 S1   (spark.hadoop.fs.s3a.secret.key,X)
06 P  --conf spark.hadoop.fs.s3a.secret.key=X --conf x=1
07 G  Map(url -> jdbc:x, password -> X, user -> odp)
08 G  OPTIONS (url 'jdbc:x', password 'X')
09 G  OPTIONS (password "X")
10 G  jdbc:postgresql://pg:5432/odp?user=odp&password=X&ssl=true
11 G  com.amazonaws.services.s3.model.AmazonS3Exception: x, Authorization: AWS4-HMAC-SHA256 Credential=X/20261220/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=X
12 G  ('spark.hadoop.fs.s3a.secret.key', 'X')
```

**Trino**

```text
13 S2 s3.aws-secret-key        null        X        The secret key
14 S2 s3.aws-access-key        null        X
15 S2 iceberg.jdbc-catalog.connection-password        null        X
16 S2 internal-communication.shared-secret  ----  X
17 P  s3.aws-secret-key=X
18 G  CREATE CATALOG x USING iceberg WITH ("iceberg.jdbc-catalog.connection-password" = 'X')
19 G  Authorization: Basic X
20 G  {'X-Trino-User': 'odp', 'Authorization': 'Basic X'}
```

**dbt**

```text
21 G    password: X
22 G  {'type': 'trino', 'password': 'X', 'host': 'trino'}
23 P  DBT_ENV_SECRET_TRINO_PASSWORD=X
24 G  trino://odp:X@trino:8443/iceberg
```

**PostgreSQL**

```text
25 G  LOG:  statement: ALTER ROLE odp WITH LOGIN PASSWORD 'X'
26 S6 STATEMENT:  CREATE ROLE odp LOGIN PASSWORD 'X' NOSUPERUSER;
27 G  ALTER ROLE "odp" ENCRYPTED PASSWORD 'X'
28 G  CREATE USER MAPPING FOR odp SERVER x OPTIONS (user 'odp', password 'X')
29 G  host=postgres port=5432 user=odp password=X dbname=odp
30 G  connection to "host=postgres password='X' dbname=odp" failed
31 G  postgresql://odp:X@postgres:5432/odp
32 G  + PGPASSWORD=X psql -h postgres
```

**Airflow**

```text
33 P  AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:X@postgres/airflow
34 P  AIRFLOW__CORE__FERNET_KEY=X
35 P  AIRFLOW__API_AUTH__JWT_SECRET: X
36 P  AIRFLOW_CONN_MINIO_LOGS='{"conn_type":"aws","login":"odp","password":"X","extra":{"region_name":"x"}}'
37 P  AIRFLOW_CONN_X=postgres://odp:X@postgres:5432/odp
38 S5 Simple auth manager | Password for user 'admin': X
39 S5 {"event": "Password for user 'admin': X", "level": "info"}
40 G  Connection(conn_id='x', login='odp', password='X', port=1)
41 G  {"event": "x", "password": "X", "level": "info"}
42 G  {\"login\": \"odp\", \"password\": \"X\"}
43 G  ('password', 'X')
44 G  Running command: ['bash', '-c', 'x --password X --y']
45 G  Authorization: Bearer X
46 G  {'Authorization': 'Bearer X'}
47 G  Cookie: session=X; path=/
48 G  Command '['x', '--password', 'X', '--y']' returned non-zero exit status 1.
49 G  {'aws_access_key_id': 'X', 'aws_secret_access_key': 'X'}
50 G  client(aws_access_key_id='X', aws_secret_access_key='X')
```

**MinIO**

```text
51 S4    RootPass: X
52 S4    RootUser: odp    RootPass: X
53 S4 $ mc alias set 'odp' 'http://172.18.0.3:9000' 'odp' 'X'
54 P  MINIO_ROOT_PASSWORD=X
55 P  MINIO_ROOT_PASSWORD: X
56 G  http://minio:9000/odp-raw/x?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=X%2F20261220&X-Amz-Date=20261220T000000Z&X-Amz-Signature=X
57 G  http://minio:9000/odp-raw/x?AWSAccessKeyId=X&Signature=X&Expires=1766209392
58 G  X-Amz-Security-Token=X
59 G  <AWSAccessKeyId>X</AWSAccessKeyId>
60 G  AWS_ACCESS_KEY_ID=X
61 G  AWS_SECRET_ACCESS_KEY=X
62 G  MINIO_ACCESS_KEY=X
63 G  MINIO_SECRET_KEY=X
```

**Kafka**

```text
64 S3 	ssl.keystore.password = X
65 S3 	ssl.key.password = X
66 S3 	ssl.keystore.key = X
67 G  sasl.jaas.config = org.apache.kafka.common.security.plain.PlainLoginModule required username="odp" password="X";
68 S3 	sasl.oauthbearer.client.credentials.client.secret = X
69 P  {"connector.class":"x","database.password":"X","database.dbname":"odp"}
70 G     database.password = X
```

**Python code**

```text
71 G  auth=('odp', 'X')
72 G  auth=HTTPBasicAuth('odp', 'X')
73 G  BasicAuthentication('odp', 'X')
74 P  Bearer X
```

**Seen in a real run** of the platform on 2026-12-27, in the log of its Trino container:

```text
75 S2 s3.aws-access-key                                                ----              X
```

**Added with POA-48,** approved by Filipe on 2027-01-01. Here the secret is `<X>`, because a letter can stand directly before it.

```text
76 G  sessionid=<X>
77 G  JSESSIONID=<X>
78 G  pass=<X>
79 G  password2=<X>
80 G  password_hash=<X>
81 G  secrets=<X>
82 G  creds=<X>
83 P  KAGGLE_KEY=<X>
84 G  password%3D<X>
85 G  password\u003d<X>
86 G  password<301 blanks><X>
```

In these, the value is known by its shape, so `<V>` is not any secret:

```text
87 P  the login of odp is <V>
88 G  got ghp_<V> here
89 G  got glpat-<V> here
90 G  got xoxb-<V> here
91 P  got KGAT_<V> here
92 G  got ' <V> and more
```

- **Line 87** is a generated secret, in any sentence or command: 40 or more letters, digits, `-` and `_` in a row, with at least 7 small letters, 7 capitals and a digit. Runs of 8 or more digits do not count, because names hold counters and dates. The platform makes its Trino passwords so, and about 1 in 1,000 of them has too few of one kind and stays.
- **Line 92** is for any value, with `'` or `"`, and holds for real data too. The quote has to follow a blank or one of `= : ( [ { ,`. Where else the quote stands, the value stays, for synthetic data only ("What the redaction does not catch").
- `pass=1234` stays, because a count looks the same.

### Forms that stay

Filipe accepted these limits on 2027-01-01 (POA-48). For most of them a rule would touch ordinary text, and no tool of the platform is known to print a secret so where the agent reads: in the Airflow task logs and the log of `telemetry-bronze`. "Good lines" are those a broad rule could touch, of 194,524 message texts of the tools and lines of the platform's docs and code. What stays is a secret without the shape of lines 87 to 91.

| Stays | Why there is no rule | Good lines |
| --- | --- | --- |
| `password X`, `with password X`, `password is X`, `password is: X`, `password was X`, `password (X)`, `password for admin is X`, `api key is X`, `token X`, `credentials odp/X` | No tool is known to print it | 977 |
| `mysql -pX`, `docker login -p X`, `curl -u odp:X`, `keytool -storepass X`, `login odp:X`, `redis-cli -a X`, `mc admin user add m odp X` | The platform runs none of them | 203 |
| `WITH PASSWORD X`, `IDENTIFIED BY X` | PostgreSQL refuses a password without quotes, and the platform quotes it | 9 |
| `x.secret.key X`, `secretKey X`, `session_token X`, `aws_secret_access_key X`, `a_pw X` | Spark hides the value itself, and `secret.key could not be read` looks the same | 241 |
| `auth: X`, `session=X` | `ssl.client.auth=required` and Spark's `session=…` are ordinary | 32 |
| `Basic X`, `bearer X` without `Authorization` | The tools print the name of the header, and that form is on the list | 44 |
| A URL password such as `a',b'c`, `a'}b` or `35/a?b=c` | Tools that build a URL encode these signs, and `trino:8080/v1?u=a@b` looks like the last one | 0 |
| The names of lines 76 to 78, 81 and 82 in another way: `pass: X`, `secrets: X`, `creds = X`, `sessionid -> X`, `SessionId=X`, `SESSIONID=X`; and `password%253DX` | Spark's `SessionId: …` and Kafka's `sessionId=INVALID` are ordinary. Found while building, so Filipe accepts this row with the merge of that PR | 16 |

**For real data they hold on one condition: every secret of the platform has a shape that a rule knows.**

- The platform's own passwords and keys are generated ones, as in line 87. Trino's are. The defaults of PostgreSQL, MinIO, Airflow and the two source logins are short, which is accepted only while all the data is synthetic.
- Airflow's login tokens (`eyJ…`) and Kaggle's keys (lines 83 and 91) have such a shape already.
- A secret that a supplier sets and that is shorter does not meet it. Filipe decides again before that source is connected.

## Reports

None yet.

## User feedback

None yet.

## Contributing factors

- The platform's log format changed with ODP-54 and changes again with ODP-219 and ODP-220. The runbooks are ODP-217 and the read-only accounts ODP-218.

## Limitations

- A failure that leaves no trace in the allowed sources can only get `unknown`.
- The platform stops at the first broken file of a drop, so a second one appears in no evidence.

## Risks

- Text in a log steers the model or leaks personal data: `personal-data`.
- The API key or a platform password in a log, trace or error: `secrets`.
