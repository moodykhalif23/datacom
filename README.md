<p align="center"><img src="datacom.png" alt="datacom" width="640"></p>

<p align="center">A small, fast tool that cleans messy data files: text corpora for LLM training, and CSV and Excel exports for everything else. One binary, from Python or the shell.</p>

https://github.com/user-attachments/assets/7800743f-5967-4bff-aba5-f874c6a7c7f7

## Training text

```sh
pip install datacom
```

```python
import datacom

run = datacom.clean(
    "hf://datasets/wikimedia/wikipedia/20231101.simple/*.parquet",
    "clean.parquet",
    text="text",        # repair garbled characters, strip HTML, normalize Unicode
    quality="default",  # drop low-quality documents by the Gopher rules
    near_dupes=0.8,     # drop near-duplicates, in a fixed 256 MB
    redact="all",       # mask emails, phone numbers, ID and card numbers
)
print(run["rows_in"], "rows in,", run["rows_out"], "out")

for doc in datacom.rows("crawl/*.jsonl.gz", text="body", near_dupes=0.8):
    ...  # cleaned rows as dicts, nothing written to disk
```

The command line takes the same options: `datacom clean crawl.jsonl.gz -text body -quality default -near-dupes 0.8 -redact all -o clean.parquet`.

How long it takes on 241,787 Simple English Wikipedia articles, 301 MB of JSON Lines, with an 8-thread laptop:

| `datacom clean` with | time |
|---|---:|
| `-text` | 3.4 s |
| `-text -quality default` | 4.3 s |
| `-text -near-dupes 0.8` | 4.0 s |
| all three, `-dedupe` and `-redact all` | 5.8 s |

For each second of CPU, `-text` gets through 13 MB of articles. ftfy's `fix_text` got through 1.3 MB on the same machine. With near-duplicates on, datacom manages 9.6 MB and datasketch's MinHash LSH 1.3 MB. The jobs overlap without being the same, and [docs/benchmarks.md](docs/benchmarks.md) says where they differ. `tools/bench-text.sh` runs it again on your machine.

## CSV, Excel and other exports

<p align="center"><img src="docs/demo.gif" alt="datacom cleaning and querying a messy CSV in a terminal" width="880"></p>

<p align="center"><img src="docs/demo.svg" alt="A messy CSV export going in; clean, typed rows and a report of every change coming out" width="800"></p>

```sh
datacom clean export.xlsx -snake -dedupe -fold-case -phone 254 -monitor -o clean.csv
```

That one command tidies the headers, reads `"1,250.00"`, `KES 3400` and `(500)` as numbers, settles mixed date formats into one, empties `NULL` and `n/a`, and drops rows that repeat. `-monitor` lists what it changed and the values it left alone. It takes CSV, TSV, Excel, OpenDocument, JSON, XML, Parquet and Avro, from a file, a pipe or a URL. In Python the same run is `datacom.clean("export.xlsx", "clean.csv", snake=True, dedupe=True, fold_case=True, phone=254)`.

A million messy rows of CSV, 113 MB, clean in 1.2 s holding 42 MB. The same rows as one Excel sheet take 3.3 s and 27 MB, and 200,000 of them take 0.9 s, where pandas with openpyxl needs 55 s to load them. qsv and DuckDB parse plain CSV faster than datacom does, and neither cleans it in one command. [docs/benchmarks.md](docs/benchmarks.md) has every table.

## Documentation

- [Architecture diagrams and command flow](docs/architecture.md)
- [What `clean` changes, with examples, and how to turn each change off](docs/normalization.md)
- [Running it where the output has to be defended: verified installs, logs, reconciliation](docs/operations.md)
- [Benchmarks against qsv, Miller, csvtk, DuckDB, csvkit, xsv, pandas, ftfy and datasketch, and how to reproduce them](docs/benchmarks.md)

## What it does

- **Streams everything.** Files larger than RAM are fine. Only `-sort` and the `table` / `md` views buffer rows; `-dedupe` keeps one 8-byte hash per distinct row.
- **Reads** CSV with any delimiter (comma, semicolon, tab, pipe), TSV, JSON arrays, NDJSON, XML, Excel (`.xlsx`) and OpenDocument (`.ods`) spreadsheets one sheet at a time, Parquet and Avro; plain, gzip, zstd or inside a zip; UTF-8, UTF-16 or Latin-1 XML; from a file, stdin or an http(s) URL. Format and delimiter are auto-detected.
- **Writes** CSV, TSV, JSON, NDJSON, XML, Excel, OpenDocument, Parquet, Avro, an HTML table, SQL (`CREATE TABLE` plus `INSERT`s typed from the data), Markdown or an aligned terminal table, gzip- or zstd-compressed when the output name ends in `.gz` or `.zst`.
- **Survives bad networks.** A URL download that stalls or drops is retried with backoff and resumed from the last byte, so a slow or flaky connection still yields one correct stream.
- **Cleans** headers, whitespace, `NULL` / `N/A` / `-` markers, numbers like `"1,250.00"`, `$3,400`, `KES 3400`, `(500)`, mixed date formats, `Yes/No/Y/N` booleans, duplicate and empty rows. Phone numbers and zero-padded IDs that look numeric are kept as text, never rounded or stripped.
- **Answers questions** with filters, derived columns, joins, select, group-by, aggregates and sort, all driven by one small expression language.
- **Watches live data.** `watch` follows a growing file or stream and prints a fresh report every window, so you can see trends as they happen.
- **Has a point-and-click version.** `datacom ui` opens the same five actions as plain forms in your browser, for colleagues who do not use a terminal.
- **Prepares text for AI training.** `-text` repairs garbled characters, strips HTML, normalizes Unicode and keeps paragraphs; `-quality` applies the Gopher rules, `-decontam` drops documents that overlap a test set, and `-near-dupes` removes near-duplicates in a fixed amount of memory. Each rule's drops are counted.
- **Masks personal data.** `-redact` replaces emails, phone numbers, ID numbers and card numbers with `[EMAIL]`, `[PHONE]`, `[ID]` and `[CARD]`, and `profile` warns about columns that hold them.
- **Records every run.** `-manifest run.json` writes the SHA-256 of every input and output, every rule applied and how many rows or values each one dropped or changed.
- **Scales out.** Sources can be globs over local folders, `s3://`, `gs://` and `hf://datasets/...`; `-o out/` writes one part per source on all cores, deduplicated across parts.
- **Works from Python.** `pip install datacom` bundles the binary. Profiles and manifests come back as dicts, `rows` streams cleaned rows, and `clean_dataset` takes a Hugging Face `Dataset`.
- **Profiles** any dataset in one readable report: types, missing values, distinct counts, min / max / mean, top values, and data-quality issues. The duplicate count covers the first million rows and says so when the file is longer; `clean -dedupe` counts them all.

## Install

**Binary, no Go needed.** Download the file for your platform and `SHA256SUMS` from the [releases page](https://github.com/moodykhalif23/datacom/releases), then:

```sh
sha256sum -c SHA256SUMS --ignore-missing                          # must print OK
chmod +x datacom-*-linux-amd64 && mv datacom-*-linux-amd64 ~/.local/bin/datacom
```

On Windows, download the `.exe`, rename it to `datacom.exe` and put it in a folder on your PATH. On macOS use the `darwin-arm64` file for Apple silicon.

**From Python.** `pip install datacom` installs the binary for your platform with a thin Python API; see [python/README.md](python/README.md).

**From source.**

```sh
go install github.com/moodykhalif23/datacom@latest
export PATH="$PATH:$(go env GOPATH)/bin"   # go install puts binaries here and never adds it to PATH for you
# or
git clone https://github.com/moodykhalif23/datacom && cd datacom && go build -o datacom .
```

`go install` builds with the Go you have, and older ones have known security flaws in their networking code. Update Go first, or put `GOTOOLCHAIN=go1.27.5` in front of the command. A build from a clone fetches that version by itself.

## Point-and-click

Not everyone wants a terminal. The same binary has a browser interface for them:

```sh
datacom ui
```

It opens `http://127.0.0.1:7878` 

Every option the command line has is on the page. The Text tab cleans document columns and drops low-quality documents, near-duplicates and rows that overlap a test set. Several dropped files, a pattern such as `logs/*.csv` or an `s3://`, `gs://` or `hf://` address are read as one, and More saving options writes parts into a folder. Each run offers its record for download.

Filters, totals and sorting are built from menus of the file's actual columns, so nobody has to learn the expression language, though a box for typing conditions by hand is there for those who do. Ctrl+Enter runs the current tool.

Everything runs locally through the same code path as the command line, so results match exactly. The page works offline on Windows, macOS and Linux. `-addr host:port` chooses the address, `-no-open` skips launching the browser. Ctrl-C in the terminal stops it and removes any copied files.

## Usage

First run, on the sample that ships with the repo:

```sh
datacom profile testdata/messy.csv
datacom clean   testdata/messy.csv -snake -dedupe -monitor
```

The examples below use your own file names.

```sh
datacom profile sales.csv.gz                 # what is in this file?
datacom profile report.xlsx -sheet 2         # Excel, by sheet name or number
datacom clean   raw.csv -snake -dedupe -fold-case -phone 254 -o clean.csv
datacom clean   raw.csv -monitor -log runs.jsonl -o clean.csv   # live progress + hiccup report
datacom query   sales.csv -where "amount > 1000" -group region \
                -agg "count,sum(amount),avg(amount):avg" -sort -sum_amount
datacom query   sales.csv -join branches.csv -on branch_id \
                -derive "net = amount * 0.84" -where "net > 1000 and region == Nairobi"
datacom convert events.ndjson -f csv > events.csv
datacom convert export.csv.gz -o export.parquet       # typed columns, Snappy row groups
datacom query   lake/orders.parquet -where "status == failed" -group region -agg count
datacom watch   events.ndjson -every 1m -group status -agg "count,sum(amount)"
cat huge.json | datacom query -where "status == failed" -limit 50
```

Output is a table on a terminal and CSV when piped. Choose with `-f table|csv|tsv|json|ndjson|md|xlsx|parquet`, or by the extension of `-o out.parquet`.

### Join

`-join other.csv -on key` or `-on left_col=right_col`. It is a left join: every left row is kept, right-hand columns are appended, and several matches yield several rows. The right-hand file is held in memory, so put the smaller one there.

### Derive

`-derive "name = EXPR"` adds a column, or overwrites one when the name already exists, so `-derive "status = lower(status)" -group status -agg count` folds `paid`, `Paid` and `PAID` into one group. Functions: `round(x, n)`, `abs`, `len`, `lower`, `upper`, `trim`, `concat(a, b, ...)`, `year`, `month`, `day`, `if(cond, a, b)`, `coalesce(a, b, ...)`. Column names with spaces go in brackets: `[Txn Date]`.

### Watch

`datacom watch file -every 10s [-where ...] [-derive ...] [-group ... -agg ...]` follows the file like `tail -f` (restarting if it is truncated or rotated) and prints one report per window. Add `-idle 1m` to stop once the file has gone a minute without changes, so a finished file is read once and the command returns; without it, watch runs until Ctrl-C. Stdin works too: `kafka-console-consumer ... | datacom watch -every 30s -group topic -agg count`.

### Parquet

Parquet files are read row group by row group and written as Snappy-compressed row groups of at most 262,144 rows, so memory stays bounded either way. Dates, timestamps (including legacy INT96), decimals and UUIDs come out as text you can read; nested fields get dotted names and repeated values become JSON arrays. Parquet and Excel need random access, so a pipe or URL is first spooled to a temporary file.

### Monitor

Add `-monitor` to any command for a live line on stderr (rows, MB read, throughput, memory) and, at the end, a plain report of every hiccup: values that could not be typed per column with examples, rows padded or trimmed, empty and duplicate rows dropped, join rows without a match, and stages that had to buffer. Each finding says what to do about it. Add `-log runs.jsonl` to append the same report as one JSON line per run, errors included, so problems across many files or a scheduled job can be reviewed later. `datacom version` prints the build for bug reports. The monitor costs a few percent of throughput and nothing when off.

### Personal data

`-redact emails,phones,ids,cards` (or `-redact all`) masks personal data in every cell before it is written:

- **Emails** become `[EMAIL]`.
- **Phone numbers** become `[PHONE]`: international numbers, national ones with a leading 0, and those starting with the `-phone` country code.
- **ID numbers** become `[ID]`: US Social Security numbers, UK National Insurance numbers, Kenyan KRA PINs, South African ID numbers and Indian Aadhaar numbers, each checked against its format and check digit.
- **Card numbers** become `[CARD]` when they pass the Luhn check and start like a real card network's numbers.

A column named like `national_id`, `passport_no`, `phone` or `mobile` is masked whole. Masking runs last, so filters and joins still see the real values. `-monitor`, `-log` and `-manifest` report how many of each were masked, and `profile` names the columns that hold personal data and the flag that masks them.

Amounts, dates, times, IP addresses, invoice codes and version numbers are left alone. Masking errs on the side of masking: a long number written like a phone number, such as `125 000 000`, is masked too.

### Run manifest

`-manifest run.json` writes one JSON file per run, failed runs included:

- **Inputs** with their size and SHA-256. Local files are hashed whole, even when `-limit` stops reading early. Streams and cloud objects are hashed as they are read, and say whether they were read to the end.
- **Outputs** with their format, row count, size and SHA-256 of the bytes on disk, after any compression. Each part of a parts output is listed.
- **Rules** in pipeline order, each with what it dropped or changed: type normalization, header renames, padded rows, empty and duplicate rows, respelled values, each `-where` condition, text repairs, each quality rule, each test set, near-duplicates and masked values.

The checksums match `sha256sum`, so an auditor can check that a delivered file is the one a run produced. See [docs/operations.md](docs/operations.md).

### Text and training data

`-text` names the document columns, and the other flags work on those columns. A typical run over a crawl export looks like this:

```sh
datacom clean crawl.jsonl.gz -text body -quality default -decontam evals/mmlu.jsonl \
              -near-dupes 0.8 -redact all -o clean.parquet -manifest run.json
```

- **`-text body,title`** cleans those columns as documents. It repairs text garbled by a wrong decoding, so `CafÃ©` becomes `Café` and garbled Cyrillic or CJK is restored too. Bytes that are not UTF-8 are read as Windows-1252. It strips HTML tags, scripts and styles and decodes entities, puts Unicode in NFC form, and removes control and zero-width characters. Spacing is tidied while paragraphs and code indentation are kept. Cleaning clean text changes nothing.
- **`-quality default`** drops documents by the heuristics of the Gopher paper: word count, mean word length, symbols, bullet and ellipsis lines, alphabetic words and repeated lines. Change any rule, for example `-quality min-words=20,stopwords=2`. The English stop-word rule is off unless asked for, so other languages are not dropped. Each drop counts under the first rule it broke.
- **`-decontam tests.jsonl,other.parquet`** drops documents that share a 13-word sequence with any field of any test-set row. Words are compared case-blind and punctuation is ignored. Set the length with `-decontam-n`. Test fields under 8 words are skipped, so one-word answers do not empty the corpus. Drops are counted per test set.
- **`-near-dupes 0.8`** drops documents whose five-word shingles overlap an earlier document's by about that Jaccard similarity. It uses MinHash with LSH bands chosen for the threshold, in a fixed index of `-near-mem` MB (256 by default). When the index fills, older entries are overwritten and the report says so, so memory never grows. The first copy seen is kept.

On a generated corpus of 200,000 web-style documents, every planted problem was caught, and the leaked test questions that survived had been edited so that no 13-word sequence still matched:

| planted | caught |
| --- | --- |
| 5,001 spam stubs | 5,001 dropped by min-words |
| 4,067 documents quoting a test question | 4,060 dropped |
| HTML pages, garbled text, emails and phones | none left in the output |

The costly steps run on every core while keeping the input order, so the output is the same as a single-threaded run.

### Cloud storage and parallel parts

Sources can be any number of paths, URLs or globs, mixed:

```sh
datacom clean 's3://lake/raw/2026-11/**/*.jsonl.gz' -text body -near-dupes 0.8 -o 'clean/part-*.parquet' -workers 16
datacom profile 'hf://datasets/owner/name/data/*.parquet'
datacom query 'gs://bucket/exports/*.csv' -where "status == failed" -o failed.csv
```

- **S3** uses `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`, or `~/.aws/credentials` with `AWS_PROFILE`, and `AWS_REGION`. Requests are signed with SigV4. Public buckets need no credentials. `AWS_ENDPOINT_URL` points it at MinIO, R2 or another S3-compatible store.
- **Google Cloud Storage** uses `GOOGLE_OAUTH_ACCESS_TOKEN`, for example from `gcloud auth print-access-token`. `STORAGE_EMULATOR_HOST` points it at an emulator.
- **Hugging Face Hub** paths look like `hf://datasets/owner/name[@revision]/path`, use `HF_TOKEN` for private repos, and honour `HF_ENDPOINT`.

Globs use `*`, `?`, `[...]` and `**` for any depth, and are expanded by listing the bucket, the repo or the folder. Downloads retry and resume like any URL.

Several sources with one output are read in order as one stream. Later files are matched to the first by column name; a missing column is left empty and extra ones are noted. With `-o out/` or `-o 'out/part-*.jsonl.gz'`, each source becomes one part, `-workers` at a time (all cores by default). `-dedupe` and `-near-dupes` still compare across all parts. Which copy of a duplicate survives depends on which part reaches it first, so use one output when the result must be the same on every run. Group, sort and limit need one output.

### Aggregates

`-agg "count, sum(x), avg(x), min(x), max(x), distinct(x), first(x), last(x)"`. Add `:alias` to name a column.
Memory grows with the number of groups, not the number of rows.

## As a library

```go
import "github.com/moodykhalif23/datacom/pipeline"

ctx := context.Background()
r, format, closeFn, _ := pipeline.Open(ctx, "big.csv.gz", pipeline.FormatAuto)
defer closeFn()
t := pipeline.Read(ctx, r, format)
t, schema := pipeline.Clean(t, pipeline.CleanOptions{SnakeHeaders: true, Dedupe: true, Types: true})
cond, _ := pipeline.Compile(t.Header, "amount > 1000")
t = pipeline.Filter(t, []pipeline.Expr{cond})
t = pipeline.Redact(t, pipeline.RedactAll, "254")
pipeline.Write(os.Stdout, t, pipeline.FormatNDJSON)
```

Every stage is a goroutine connected by a channel, so a pipeline of any length still uses constant memory per row.

## Python

```python
import datacom

report = datacom.profile("sales.xlsx")
manifest = datacom.clean("raw.csv", "clean.parquet", snake=True, dedupe=True, redact="all")
print(manifest["rows_out"], manifest["outputs"][0]["sha256"])
```

`profile` returns the report as a dict, and `clean`, `query` and `convert` return the run manifest. `rows` yields cleaned rows as dicts while datacom runs, and `clean_dataset` takes a Hugging Face `Dataset` and returns a cleaned one. Every flag is a keyword argument. See [python/README.md](python/README.md). The wheels are built by `tools/wheels.py`, which needs only Go and the Python standard library, and published by the release workflow through PyPI trusted publishing.

## Performance and stress testing

`tools/gendata` writes realistic, deliberately messy transaction data: East African names, phones, counties, mixed amount and date formats, assorted null markers, duplicates, and quoted notes with commas and newlines. `tools/stress.sh` generates 10 million rows, runs every command under `GOMEMLIMIT=64MiB`, and checks slow pipes, Ctrl-C and closed pipes:

```sh
tools/stress.sh            # ~1.3 GB of data in ./.stress, results on stdout
```

Results on 10 million rows (1.2 GB, 11 columns, one core, `GOMEMLIMIT=64MiB`):

| command                                        | time            | peak memory |
| ---------------------------------------------- | --------------- | ----------- |
| `convert` CSV to NDJSON or JSON              | 17 s            | 17 MB       |
| `clean -snake` to CSV                        | 19 s            | 17 MB       |
| `query` two filters, group-by, sum/avg, sort | 23 s            | 17 MB       |
| `query -limit 10` (stops upstream early)     | 0.1 s           | 5 MB        |
| `profile` (plain or gzip input)              | 48 s            | 81 MB       |
| `clean -dedupe` (one hash per distinct row)  | 109 s           | 303 MB      |
| throttled stdin pipe at 40 MB/s                | 53 s            | 3 MB        |
| `\| head -2`                                  | stops in 0.01 s |             |

Parquet, on 2 million of the same rows: CSV to Parquet in 5 s at 56 MB peak (226 MB in, 79 MB out), a grouped query on the Parquet file in 4 s at 31 MB, and Parquet back to CSV in 3 s at 28 MB. Row counts match in both directions.

Row counts match between `query -agg count` and `convert` output. Fuzz targets cover the CSV reader, JSON reader and value parsers; `go test -race` passes, including a goroutine-leak test and a network test that drops, stalls and 503s a download mid-stream.

Only a few things grow with the data. `-dedupe` keeps one 8-byte hash per distinct row, `-group` keeps one accumulator per group, and `-sort` buffers the rows it sorts. `-decontam` holds the test sets' n-grams. `-near-dupes` is a fixed `-near-mem` budget. Everything else is constant per row.

## License

MIT
