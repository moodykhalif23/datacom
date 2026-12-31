# Datacom architecture

Datacom is a Go data tool with two front ends and one engine. The command line
in `main.go` and the browser page served by `datacom ui` both build the same
options struct and call the same `run` function; the `pipeline` package reads,
transforms and writes tables. Rows flow through bounded channels, one goroutine
per stage.

## System architecture

```mermaid
flowchart LR
    User["Terminal user"] --> CLI["main.go<br/>flags → opts"]
    Browser["Browser user"] --> Page["ui.html<br/>served by datacom ui"]
    Page --> API["ui.go<br/>local HTTP server, token-guarded:<br/>upload, columns, jobs, download"]
    CLI --> Run["run(ctx, command, opts)"]
    API --> Run

    subgraph Sources["Input sources"]
        File["Local file or upload copy"]
        Stdin["stdin"]
        URL["HTTP(S) URL"]
        Follow["Growing file / stdin<br/>watch mode"]
    end
    Run --> Open["open / pipeline.Open"]
    File --> Open
    Stdin --> Open
    URL --> Remote["remote reader<br/>retry, resume, backoff"]
    Remote --> Open
    Run --> Follow

    Open --> Detect["format detection<br/>and gzip decoding"]
    Detect --> Decode["pipeline.Read"]
    Follow --> Decode
    Decode --> Decoders["CSV / TSV<br/>JSON / NDJSON<br/>XLSX / Parquet"]
    Decoders --> Raw["Table: header + row channel"]

    subgraph Processing["Processing stages, added as requested"]
        Clean["Clean<br/>headers, types, -text documents,<br/>empty rows, dedupe"]
        Join["Left join<br/>right side held in memory"]
        Derive["Derive columns"]
        Filter["Where filters"]
        Quality["Quality rules<br/>parallel"]
        Decontam["Test-set overlap<br/>parallel"]
        Near["Near-duplicates<br/>fixed-size MinHash index"]
        Select["Select / rename columns"]
        Redact["Mask personal data<br/>parallel"]
        Aggregate["Group and aggregate<br/>memory per group"]
        Sort["Sort<br/>buffers rows"]
        Limit["Limit"]
    end
    Raw --> Clean --> Join --> Derive --> Filter --> Quality --> Decontam --> Near --> Select --> Redact
    Redact --> Aggregate --> Sort --> Limit
    Redact -. stages not requested are skipped .-> Limit

    Profile["profile: dataset summary"]
    Windows["watch: split into time windows"]
    WatchReport["Per window: group / aggregate<br/>→ sort → limit → Trend"]
    Convert["convert: read → write"]
    Clean --> Profile
    Select --> Windows --> WatchReport
    Raw --> Convert

    Limit --> Write["pipeline.Write"]
    WatchReport --> Write
    Convert --> Write
    Write --> Dest["stdout, output file, or a job file<br/>table / CSV / TSV / JSON / NDJSON /<br/>Markdown / XLSX / Parquet"]
    Profile --> ProfileOut["text or JSON report"]
    ProfileOut --> Dest
    Dest -. preview and download .-> API

    subgraph Observability["Monitoring"]
        Monitor["Monitor<br/>bytes, rows, untyped values,<br/>buffer notes, errors"]
        Log["stderr progress and report<br/>optional JSONL log"]
    end
    Run -. attaches to context .-> Monitor
    Decode -. counts input .-> Monitor
    Clean -. untyped values, padded and dropped rows .-> Monitor
    Join -. unmatched keys .-> Monitor
    Aggregate -. large group counts .-> Monitor
    Sort -. large buffers .-> Monitor
    Write -. rows out, error .-> Monitor
    Monitor --> Log
    Monitor -. polled for progress, final report .-> API

    Run -. cancellation / first error .-> Raw
    Raw -. shared context and error .-> Clean
    Clean -. shared context and error .-> Join
    Join -. shared context and error .-> Derive
    Derive -. shared context and error .-> Filter
    Filter -. shared context and error .-> Select
    Select -. shared context and error .-> Aggregate
    Aggregate -. shared context and error .-> Sort
    Sort -. shared context and error .-> Limit
```

Each stage passes rows over a channel of 512 and shares the run's cancellation
and first error, so memory per row stays flat however many stages are chained.
Dedupe keeps one 8-byte hash per distinct row, join keeps the right-hand table,
grouping keeps one accumulator per group, and sort keeps every row. XLSX and
Parquet need random access, so a piped or uploaded input is spooled to a
temporary file first.

## Command flow

```mermaid
flowchart TD
    Start([Start]) --> Args{Command?}
    Args -->|help / no command| Help["Print usage"]
    Args -->|version| Version["Print build details"]
    Args -->|ui| Serve["Serve ui.html on localhost<br/>and open the browser"]
    Serve --> Press["Each Run on the page:<br/>opts from the form, a job with its own context"]
    Press --> Observe
    Args -->|profile, clean, query,<br/>convert, watch| Setup["Parse flags and source<br/>set cancellation context"]
    Args -->|other| Unknown["Return unknown-command error"]

    Setup --> Observe{"Monitor wanted?<br/>(-monitor, -log, or the page)"}
    Observe -->|yes| Attach[Attach monitor to context]
    Observe -->|no| Open
    Attach --> Open
    Open["Open source and detect format<br/>or follow source for watch"] --> ErrorOpen{Open error?}
    ErrorOpen -->|yes| Fail["Report error and exit"]
    ErrorOpen -->|no| Output["Choose stdout / file<br/>and output format"]

    Output --> IsProfile{profile?}
    IsProfile -->|yes| ProfileClean["Clean and normalize rows"]
    ProfileClean --> ProfileData["Compute column profile,<br/>quality issues, duplicate count"]
    ProfileData --> ProfileFormat{JSON report?}
    ProfileFormat -->|yes| JSONReport[Write JSON report]
    ProfileFormat -->|no| TextReport[Write text report]

    IsProfile -->|no| IsConvert{convert?}
    IsConvert -->|yes| ConvertDirect["Read rows and write<br/>in requested format"]
    IsConvert -->|no| Shape["Clean → optional left join<br/>→ derive → filter → select"]
    Shape --> IsWatch{watch?}
    IsWatch -->|yes| Windows["Split incoming rows into<br/>time windows"]
    Windows --> PerWindow["For each window:<br/>group / aggregate → sort → limit"]
    PerWindow --> Trend{Grouped watch?}
    Trend -->|yes| AddTrend["Add changes since<br/>previous window"]
    Trend -->|no| WriteWindow[Write window report]
    AddTrend --> WriteWindow
    WriteWindow --> MoreWindows{More input / windows?}
    MoreWindows -->|yes| Windows
    MoreWindows -->|no| WatchDone[Finish watch]

    IsWatch -->|no| ReportStages["Optional group / aggregate<br/>→ optional sort → optional limit"]
    ReportStages --> WriteRows["Write rows in output format"]
    WriteRows --> WriteError{"Write or pipeline<br/>error?"}
    WriteError -->|yes| Fail
    WriteError -->|no| RowCount["Print row count unless quiet"]

    JSONReport --> Finish["Finish: monitor report to stderr,<br/>JSONL log, or back to the page"]
    TextReport --> Finish
    ConvertDirect --> Finish
    WatchDone --> Finish
    RowCount --> Finish
```

For `clean` and `query`, the report stages are only added when requested.
`convert` bypasses cleaning and shaping; `profile` computes a dataset summary;
`watch` follows its source and emits reports until input ends or the run is
cancelled.

## Browser interface

`datacom ui` binds a plain `net/http` server to 127.0.0.1 and serves one
embedded page. The page never talks to anything else, and every API call
carries a token minted at startup, so another tab cannot drive the server.

- **Source.** A dropped or chosen file is streamed into a temporary folder,
  keeping its name so format detection still works; a typed path or URL is
  used as is. The page then asks for the header, cleaned the way the chosen
  options would clean it, so filters, totals and sorting are built from the
  file's real column names and translated into the same flags and expressions
  the command line takes.
- **Jobs.** Run posts the form as one request. The server builds an `opts`,
  points its output at a file in the temporary folder, and calls `run` in a
  goroutine under a cancellable context. The page polls the job: while it
  runs, rows and bytes come from the attached Monitor (and the tail of the
  output file for `watch`); when it finishes, the Monitor's report, a preview
  and a download link come back. Stop cancels the context, which unwinds every
  stage exactly as Ctrl-C does.
- **Preview.** The output is read back through `pipeline.Read`, so an Excel or
  Parquet result previews as faithfully as CSV. Profile and watch results are
  text and are shown as written.
- **Cleanup.** Ctrl-C in the terminal cancels every job, waits for their files
  to close, and removes the temporary folder.

## Many sources, parts and the run record

- **Sources.** Globs over local folders, `s3://`, `gs://` and `hf://` are
  expanded by listing before the run starts. Cloud objects are read through
  the same resumable HTTP reader as URLs, with each request signed (SigV4
  for S3, a bearer token for GCS and the Hub).
- **One output.** Several sources are read in order as one table by
  `Concat`, which opens each under its own context so a `-limit` or an
  error stops the source being read.
- **Parts.** With `-o out/`, every source runs its own pipeline into its own
  part, `-workers` at a time. The parts share one exact-duplicate set, one
  near-duplicate index and one loaded test set, so deduplication is global.
  Each part's parallel stages get a share of the cores rather than all of
  them.
- **Parallel stages.** Type normalization in Clean, quality, test-set
  overlap, near-duplicate signatures and masking run their costly work in
  batches of 64 rows on every core and hand results on in input order, so
  output matches a single-threaded run. A partial batch is flushed after
  20 ms so live inputs are not held back. Profile gives each worker a stride
  of columns and sends every worker the same batches in order.
- **Parallel reading.** CSV and TSV input is cut into pieces of about 64 KB
  at record boundaries by a scanner that follows encoding/csv's quoting
  rules. A worker parses each piece with datacom's own parser, which copies
  a record into one string and slices the cells out of it, and rows leave in
  input order. The parser keeps encoding/csv's lazy-quote rules. That
  package is now only the reference in the tests, where a fuzz target
  compares the two on every input it invents. A short read hands over
  whatever records are complete, so a live feed is not held for a full
  piece. Gzip is decoded a few chunks ahead on a goroutine of its own.
  NDJSON is read the same way. We cut wherever a top-level value ends; to
  find those spots the scanner keeps track of strings and of how many
  brackets are open, nothing else. Each piece is decoded by encoding/json on
  a worker. What about a line with a missing bracket? It would never close,
  and we'd end up buffering the rest of a 100 GB file. So after a megabyte
  with nothing closed, the scanner hands the bytes to the decoder and asks
  if they can still be the start of a value. If not, that piece is sent on
  as it is and the run stops with the decoder's error, same as on one core.
  An Excel sheet goes through the same pieces. One goroutine inflates the
  sheet's XML and cuts it after a `</row>`, and the workers turn each piece
  into rows with a scanner in `xmlscan.go` that stands in for encoding/xml.
  The string table is read before the sheet, on one core, by that scanner
  too. It trusts the XML to be well formed. Three faults still stop the run:
  a sheet that ends inside a tag or a row, UTF-16, and a declaration naming
  any encoding but UTF-8. A mismatched closing tag, which encoding/xml
  refused, is read through. One sheet row can be a few bytes in the file and
  16,384 cells in memory. A worker therefore builds 65,536 cells at most, then
  returns whatever bytes are left over, and those get parsed a few rows at a
  time by the goroutine that sends rows on. Channels are not helped by this:
  each keeps up to 512 rows, and one such row is 262 KB. An OpenDocument sheet
  takes the same road and is cut after a `</table:table-row>`. Every sheet of
  the file sits in one `content.xml`, so the reading goroutine first walks the
  tags up to the sheet that was asked for, alone. The worker that meets that
  sheet's closing tag reports it, and nothing after it is read. A row marked
  as repeated is kept once with its count and copied only as it is sent on, so
  a few bytes that stand for 100,000 rows cost one row at a time. A row is at
  most 16,384 cells wide, the widest sheet LibreOffice makes. A table nested
  inside a sheet stops the run, because its row ends would cut the outer row
  in two.
- **JSON shape.** Input that opens with `{` is one of two things: an object
  per row, or a single document with the rows in an array somewhere inside.
  The format guess reads the first 4 KB token by token to find out, and up
  to 1 MB when the first object is longer than that. Two objects in a row
  mean NDJSON. So does a lone object with no array of objects in it. A file
  named `.json` gets the same check, but `-i json` is taken at its word.
- **Near-duplicate signatures.** Every five-word shingle is hashed once. The
  hash picks one of 121 bins (at a threshold of 0.8) and the bin keeps the
  smallest value it is offered. Short documents leave bins empty, so the
  shingles go round again with a new hash until every bin has a value, and
  a later round never replaces an earlier one. This is fast similarity
  sketching (Dahlgaard, Knudsen and Thorup, 2017). Eleven bins make a band,
  and two documents that agree on a whole band are near-duplicates.
- **Run record.** With `-manifest`, a ledger in the context records each
  source as it is opened: local files are hashed whole by a goroutine of
  their own, streams as they are read. Outputs are hashed through the writer
  after compression. When the run ends, the ledger, the monitor's per-rule
  counters and the options become the manifest.
