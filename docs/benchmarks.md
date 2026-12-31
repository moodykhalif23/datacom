# Benchmarks

How datacom compares with the other command-line tools people reach for when a
CSV is too big or too messy for a spreadsheet. Everything here is reproducible
with `tools/bench.sh`; the numbers below are from one machine and will differ
on yours, but the ratios should hold.

## The tools

| tool | language | what it is | install |
|---|---|---|---|
| datacom | Go, standard library | clean, profile, query and watch messy data, streaming | `go install github.com/moodykhalif23/datacom@latest` |
| [qsv](https://github.com/dathere/qsv) | Rust | 50+ CSV commands, SQL via Polars, very fast | release binary |
| [Miller](https://miller.readthedocs.io/) (`mlr`) | Go | name-indexed record processing with its own DSL | `go install github.com/johnkerl/miller/v6/cmd/mlr@latest` |
| [csvtk](https://bioinf.shenwei.me/csvtk/) | Go | CSV/TSV toolkit from bioinformatics | `go install github.com/shenwei356/csvtk/csvtk@latest` |
| [DuckDB](https://duckdb.org/) | C++ | in-process analytical SQL database with a CSV reader | release binary |
| [csvkit](https://csvkit.readthedocs.io/) | Python | the classic CSV command set | `pipx install csvkit` |
| [xsv](https://github.com/BurntSushi/xsv) | Rust | the original fast CSV toolkit, unmaintained since 2018 | release binary |

## The data

`tools/gendata` writes realistic, deliberately messy transaction data: a UTF-8
byte order mark, headers like `Amount (KES)`, amounts written as `"1,250.00"`,
`KES 3400`, `Ksh 1200` and `(500.00)`, dates as `2024-03-03`, `03/03/2024`,
`3 Mar 2024` and `2024-03-03T09:30:00Z`, null markers `NULL`, `n/a`, `none`
and `-`, whitespace-padded names, mixed-case statuses, duplicate rows, and
notes with commas, quotes and embedded newlines. About 12% of cells are messy
and 2% of rows are duplicates.

Two files take part:

- **messy**: the generator's output as is. Used for the parsing test (count the
  rows) and the cleaning test.
- **clean**: the messy file after `datacom clean -snake`, with status and
  channel lower-cased. Every per-operation test reads this file so all tools
  do the same work on the same typed columns.

## The operations

| op | what it does |
|---|---|
| count-messy | count the rows of the messy file: a parsing test (BOM, quoted newlines, mixed cells) |
| clean-messy | whitespace, null markers, numbers, dates, booleans, empty rows, duplicates, on the messy file |
| profile | per-column type, nulls, distinct values, min, max, mean |
| count | count the rows of the clean file |
| dedupe | drop exact duplicate rows, keeping the first |
| filter | `amount_kes > 5000 and status == paid` |
| group | group by county and channel with count, sum and mean of amount |
| sort | sort by amount descending |
| tojson | convert to newline-delimited JSON |
| freq | count the values of the status column |

The exact command line for every tool and operation is in `tools/bench.sh`.
Each command runs three times with the file in page cache; the table reports
the median wall time and the peak resident memory. datacom runs with
`-no-types` on the clean file, since the columns are already normalized and
the other tools do no normalization either; the cost of leaving normalization
on is reported separately.

Fairness notes, from each tool's documentation:

- qsv's `count` uses the multithreaded Polars reader; `stats` is run with
  `--cardinality --infer-dates` and the stats cache off; `tojsonl` does a
  stats pass first to infer JSON types; `extdedup -s 1-` is the streaming,
  order-preserving dedupe. No `.idx` index files exist during the run.
- DuckDB uses all cores by default and `COPY ... TO '/dev/stdout'` for full
  result sets. `SELECT DISTINCT` does not preserve input order.
- csvkit loads whole files into memory for stats, sort and SQL; it runs once,
  and only on the 1M-row set.
- xsv has no dedupe, filter-by-expression, group-by or JSON output.

## Results

Measured on an 8-core Intel i5-10210U laptop, 31 GB RAM, Linux 6.12, files in page cache.
Median of three runs (csvkit: one run). Peak resident memory in brackets.

### 1M rows (113 MB messy, 111 MB clean)

| operation | datacom | datacom, normalization on | qsv 28.0.0 | Miller 6.22.0 | csvtk 0.39.0 | xsv 0.13.0 | DuckDB 2.0.0 | csvkit 2.2.0 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| count-messy | 0.77 s (21 MB) |  | 0.14 s (412 MB) | 0.60 s (127 MB) | 0.82 s (30 MB) | 0.28 s (8 MB) | 0.21 s (229 MB) | 4 s (796 MB) |
| clean-messy | 1.61 s (80 MB) |  | 9.66 s (264 MB) | 176.88 s (2545 MB) | 18.77 s (369 MB) | n/a | n/a | n/a |
| profile | 1.75 s (133 MB) |  | 2.05 s (530 MB) | 8.39 s (1305 MB) | 1.09 s (253 MB) | 4.98 s (764 MB) | 0.61 s (243 MB) | 311 s (1331 MB) |
| count | 0.93 s (21 MB) | 1.04 s (21 MB) | 0.14 s (410 MB) | 0.74 s (132 MB) | 0.89 s (31 MB) | 0.28 s (8 MB) | 0.23 s (230 MB) | 3 s (782 MB) |
| dedupe | 1.41 s (76 MB) |  | 1.28 s (266 MB) | 5.72 s (2122 MB) | 2.07 s (403 MB) | n/a | 0.92 s (633 MB) | n/a |
| filter | 1.12 s (21 MB) | 1.18 s (21 MB) | 0.28 s (498 MB) | 0.98 s (144 MB) | 2.14 s (31 MB) | n/a | 0.45 s (307 MB) | 296 s (2511 MB) |
| group | 1.24 s (23 MB) | 1.31 s (21 MB) | 0.20 s (372 MB) | 1.06 s (530 MB) | 1.73 s (237 MB) | n/a | 0.31 s (217 MB) | 276 s (2511 MB) |
| sort | 3.23 s (420 MB) |  | 1.70 s (426 MB) | 4.34 s (2248 MB) | 2.83 s (412 MB) | 7.49 s (488 MB) | 0.84 s (866 MB) | 268 s (1282 MB) |
| tojson | 2.06 s (21 MB) |  | 1.37 s (410 MB) | 4.46 s (683 MB) | 6.06 s (31 MB) | n/a | 0.72 s (961 MB) | 15 s (21 MB) |
| freq | 0.83 s (21 MB) |  | 0.31 s (75 MB) | 0.86 s (140 MB) | 0.88 s (32 MB) | 0.75 s (14 MB) | 0.21 s (206 MB) | 240 s (1259 MB) |

### 10M rows gzipped, before and after parallel reading (2026-11-10)

The same 303 MB `big.csv.gz` (10M messy rows, 1.2 GB unpacked), timed with
the build before and after parallel CSV parsing, gzip read-ahead and the
parallel clean and profile stages. The machine was shared, with a load of 5
to 7 on its 8 threads, so these are medians of alternating runs. Decoding the
single gzip stream alone takes about 10 s there, which is now the floor.

| command | before | after |
|---|---:|---:|
| `profile -json` | 19.5 s | 12.3 s |
| `clean -snake -dedupe -f csv` | 20.6 s | 13.3 s |
| `clean -snake -f csv`, peak memory | 22 MB | 35 MB |

### Documents: 241,787 Wikipedia articles (2026-12-16)

The tables above use transaction rows. This one uses documents: the 20231101 Simple English Wikipedia dump from the Hugging Face Hub, 241,787 articles, 157 MB as Parquet and 301 MB as NDJSON with 269 MB of it article text. Same laptop, medians of three runs, old and new builds run in turn. It was on battery that day with a browser open, and both columns are slower for it, so read the ratios, not the last digit. `tools/bench-text.sh` downloads the dump and reruns the `now` column on your machine. It times ftfy and datasketch as well when Python can import them.

| command | v0.2.0 | now | CPU, v0.2.0 | CPU, now |
|---|---:|---:|---:|---:|
| `convert` NDJSON to NDJSON | 4.4 s | 1.6 s | 6.8 s | 9.0 s |
| `clean -text text` | 8.2 s | 3.4 s | 33.9 s | 20.9 s |
| `clean -text text -quality default` | 8.8 s | 4.3 s | 43.1 s | 26.3 s |
| `clean -text text -redact all` | 8.4 s | 4.2 s | 44.6 s | 27.8 s |
| `clean -text text -near-dupes 0.8` | 9.8 s | 4.0 s | 67.3 s | 28.2 s |
| all four with `-dedupe` | 11.5 s | 5.8 s | 78.7 s | 37.9 s |
| the same, Parquet in and Parquet out | 11.7 s | 5.6 s | 76.9 s | 34.6 s |
| `convert` Parquet to NDJSON | 4.7 s | 3.6 s | 9.1 s | 6.1 s |
| `convert` 1M CSV rows to NDJSON | 2.5 s | 0.94 s | 4.8 s | 3.2 s |

ftfy and datasketch are what a Python script would call for the `-text` and `-near-dupes` rows. Both were timed the same day in one process on every tenth article (27 MB of text), with no file reading or writing counted. ftfy 6.3.1 `fix_text` repaired 1.3 MB of text per CPU second. datasketch 2.0.0, with 128 permutations over five-word shingles and an LSH index at 0.8, also managed 1.3 MB. datacom's `-text` run above works out at 13 MB per CPU second with reading and writing NDJSON included, and `-text -near-dupes` at 9.6 MB. The jobs are close but not the same: ftfy knows more kinds of garbled text, and `-text` also strips HTML and control characters.

Near-duplicate removal used to be most of the CPU, because each five-word shingle was hashed 121 times: it added 33 CPU seconds to the `-text` run. A signature now takes one hash per shingle and the stage adds 7. Pairs close to the threshold fall differently for it. Of the 241,787 articles, 2,160 that v0.2.0 dropped are kept and 2,000 it kept are dropped. We checked both groups against the exact Jaccard similarity to the closest earlier article: 950 of the 2,000 are at 0.8 or above, and 907 of the 2,160 were.

### CSV reader (2026-12-16)

CSV and TSV are no longer parsed by Go's encoding/csv. This is the million-row messy file again, old and new builds run in turn with a pause between runs, medians of five to seven. The laptop was cool for these.

| command | before | now | CPU, before | CPU, now |
|---|---:|---:|---:|---:|
| `query -agg count` | 0.59 s | 0.51 s | 3.98 s | 3.21 s |
| `clean -snake -f csv` | 0.80 s | 0.76 s | 4.27 s | 3.58 s |
| `convert -f ndjson` | 0.61 s | 0.56 s | 2.07 s | 1.54 s |
| `profile` | 0.84 s | 0.76 s | 5.86 s | 5.02 s |

Peak memory went from 36 MB to 41 MB. Later that day the laptop was warm and the same `clean` read 1.5 s before and 1.2 s after, so none of this lines up with the November table above. On one core the builds are level, 2.65 s and 2.70 s for `clean`. The WebAssembly build under node is level too, 2.6 s and 2.5 s on the first 200,000 rows.

Why does a lighter parser move the wall time so little? In the `clean` run parsing was about a quarter of the CPU. Fixing values took 30 percent, the garbage collector 19, and passing rows from one stage to the next, one at a time, 21.

### Spreadsheets (2026-12-16)

The first 200,000 rows of the messy file, saved by datacom as `.xlsx` (9.7 MB) and `.ods` (14 MB), and all million rows as one `.xlsx` (49 MB). pandas is what a Python script would load them with. Old and new builds ran in turn and the table has the median of three; the old build's million-row runs and both pandas rows were run once. The laptop was warm by then. That morning the old build had read the 200,000 rows in 5.4 s and pandas in 35.1 s, so compare along a row and leave the last digit alone.

| what | before | now | peak memory, now |
|---|---:|---:|---:|
| `clean -snake` on the `.xlsx`, 200,000 rows | 9.3 s | 0.88 s | 26 MB |
| `convert` it to CSV | 9.3 s | 0.53 s | 25 MB |
| `convert` the same rows from a file with a shared-string table | 9.0 s | 0.82 s | 48 MB |
| `convert` the million-row `.xlsx` | 40.0 s | 2.6 s | 23 MB |
| `clean -snake` on it | 43.0 s | 3.3 s | 27 MB |
| `profile` on it | | 3.3 s | 115 MB |
| pandas 3.1.2 `read_excel` then `to_csv`, with openpyxl 3.1.5, 200,000 rows | | 55.1 s | 376 MB |
| the same on the shared-string file | | 27.0 s | 332 MB |
| `clean -snake` on the `.ods` | 12.0 s | 11.7 s | 21 MB |

Before this change encoding/xml decoded a sheet on one core, and Excel was datacom's slowest input by a long way. Now the sheet's XML is cut after each row end and every core parses pieces of it with a scanner written for the job. That scanner alone is most of the gain: held to one core it reads the 200,000 rows in 1.4 s where encoding/xml took 8.6 s, and the WebAssembly build under node reads them in 6.3 s where it took 36 s. Unzipping stays on one core. In a profile of the million-row sheet it was busy for 1.7 of the 2.4 s.

datacom writes strings inline, so the shared-string file came from xlsxwriter. The old reader built a struct for every entry of that table, and the new one keeps a plain list of strings: 114 MB then, 48 MB now. OpenDocument sheets went through encoding/xml for two more days, and the next section has them. Writing the million-row `.xlsx` from CSV took 7.3 s that morning and has not changed.

Eleven workbooks written by datacom, openpyxl, xlsxwriter and LibreOffice, the million-row one among them, convert to the same bytes with the old reader and the new. One cell differs, and it should: openpyxl stored a rich-text cell inline as three runs, and the old reader kept only the last. openpyxl in read-only mode, counting rows and nothing else, took 31.5 s on the 200,000 rows that morning. Excel itself was not tried on any of this.

The pandas row could not be measured at first. pandas and openpyxl refused every `.xlsx` datacom had written, v0.2.0 included, over an empty `<fill/>` in the stylesheet. LibreOffice opened those files, and Excel itself was not tried. With that fixed, pandas reads datacom's `.xlsx` and `.ods`, and datacom reads what pandas writes through openpyxl, xlsxwriter and odfpy.

### OpenDocument (2026-12-18)

The same 200,000 rows as an `.ods`, written once by datacom (14 MB, with 217 MB of XML inside) and saved once by LibreOffice 26.8 from the CSV (15 MB, 281 MB inside). The million-row file is datacom's, 70 MB. Old and new builds ran in turn on a laptop that was busy that afternoon: the old build's nine runs on LibreOffice's file went from 13.6 s to 31.8 s. So the first, second, fourth and fifth rows have the fastest run of each build, out of six or nine. The million-row rows have the old build's only run and the middle one of the new build's three, and the rest were run once.

| what | before | now | peak memory, now |
|---|---:|---:|---:|
| `clean -snake` on datacom's file, 200,000 rows | 10.7 s | 0.66 s | 26 MB |
| `convert` it to CSV | 10.6 s | 0.54 s | 26 MB |
| `convert` it on one core | 9.9 s | 1.7 s | 18 MB |
| `clean -snake` on LibreOffice's file | 13.7 s | 0.87 s | 27 MB |
| `convert` it to CSV | 13.6 s | 0.60 s | 27 MB |
| `profile` on it | 13.3 s | 1.02 s | 72 MB |
| `convert` the million-row `.ods` | 53.1 s | 4.4 s | 28 MB |
| `clean -snake` on it | 65.4 s | 4.3 s | 27 MB |
| pandas 3.1.2 `read_excel` then `to_csv`, with odfpy 1.4.1, 20,000 rows | | 12.8 s | 600 MB |
| datacom `convert` on those 20,000 rows | | 0.06 s | 26 MB |
| the WebAssembly build under node, 200,000 rows | | 6.9 s | 138 MB |

The reader is the Excel one with different tag names, and the splitter now finds a row end under any namespace prefix, which an `.ods` always has. The million rows are 1.08 GB of XML. Inflating that much on one core took 1.1 s, and 1.4 s with the cutting into pieces. The convert as a whole used 22 s of CPU time in its 4.4 s. pandas got only 20,000 rows, because odfpy builds the whole document in memory and held 600 MB for those.

| 20,000 rows, each 16,384 cells wide | v0.2.0 | a whole piece at once | now |
|---|---:|---:|---:|
| a 12 KB `.ods`, one value repeated across each row | 0.8 s, 22 MB | 9.1 s, 2.5 GB | 9.5 s, about 470 MB |
| a 104 KB `.xlsx`, one value in column XFD of each row | 6.6 s, about 540 MB | 6.2 s, 4.1 GB | 6.4 s, about 470 MB |

Rows like these are a few bytes in the file and 262 KB of cell headers in memory, and the first version of this reader parsed a whole piece of them at once. A worker now stops at 65,536 cells and hands on the rest of its piece, which is parsed a few rows at a time as rows are sent. v0.2.0 is quick on the `.ods` because it dropped all but the first 1,024 cells of a row. What is left is rows waiting in channels. Each channel holds up to 512, and a test build with 16-row channels peaked near 112 MB on both files.

Twelve files convert to the same bytes with the old reader and the new one. They are the three in the table, the `testdata` fixture and eight smaller ones from datacom, LibreOffice, pandas and by hand. All but the million-row one were also read on one core and from stdin. Four more files differ, each as the changelog says it should: one with comments, one 2,000 columns wide, one with a thirteen-digit space count and one with a table inside a cell.

One hand-made file claims 500 million rows in 16 KB. It stops at `-limit 10` in 0.01 s holding 12 MB, and its first three million rows stream out in 1.6 s at 21 MB. Of 65 mistakes planted in the new code the tests catch 59, and the six they miss change no row. Files saved by Excel or exported from Google Sheets were not tried.

### v0.3.1, plugged in (2026-12-31)

The README quotes this table. It is the released v0.3.1 binary on the same laptop, on mains power, with a pause before each run to let the processor cool to about 60 °C. Times and CPU are the middle of three runs and memory is the largest.

| command | time | CPU | peak memory |
|---|---:|---:|---:|
| `clean -text text`, 241,787 articles | 1.7 s | 11.4 s | 103 MB |
| `clean -text text -quality default` | 2.0 s | 14.2 s | 135 MB |
| `clean -text text -near-dupes 0.8` | 2.2 s | 16.2 s | 456 MB |
| all three, `-dedupe` and `-redact all` | 2.8 s | 21.0 s | 470 MB |
| `clean -snake`, the million-row CSV | 0.76 s | 3.5 s | 46 MB |
| `clean -snake`, the million rows as `.xlsx` | 1.7 s | 11.1 s | 27 MB |
| `clean -snake`, 200,000 rows as `.xlsx` | 0.38 s | 2.3 s | 27 MB |

Heat matters on this laptop. Run back to back, with the processor at about 90 °C, the four article rows took 2.0, 2.8, 3.1 and 4.1 s. ftfy and datasketch were timed in that same warm session and managed 2.0 MB of text per CPU second each. datacom's CPU time there works out at 19 MB for `-text` and 11 MB with near-duplicates, so those are the figures to compare.

pandas loaded the 200,000-row `.xlsx` in 26.1, 27.1 and 28.1 s, and in about 29 s in the warm session. This is `read_excel` alone, where the 55.1 s above also wrote a CSV. On battery the same load took 42 to 50 s.

### 10M rows (1.2 GB messy, 1.2 GB clean), earlier build, datacom only

| operation | datacom | datacom, normalization on |
|---|---:|---:|
| count-messy | 13.8 s (20 MB) |  |
| clean-messy | 16.7 s (643 MB) |  |
| profile | 15.8 s (149 MB) |  |
| count | 9.7 s (20 MB) | 12.8 s (20 MB) |
| dedupe | 13.1 s (650 MB) |  |
| filter | 11.2 s (21 MB) | 12.8 s (21 MB) |
| group | 12.3 s (22 MB) | 13.7 s (22 MB) |
| sort | 37.8 s (3922 MB) |  |
| tojson | 23.9 s (20 MB) |  |
| freq | 12.1 s (20 MB) |  |

Reading the tables:

- datacom's memory is flat at about 20 MB for everything that streams (about
  35 MB since reading went parallel). `-dedupe`
  holds one 8-byte hash per distinct row, `profile` holds its sketches and top
  values, and `-sort` holds every row.
- Type normalization on an already-clean file costs 5 to 10 percent on top of
  parsing; `clean` on the messy file, which is the real job, runs at 70 MB/s.
- DuckDB is 1.5 to 4 times faster on wall time by using every core; on CPU time
  the gap is 1.4 to 2.9 times. It holds 206 to 961 MB where datacom holds 20,
  and it has no cleaning step, so the messy file first needs a SQL script.
- xsv parses fastest of the single-threaded tools, 404 MB/s against datacom's
  147, but its `stats --everything` takes 5.0 s and 764 MB where `profile` takes
  1.8 s and 133 MB, and its sort is 2.3 times slower. It has no dedupe, filter,
  group-by or JSON output.
- qsv is 1.1 to 7 times faster on 8 of the 9 per-operation tests, holding 75 to
  530 MB. datacom is faster on profile (1.8 s against 2.0 s). Its eight-command
  clean pipeline takes 9.7 s against `clean`'s 1.6 s, re-parsing the file at
  every step, and still loses the sign of `(500.00)`; the table below has the
  details.
- Miller is level with datacom on filter, group, freq; 1.3 to 5 times slower on
  profile, dedupe, sort, tojson; faster on count-messy, count. It holds 127 to
  2248 MB. Its one-program clean takes 177 s against `clean`'s 1.6 s, most of it
  in strptime tried up to three times per row.
- csvtk is level with datacom on count-messy, count, sort, freq; 1.4 to 3 times
  slower on dedupe, filter, group, tojson; faster on profile. It holds 30 to 412
  MB. Its nine-process clean pipeline takes 18.8 s against `clean`'s 1.6 s; its
  profile row covers numeric stats for two columns only, the nearest it offers.
- csvkit's streaming commands (count, the `-I` form of `csvjson`) are several
  times slower than datacom; everything that loads the file into memory is 70 to
  270 times slower and needs 1.3 to 2.5 GB. Measured once, with an earlier build
  of datacom on the same machine.
- Parsing throughput is datacom's weak point: 147 MB/s in this table, which
  was measured with Go's CSV reader. The reader that replaced it is timed in
  "CSV reader" above.


## What "clean" means to each tool

datacom's `clean` is one command. This is what it takes to get the same result
elsewhere, from each tool's documentation:

| change | datacom | qsv | Miller | csvtk | DuckDB | csvkit |
|---|---|---|---|---|---|---|
| strip BOM, normalize headers | `-snake` | `input --trim-headers` + `rename` | `rename -r` | `rename` | SQL aliases | no |
| trim and collapse whitespace | yes | `apply operations trim,squeeze` | `clean-whitespace` | two `replace` passes | `regexp_replace` | no |
| null markers to empty | yes | `replace` with a regex | `put` DSL | `replace` | `nullstr=[...]` | partial, via type inference |
| `"1,250.00"`, `KES 3400` to numbers | yes | `apply operations currencytonum` | `put` DSL with `gsub` | `replace` regex per column, stays text | `regexp_replace` + `try_cast` | no |
| `(500.00)` to -500 | yes | no, sign is lost | `put` DSL | `replace` regex | `CASE WHEN ... LIKE '(%)'` | no |
| mixed date formats to ISO | yes | `datefmt --prefer-dmy` | `put` DSL with `strptime` | `fmtdate` | `try_strptime` with a list | one format only |
| booleans to true/false | yes | no | `put` DSL | `replace` regex | `CASE` | no |
| drop all-empty rows | yes | `luau filter` script | `skip-trivial-records` | `-E` flag | `WHERE coalesce(...)` | no |
| drop duplicate rows | `-dedupe` | `extdedup -s 1-` | `uniq -a` | `uniq -F -f '*'` | `SELECT DISTINCT` | no |
| report what was changed and what was left | `-monitor`, `-log` | no | no | no | no | no |

csvkit's `csvclean` repairs structure only (row lengths, empty columns); it does
not touch cell values. Miller can do everything in one process with its DSL,
which is a small program per dataset. csvtk needs a pipeline of nine processes
that re-parse the CSV at every step. qsv gets closest with built-in commands,
in a pipeline of eight, and still loses the sign of accounting negatives.

## Reproducing

```sh
tools/bench.sh                      # 1M rows into ./.bench, every tool found on PATH
tools/bench.sh .bench 10000000      # 10M rows (csvkit is skipped above 1M)
TOOLS="datacom qsv" tools/bench.sh  # a subset
REPS=5 tools/bench.sh               # more repetitions
tools/bench-text.sh                 # the documents table; downloads 157 MB from the Hugging Face Hub
```

Put the other tools' binaries on PATH or in `.bench/tools/`. The Go tools come
from `go install`; the release binaries can be dropped straight into `.bench/tools/`:

```sh
mkdir -p .bench/tools && cd .bench/tools
curl -sSLO https://github.com/dathere/qsv/releases/download/28.0.0/qsv-28.0.0-x86_64-unknown-linux-gnu.zip && unzip -o qsv-*.zip qsv && rm qsv-*.zip
curl -sSL https://github.com/duckdb/duckdb/releases/download/v2.0.0/duckdb-cli-linux-amd64.tar.gz | tar -xz duckdb
curl -sSL https://github.com/BurntSushi/xsv/releases/download/0.13.0/xsv-0.13.0-x86_64-unknown-linux-musl.tar.gz | tar -xz xsv
go install github.com/johnkerl/miller/v6/cmd/mlr@latest && go install github.com/shenwei356/csvtk/csvtk@latest
```

Not on Linux x86_64? Pick the matching archive from each project's releases
page instead.

Results append to `.bench/results.tsv` with one line per tool and operation:
median and best wall time, CPU time, peak RSS, exit code and the first line of
stderr on failure.
