# Launch notes

v0.3.1 is the version to post. It has been on PyPI, GitHub, Hugging Face and
Kaggle since 31 December 2026. datacom has two kinds of user, and each gets
posts of its own: people who build training sets for language models, and
people who clean CSV and Excel exports.

Numbers in brackets were measured on 16 December. Swap in whatever
`docs/benchmarks.md` says on the day.

Before posting, in this order:

1. Run `tools/bench-text.sh` with the laptop plugged in and the browser
   closed. The documents table in `docs/benchmarks.md` and the table at the
   top of the README were both taken on battery. Paste the new numbers over
   them.
2. Run `tools/bench.sh` with qsv, DuckDB, Miller and csvtk installed and paste
   the tables into `docs/benchmarks.md`. Their numbers there date from
   November, and none of the four is on this laptop any more. The download
   lines are at the foot of that page.
3. Make the video, the README and these posts give the same numbers. The
   video has 241,787 articles in about 3 s, and 200,000 Excel rows in 0.5 s
   where pandas needs 27 s to load them. The README still says 5.8 s, 0.9 s
   and 55 s. That 55 s was a single run on a warm laptop and included writing
   a CSV; three runs on 31 December loaded the same rows in 26 to 28 s, so
   use the lower figure.
4. Write the Hacker News post yourself. Its guidelines now say not to post
   generated or AI-edited text, so treat the Show HN draft below as a list of
   facts and leave its sentences here.
5. Change the repository's About line to the README's first sentence and set
   the topics: `data-cleaning`, `csv`, `excel`, `parquet`, `llm`,
   `training-data`, `deduplication`, `pii`, `python`, `golang`. Both were
   empty on 31 December, and the trending page lists a repository by its
   About line.
6. Enable Discussions, and put `good first issue` on three real issues.
7. Record the demo again if the output changed: `vhs docs/demo.tape`, then
   commit `docs/demo.gif`.
8. Upload the video, as described in the next section, and put its links in
   the posts.
9. Read the rules of each subreddit on the day. Some allow your own projects
   only on certain days or in certain threads.
10. Post everything inside one hour. Trending counts the stars a repository
    gained that day, so posts a week apart do not add up.

Hacker News gets one Show HN, so pick one. The training-text one is below.
The export text under r/dataengineering is the other, and it works as the
Show HN if you would rather lead with CSV and Excel.

## Video

The files are kept outside this repository, because an MP4 in git stays in
every clone for good.

| file | shape | length | goes to |
|---|---|---:|---|
| `datacom-short.mp4` | 1080x1920 | 1:08 | TikTok and YouTube Shorts |
| `datacom-walkthrough.mp4` | 1920x1080 | 5:11 | YouTube, with `thumbnail.png` |
| `datacom-github.mp4` | 1920x1080 | 5:11 | the README; under GitHub's 10 MB limit |
| `datacom-vertical.mp4` | 1080x1920 | 5:11 | TikTok, once the short one has found viewers |

**YouTube.** In YouTube Studio, choose Create, then Upload videos.

- Title: `Clean messy CSV and Excel files in one command (datacom walkthrough)`
- Description:

  > datacom cleans messy data files in one command, from the terminal, from
  > Python or in your browser. Free and open source.
  >
  > Install: pip install datacom  
  > Code: https://github.com/moodykhalif23/datacom  
  > Try it in your browser: https://huggingface.co/spaces/CastroFid2/datacom  
  > Notebook: https://www.kaggle.com/code/blankocp/clean-messy-data-with-datacom  
  > Website: https://datacom-site.vercel.app
  >
  > 0:00 What datacom is  
  > 0:10 The problem  
  > 0:21 What it does  
  > 0:44 How it works  
  > 1:05 How fast  
  > 1:22 Install  
  > 1:39 In the terminal  
  > 2:08 Before and after  
  > 2:24 In the terminal  
  > 3:03 Text for AI training  
  > 3:35 As a Python library  
  > 4:12 In your browser  
  > 4:45 Where to find it

- Upload `thumbnail.png`. A custom thumbnail needs a verified account.
- Then upload `datacom-short.mp4` as well. YouTube files a vertical video of
  up to three minutes as a Short by itself. Set the walkthrough as its related
  video, so people who liked the minute can find the five.

**TikTok.** Upload from a computer at tiktok.com. The buttons and the caption
sit on top of the picture, and the slides leave room for a caption of one line.

- Caption: `One command for a messy spreadsheet #python #excel #dataanalysis`
- Turn on the AI-generated content label. TikTok asks for it on realistic
  audio, and the narrator is a computer voice.
- Links in a caption cannot be tapped. Put the GitHub address in the profile.

**GitHub.** Open `README.md` on github.com, press the pencil and drag
`datacom-github.mp4` in under the first paragraph. GitHub uploads it and
leaves a link on a line of its own, which shows as a player once committed.

**Getting it seen.** Nobody can promise that a video spreads. These help:

- Lead with the short one. TikTok says that watching to the end is one of its
  stronger signals, and far more people finish one minute than five.
- Give each clip one claim. After the first, cut one on speed, one on the
  before and after, and one on masking personal data. Post them a few days
  apart and make more of whichever holds people longest.
- The short video ends by asking which files datacom gets wrong. Answer every
  file people send with a clip of datacom cleaning it, and fix what it cannot
  do. Ask for made-up or public files, never private ones.
- Look at where viewers leave. If most go in the first three seconds, change
  the opening and keep the rest.
- Never ask for upvotes or stars on Hacker News or Reddit. Hacker News bans it.

## Training text

### Show HN

Facts to write from, in your own words (step 4).

Title (80 characters max):

> Show HN: Datacom – clean a text corpus for LLM training with one binary

Text:

> Datacom does the mechanical part of getting text ready for training. It
> repairs garbled characters and strips HTML, applies the Gopher quality
> rules, drops documents that share a 13-word run with your eval sets,
> removes exact and near duplicates, and masks emails, phone numbers, ID
> numbers and card numbers. Each rule reports how many rows it dropped, and a
> manifest keeps the SHA-256 of everything that went in and came out.
>
> I wrote it for messy CSV and Excel exports first, and it still cleans
> those. The streaming engine under that turned out to suit corpora.
> [241,787] Wikipedia articles, [301] MB of JSONL, go through text repair,
> quality rules, near-duplicate removal, exact dedupe and masking in [5.8] s
> on an 8-thread laptop. Memory peaks at [470] MB, and 256 MB of that is the
> near-duplicate index, which never grows. Per CPU second it cleans [13] MB
> of text where ftfy managed [1.3], and [9.6] MB with MinHash
> near-duplicates on where datasketch managed [1.3]. Those jobs are close
> but not identical, and the benchmark page says where they differ.
>
> From Python it is `pip install datacom`, then `datacom.clean(src, dst,
> text="body", near_dupes=0.8)` or `for row in datacom.rows(...)`. The wheel
> carries the binary, so nothing compiles. Sources can be local globs, S3,
> GCS or `hf://datasets/...`.
>
> What it does not do: language identification, classifier or perplexity
> filters, embedding dedup, anything on a GPU. Chinese, Japanese and Thai are
> not split into words, so the word rules and near-duplicates do little for
> them. It is slower than qsv and DuckDB at parsing raw CSV. I have not timed
> it against datatrove, data-juicer or dolma yet. MIT licensed. Tell me which
> corpus of yours it gets wrong.

### r/LocalLLaMA

Title:

> I made a one-binary cleaner for fine-tuning data: garbled text, near-dupes, eval overlap and PII in one pass

Body:

> datacom runs the usual cleaning steps for fine-tuning data as one
> streaming command, so the file can be bigger than your RAM.
>
> `datacom clean data.jsonl -text text -quality default -near-dupes 0.8
> -decontam evals.jsonl -redact all -o clean.jsonl -manifest run.json`
>
> That fixes mojibake and leftover HTML, drops junk documents by the Gopher
> rules, drops near-duplicates, drops anything that shares a 13-word run
> with your eval file, and masks emails, phone numbers, IDs and card
> numbers. The manifest tells you how many rows each step removed.
>
> No GPU and no Python dependencies. `pip install datacom` gets you the
> binary and a small API, and `for row in datacom.rows(...)` streams cleaned
> rows into whatever you already have. [241,787] Wikipedia articles take
> [5.8] s on an 8-thread laptop with text repair, quality rules,
> near-duplicates and masking on.
>
> It will not pick languages, score toxicity or dedupe by embeddings. What
> is in your cleaning script that this is missing?

### r/MachineLearning

Title:

> [P] datacom: text repair, Gopher quality filters, MinHash near-dedup and eval decontamination in one streaming binary

Body: the Show HN text, then this on the near-duplicate stage, because this
audience will ask:

> Near-duplicates are found with MinHash over five-word shingles and LSH
> bands picked for the threshold, [11] bands of [11] at 0.8. Signatures come
> from fast similarity sketching (Dahlgaard, Knudsen and Thorup, 2017), so a
> document costs one hash per shingle and not one per shingle per slot. The
> index is a fixed block of memory. When it fills, old entries are
> overwritten and the report says how many.
>
> I checked it against exact Jaccard. On synthetic pairs the share caught at
> each similarity follows the LSH curve: about [4]% at 0.6, [63]% at 0.8 and
> [98]% at 0.9. On the Wikipedia dump I compared it with the older scheme
> that hashed every shingle [121] times. The two disagree on about [4,000]
> of [241,787] articles, nearly all of them within 0.1 of the threshold.

### Hugging Face

The Space runs the same engine in the browser through WebAssembly, on one
core. Say so on its card, so nobody times it there. First lines for the card:

> Clean a data file or a text dataset in your browser: fix a messy CSV or
> Excel export, repair garbled text, drop low-quality and near-duplicate
> documents, mask personal data. Nothing is uploaded. For real corpora use
> `pip install datacom`, which runs on every core and reads
> `hf://datasets/...` directly.

Forum, under Show and Tell:

> **datacom: clean a Hub dataset in one call**
>
> `datacom.clean("hf://datasets/owner/name/data/*.parquet", "clean.parquet",
> text="text", quality="default", near_dupes=0.8, redact="all")`
>
> It reads from the Hub, streams, and returns a manifest with the count of
> rows each rule dropped. `datacom.clean_dataset(ds, ...)` does the same to
> a `Dataset` you have already loaded, and `datacom.rows(...)` works as the
> generator for an `IterableDataset`. A Parquet file is downloaded whole
> before the first row comes out. Nested columns come back as JSON text.

### Kaggle

Publish the notebook, then post it under Discussions. It cleans an invoice
export first and a small corpus second, so one post serves both audiences.

## CSV and Excel exports

### r/dataengineering

Title:

> I built a one-command cleaner for the exports nobody else wants to touch (CSV, Excel, Parquet; streaming; reports every change)

Body, with the cleaning comparison table from `docs/benchmarks.md` pasted
under it. That table is the argument for this audience.

> I kept getting the same exports from banks, SACCOs and county offices: a
> BOM at the top, "1,250.00" next to "KES 3400" next to "(500)", three date
> formats in one column, NULL and n/a and "-" for missing, phone numbers in
> four shapes, and duplicates. Every tool I tried either needed a script per
> file (Miller, DuckDB) or could not do it at all (csvkit, xsv).
>
> Datacom is one static binary that does it in one command and tells you
> what it changed and what it could not: `datacom clean export.csv -snake
> -dedupe -fold-case -phone 254 -monitor`. Column types are decided by
> majority of the first thousand rows; strays are kept as written and listed
> in the report, never silently coerced. It streams, so a file larger than
> memory is fine: a million messy rows clean in [1.2] s holding
> [42] MB. It reads CSV, TSV, JSON, NDJSON, Excel, OpenDocument and
> Parquet from files, stdin or URLs, and `pip install datacom` gives the
> same commands to Python.
>
> There is also `profile` for a one-page summary of any file, `query` for
> filter/derive/join/group/sort, and `watch` for a growing log. The benchmark
> doc compares it honestly with qsv, Miller, csvtk, DuckDB and csvkit: it is
> slower than qsv and DuckDB at raw parsing and far ahead on what one command
> can do. Excel sheets are read on every core too: a sheet of a million
> rows cleans in [3.3] s. MIT licensed. I would like to hear which messy
> export of yours it fails on.

### Lobsters

Tags: `go`, `show`, `practices`. Title as the r/dataengineering one, cut to
its first clause. One paragraph: what it does, the link to the benchmark
doc, the sentence about strays being reported rather than coerced.

## Go

### r/golang

Title:

> datacom: a streaming data cleaner that reads CSV and NDJSON on every core and still uses encoding/csv and encoding/json

Body:

> Every stage is a goroutine and a channel sharing one context, so an error,
> Ctrl-C, a closed pipe or `-limit` stops the whole chain. To read on all
> cores, a small scanner cuts the input where records end, workers parse
> each piece with the standard library, and rows leave in input order.
> Output is byte for byte what one core writes. Fuzz tests hold the parallel
> readers to that. The near-duplicate index is a slice of `atomic.Uint64`
> that parts share with compare-and-swap. Three dependencies: parquet-go,
> klauspost/compress and x/text.

## Newsletters

- Golang Weekly: submit the repo link with the r/golang title.
- Data Engineering Weekly: submit `docs/benchmarks.md` with the
  r/dataengineering title.
- awesome-go: open a pull request under "Command Line" with the README's
  first sentence.

## Answering the predictable comments

On training text:

- "Why not datatrove, data-juicer or dolma?" They are frameworks with more
  filters and cluster runners, and I have not timed datacom against them.
  It is one binary for the mechanical passes, and it runs on a laptop.
- "Why not ftfy and datasketch?" They work. ftfy knows more kinds of garbled
  text. Each uses one core, and per CPU second datacom was [10] and [7]
  times faster on the same articles, with file reading and writing counted
  on its side only.
- "MinHash drops things that are not duplicates." At 0.8 it catches about
  [63]% of pairs that are exactly 0.8 alike, [4]% at 0.6 and next to
  nothing below 0.5. Raise the threshold if that is too loose. The manifest
  has the count.
- "Is the Python package just a subprocess?" Yes. Rows come back over a
  pipe as NDJSON, and [159,268] cleaned articles came through
  `datacom.rows` in [3.0] s. There is no extension to compile.
- "PII by regex?" Emails, phone numbers, card numbers by Luhn check and
  issuer prefix, and ID numbers in five national formats, each with its
  check digit. It does not find names or addresses.
- "Does it work for other languages?" The quality rules do not use the
  English stop-word list unless you ask. Words are runs of letters and
  digits, so languages written without spaces are not handled.

On exports:

- "Why not qsv?" It is faster at parsing and has far more commands. It needs
  eight of them in a pipeline to clean this kind of file and loses the sign of
  `(500.00)`. Datacom is one command and a report.
- "Why not DuckDB?" Same answer with SQL instead of a pipeline, and DuckDB is
  the better tool once the data is clean.
- "Your CSV parsing is slow." Slower than qsv, yes; the benchmark doc gives
  the numbers: [0.14] s for qsv to count a million rows, [0.77] s for datacom.
  The reader is hand-written now and runs on every core, which took 14
  percent off that count. Rows still pass from stage to stage one at a time,
  and that is the next work.
- "Why not pandas for Excel?" For a small sheet either is fine. pandas with
  openpyxl took [55] s and [376] MB to load a 200,000-row sheet that datacom
  cleaned in [0.9] s and [26] MB. datacom reads cell values one sheet at a
  time and keeps no formatting.
- "Only Kenyan phone numbers?" `-phone` takes any country calling code; the
  default leaves national numbers national because the country is not in
  the data.
