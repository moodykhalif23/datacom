#!/usr/bin/env bash
# usage: tools/bench-text.sh [workdir]; point PYTHON at an interpreter that has ftfy and datasketch to time those too
set -euo pipefail
cd "$(dirname "$0")/.."
WORK=$(mkdir -p "${1:-.bench}" && cd "${1:-.bench}" && pwd); REPS=${REPS:-3}
export PATH="$WORK/tools:$PATH"
mkdir -p "$WORK/tools"
go build -o "$WORK/tools/datacom" . && go build -o "$WORK/tools/benchrun" ./tools/benchrun

PARQUET=$WORK/simple.parquet; NDJSON=$WORK/simple.jsonl; RES=$WORK/results-text.tsv
[ -s "$PARQUET" ] || { echo "downloading 157 MB from the Hugging Face Hub..."
  curl -sSL --fail -o "$PARQUET" https://huggingface.co/datasets/wikimedia/wikipedia/resolve/main/20231101.simple/train-00000-of-00001.parquet; }
[ -s "$NDJSON" ] || datacom convert "$PARQUET" -o "$NDJSON" -q
ROWS=$(datacom query "$NDJSON" -no-types -agg count -f csv -q | tail -1)
printf "tool\top\trows\tmedian_s\tbest_s\tcpu_s\trss_mb\texit\tnote\n" > "$RES"
run() { benchrun -n "$REPS" -o "$RES" -tool datacom -op "$1" -rows "$ROWS" -- datacom "${@:2}"; }

echo "date: $(date -u +%Y-%m-%dT%H:%MZ)   cpu: $(nproc) x $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2- | xargs)   $(datacom version | head -1)"
echo "rows: $ROWS   ndjson: $(du -h "$NDJSON" | cut -f1)   parquet: $(du -h "$PARQUET" | cut -f1)"
all="-text text -quality default -near-dupes 0.8 -dedupe -redact all"
run "convert NDJSON to NDJSON"           convert "$NDJSON" -f ndjson -q
run "clean -text text"                   clean "$NDJSON" -text text -f ndjson -q
run "clean -text text -quality default"  clean "$NDJSON" -text text -quality default -f ndjson -q
run "clean -text text -redact all"       clean "$NDJSON" -text text -redact all -f ndjson -q
run "clean -text text -near-dupes 0.8"   clean "$NDJSON" -text text -near-dupes 0.8 -f ndjson -q
run "all four with -dedupe"              clean "$NDJSON" $all -f ndjson -q
run "the same, Parquet in and out"       clean "$PARQUET" $all -o "$WORK/out-text.parquet" -q
run "convert Parquet to NDJSON"          convert "$PARQUET" -f ndjson -q

echo; echo "| command | time | CPU | peak memory |"; echo "|---|---:|---:|---:|"
awk -F'\t' 'NR>1 {printf "| `%s` | %s s | %s s | %s MB |\n", $2, $4, $6, $7}' "$RES"

PYTHON=${PYTHON:-python3}
"$PYTHON" -c "import ftfy, datasketch" 2>/dev/null || { echo; echo "ftfy and datasketch not found for $PYTHON; skipping them"; exit 0; }
echo; "$PYTHON" - "$NDJSON" <<'PY'
import json, re, sys, time

import datasketch, ftfy

docs = [json.loads(line)["text"] for i, line in enumerate(open(sys.argv[1], encoding="utf-8")) if i % 10 == 0]
mb = sum(len(d.encode()) for d in docs) / 1e6
print(f"every tenth article: {len(docs)} documents, {mb:.1f} MB of text, one process")

start = time.process_time()
fixed = [ftfy.fix_text(d) for d in docs]
cpu = time.process_time() - start
print(f"ftfy {ftfy.__version__} fix_text: {cpu:.1f} CPU s, {mb / cpu:.2f} MB per CPU second")

word = re.compile(r"\w+")
start = time.process_time()
lsh = datasketch.MinHashLSH(threshold=0.8, num_perm=128)
for n, d in enumerate(fixed):
    w = word.findall(d.lower())
    m = datasketch.MinHash(num_perm=128)
    m.update_batch([" ".join(w[i:i + 5]).encode() for i in range(max(1, len(w) - 4))])
    if not lsh.query(m):
        lsh.insert(n, m)
cpu = time.process_time() - start
print(f"datasketch {datasketch.__version__} MinHash LSH: {cpu:.1f} CPU s, {mb / cpu:.2f} MB per CPU second")
PY
