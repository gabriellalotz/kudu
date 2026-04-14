#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Prepares the ClickBench hits dataset so every loader and every run reads
# exactly the same input. The dataset is CC BY-NC-SA licensed, so it's
# downloaded here and never committed.
#
# Each step is verified before it's marked as done, so rerunning the script
# only does the work that's missing, and files that already exist are
# checked and reused instead of being created again.

set -euo pipefail

HITS_URL="https://datasets.clickhouse.com/hits_compatible/hits.tsv.gz"
# ClickBench doesn't publish a checksum, so this one was recorded from our
# own download (2026-12-18). If the upstream file ever changes, the run
# stops here instead of silently benchmarking different data.
HITS_GZ_SIZE=16298506510
HITS_GZ_SHA256="bd500f777ef0eb55dc9d4f0eb245870351cc44a44d72a56395048d5c15f09fe2"
HITS_ROWS=99997497

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DATA_DIR="$SCRIPT_DIR/../data"
SAMPLES="100000 10000000"
CHUNKS=0

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]

Downloads hits.tsv.gz, verifies it, unzips it, and creates samples and
(optionally) chunks for parallel loaders.

Options:
  --data-dir DIR    where to put the data (default: examples/ingest/data)
  --samples "N..."  sample sizes in rows (default: "$SAMPLES")
  --chunks N        also split the full file into N chunks (default: none)
  -h, --help        show this help

Needs about 100 GB of free disk for the download, the unzipped file and the
default samples. Chunks need another ~75 GB.
EOF
}

log() { echo "[prepare_dataset] $*"; }
die() { echo "[prepare_dataset] ERROR: $*" >&2; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --data-dir) DATA_DIR="$2"; shift 2 ;;
    --samples) SAMPLES="$2"; shift 2 ;;
    --chunks) CHUNKS="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) usage >&2; exit 1 ;;
  esac
done

[[ "$CHUNKS" =~ ^[0-9]+$ ]] || die "--chunks must be a number: $CHUNKS"
for n in $SAMPLES; do
  [[ "$n" =~ ^[1-9][0-9]*$ ]] || die "sample sizes must be positive numbers: $n"
  [ "$n" -lt "$HITS_ROWS" ] || die "sample size $n isn't smaller than the full file"
done

mkdir -p "$DATA_DIR"
DATA_DIR="$(cd "$DATA_DIR" && pwd)"
DONE_DIR="$DATA_DIR/.prepared"
mkdir -p "$DONE_DIR"

GZ="$DATA_DIR/hits.tsv.gz"
TSV="$DATA_DIR/hits.tsv"

is_done() { [ -f "$DONE_DIR/$1" ]; }
mark_done() { date -u '+%FT%TZ' > "$DONE_DIR/$1"; }

need_space() {
  local bytes=$1 what=$2 avail
  avail=$(df --output=avail -B1 "$DATA_DIR" | tail -1)
  [ "$avail" -ge "$bytes" ] ||
    die "not enough disk for $what: need $((bytes / 1024**3)) GB, have $((avail / 1024**3)) GB"
}

sample_name() {
  local n=$1
  if [ $((n % 1000000)) -eq 0 ]; then
    echo "hits_$((n / 1000000))m.tsv"
  elif [ $((n % 1000)) -eq 0 ]; then
    echo "hits_$((n / 1000))k.tsv"
  else
    echo "hits_${n}.tsv"
  fi
}

# 1. Download and verify.
if is_done download; then
  log "hits.tsv.gz already verified, skipping download"
else
  if [ ! -f "$GZ" ] || [ "$(stat -c %s "$GZ")" -ne "$HITS_GZ_SIZE" ]; then
    need_space $((HITS_GZ_SIZE + 1024**3)) "the download"
    log "downloading $HITS_URL"
    # -c resumes a partial download instead of starting over.
    wget -c -q --show-progress -O "$GZ" "$HITS_URL"
  fi
  log "checking SHA-256 of hits.tsv.gz"
  actual=$(sha256sum "$GZ" | cut -d' ' -f1)
  [ "$actual" = "$HITS_GZ_SHA256" ] ||
    die "checksum mismatch for $GZ: expected $HITS_GZ_SHA256, got $actual"
  mark_done download
fi

# 2. Unzip, keeping the .gz so the checksum can be checked again later.
if is_done unzip; then
  log "hits.tsv already verified, skipping unzip"
else
  if [ -f "$TSV" ]; then
    log "hits.tsv exists, checking its row count"
  else
    need_space $((80 * 1024**3)) "unzipping"
    log "unzipping hits.tsv.gz"
    if command -v pigz >/dev/null; then unzip_cmd=pigz; else unzip_cmd=gzip; fi
    # Write to a temporary name first, so an interrupted unzip never looks
    # like a finished file.
    "$unzip_cmd" -dc "$GZ" > "$TSV.tmp"
    mv "$TSV.tmp" "$TSV"
  fi
  rows=$(wc -l < "$TSV")
  [ "$rows" -eq "$HITS_ROWS" ] ||
    die "$TSV has $rows rows, expected $HITS_ROWS (delete it and rerun)"
  mark_done unzip
fi

# 3. Samples: the first N rows, so they're the same on every machine.
for n in $SAMPLES; do
  name=$(sample_name "$n")
  sample="$DATA_DIR/$name"
  if is_done "$name"; then
    log "$name already verified, skipping"
    continue
  fi
  if [ -f "$sample" ]; then
    log "$name exists, checking it matches the first $n rows"
    head -n "$n" "$TSV" | cmp -s - "$sample" ||
      die "$sample isn't the first $n rows of hits.tsv (delete it and rerun)"
  else
    log "creating $name"
    head -n "$n" "$TSV" > "$sample.tmp"
    mv "$sample.tmp" "$sample"
  fi
  mark_done "$name"
done

# 4. Chunks for parallel loaders. Splitting on line boundaries keeps every
# row whole, and every loader gets the same chunks.
if [ "$CHUNKS" -gt 0 ]; then
  chunk_dir="$DATA_DIR/chunks_$CHUNKS"
  if is_done "chunks_$CHUNKS"; then
    log "chunks_$CHUNKS already done, skipping"
  else
    need_space $((80 * 1024**3)) "chunks"
    log "splitting hits.tsv into $CHUNKS chunks"
    rm -rf "$chunk_dir.tmp"
    mkdir -p "$chunk_dir.tmp"
    split -n "l/$CHUNKS" -d -a "${#CHUNKS}" --additional-suffix=.tsv \
      "$TSV" "$chunk_dir.tmp/hits_part_"
    rows=$(cat "$chunk_dir.tmp"/*.tsv | wc -l)
    [ "$rows" -eq "$HITS_ROWS" ] ||
      die "chunks have $rows rows in total, expected $HITS_ROWS"
    rm -rf "$chunk_dir"
    mv "$chunk_dir.tmp" "$chunk_dir"
    mark_done "chunks_$CHUNKS"
  fi
fi

log "done, data is in $DATA_DIR"
