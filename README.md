# deezer-top50-listens

Implementation of Part 1 of the Deezer technical assessment: computing the most-listened songs by
country, and additionally by user, over a rolling seven-day window `[J-6, J]`.

At runtime, the project uses only the standard library, targets Python 3.9+, and is designed to process
about 30 million rows per day with less than 1 GB of RAM. Corrupt rows are counted and ignored.

## Quick start

Using `uv` creates the virtual environment, installs the development extras, and records the exact
environment in `uv.lock`:

```bash
uv sync --extra dev
```

Place the logs in `data/` with the strict name `listen-YYYYMMDD.log`, then run:

```bash
uv run python -m deezer_top50 \
  --date 20211201 \
  --input-dir data \
  --work-dir work \
  --output-dir output
```

Strict mode fails if any of the seven days is missing:

```bash
uv run python -m deezer_top50 --date 20211201 --strict
```

Without `uv`, `make setup` followed by `.venv/bin/python -m deezer_top50 ...` remains supported.

## Small local simulation

The following simulation creates seven synthetic daily logs with known results. It is useful for
checking the complete rolling-window flow, ingestion, ranking, and structured logs without using the
provided sample.

```bash
rm -rf /tmp/deezer-fake-test
mkdir -p /tmp/deezer-fake-test/input

for day in \
  20211125 20211126 20211127 \
  20211128 20211129 20211130 \
  20211201
do
  printf '1|10|FR\n1|20|FR\n2|10|FR\n3|10|US\n4|30|US\ncorrupted\n' \
    > "/tmp/deezer-fake-test/input/listen-${day}.log"
done

uv run python -m deezer_top50 \
  --date 20211201 \
  --input-dir /tmp/deezer-fake-test/input \
  --work-dir /tmp/deezer-fake-test/work \
  --output-dir /tmp/deezer-fake-test/output \
  --shards 4 \
  --strict \
  --log-format json \
  --run-id test-fake
```

Inspect the two final rankings:

```bash
cat /tmp/deezer-fake-test/output/country_top50_20211201.txt
cat /tmp/deezer-fake-test/output/user_top50_20211201.txt
```

The expected country output is:

```text
FR|1:14,2:7
US|3:7,4:7
```

The expected per-user output is:

```text
20|1:7
10|1:7,2:7,3:7
30|4:7
```

Each day contains one invalid row, so the completed ingestion events report one invalid line per
day. To rerun from a clean state, remove `/tmp/deezer-fake-test` and execute the same commands again.
The example uses `uv`; replace `uv run python` with `.venv/bin/python` when using the existing virtual
environment directly.

## Interface

```text
--date YYYYMMDD     window end date J
--input-dir PATH    raw-log directory; default: data
--work-dir PATH     daily intermediate directory; default: work
--output-dir PATH   final output directory; default: output
--shards N          number of user shards; default: 256
--top-n N           ranking size; default: 50
--window-days N     rolling window size; default: 7
--strict            require every aggregate in the configured window
--force             recompute days even when the source is unchanged
--keep-all          disable removal of days before the configured window
--skip-users        produce only the country ranking
--log-format FMT    text or json; default: text
--log-level LEVEL   DEBUG, INFO, WARNING, or ERROR; default: INFO
--run-id ID         optional correlation identifier; generated otherwise
```

Outputs retain the contractual names `country_top50_YYYYMMDD.txt` and
`user_top50_YYYYMMDD.txt`, even when `--top-n` is customized.

## Input and outputs

A raw row contains exactly three fields:

```text
sng_id|user_id|country
```

Both identifiers must be strictly positive ASCII decimal integers. The country must consist of two
uppercase ASCII letters. Valid example:

```text
12345|987|FR
```

The output formats are:

```text
country|sng1:n1,sng2:n2,...
user_id|sng1:n1,sng2:n2,...
```

Songs are ordered by decreasing listen count, then increasing song identifier.

## Architecture

```text
listen-YYYYMMDD.log
        |
        | parsing + one pass
        v
work/daily/YYYYMMDD.partial-<pid>/
        |-- country.tsv
        |-- users-shard-000.tsv
        |-- users-shard-001.tsv
        |-- ...
        `-- _SUCCESS
        |
        | atomic publication
        v
work/daily/YYYYMMDD/
        |
        | heapq.merge of already-sorted files
        v
stream (key, song, sum [J-6, J])
        |
        | Top-N per key
        v
output/country_top50_YYYYMMDD.txt
output/user_top50_YYYYMMDD.txt
```

### Daily ingestion

Each valid row simultaneously feeds:

- an in-memory `(country, song) -> count` dictionary;
- a temporary shard file selected with `user_id % N`.

The raw log is read only once. User shards are then processed one at a time: counting, sorting by
`(user_id, song_id)`, writing `users-shard-XXX.tsv`, and deleting the temporary spill file.

The result directory is created next to the final directory and is renamed only after all files,
including `_SUCCESS`, are complete.

### Rolling window

Daily files are already sorted. `heapq.merge` combines their streams, and duplicate `(key, song)` rows
are summed without loading all seven days into memory. User shards are merged separately in the same
order, keeping memory bounded.

### Top-K

For each country or user, `heapq.nsmallest` keeps only the best `K` items with the key
`(-count, song_id)`. The contractual default is 50.

## Complexity

Let `R` be the number of raw rows, `N` the number of users, `C` the number of distinct country/song
pairs, `U` the number of distinct user/song pairs in one shard, `S` the number of country spill files,
and `K` the requested Top-K size (50 by default).

| Phase | Time complexity | Main memory usage |
|---|---|---|
| Daily parsing and counting | O(R) expected | O(1) per row |
| One country spill | O(C log C) worst case to sort | O(500,000) live pairs |
| Country spill merge | O(R_spill log S) | O(S) heap items |
| One user shard | O(U log U) worst case to sort | O(U) |
| Seven-day merge | O(M log 7), simplified to O(M) because 7 is constant | O(7) heap items per stream |
| Top-K for one key | O(M_key log K) | O(K), 50 by default |

Here, `R_spill` is the number of entries in spill files and `M` is the number of rows in the seven
daily aggregate streams being merged. `M_key` is the number of songs observed for one country or user.
The user population `N` also bounds the number of possible output keys, so producing all user
rankings has an O(N) output factor in addition to processing their observed user/song pairs.

If `c` means countries and `b` means all catalog songs, then `O(c × b)` is the worst-case **upper bound**
for the number of country/song pairs and for the space represented by a completely dense country-song
matrix. It is not the end-to-end runtime: each input row must first be parsed, and sorting and merging
add logarithmic factors. In practice, ingestion records only observed pairs, so the country work is
bounded by `min(R, c × b)` distinct pairs rather than by an allocated `c × b` matrix.

Country live memory is capped by the spill threshold; all users are never counted in memory at once.

## Idempotence, recovery, and safe writes

Each output file is written to a neighboring temporary file, synchronized with `fsync`, and then
published with `os.replace`. Readers therefore see either the complete old version or the complete new
version, never a truncated final file.

An ingested day has a `_SUCCESS` manifest containing the date, shard count, row counters, and source-log
fingerprint. If the source size and `mtime_ns` are unchanged, the day is skipped. Recalculation remains
available with `--force`.

On failure, staging data is removed and a previous result can be restored. Both final outputs are
deterministic, including shard order and tie-breaking.

## Operational logging

Logs are written to stderr. `--log-format text` is intended for local use; `--log-format json` emits
one vendor-neutral JSON object per line for a platform collector. Every pipeline run has a `run_id`,
and coarse operations report UTC timestamps plus monotonic `duration_ms`. The terminal pipeline
record includes per-phase durations and ingestion records include valid/invalid counts and throughput.

The pipeline logs boundaries rather than individual rows or shards. `StreamHandler` flushes each
record; the CLI also flushes configured handlers explicitly before detaching them. The stdlib
`configure_logging` boundary accepts an externally owned `logging.Handler`, so an asynchronous or
vendor handler can be injected without adding a vendor SDK to the pipeline runtime.

Usage by destination:

- **Cloud Logging, Datadog, Loki/Grafana**: run with `--log-format json` and collect stderr with the
  platform agent, sidecar, or container log driver. Grafana displays logs through a datasource such
  as Loki; it is not itself a Python sink.
- **OpenTelemetry**: either collect the JSON stream with an OTel Collector (no Python dependency), or
  later inject an OTLP/OpenTelemetry `logging.Handler` through `configure_logging`. The handler owns
  batching and flush semantics.
- **Prometheus**: logs are not Prometheus metrics. For production SLIs, export selected `duration_ms`,
  row counts, throughput, and failure events separately as gauges/counters, preferably through an
  OpenTelemetry metrics adapter or a `/metrics` endpoint. Do not scrape log lines as a metric source.

Failures retain the dedicated exceptions as the control-flow mechanism and add structured failure
events with traceback information at the operation boundaries. See the observability stage in
[docs/PLAN.md](docs/PLAN.md).

## Missing days and retention

By default, a missing day other than J produces a warning and the computation uses the completed days
that are available. A missing J is always an error. With `--strict`, any missing day in the window is an
error.

Shard counts must be identical across days. After a successful computation, retention removes
directories strictly older than J-6. `--keep-all` disables this behavior. Raw logs are never deleted or
modified.

## Tests and benchmark

```bash
uv run ruff check .                # lint
uv run mypy                        # strict typing
uv run pytest -m "not slow"        # fast tests
uv run pytest -m slow              # memory test on the real sample
PYTHON="$(uv run which python)" \
RUN_DIR=/tmp/deezer-bench \
SYNTHETIC_LINES=30000000 \
  scripts/bench.sh data/sample_listen-2021-12-01_2Mlines.log
```

The equivalent Make targets (`make check` and `make test-slow`) remain available.

The benchmark requires the provided sample at the path shown above. It removes `RUN_DIR`, reproduces
the run against the sample, generates a reproducible 30-million-row synthetic file with seed 42, and
then runs the full pipeline on that file with 256 user shards and `--skip-users`. It uses
`/usr/bin/time -l` on macOS and `/usr/bin/time -v` on Linux. The synthetic volume can be reduced with
`SYNTHETIC_LINES` for a quick trial run.

To inspect the raw benchmark artifacts after the run:

```bash
cat /tmp/deezer-bench/output-sample/country_top50_20211201.txt
cat /tmp/deezer-bench/output-synthetic/country_top50_20211201.txt
cat /tmp/deezer-bench/work-synthetic/daily/20211201/_SUCCESS
```

The terminal report from `/usr/bin/time` is the source for elapsed time and maximum resident set
size. The structured ingestion-completed event is the source for `throughput_rows_s` and valid or
invalid row counts.

## Benchmark results

Measurements collected locally on 2026-12-07, after bounded country spilling, with 256 shards:

- Provided sample: 1,999,998 rows, including 1,999,956 valid and 42 invalid rows.
- Provided sample ingestion: 6.339 seconds, approximately 315,487 rows/s.
- Provided sample full process: 6.86 seconds and 208,224,256 bytes maximum RSS.
- Synthetic run: 30,000,000 rows, including 29,999,970 valid and 30 invalid rows.
- Synthetic ingestion: 92.601 seconds, approximately 323,969 rows/s.
- Synthetic full process: 94.64 seconds and 267,223,040 bytes maximum RSS, approximately 254.8 MiB.

These figures are a single local measurement, not a latency or memory guarantee for every data
distribution. The country aggregate is now spilled every 500,000 distinct country/song pairs and
merged from sorted temporary files, so that cardinality does not grow the live dictionary without a
bound.

## Choices and rejected alternatives

- No runtime dependencies: parsing, JSON, sorting, heaps, and atomic I/O remain in the standard
  library.
- No local database or index: sequential access and sorted files are sufficient for the required
  computation.
- No second read of the raw log: parsing feeds country and user data in the same pass.
- No global in-memory user count: spills and shards bound that phase.
- A dedicated function does not wrap every increment in the hot path, avoiding millions of extra
  Python calls per day.

## Limitations and future work

- Country aggregation is bounded to 500,000 live distinct pairs. More cardinality is handled through
  sorted spill files, at the cost of additional temporary I/O.
- User processing is sequential per shard. Bounded multiprocessing could speed up independent shards,
  at the cost of more complex resource management.
- The source fingerprint relies on size plus `mtime_ns`. It detects ordinary changes without rereading
  the log but is not a cryptographic hash when both values are preserved during a modification.
- Retention applies to daily intermediates, not previously produced outputs.
- Stage 7bis now provides coarse structured logs and execution correlation. Vendor-specific metrics,
  traces, dashboards, and distributed transport remain deployment concerns.
- `models.py` intentionally remains simple while there are few shared types. If the project becomes a
  larger system with multiple stream, manifest, window, or configuration models, it can become a
  `models/` package containing modules such as `stream.py`, `manifest.py`, and `window.py`. Types
  internal to one subsystem, such as `WindowDayMeta`, should preferably remain close to the algorithm
  that uses them.

## Tree

```text
deezer_top50/
├── cli.py       command parsing
├── daily.py     daily ingestion
├── dates.py     dates and window helpers
├── fsutil.py    staging and atomic writes
├── layout.py    pure paths
├── models.py    shared types
├── outputs.py   output formats
├── parsing.py   raw-row validation
├── pipeline.py  orchestration
├── topn.py      streaming Top-N selection
└── window.py    window merge
scripts/
├── bench.sh
└── gen_synthetic.py
tests/
```

See [docs/DESIGN.md](docs/DESIGN.md) for detailed decisions and [docs/PLAN.md](docs/PLAN.md) for the
staged implementation plan.
