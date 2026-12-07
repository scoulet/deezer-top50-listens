# Implementation Plan (stages 1-7, then 7bis logging and 8 Part 2 design)

Shared context: see [../AGENTS.md](../AGENTS.md) and [DESIGN.md](DESIGN.md). Original scripts:
[starter_scripts.md](starter_scripts.md).
Status: **scaffold completed** (`pyproject`, Makefile, `.gitignore`, `models.py`/`__main__.py` stubs,
smoke test).
One commit per stage, with `make check` green before each commit.

Target tree:

```
deezer_top50/  cli.py models.py parsing.py dates.py fsutil.py layout.py daily.py window.py topn.py outputs.py pipeline.py
tests/         test_parsing test_dates test_fsutil test_daily test_window test_topn
               test_pipeline_integration test_idempotence test_memory(slow)
scripts/       gen_synthetic.py bench.sh
```

## Common prompt (paste at the start of each stage)

```
Context: Deezer technical assessment, Part 1. Read AGENTS.md, docs/DESIGN.md, and docs/starter_scripts.md.
Python 3.9+ using only the standard library, RAM < 1 GB, ~30M rows/day `sng_id|user_id|country`
(corrupt rows must be ignored), window [J-6, J]. Strictly typed code (mypy strict), explicit errors,
logging, atomic writes, comments explaining WHY, and pytest tests written with the code.
Modify only the files listed for the current stage. Finish with `make check`.
```

## Stage 1: parsing and dates
Files: `models.py` (add `StreamRecord` NamedTuple), `parsing.py`, `dates.py`,
`tests/test_parsing.py`, and `tests/test_dates.py`.
Important: definition of a “corrupt” row (ASCII digits, > 0, two uppercase country letters); **the sample
must produce exactly 42 invalid rows out of 1,999,998** (otherwise analyze the corruption types); one
`split` and one `int()` per field; strict regex `listen-(\d{8})\.log` plus calendar validation;
`window_dates(j)` returns ascending `[J-6..J]`.
```
STAGE 1. Create parsing.py (validate_values, parse_values -> StreamRecord|None) and dates.py (parse_log_date with strict
regex `listen-(\d{8})\.log` + calendar validity, window_dates(j) -> 7 ascending dates) based on docs/starter_scripts.md.
Add StreamRecord (NamedTuple) to models.py. Tests: extra/missing field, empty, 0, negative, 12a, Unicode, lowercase/three-letter country,
truncated row, \r\n; dates: month/year boundaries, February 29, invalid date.
```

## Stage 2: disk layout and safe writes
Files: `fsutil.py`, `layout.py`, and `tests/test_fsutil.py`.
Important: `atomic_write` (temporary file + flush + fsync + `os.replace`), `staging_dir` next to the
final directory (same filesystem), `cleanup_stale_partials`, and all paths in `layout.py`.
```
STAGE 2. fsutil.py: atomic_write (context manager), staging_dir (rename on success, delete on exception), cleanup_stale_partials.
layout.py: pure path functions (daily_dir, country_file, user_shard_file, success_marker, output paths).
Tests: simulated crash with no final file or leftover temporary file, rerun that overwrites, .partial cleanup.
```

## Stage 3: daily ingestion
Files: `daily.py`, `tests/test_daily.py`, and `scripts/gen_synthetic.py`.
Important: one pass (country dict + spill `user|song` to bucket `user % N`); then bucket-by-bucket
counting, sorting, writing `users-shard-XXX.tsv`, and bucket deletion; sorted `country.tsv`; `_SUCCESS`
(see DESIGN); skip when already done and source unchanged; `force`; N in [1, 1024]; read/valid/invalid
rate logs; commented `errors="replace"`.
```
STAGE 3. ingest_day(log_path, work_dir, date, shards, force=False) according to docs/DESIGN.md. Add scripts/gen_synthetic.py
(Zipf, corrupt rows, --seed, streaming writes). Tests: toy set with manually computed result, corrupt rows, empty file, one user,
N=1 and N=7, second-run skip, recompute on source change, cleaned buckets.
```

## Stage 4: rolling window, missing days, retention
Files: `window.py` and `tests/test_window.py`.
Important: `available_days` through `_SUCCESS`; `MissingDaysError` (strict) / WARNING (tolerant); missing
day J is an error; `ShardMismatchError`; `merge_sum` = streaming `heapq.merge` + `groupby`;
`cleanup_old_days` strictly `< J-6`, strict `YYYYMMDD` pattern, never raw logs.
```
STAGE 4. window.py: available_days, consistent n_shards validation, merge_sum(paths), country_stream(work, j), user_shard_streams(work, j),
cleanup_old_days. Tests on small sorted files: complete window, 1 to 3 missing days, J missing, differing n_shards,
month transition, retention without side effects.
```

## Stage 5: Top-50, outputs, pipeline, CLI
Files: `topn.py`, `outputs.py`, `pipeline.py`, `cli.py`, `__main__.py`, and `tests/test_topn.py`.
Important: `top_n_per_key` over a stream sorted by key, `heapq.nsmallest(n, key=(-count, song_id))`;
country output first (must), then users (`--skip-users`); `pipeline.run` ingests existing window logs
that are missing intermediates; nonzero exit codes for business errors.
```
STAGE 5. topn.py, outputs.py (exact formats, atomic writes), pipeline.run(date, config), cli.py/__main__.py
(--date --input-dir --work-dir --output-dir --shards --strict --force --keep-all --skip-users). Top-N tests: ties, <50, =50, 51-item boundary.
```

## Stage 6: integration, idempotence, memory
Files: `tests/test_pipeline_integration.py`, `tests/test_idempotence.py`, `tests/test_memory.py`,
`scripts/bench.sh`, and `tests/conftest.py`.
Important: naive `Counter` oracle (tests only), J+1 excludes J-6, two runs produce identical hashes,
second run without raw log, simulated crash and recovery, subprocess memory via `ru_maxrss` (Linux KB /
macOS bytes), 800 MB threshold, real-sample test (skip if absent).
```
STAGE 6. Write the tests described above + scripts/bench.sh (/usr/bin/time -v on the sample and 30M synthetic rows).
```

## Stage 7: README and finishing touches
Files: `README.md`, `docs/DESIGN.md`, and Ruff/mypy cleanup.
README content: statement, architecture (ASCII diagram), tree, selected and rejected choices, memory
complexity by phase, execution, tests, idempotence/missing days/retention, **measured results** kept
separate from assumptions, limitations and future work (multiprocessing per shard, etc.).
```
STAGE 7. Write the complete README and complete docs/DESIGN.md. Run `make check`. Use factual language and no unmeasured figures.
```

## Stage 7bis: operational logging (minimal, vendor-neutral)

### Goals

Make a run diagnosable (what failed, what was slow) without noisy hot-path logging and without coupling
the business code to a monitoring vendor. The assignment values a simple, clean, easy-to-understand
solution, so this stage is deliberately small. Vendor integrations are deferred and documented only.

1. Timestamp every record (UTC, RFC 3339, milliseconds).
2. Identify the stage that failed or was slow, with its `run_id` and target date.
3. Emit a stable structured contract (JSON lines) that collectors can ingest without code changes.
4. Encapsulate all of it in one module, `logutil.py`.

### Design

- Stdlib `logging` is the only API used by business code. No new runtime dependency.
- Two formats: human-readable text (local default) and one JSON object per line (collectors).
  Logs go to stderr; the platform (Cloud Logging, Datadog agent, Loki, a Kubernetes log driver) does
  the collection. No `--log-file`, no custom sink protocol: a `logging.Handler` is already the plug-in point.
- Timestamps answer "when" (wall clock, UTC); `time.monotonic()` answers "how long" (`duration_ms`).
- `run_id` is generated per invocation (optionally supplied by an orchestrator) and attached to every
  record through `contextvars` plus a `logging.Filter`. Python 3.9 compatible (`timezone.utc`).
- Event model kept small: an `event` field (`pipeline`, `ingestion`, `merge`, `ranking`, `output`,
  `retention`) and a `status` field (`started`, `completed`, `failed`, `skipped`).
- Bounded attributes only: `day`, `window_date`, `valid_lines`, `invalid_lines`, `duration_ms`,
  `throughput_rows_s`, `shard_count`, `rows`. Never raw rows; no per-row or per-shard INFO logs
  (shard detail at DEBUG).
- A timed-operation context manager (`logutil.timed("ingestion", day=...)`) emits started/completed/failed
  and the duration. On failure it logs exactly one record with exception type and traceback, then
  re-raises the original exception (no duplicate stack traces below it).
- Final `pipeline.completed` record includes `stage_durations_ms`: one log line answers "which stage
  was slow?" without any dashboard.
- Field names follow OpenTelemetry conventions where they exist. Mapping to vendor field names
  (GCP `severity` and `logging.googleapis.com/trace`, Datadog `status` and `dd.trace_id`) belongs to a
  formatter variant or collector configuration, not to the pipeline. A `trace_id` is an optional field
  with no plumbing.
- Hot-path guard: the measured ingestion baseline is about 338k rows/s (sample, one core). Any progress
  reporting must not add per-row work (no per-row modulo or function call); re-run `scripts/bench.sh`
  after instrumenting and report the before/after throughput.

### CLI

- `--log-format {text,json}` (default `text`)
- `--log-level {DEBUG,INFO,WARNING,ERROR}` (default `INFO`)
- optional `--run-id`; otherwise generated.

### Tests and acceptance criteria

- Text and JSON records carry a UTC RFC 3339 timestamp; JSON parses line by line.
- A run emits one `pipeline` started record and one terminal completed or failed record, same `run_id`.
- `duration_ms` is non-negative on success and failure.
- A simulated write error yields one failure record with traceback and the original exception propagates.
- Skip, force, missing-day and retention paths are distinguishable by fields, not prose.
- A default 256-shard run does not flood INFO output.
- Tests capture handlers (no dependence on terminal formatting); `make check` stays deterministic.

### Non-goals

- Dashboards, telemetry server, mandatory OpenTelemetry/Datadog/GCP SDK, OTLP exporter by default.
- Distributed tracing, metrics duplicated from logs, vendor-specific resource attributes.
- Path redaction or normalization.
- Replacing domain exceptions with log messages.

### Expected files

`deezer_top50/logutil.py`, `cli.py`, `pipeline.py`, `daily.py`, `window.py`, `outputs.py`,
`tests/test_logutil.py`, `tests/test_logging_integration.py`, README and DESIGN (short section).

```
STAGE 7bis. Implement logutil.py and instrument only the boundaries above. Add the tests. Re-run
scripts/bench.sh and compare throughput with the 338k rows/s baseline. Run `make check`.
```

## Stage 8: Part 2 architecture (design only, no code)

Deliverable: `docs/ARCHITECTURE_PART2.md` plus a diagram (draw.io or Excalidraw export, committed under
`docs/`) for the debrief. No implementation. Hard requirements from the assignment: validate and ingest
logs into a data warehouse; produce the per-country and per-user top 50 insights; deliver daily CSVs to
partners and load a database for back-end developers; process 1 billion logs in under one hour; any
infrastructure and language; no budget limit.

### Principles

- Part 1 is the single-node reference implementation: it defines the semantics (validation rules,
  rolling `[J-6, J]` window, tie-breaking `(-count, song_id)`) and serves as the correctness oracle for
  Part 2 on a sampled day.
- Separate facts from hypotheses. The 1 billion logs/hour target is about 280k rows/s sustained; the
  measured single-core Part 1 ingestion (about 338k rows/s on the sample) says nothing yet about merge,
  user cardinality, or real volumes. Sizing statements in Part 2 are hypotheses until benchmarked.
- Keep the same shape: daily partial aggregates, then a cheap 7-day window merge. Never recompute the
  window from raw logs.

### Architecture to describe (hypothesis, engine-agnostic first)

1. **Landing**: raw logs in object storage (GCS/S3), partitioned by day, immutable.
2. **Validation**: schema/format check at ingestion; invalid lines go to a quarantine location and
   a reject-ratio metric with an alert threshold (Part 1 measured about 42 invalid of 1,999,998).
3. **Warehouse layer**: columnar partitioned tables (Parquet/Iceberg or BigQuery) keyed by day.
4. **Daily aggregation**: `(day, country, song, count)` and `(day, user_bucket, user, song, count)`;
   distributed group-by with `user_id` hash partitioning (the cluster-scale analogue of `user_id % N`).
5. **Window and ranking**: sum the 7 daily partitions, top 50 per key (per-key top-K, not a global sort).
   Country side is small (249 countries); user side is the heavy part (millions of users) and is
   where skew and shuffle cost must be discussed.
6. **Serving**: partner CSVs written atomically per day (manifest/`_SUCCESS`); database upsert keyed by
   `(day, country|user)` for the back-end; the DB choice (key-value vs relational) depends on access
   patterns, to be discussed with trade-offs.
7. **Orchestration and idempotence**: a scheduler (e.g. Airflow/Cloud Composer) runs one day at a time;
   reruns overwrite one partition; backfills are the same job over a date range.
8. **Observability**: reuse the Stage 7bis event contract (JSON logs on stdout, `run_id`, stage durations,
   valid/invalid counts) plus data-quality checks and freshness/SLA alerts.

### Questions to settle in the document

- Engine candidates (Spark/Dataproc, Beam/Dataflow, BigQuery, DuckDB on large nodes) and the trade-offs
  for the 1 hour SLO; DuckDB is a candidate to evaluate with a bounded prototype, not an assumption.
- Rough sizing from measurable inputs (bytes per line, lines per day, partition counts), clearly
  labelled as estimates, with the benchmark that would validate each.
- Failure and late-data handling, schema evolution, and cost versus latency levers.
- Which Part 1 modules map to which Part 2 components (source, outputs, aggregation engine) and
  what would change in code (documentation only).

```
STAGE 8. Write docs/ARCHITECTURE_PART2.md from the plan above, add the diagram, link it from the README.
Do not change Python code. Label every figure as measured or estimated.
```
