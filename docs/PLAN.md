# Implementation Plan (7 stages)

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
