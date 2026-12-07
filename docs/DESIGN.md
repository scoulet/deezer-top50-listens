# Design

## Flow

```text
listen-YYYYMMDD.log
        |  one pass
        v
work/daily/YYYYMMDD.partial-<pid>/
  |-- country.tsv                    country|song|count, sorted
  |-- users-shard-000.tsv            user|song|count, sorted
  |-- ...
  `-- _SUCCESS                       JSON manifest
        |  directory rename
        v
work/daily/YYYYMMDD/
        |  heapq.merge + duplicate sum
        v
[J-6, J] stream: (key, song, count)
        |  heapq.nsmallest(N)
        v
output/country_top50_YYYYMMDD.txt
output/user_top50_YYYYMMDD.txt
```

## Decisions

| Topic | Decision | Reason |
|---|---|---|
| One pass over raw input | Each valid row feeds country aggregates and the user spill | Avoid parsing about 30M rows/day twice |
| Sorted intermediates | Files `key\|song\|count` sorted by `(key, song)` | Streaming merge across seven days with `heapq.merge` |
| Top-N | `heapq.nsmallest(N, key=(-count, song_id))`, N = 50 by default | Deterministic tie-breaking and O(N) memory per key |
| Shards | `user_id % N`, N = 256 by default | Aggregate users shard by shard with bounded memory |
| Consistency | `n_shards` is stored in `_SUCCESS` and checked across the window | Never merge incompatible distributions |
| Idempotence | Staging next to the final directory, then rename; outputs via temporary file + `os.replace` | No partially visible final state and byte-identical reruns |
| Durability | `flush()` and `fsync()` before publication | Reduce the risk of incomplete output after a failure |
| Skip | Source fingerprint `(size, mtime_ns)` in `_SUCCESS` | Avoid rereading an ingested and unchanged log |
| Force | `--force` recomputes even when the fingerprint matches | Explicit, reversible recomputation |
| Missing days | Warning except for J; `--strict` requires all seven days | Operational tolerance without hiding a missing target day |
| Retention | Remove entries strictly older than J-6 after success | Retain the useful window without touching raw logs |
| User order | Shard, then ascending `user_id` | Deterministic output |
| Corrupt rows | Invalid raw rows are counted and ignored | Parsing failures do not make the entire file unusable |
| Logging | Stdlib text/JSON-lines logging at operation boundaries, with `run_id` and monotonic durations | Operational diagnosis without vendor coupling or per-row overhead |

## Daily aggregate formats

`country.tsv` contains one row per pair:

```text
country|song_id|count
```

`users-shard-XXX.tsv` contains one row per pair:

```text
user_id|song_id|count
```

Both formats are sorted. Temporary user buckets contain unaggregated events and are deleted after their
shard is created.

## `_SUCCESS` manifest

```json
{
  "date": "YYYYMMDD",
  "n_shards": 256,
  "valid_lines": 1999956,
  "invalid_lines": 42,
  "source_size": 123456,
  "source_mtime_ns": 123456789
}
```

Its presence in the final directory means that all expected aggregates have been produced. An unreadable
or inconsistent manifest does not qualify for a skip.

## Output formats

```text
country|sng1:n1,sng2:n2,...
user_id|sng1:n1,sng2:n2,...
```

At most `N` songs are emitted per key, 50 by default. They are ordered by decreasing count, then
increasing `song_id`.

## Operational logging

`deezer_top50.logutil` owns handler setup, text/JSON formatting, `run_id` propagation, and timed
operation events. Business modules emit only stable semantic events (`pipeline`, `ingestion`,
`merge`, `ranking`, `output`, and `retention`) with bounded fields.

Wall-clock `timestamp` values are UTC RFC 3339; durations use `time.monotonic()` because system-clock
adjustments must not affect latency diagnosis. The standard-library runtime has no OpenTelemetry,
Datadog, or cloud SDK dependency. A platform agent can consume JSON lines from stderr, while a future
collector-specific formatter can map names such as `severity` or trace correlation without changing
pipeline call sites.

The final pipeline event contains `stage_durations_ms`. Phase timing and bounded defaults (such as
`window_date`) are owned by `logutil`; pipeline code does not call `monotonic()` or format timestamps.
The CLI explicitly flushes handlers, although `StreamHandler` already flushes each emitted record.
An externally owned `logging.Handler` can be injected for OpenTelemetry or a vendor adapter; injected
handlers are flushed and detached but not closed by this package.

Logs can be collected from JSON stderr into Cloud Logging, Datadog, or Loki, but Prometheus requires a
separate metrics adapter (not log-line scraping). Per-row work is not logged or instrumented; keeping
the raw loop free of logging calls protects throughput and avoids an unbounded record count.

## Memory complexity

- Parsing: O(1) per row.
- Daily country data: O(distinct country/song pairs).
- Users: O(user/song pairs) in the current shard only.
- Merge: O(open files), or at most seven active rows per stream in the current window.
- Top-N: O(N) per key.

## Country assumption and measured result

The implementation assumes that the day's country/song pairs fit in RAM. A slow test measures this
assumption on the real sample in an isolated subprocess.

Observed result on 1,999,998 rows with 256 shards:

- 1,999,956 valid and 42 invalid rows;
- peak `ru_maxrss`: 216,367,104 bytes, approximately 206.3 MiB;
- memory-test threshold: 800 MiB;
- observed benchmark run: 6.45 seconds, approximately 338,152 rows/s;
- peak RSS reported by `/usr/bin/time`: 217,481,216 bytes.

After Stage 7bis logging was added, a repeat measured 5.835 seconds and 342,757 rows/s for ingestion,
with 6.37 seconds total and 218,562,560 bytes peak RSS from `/usr/bin/time`. The ingestion throughput
is above the 338,152 rows/s baseline, within ordinary run-to-run variation; no per-row logging call
was added.

These results do not guarantee the same behavior for a more diverse real-world distribution. The
planned fallback is to spill country pairs into shards, then aggregate, sort, and merge each shard
sequentially, as with users. The proposed conservative decision threshold is approximately 600 MiB to
leave room below the 1 GB ceiling.

The synthetic 30M-row benchmark is scripted but was not run during this implementation; no numerical
result is assumed for that volume.

## Rejected alternative

A naive global `Counter` for all users would require too much memory. A second raw-input pass might
reduce peak memory, but would significantly increase I/O cost for about 30M rows per day. A one-pass user
spill is therefore retained.

Calling a function for every counter increment would add Python calls to the hot path. The increment
remains inline until a genuinely interchangeable second strategy is required.

## Possible improvements

- spill country data if cardinality or actual RSS requires it;
- bounded multiprocessing per user shard;
- a stronger source hash if the hashing cost is acceptable;
- vendor-specific metrics, traces, dashboards, exporters, and distributed transport on top of the
  existing JSON-lines contract.
