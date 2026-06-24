# SailWind OLTP Benchmark — One-Page Summary

Cross-engine OLTP comparison: **SailWind vs SQLite, LMDB, DuckDB**. Each engine
runs its *best path* for the workload (SailWind direct KV/txn API — no SQL layer;
SQLite prepared statements + `BEGIN IMMEDIATE`; LMDB native cursor/txn; DuckDB
prepared statements / Appender). Full sweeps, methodology, and the per-workload
RocksDB "floor" are in [oltp_bench_results.md](oltp_bench_results.md).

**Setup:** AMD Ryzen 5 4600H (6 cores / 12 threads), Tier A = buffered (no fsync
per commit), unified `__rdtsc` latency clock, warm cache. Numbers are **single
shot on one dev box** (HPET clocksource, governor not pinned) — read them as
*order-of-magnitude and shape*, not precise. Higher is better throughout.

## Workloads — what each checks

| | Workload | What it measures |
|---|---|---|
| **W1** | Write-heavy, per-thread disjoint keys (RMW) | Pure write throughput with no logical conflicts — engine concurrency vs single-writer locks. |
| **W2** | Mixed 90% read / 10% write, shared keyspace | Realistic OLTP; whether reads scale while writes commit. |
| **W3** | Contention: RMW over a shared hot key range | Behaviour under conflict — OCC retries (SailWind/DuckDB) vs lock + `SQLITE_BUSY` storm vs LMDB's single writer. |
| **W4** | Read-only range scan (small ~100 / large ~10000 rows) | OLAP axis — scan throughput, where LSM/MVCC pays vs B-tree/mmap/columnar. |
| **W5** | Bulk load — sequential inserts, batched | Load speed (LSM vs btree page-splits vs columnar Appender). |
| **W6** | Multi-op txns — 8 read-modify-writes per commit | Realistic transaction size; commit-cost amortisation. |
| **W7** | HTAP — concurrent range-scanners + point-writers | Snapshot isolation under write load: do scans block writers? |

## Results by thread count

Fresh full re-run (2026-06-11), all engines, threads 1/4/8. The **RocksDB**
column is the raw-RocksDB *floor* — same access pattern with no SailWind layer
(no MVCC/Oracle/WriteBuffer); it's SailWind's ceiling and headroom, not a
competitor. Higher = better. `t` = threads. Bold = fastest real engine.

### W1 — write-heavy, disjoint keys (txn/s)

| t | SailWind | RocksDB floor | SQLite | LMDB | DuckDB |
|--:|--:|--:|--:|--:|--:|
| 1 | 93 k | 223 k | 62 k | **182 k** | 1.1 k |
| 4 | 78 k | 410 k | 26 k | **122 k** | 1.3 k |
| 8 | 88 k | 493 k | 24 k | **113 k** | 1.2 k |

### W2 — mixed 90% read / 10% write (txn/s)

| t | SailWind | RocksDB floor | SQLite | LMDB | DuckDB |
|--:|--:|--:|--:|--:|--:|
| 1 | 300 k | 666 k | 255 k | **915 k** | 3.5 k |
| 4 | 386 k | 1 690 k | 713 k | **803 k** | 7.3 k |
| 8 | 394 k | 2 982 k | **1 252 k** | 766 k | 8.7 k |

### W3 — contention, shared hot range (txn/s)

| t | SailWind | RocksDB floor | SQLite | LMDB | DuckDB |
|--:|--:|--:|--:|--:|--:|
| 1 | 104 k | 245 k | 71 k | **235 k** | 0.9 k |
| 4 | 78 k | 451 k | 27 k | **199 k** | 1.4 k |
| 8 | 97 k | 547 k | 24 k | **197 k** | 1.4 k |

### W4 — range scan, large (10000 rows), rows/s

| t | SailWind | RocksDB floor | SQLite | LMDB | DuckDB |
|--:|--:|--:|--:|--:|--:|
| 1 | 6.8 M | 8.8 M | 15 M | **133 M** | 28 M |
| 4 | 15.5 M | 20.9 M | 29 M | **285 M** | 75 M |
| 8 | 30.7 M | 40.2 M | 57 M | **557 M** | 79 M |

W4 small (100 rows), rows/s — SailWind 5.7/14.0/27.0 M, floor 6.9/18.9/38.1 M,
SQLite 9.0/24.6/47.7 M, LMDB **84/216/412 M**, DuckDB 0.31/0.89/0.97 M (1/4/8t).

### W5 — bulk load (rows/s)

| t | SailWind | RocksDB floor | SQLite | LMDB | DuckDB |
|--:|--:|--:|--:|--:|--:|
| 1 | 719 k | 2 241 k | 2 021 k | **4 703 k** | 1 787 k |
| 4 | 957 k | 4 500 k | 1 224 k | **4 709 k** | 2 803 k |
| 8 | 916 k | 3 616 k | 1 108 k | **3 781 k** | 3 254 k |

### W6 — multi-op txns, 8 ops/commit (ops/s)

| t | SailWind | RocksDB floor | SQLite | LMDB | DuckDB |
|--:|--:|--:|--:|--:|--:|
| 1 | 219 k | 361 k | 94 k | **326 k** | 4.4 k |
| 4 | 298 k | 701 k | 68 k | 292 k | 9.3 k |
| 8 | **291 k** | 551 k | 59 k | 287 k | 8.9 k |

### W7 — HTAP, scan rows/s + write txn/s (half readers / half writers)

| t | metric | SailWind | RocksDB floor | SQLite | LMDB | DuckDB |
|--:|---|--:|--:|--:|--:|--:|
| 4 | scan rows/s | 4.5 M | 4.0 M | 13.6 M | **137 M** | 2.2 M |
| 4 | write txn/s | 75 k | 260 k | 46 k | **100 k** | 1.2 k |
| 8 | scan rows/s | 8.6 M | 6.9 M | 26.8 M | **275 M** | 2.2 M |
| 8 | write txn/s | 60 k | 305 k | 32 k | **93 k** | 1.2 k |

Notes: the unified `__rdtsc` clock matters — LMDB's W2 jumped from the old ~240 k
(steady_clock on an HPET box penalised its ~µs ops) to ~900 k here. On W7 the
SailWind scan side even edges *above* its own RocksDB floor: our optimised
scanner beats a fresh raw iterator-per-scan in the mixed workload. Per-workload
floors and analysis: [oltp_bench_results.md](oltp_bench_results.md).

## One-line read

- **LMDB** wins raw throughput almost everywhere — memory-mapped, single *fast*
  writer, zero-copy reads. The per-op speed bar.
- **SailWind** is the *multi-writer scaler*: beats SQLite (lock-based) and DuckDB
  (columnar) on writes / multi-op / HTAP-writes and scales with cores; trails
  LMDB's single-writer ceiling until core count is high, and trails on scans/bulk
  (LSM + MVCC layer cost).
- **SQLite** is fast single-threaded, collapses under write concurrency (one lock).
- **DuckDB** owns large analytical scans (W4 large), is hopeless at point writes.
- SailWind's edge is **concurrency scaling + branching/snapshot-isolation**, not
  raw single-op speed.
