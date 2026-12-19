# Performance and Memory

How refset uses memory and CPU caches, what that means for your data, and the rules maintainers keep. Measurements are in [benchmarks.md](benchmarks.md); the reasoning is in [design §4.11](design.md#411-memory-and-cpu-caches).

## The short version

- Reads are local and lock-free: about 25 ns on one core for a 10k-entry dataset, and they scale across cores (8 cores: one read every ~5 ns in aggregate). A map behind a `sync.RWMutex` stops scaling at about 87 ns per read.
- Large datasets are bound by main memory: at 1M entries a random read costs ~135 ns on one core.
- Keep values small, or store pointers to large ones.
- The shard count follows the dataset's size; leave `Options.Shards` at 0 unless you have measured a reason.
- A reload that changes little needs little extra memory when values can be compared (`==` on values without pointers, slices or maps, or an `Equal`: `ReloadSource.Equal`, or an `Equal` method on your own `Source`). Otherwise the dataset must fit in memory twice, because a reload builds a new copy before swapping.
- With Postgres as the source, startup and full reloads take about as long as the query that reads the table (0.36 s for 1M typical rows here); one-row changes reach replicas in a few milliseconds at any size. Each replica holds two connections ([details](#feeding-refset-from-postgres)).
- In a container, set `GOMEMLIMIT` to about 90% of the limit and size the container at 2× the process's steady Go memory or more; at 1.25× the GC runs several times more often ([details](#tuning-the-gc-for-a-large-dataset)).

## How the CPU caches your data

Code can't choose what the CPU caches. The hardware loads whole cache lines (64 bytes on x86, 128 on Apple Silicon) when memory is used, keeps them per core (L1, usually L2) or shared (L3), evicts the least recently used within small address-determined sets, prefetches only predictable access patterns, and invalidates a line in every other core's cache when one core writes to it. What code controls is layout and access patterns. refset follows these rules:

| # | Rule | What it means for you |
|---|---|---|
| R1 | The read path never writes shared memory and never allocates | Nothing to do; tests enforce it. Reads don't slow each other down |
| R2 | Fields readers use are on different cache lines from fields the background loop writes | Nothing to do; a layout test enforces it. Measured: no read slowdown while the loop polls 363k times a second |
| R3 | The fixed read-path overhead stays small (the shard slice is 8 bytes per shard: 2 KB at 256, 32 KB at 4096) | Nothing to do |
| R4 | Datasets larger than the CPU's L2/L3 cache are read from main memory | Expect ~25–30 ns per read up to ~100k entries and ~135 ns at 1M (on an M1). Still far faster than any network call |
| R5 | Go maps store values inline, and `Get` copies the value | **Keep values small.** A 256-byte value read 7.5× slower than a 16-byte one; storing `*V` for large values was 2.6× faster. Pointers add a hop per field they reach, so flat structs are best |
| R6 | Each change copies every shard it touches | Nothing to do by default: the shard count is chosen from the dataset's size (below). At 1M entries it is 4096, which made a one-key change produce 13× less garbage than 256 |
| R7 | A reload builds the new version beside the old one | With comparable values (or `ReloadSource.Equal`), unchanged shards are kept, and a reload that changes little peaked at 1.12× the steady heap. Without a way to compare, **budget memory for two copies**: at about 100 bytes per entry, 1M entries is ~100 MB, so ~200 MB during a reload |
| R8 | Hash maps defeat prefetching and cost GC scanning | Nothing to do. A flat, single-hash layout was tried and not adopted: it couldn't beat Go's maps on reads and memory at once ([P2 experiment](benchmarks.md#shard-storage-experiment-p2)). Holding a dataset costs the GC the same as a plain map |

## Garbage collection

refset adds GC work in two ways ([measurements](benchmarks.md#garbage-collection)):

- **Changes.** Each change copies the shards it touches, and the old copies become garbage. With the automatic shard count at 1M entries (4096 shards), that is ~28 KB per change: under 1% of a core at 1,000 changes a second. A fixed 256 shards made it 370 KB and 11%.
- **Reloads.** A reload that keeps unchanged shards allocates only the shards that changed (17 MB for a 1M-entry reload changing one entry). Without a way to compare values it allocates a whole new copy, created at its final size.
- **Holding the data.** Every GC cycle marks the whole live heap, dataset included. With the application allocating 100 MB/s, holding 100k–1M entries cost 1–5% of a core, the same as holding them in a plain map. Go sizes its heap goal from the live heap, so a larger dataset means fewer, larger collections.

Pauses stayed under 1 ms in every measurement.

### Tuning the GC for a large dataset

Go starts a collection when the heap has grown by `GOGC` percent (default 100) over the live heap of the last one. A dataset is long-lived, so it raises the live heap and with it the point where the next collection starts:

- **Without a memory limit**, a 150 MB dataset lets the heap grow to about 300 MB before collecting. Collections are rarer, but the process uses about twice the dataset's size. That is usually fine and needs no tuning.
- **In a container with a memory limit**, set `GOMEMLIMIT` to about 90% of the container's limit, so the GC works harder as memory approaches it instead of the process being killed. Size the container from the process's *steady* Go memory (what the runtime holds right after a collection; `runtime/metrics` reports it, see below), [measured](benchmarks.md#memory-limits):
  - **2× steady or more:** no measurable cost; GC CPU is the same as without a limit.
  - **1.5×:** fine for large datasets; for small ones whose application allocates fast, GC CPU roughly doubles (1M entries at 100 MB/s: 3% → 7% of a core).
  - **1.25×:** collections run several times more often (1M entries: 0.7 → 3.5 per second, 17% of a core). Avoid it.
  - **Datasets whose reloads rebuild everything** (values `==` can't compare and no `ReloadSource.Equal`) need room for a second copy during each reload: at 1.25× a rebuild took 3× longer and still went over the limit. Keep at least 2× for them.
- **`GOGC=off` with `GOMEMLIMIT`** makes the GC collect only near the limit: nearly free with plenty of headroom, but memory grows to the limit before every collection. Use it only when the container's memory is reserved for the process anyway.
- **If GC CPU is high and memory is plentiful**, raise `GOGC` (for example 200). Each collection still marks the whole dataset, but they come half as often.
- **Don't lower `GOGC` to save memory** with a large dataset: every collection marks it, so collections become frequent and expensive. Use `GOMEMLIMIT` instead.

Measure before tuning: `GODEBUG=gctrace=1` prints each collection, `runtime/metrics` reports GC CPU (`/cpu/classes/gc/total:cpu-seconds`) and the memory `GOMEMLIMIT` counts (`/memory/classes/total:bytes` minus `/memory/classes/heap/released:bytes`). `Stats()` shows refset's side: `ShardsCopied`, `EntriesCopied` and `ShardsKept` say how much each change and reload copies.

## Large datasets and nested values

Measured up to 10M flat entries and 1M nested values ([benchmarks](benchmarks.md#large-datasets-and-nested-values)).

- **Memory is the limit, not refset.** Plan for the dataset (about 100–125 B per entry for a string key and a small value, much more for nested values), the source's own copy if it keeps one, a reload peak of about 1.1× with comparable values (2× without), and Go's heap headroom (`GOGC`). Swapping makes every read and collection slow; size `GOMEMLIMIT` and the container well inside physical memory.
- **Large heaps make each collection expensive but rare.** At 10M entries (1.5 GB of heap) a collection took ~0.4–0.5 s of CPU, once every ~14 s. That is cheap per second with the default `GOGC`, but a tight `GOMEMLIMIT` makes collections frequent and each one still costs that much.
- **Nested values:** store a pointer (`*V`), so `Get` copies 8 bytes instead of the whole struct (a 104-byte value read 2.3–3.8× slower). Treat what it points to as read-only; it is shared by every reader.
- **Nested values and pointers with `ReloadSource`:** `==` can't compare nested values, and compares pointers by address, so each reload rebuilds everything unless you set `ReloadSource.Equal` (`proto.Equal` for protobuf messages). With `Equal`, a reload that changes little allocates far less and peaks near 1.1× memory, but compares every value, which took 2.7× longer at 1M entries. Set it when memory or GC matters more than reload time. For large, often-changing nested data, a `Source` with per-key changes avoids full reloads altogether.

## Choosing `Options.Shards`

Leave it at 0. refset then chooses about 2.5 × √entries, rounded up to a power of two, and at most 512 below 200,000 entries:

| Entries | Automatic `Shards` |
|---|---|
| 1,000 | 128 |
| 10,000 | 256 |
| 100,000 | 512 |
| 200,000 | 2,048 |
| 1,000,000 | 4,096 |
| 16,000,000 and up | 16,384 – 65,536 |

It is chosen at `Open` from the loaded size, and again on a full reload when the size has moved enough to want 4× more or fewer shards. `Stats().Shards` reports the current count.

Why the rule: fewer shards make each change copy more data; more shards make the per-change copy of the shard slice (8 bytes per shard) larger. 2.5 × √entries balances the two. The cap applies while a dataset largely fits in the CPU caches: there, more shard maps slow reads (at 100k entries, 1024 shards read 7.5% slower than 256, 512 within noise), while the larger copies cost little. From about 250k entries reads come from main memory and the shard count no longer affects them.

Set `Shards` only to fix the count, for example to compare configurations.

## Memory budget

- **Steady state:** about the size of a plain Go map with the same contents. At 1M entries with string keys and a 24-byte value, 101 bytes per entry for both.
- **During a reload:** with comparable values (or `ReloadSource.Equal`), the current version plus the shards that changed, and briefly the keys of unchanged ones (a reload changing one entry peaked at 1.12× the steady heap at 1M entries). Otherwise two copies, briefly.
- **Per change:** the touched shards are copied and the old ones become garbage once no reader holds them. At 1M entries (4096 automatic shards), a one-key change produced about 28 KB of garbage.
- **Snapshots you hold** keep their version's shards alive. Don't keep `Snapshot` values around longer than a request.

## Feeding refset from Postgres

Measured with `make pgreport` against PostgreSQL 17 on the same machine ([numbers](benchmarks.md#with-a-real-postgres)). A remote database adds its network's latency to every round trip and its bandwidth to every full read.

- **Startup and full reloads cost about one full query.** On this machine, 1M rows of five columns loaded in 0.36 s and 10M rows of three columns in 2.7 s, 60–70% of it the query. Budget startup time by timing `SELECT` of the table from where the service runs.
- **Choose the source by how often the data changes, not how big it is.** With a `ReloadSource`, every change reloads the whole table (0.45–0.6 s at 1M rows); pgsource applies a one-row change in about 3 ms at any size. Data that changes a few times an hour is fine either way; data that changes every few seconds at 1M rows wants per-key changes.
- **Memory per row depends on its Go type more than its columns.** Strings cost a 16-byte header plus their bytes, a `time.Time` 24 bytes: a five-column row with two short strings and a timestamp took 230 B in memory, a three-integer row 45–56 B. Store small codes instead of repeated strings where you can.
- **`SnapshotFile` is for availability, not speed.** Opening from the file took about as long as loading from a Postgres on the same machine. It lets a replica start while Postgres is down, and spares Postgres when many replicas restart together.
- **Each replica holds two connections** (pgsource's `LISTEN` connection and one for polls), so 50 replicas use 100, PostgreSQL's default `max_connections`. Raise the limit or put fewer replicas on one database; share one `Listener` per process across datasets.
- **Idle replicas are cheap**: one transaction a second each with the default 1 s poll, 50 idle replicas used 2–3% of a core. That needs one pool setting: pgxpool by default pings a connection idle for over a second before using it, which makes every poll two round trips. The Postgres examples set `ShouldPing` to ping only connections idle over 10 s; a dead connection then fails one poll, the pool drops it, and refset retries on the next.
- **Many replicas starting at once** load in parallel: 50 replicas of a 100k-row table took under a second and 2.7 s of Postgres CPU in all.

## Maintainer rules

When changing the core:

1. Nothing on the read path (`Get`, `Snapshot`, `GetFresh`, satisfied `GetAtLeast`/`GetForRequest`) may write to shared memory or allocate. `TestReadPathDoesNotAllocate` checks the allocation half; reviewers check the other.
2. New fields in `Dataset` go in the group that matches who writes them (read-hot, loop-written, waiter state). `TestDatasetFieldGroupsOnSeparateCacheLines` keeps the groups 128 bytes apart.
3. Re-run `BenchmarkGetParallelWhilePolling` and the comparisons in `bench/` before a release, and update [benchmarks.md](benchmarks.md) if anything moves.
