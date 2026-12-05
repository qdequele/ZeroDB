# Vector storage spikes on EC2: cold-cache chunk reads (ADR-0050) and alignment on Graviton4 and x86-64 (ADR-0051)

- Date: 2026-12-05
- Questions: with nothing cached, does storing hannoy-shaped vectors 64 to a
  value (ADR-0050 Option B) make random vector reads cheaper? Once the cache
  has settled on a data set larger than memory, does chunking's density pay
  for its dearer misses? Does a vector's byte alignment change the cost of a
  distance on server cores?
- Hosts, eu-west-1, Ubuntu 24.04, Linux 7.0.0-1018-aws, 4 KiB OS pages,
  launched for these runs:
  - AWS `c8g.xlarge` (Graviton4, Neoverse-V2, 4 vCPU, 8 GiB), one EBS gp3
    volume at its baseline (3,000 IOPS, 125 MiB/s), ext4: cold layout run and
    alignment on aarch64.
  - AWS `c7i.xlarge` (Xeon Platinum 8488C, Sapphire Rapids, 4 vCPU, 8 GiB):
    alignment on x86-64.
- Rust 1.100.1. Commit `36d1c16` (the `vector-align` fix below) for the cold
  and alignment runs; `d48296c` (Zipf reads, interval lines, `steady.sh`) for
  the steady-state run, on a second `c8g.xlarge` launched the same way;
  `9730580` (variant order rotated each round) for the 16 KiB-page run and
  the rotated alignment repeat, on a third `c8g.xlarge` and a second
  `c7i.xlarge`.
- Companion report, same spikes on an Apple M6 laptop, warm cache:
  [2026-12-05-vector-layout-macos.md](2026-12-05-vector-layout-macos.md).

## Method

```sh
cd benches/vector-layout && cargo build --release
KVC_DEVICE=nvme0n1 COLD=1 SECS=30 VARIANTS=zerodb:4 DATA=/home/ubuntu/vl ./run.sh
<target>/release/vector-align --arena-mib 1024          # Graviton4
RUSTFLAGS="-C target-cpu=x86-64-v3" cargo build --release --bin vector-align
<target>/release/vector-align --arena-mib 1024          # x86-64, AVX2
```

Cold layout run: 500,000 records of hannoy's cosine item shape at 768 and
1,024 dimensions, ZeroDB at 4 KiB pages, `item` (one value per record) and
`chunk` (64 records per value). Each read phase is one process started right
after `sync` and a page-cache drop, in a cgroup limited to 1 GiB with no swap,
with `NO_READ_AHEAD`, for 30 seconds, no warm-up. "Disk reads per record"
comes from the block device's counters over the phase. The update phases run
after the read phases with no memory limit and no cache drop, so they start
from whatever the read phase left cached.

A first run the same day also had LMDB, without the disk counters. Its LMDB
read ratios matched ZeroDB's: chunk ÷ item gets 0.71× at 768 dimensions and
0.94× at 1,024.

Steady state: `KVC_DEVICE=nvme0n1 ./steady.sh`. The same records, ZeroDB at
4 KiB pages. Each read phase starts after a page-cache drop, in a cgroup
limited to 1 GiB (768 dimensions) or 1.5 GiB (1,024 dimensions), no swap, with
4 reader threads doing single-record gets, for 300 s unmeasured and then 60 s
measured. Reads are uniform, or Zipf with exponent 0.99 over a fixed random
order of the records, so the popular records are scattered over the file
rather than packed in a few chunks. An interval line every 30 s shows the hit
rate settling: disk reads per record change by less than 5 % from 180 s on, in
every case.

Alignment: x86-64 built twice, for `x86-64-v3` (AVX2, the path hannoy's x86
kernels take; the binary uses 256-bit `ymm` loads) and for the default target
(SSE2). Graviton4 built for the default aarch64 target (NEON).

### A correction to the first alignment run

The first `vector-align` run (and the macOS report as first written) read the
offset-5 vectors from a buffer filled with floats from offset 0. Shifted by one
byte, those bytes are other bit patterns, many subnormal, NaN or infinite. On
x86 subnormal arithmetic is slow, and offset 5 came out up to 67 times slower;
on Apple silicon it is not, and the error went unnoticed. Commit `36d1c16`
gives each offset its own buffer holding the same floats, and asserts every
offset returns one result. All alignment numbers here and in the macOS report
come from the fixed bench.

## Summary

- **Cold reads: chunking does not help a read that misses the cache, and at
  768 dimensions it costs nearly twice as much.** A 3,077-byte record at a
  3,080-byte stride crosses a 4 KiB page boundary three times in four, so a
  chunked get reads 1.88 pages from disk against 1.01 for the item layout,
  whose overflow page holds the record alone: 958 gets/s against 1,727. At
  1,024 dimensions both layouts read about two pages per record and are within
  5 %.
- So the density gain helps only through the cache: 24 % (768) to 49 %
  (1,024) fewer pages for the same vectors, hence 31 % to 98 % more vectors
  cached in the same memory (the file-size ratios, 1,966 ÷ 1,496 and
  3,919 ÷ 1,984). This run, uniform random reads over a data set 1.5 to 3.8
  times the memory limit, starting cold for 30 s, measures the miss cost, not
  that steady state.
- **Steady state: chunking wins at 1,024 dimensions and loses at 768.** With
  the cache settled, chunked gets are 2.6× (uniform) and 2.4× (Zipf) as fast
  at 1,024 dimensions, and 0.87× and 0.69× at 768. The same memory caches 98 % more
  records at 1,024 and only 31 % more at 768, which does not make up for the
  1.88 pages a 768-dimension chunked miss reads. Disk reads per record follow
  `(1 − memory ÷ file size) × pages read per miss` within 10 % (uniform), so
  the winner for another record size can be estimated without a run.
- **Updates of chunks read the chunk.** A chunk update not in cache reads 32
  to 55 pages from disk per record, at 33 to 55 records/s; item updates read
  nothing and run at 20,000 to 89,000 records/s.
- **Alignment matters on server cores when the vectors are in cache**: offset
  5 against offset 0 costs +38 % to +71 % on Graviton4 and +31 % to +49 % on
  Sapphire Rapids with AVX2. Offset 4 is not free either: +8 % to +23 % and
  +16 % to +27 %. Out of cache, the gap is +7 % to +11 % on Graviton4 and
  +1 % to +3 % on x86. Apple M6 shows no consistent gap, in two noisy laptop runs (macOS report).
- **A typed `&[f32]` kernel runs at the speed of the aligned byte kernel**
  once both read the same floats from a 64-byte boundary: within 0.1 % on
  AVX2 and 2 % on SSE2 (commit `490368a`, a third `c7i.xlarge`; JSON lines in
  [2026-12-05-vector-align-typed/](2026-12-05-vector-align-typed/)). The
  earlier runs, whose typed buffers held other floats at an uncontrolled
  alignment, showed it 3 % to 9 % slower on AVX2 and within 4 % elsewhere.
  What helps is the alignment, not the type. The same run repeats the offset
  ratios: offset 5 ÷ 0 hot 1.34–1.48 (AVX2), 1.07–1.24 (SSE2).

## Cold-cache layout (Graviton4, ZeroDB 4 KiB pages, 1 GiB memory limit)

| Dims | File MiB, item | File MiB, chunk | Gets/s, item | Gets/s, chunk | Chunk ÷ item | Disk reads per record, item | chunk | KiB read per record, item | chunk |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 768 | 1,965 | 1,495 | 1,727 | 958 | 0.55× | 1.01 | 1.88 | 4.0 | 7.6 |
| 1024 | 3,918 | 1,984 | 842 | 802 | 0.95× | 2.09 | 2.24 | 8.6 | 9.7 |

| Dims | Searches/s (200 records), item | chunk | Chunk ÷ item | Disk reads per record, item | chunk |
|---:|---:|---:|---:|---:|---:|
| 768 | 8.3 | 4.8 | 0.58× | 1.02 | 1.87 |
| 1024 | 4.2 | 4.0 | 0.95× | 2.10 | 2.21 |

A get waits on one disk read at a time (one thread, about 0.57 ms per read on
gp3), so gets/s follow the disk reads per record.

## Steady state (Graviton4, ZeroDB 4 KiB pages, 4 reader threads)

Measured over 60 s after 300 s of reads from a cold start under the memory
limit.

| Dims | Memory limit | Reads | Gets/s, item | Gets/s, chunk | Chunk ÷ item | Disk reads per record, item | chunk |
|---:|---:|---|---:|---:|---:|---:|---:|
| 768 | 1 GiB | uniform | 6,083 | 5,288 | 0.87× | 0.493 | 0.567 |
| 768 | 1 GiB | Zipf 0.99 | 31,399 | 21,770 | 0.69× | 0.096 | 0.138 |
| 1024 | 1.5 GiB | uniform | 2,433 | 6,412 | 2.64× | 1.233 | 0.468 |
| 1024 | 1.5 GiB | Zipf 0.99 | 11,464 | 27,987 | 2.44× | 0.262 | 0.107 |

The file sizes are those of the cold run (768: 1,966 and 1,496 MiB; 1,024:
3,919 and 1,984 MiB). With uniform reads the expected disk reads per record
are the share of the file that cannot be cached times the pages a miss reads:
768 item 0.48 × 1.01 = 0.49, chunk 0.32 × 1.88 = 0.59; 1,024 item
0.61 × 2.09 = 1.27, chunk 0.23 × 2.24 = 0.51. The measured values are within
10 %. Zipf reads keep the popular records cached and shrink every miss
rate, not by the same factor for both layouts (at 768 dimensions, 5.1× for
items and 4.1× for chunks), but the winner does not change.

Disk reads to settle: 768 dimensions in 150 s for both layouts; 1,024 in
150 s (item) and 180 s (chunk), which starts from a larger cacheable share.

## Updates after the cold read phases (no memory limit)

| Dims | Records/s, 1 per commit, item | chunk | Records/s, 100 per commit, item | chunk | Disk reads per record (batch 100), item | chunk |
|---:|---:|---:|---:|---:|---:|---:|
| 768 | 88,529 | 46 | 83,359 | 55 | 0.00 | 32.3 |
| 1024 | 23,039 | 33 | 20,597 | 36 | 0.00 | 48.3 |

The item layout replaces a whole value without reading the old one, so its
updates hit no disk read. A chunk update must read the other 63 records of the
chunk first. These rows show the worst case, a chunk not in cache; the warm
ratios are in the macOS report (0.13× to 0.43×).

## Alignment, nanoseconds per distance, minimum of 15 rounds

The tables below measured offsets 0, 4 and 5 in the same order every round.
A repeat with the order rotated each round, and every round's sample kept
(`samples` in the JSON lines), on fresh instances of the same types, gives the
same ratios (offset 5 ÷ offset 0):

| Host | Hot, fixed order | Hot, rotated | Cold, fixed order | Cold, rotated |
|---|---|---|---|---|
| Graviton4, NEON | 1.38–1.71 | 1.38–1.72 | 1.07–1.11 | 1.04–1.10 |
| Sapphire Rapids, AVX2 | 1.31–1.49 | 1.33–1.49 | 1.01–1.03 | 1.01–1.03 |
| Sapphire Rapids, SSE2 | 1.07–1.23 | 1.08–1.23 | 1.01–1.02 | 1.00–1.03 |

The order did not bias the server results. The rotated runs' JSON lines,
with every round's sample, are kept in
[2026-12-05-vector-align-rotated/](2026-12-05-vector-align-rotated/):
`graviton4-neon.jsonl`, `sapphire-rapids-avx2.jsonl`,
`sapphire-rapids-sse2.jsonl`, and the M6 repeat, `apple-m6-neon.jsonl`. Absolute times on the second
`c7i` instance are higher, by 26 % to 32 % (AVX2, hot), 12 % to 16 % (SSE2,
hot) and 3 % to 6 % (cold), while the offset ratios stay the same; the second
`c8g` matches the first within 1 % hot and is 6 % to 10 % slower cold.

Graviton4 (Neoverse-V2, NEON):

| Kernel | Dims | Cache | Offset 0 | Offset 4 | Offset 5 | 5 ÷ 0 |
|---|---:|---|---:|---:|---:|---:|
| dot | 768 | hot | 65.78 | 80.00 | 108.99 | 1.657 |
| l2 | 768 | hot | 79.80 | 85.90 | 110.29 | 1.382 |
| dot | 768 | cold | 374.44 | 383.62 | 416.63 | 1.113 |
| l2 | 768 | cold | 385.06 | 393.99 | 414.32 | 1.076 |
| dot | 1536 | hot | 125.85 | 154.53 | 215.56 | 1.713 |
| l2 | 1536 | hot | 148.99 | 161.97 | 221.06 | 1.484 |
| dot | 1536 | cold | 548.99 | 559.40 | 588.29 | 1.072 |
| l2 | 1536 | cold | 571.85 | 578.49 | 609.60 | 1.066 |

Typed `&[f32]` dot, hot: 64.71 ns (768), 120.80 ns (1,536).

Sapphire Rapids, AVX2 (`x86-64-v3`):

| Kernel | Dims | Cache | Offset 0 | Offset 4 | Offset 5 | 5 ÷ 0 |
|---|---:|---|---:|---:|---:|---:|
| dot | 768 | hot | 31.70 | 37.08 | 43.19 | 1.362 |
| l2 | 768 | hot | 36.87 | 42.79 | 48.24 | 1.308 |
| dot | 768 | cold | 422.44 | 425.36 | 427.82 | 1.013 |
| l2 | 768 | cold | 442.89 | 456.26 | 456.89 | 1.032 |
| dot | 1536 | hot | 59.51 | 70.77 | 87.87 | 1.477 |
| l2 | 1536 | hot | 64.99 | 82.25 | 96.80 | 1.489 |
| dot | 1536 | cold | 728.77 | 736.40 | 734.87 | 1.008 |
| l2 | 1536 | cold | 768.26 | 779.27 | 775.13 | 1.009 |

Typed `&[f32]` dot, hot: 33.69 ns (768), 63.79 ns (1,536).

Sapphire Rapids, SSE2 (default target), for reference:

| Kernel | Dims | Cache | Offset 0 | Offset 4 | Offset 5 | 5 ÷ 0 |
|---|---:|---|---:|---:|---:|---:|
| dot | 768 | hot | 48.09 | 53.76 | 57.21 | 1.190 |
| l2 | 768 | hot | 60.29 | 63.58 | 64.52 | 1.070 |
| dot | 768 | cold | 504.69 | 513.07 | 509.75 | 1.010 |
| l2 | 768 | cold | 532.77 | 537.04 | 537.12 | 1.008 |
| dot | 1536 | hot | 93.29 | 104.60 | 114.27 | 1.225 |
| l2 | 1536 | hot | 115.51 | 123.57 | 129.14 | 1.118 |
| dot | 1536 | cold | 846.71 | 858.92 | 855.19 | 1.010 |
| l2 | 1536 | cold | 881.05 | 894.98 | 894.60 | 1.015 |

"Hot" computes the distance between the same two vectors in L1 in a loop: the
upper bound of what alignment can cost. "Cold" picks records at random from a
1 GiB arena per offset, where a distance mostly waits on memory. A hannoy
search over a cached index sits between the two.

## 16 KiB ZeroDB pages, 768 dimensions (Graviton4, 1 GiB memory limit)

Same methods as the 4 KiB runs above: `COLD=1 VARIANTS=zerodb:16 DIMS=768
./run.sh`, then `PAGE_KIB=16 CASES=768:1G ./steady.sh`. At 16 KiB a
768-dimension item is an inline leaf value, not an overflow page.

| | Item, 4 KiB | Item, 16 KiB | Chunk, 4 KiB | Chunk, 16 KiB |
|---|---:|---:|---:|---:|
| File MiB | 1,966 | 1,955 | 1,496 | 1,587 |
| Cold gets/s (disk reads per record) | 1,727 (1.01) | 100 (3.41) | 958 (1.88) | 948 (1.88) |
| Steady gets/s, uniform (disk reads per record) | 6,083 (0.49) | 1,966 (1.53) | 5,288 (0.57) | 5,283 (0.57) |
| Steady gets/s, Zipf 0.99 | 31,399 (0.096) | 6,819 (0.44) | 21,770 (0.138) | 21,749 (0.138) |
| Updates not in cache, records/s (batch 1 / 100) | 88,529 / 83,359 | 515 / 555 | 46 / 55 | 43 / 52 |

- **The chunk layout is unchanged**, as expected: it is one contiguous
  overflow run, read through the map in 4 KiB OS pages, whatever the ZeroDB
  page size.
- **The item layout gets three times worse.** An inline record sits at any
  offset in a 16 KiB leaf, so it crosses OS pages like a chunked one, and a
  lookup also reads the leaf's header and slot array and the branch pages
  above it: 3.4 disk reads per cold get against 1.0, 1.5 per steady get
  against 0.49. An update has to read its leaf, where a 4 KiB overflow record
  is replaced without a read.
- **The 768-dimension winner does not change**: items on 4 KiB pages stay
  fastest. At 16 KiB, chunks beat items 2.7× (uniform) and 3.2× (Zipf) only
  because 16 KiB items are worse.
- The cold item get rate (100/s) is lower than its 3.4 disk reads at about
  0.57 ms each would allow (about 500/s); the 200-record search reads 385
  records/s at 3.1 reads each. This run does not explain the gap.

## What is not measured

- hannoy's own access pattern. The steady-state run uses uniform and Zipf
  reads of single records; a hannoy search reads its graph's upper layers and
  entry points far more often, and links as well as vectors.
- Page-aware placement: records placed so that none crosses a 4 KiB OS page.
  At 768 dimensions that is one record per page, the item layout's density, so
  it cannot beat the item layout there.
- Alignment inside a real hannoy search rather than a kernel loop.
