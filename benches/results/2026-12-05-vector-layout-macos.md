# Vector storage spikes on macOS: chunked records (ADR-0050) and alignment (ADR-0051)

- Date: 2026-12-05
- Questions: does storing hannoy-shaped vectors 64 to a value (ADR-0050
  Option B) save space and speed up reads, and what does it cost writes? Does
  a vector's byte alignment change the cost of a distance (ADR-0051)?
- Host: Apple M6 laptop, 12 cores, 32 GiB, about 4 GiB free during the run
  (other applications open), macOS (Darwin 27.2.0), 16 KiB OS pages. A
  development machine, not a dedicated host: numbers are **indicative**.
- Rust 1.100.0. Commit `151eeef` plus `benches/vector-layout`.
- LMDB: the Meilisearch fork vendored by `lmdb-master-sys 0.2.6`, through
  heed 0.22.1. LMDB uses the OS page size (16 KiB here); ZeroDB ran at 16 KiB
  and at 4 KiB, Graviton's page size.

## Method

```sh
cd benches/vector-layout && cargo build --release
RECORDS=500000 SECS=10 ./run.sh
python3 report.py results/<run>/results.jsonl
<target>/release/vector-align --arena-mib 1024
```

Layout spike: 500,000 records of hannoy's cosine item shape (1-byte tag,
4-byte header, `dims` × 4 bytes), at 768 and 1,024 dimensions, loaded in id
order, 10,240 records per commit, `NO_SYNC`. `item` is one value per record
under hannoy's 8-byte key; `chunk` is 64 records per value at a fixed offset,
with a presence bitmap. Each read phase ran 2 s unmeasured, then 10 s; each
update phase 10 s. Every read reads every byte of its record and no other
value byte. Warm cache only: every data set fits in memory here.

Alignment spike: dot product and squared Euclidean distance over `f32`
bytes at offsets 0, 4 and 5 from a 64-byte boundary, 15 interleaved rounds
after a warm-up round, minimum per variant. The kernels compile to NEON
`fmul.4s`/`fadd.4s` over unaligned `q`-register loads.

## Summary

- **Space.** Chunking raises the share of the file that is vector data from
  75 % to 92–98 % at 768 dimensions, and from **50 % to 94–99 %** at 1,024.
  4 KiB pages pack best (98–99 %): a 64-record chunk wastes at most one
  partial page.
- **Reads, warm.** Chunked gets are 1.21–1.54× as fast; a 200-record read
  transaction (one hannoy query) is 1.26–1.81× as fast. The tree is 64 times
  smaller, so a descent touches fewer pages.
- **Updates.** The cost is write amplification. One record per commit runs at
  0.40–0.43× the item layout's commit rate at 768 dimensions; 100 random
  records per commit at **0.13–0.25×**, because they land in 99 distinct
  chunks and each rewrite copies a 191 KiB chunk.
- **The 1,024-dimension update rows are not usable**: on this machine every
  commit slows down about 15-fold once the file passes 2–4 GiB, for both
  engines and both layouts, which matches the memory left free on the laptop
  (see below). The item files (3.9 GiB) cross it and the chunk files (2 GiB)
  do not.
- **Engines.** LMDB and ZeroDB show the same layout ratios. ZeroDB's single
  gets are 1.6–2.1× LMDB's at every layout (its read transaction is cheaper).
- **Alignment.** Offset 5 (hannoy today) against offset 0: −2 % to +3 %, hot
  or cold, in a first run with a fixed variant order; a repeat with a rotated
  order on a busier laptop scattered from −22 % to +9 % with no consistent
  sign. Neither shows offset 5 slower on the M6, and neither bounds the effect
  tightly. Offset 4 equals offset 0 within 2 % in the first run. The typed `&[f32]` kernel runs
  within 3 % of the byte kernel in the first run (its buffers were not controlled for
  alignment or contents in this run; see the EC2 report). Server cores differ: see the EC2 report.
- **Not measured here:** the cold-cache case and server cores. Both are in
  [2026-12-05-vector-layout-ec2.md](2026-12-05-vector-layout-ec2.md): cold,
  chunking does not make a missed read cheaper, and alignment costs 30 % to
  70 % in cache on Graviton4 and x86-64.

## Disk space after the load

| Dims | Engine | Data MiB | Item layout MiB (data share) | Chunk layout MiB (data share) |
|---:|---|---:|---:|---:|
| 768 | lmdb (16 KiB) | 1,467 | 1,955 (75 %) | 1,587 (92 %) |
| 768 | zerodb (4 KiB) | 1,467 | 1,966 (75 %) | 1,496 (98 %) |
| 768 | zerodb (16 KiB) | 1,467 | 1,956 (75 %) | 1,587 (92 %) |
| 1024 | lmdb (16 KiB) | 1,956 | 3,919 (50 %) | 2,076 (94 %) |
| 1024 | zerodb (4 KiB) | 1,956 | 3,920 (50 %) | 1,984 (99 %) |
| 1024 | zerodb (16 KiB) | 1,956 | 3,913 (50 %) | 2,076 (94 %) |

At 4 KiB a 768-dimension item takes one overflow page (3,077 of 4,096 bytes)
and a 1,024-dimension item two. At 16 KiB both are inline, but a load in key
order splits each full leaf in the middle, which leaves two 1,024-dimension
items (8.2 KiB) in a 16 KiB leaf: the same 50 %.

## Reads (warm cache)

| Dims | Engine | Get/s item | Get/s chunk | Chunk ÷ item | Search/s item | Search/s chunk | Chunk ÷ item |
|---:|---|---:|---:|---:|---:|---:|---:|
| 768 | lmdb (16 KiB) | 1,079,668 | 1,345,725 | 1.25× | 9,447 | 17,102 | 1.81× |
| 768 | zerodb (4 KiB) | 2,268,300 | 2,737,922 | 1.21× | 14,479 | 18,254 | 1.26× |
| 768 | zerodb (16 KiB) | 1,810,304 | 2,784,541 | 1.54× | 10,852 | 18,288 | 1.69× |
| 1024 | lmdb (16 KiB) | 1,074,111 | 1,294,847 | 1.21× | 9,679 | 15,515 | 1.60× |
| 1024 | zerodb (4 KiB) | 1,911,776 | 2,536,399 | 1.33× | 12,280 | 16,546 | 1.35× |
| 1024 | zerodb (16 KiB) | 1,759,900 | 2,555,605 | 1.45× | 10,700 | 16,692 | 1.56× |

"Search" is one read transaction reading 200 random records.

## Updates (768 dimensions)

| Engine | 1 record/commit: commits/s, item | chunk | Chunk ÷ item | 100 records/commit: records/s, item | chunk | Chunk ÷ item | Value KiB written per record (batch 100), item | chunk |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| lmdb (16 KiB) | 107,367 | 46,420 | 0.43× | 206,874 | 51,538 | 0.25× | 3.0 | 191.3 |
| zerodb (4 KiB) | 116,205 | 46,918 | 0.40× | 240,314 | 31,834 | 0.13× | 3.0 | 191.3 |
| zerodb (16 KiB) | 107,939 | 44,756 | 0.41× | 210,351 | 47,538 | 0.23× | 3.0 | 191.3 |

### Why the 1,024-dimension updates are left out

A probe on LMDB, item layout, one record per commit, two 4-second runs each:

| Records × dims | File | Commits/s | p99 |
|---|---:|---:|---:|
| 250,000 × 768 | 977 MiB | 109,032 | 12 µs |
| 250,000 × 1,024 | 1,955 MiB | 101,211 | 31 µs |
| 500,000 × 768 | 1,955 MiB | 106,690 | 12 µs |
| 500,000 × 1,024 | 3,923 MiB | 6,954 | 565 µs |

The slowdown follows the file size, not the record size. The run had about
4 GiB of free memory, so the likely cause is memory pressure on the page cache
of this laptop, not the engines. The full run's 1,024-dimension update rows
compare a 3.9 GiB item file with a 2 GiB chunk file, across that cliff, so
they measure the host. A dedicated host with memory to spare, or the cold
Linux run, is needed for them.

## Alignment (Apple M6, NEON), nanoseconds per distance, minimum of 15 rounds

Corrected run, commit `36d1c16`. The first version of this report read the
offset-5 vectors from a buffer of floats written at offset 0, so it computed on
shifted bit patterns (subnormals, NaN, infinity); the EC2 report explains the
fix. Apple cores run subnormals at full speed, so the first numbers looked
plausible but were not a measurement of alignment.

| Kernel | Dims | Cache | Offset 0 | Offset 4 | Offset 5 | 5 ÷ 0 |
|---|---:|---|---:|---:|---:|---:|
| dot | 768 | hot | 31.47 | 31.50 | 32.42 | 1.030 |
| l2 | 768 | hot | 37.92 | 37.94 | 37.95 | 1.001 |
| dot | 768 | cold | 197.09 | 201.41 | 200.37 | 1.017 |
| l2 | 768 | cold | 190.62 | 193.66 | 192.96 | 1.012 |
| dot | 1536 | hot | 64.71 | 63.51 | 63.30 | 0.978 |
| l2 | 1536 | hot | 74.42 | 74.74 | 75.69 | 1.017 |
| dot | 1536 | cold | 294.15 | 299.24 | 298.39 | 1.014 |
| l2 | 1536 | cold | 288.62 | 292.80 | 291.00 | 1.008 |

Typed `&[f32]` dot product, hot: 32.17 ns at 768 dimensions, 64.13 ns at
1,536.

### Repeat with the order rotated each round

The run above measured offsets 0, 4 and 5 in the same order every round, so
drift within a round could favour one position. `vector-align` now starts
round `r` at variant `r mod n`, `n` being the number of variants in the group
(seven hot, six cold: the offsets of both kernels and the typed kernel), and
records every round's sample. The repeat,
on the same laptop with more load (offset-0 times 10 % to 70 % higher than
above):

| Kernel | Dims | Cache | Offset 0 | Offset 4 | Offset 5 | 5 ÷ 0 |
|---|---:|---|---:|---:|---:|---:|
| dot | 768 | hot | 47.52 | 34.65 | 37.03 | 0.779 |
| l2 | 768 | hot | 45.07 | 42.87 | 41.88 | 0.929 |
| dot | 768 | cold | 333.70 | 348.91 | 343.33 | 1.029 |
| l2 | 768 | cold | 324.99 | 347.08 | 355.33 | 1.093 |
| dot | 1536 | hot | 71.72 | 79.60 | 72.99 | 1.018 |
| l2 | 1536 | hot | 96.42 | 97.72 | 89.94 | 0.933 |
| dot | 1536 | cold | 328.95 | 331.85 | 332.33 | 1.010 |
| l2 | 1536 | cold | 326.39 | 328.70 | 327.32 | 1.003 |

The ratios scatter from 0.78 to 1.09 with no consistent sign: offset 5 is
not reliably slower on the M6, as in the first run, but this host's noise in
the repeat (one ratio at 0.78) is too large to bound the effect closely.

"Cold" picks records at random from a 1 GiB arena per offset: most of a
cold distance is waiting for memory.
