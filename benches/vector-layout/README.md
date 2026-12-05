# vector-layout

The measurement spikes of [ADR-0050](../../docs/adr/0050-fixed-width-record-arrays.md)
(dense storage for fixed-width records) and
[ADR-0051](../../docs/adr/0051-aligned-values.md) (aligned value reads). A
standalone crate, like `kv-compare`, so the LMDB crate it links never enters
the ZeroDB workspace. It changes no engine code.

## `vector-layout`: one value per vector, or chunks of vectors

Stores records shaped like hannoy's items for the cosine distance (a 1-byte
tag, a 4-byte header, `dims` floats) in one of two layouts, on LMDB or ZeroDB
through their heed API:

- `item`: one value per record under hannoy's 8-byte key, as hannoy stores
  them today;
- `chunk`: 64 consecutive records per value (`--chunk`), with a presence
  bitmap, each record at a fixed offset. This is ADR-0050's Option B, which
  needs no engine change.

A read returns after reading every byte of the record it asked for, and only
those bytes, so a chunk read does not fault in the rest of the chunk.

| Phase | What it measures |
|---|---|
| `load` | records `0..N`, then disk space: how much of the file is data |
| `get` | one random record per read transaction |
| `search` | 200 random records per read transaction, the shape of one hannoy query |
| `update --batch 1` | one random record rewritten per commit: the worst case for chunks |
| `update --batch 100` | 100 random records per commit |

```sh
cargo build --release
./run.sh                    # warm cache, any OS
COLD=1 DATA=/data/vl ./run.sh   # Linux: each read phase after a page-cache drop,
                                # in a memory-limited cgroup (passwordless sudo)
python3 report.py results/<run>/results.jsonl
```

`run.sh`'s header lists its settings. On macOS LMDB always uses the OS page
size, 16 KiB on Apple silicon; ZeroDB runs at that size and at 4 KiB, the page
size of Graviton.

What matters most for ADR-0050 is the cold-cache case, an index larger than
memory, where the share of the file that is data decides how many vectors stay
cached. That needs the `COLD=1` run on Linux; warm runs and disk space can be
measured anywhere.

## `vector-align`: does a vector's alignment matter?

Times dot-product and squared-Euclidean kernels over `f32` vectors stored as
bytes at offsets 0, 4 and 5 from a 64-byte boundary (offset 5 is hannoy's
layout today), with the vectors in L1 and spread over an arena far larger
than the caches. The kernels read with unaligned SIMD loads, as hannoy's do;
a typed `&[f32]` kernel shows what a zero-copy view would run at.

```sh
cargo build --release
mkdir -p results
"$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])')"/release/vector-align --out results/align.jsonl
```

Each variant runs once per round, in turn, after a warm-up round, so drift
spreads over all of them; each line reports the minimum and the median over
15 rounds.

Each offset reads its own buffer, holding the same floats starting at that
offset, and the bench checks that every offset gives the same result: a
buffer read one byte off its floats holds subnormals, which are slow on x86
and would be measured instead of alignment. The cold arena is allocated once
per offset (`--arena-mib` each). On x86-64, build with
`RUSTFLAGS="-C target-cpu=x86-64-v3"` to get AVX2 loads, as hannoy's kernels
use; the default target gives SSE2.

`COLD=1` runs record disk reads per phase when `KVC_DEVICE` names the data
set's block device (for example `KVC_DEVICE=nvme0n1`).

`steady.sh` (Linux, passwordless sudo) measures the steady state instead: for
each `dims:memory-limit` case it loads both layouts, then reads each for
`WARMUP` seconds unmeasured and `SECS` measured, from a cold start under that
memory limit, uniformly and with Zipf-distributed ids (`--zipf`, popular
records scattered over the file). `--interval` lines show when the disk reads
per record stop changing; set `KVC_DEVICE` to get them.
