# Filter comparison harness (Bloom vs Ribbon vs Cuckoo)

`harness.py` runs the experiments in `experiments.json` with `db_bench` and
writes one CSV row per measured run. LSM and workload settings follow the
course P1 (LRU vs HCC) setup: 10M `filluniquerandom` keys (64 B keys,
440 B values), 4 MB write buffer, 1 MB SSTs, size ratio 2, direct I/O,
no compression, `cache_index_and_filter_blocks=true`, seed 42.

## One database for every experiment

Filters live inside SST files, so they cannot be switched at read time. The
harness loads one base DB, then for each filter configuration copies it and
runs `db_bench -benchmarks=rebuildfilters`, which rewrites every SST file into
the level it already occupies. Before a copy is used, the harness checks that
every level has the same files, entries and data bytes as the base. Only the
filter blocks differ, so every configuration's lookups touch the same files.
Reads open each copy with `-readonly`, and the harness checks that the DB
directory is unchanged after every run.

Each run warms up with one pass of lookups, clears statistics (`resetstats`),
then measures a second pass with different random keys.

## Usage

Build a release `db_bench` from this fork first:

```bash
DEBUG_LEVEL=0 make -j"$(nproc)" db_bench
```

Then, from the repository root:

```bash
python3 filter_project/harness.py plan              # runs per filter, what is left
python3 filter_project/harness.py load --db-root /scratch/$USER/filterdbs
python3 filter_project/harness.py run  --db-root /scratch/$USER/filterdbs
```

Useful options:

| Option | Effect |
|---|---|
| `--only E1,E3` | run only experiments whose names start with these |
| `--filters bloom-10,cuckoo-10` | run only these filter configurations |
| `--num 1000000` | smaller DB for a quick trial (use a separate `--db-root`) |
| `--repeats 1` | override the number of repeats |
| `--nice 10` | lower CPU priority, for shared machines |
| `--keep-filter-dbs` | keep each rebuilt copy (default: delete once its runs finish) |
| `--dry-run` | print the db_bench commands without running anything |

`run` is resumable: runs already in `results.csv` are skipped, so it can be
stopped and restarted. Run long jobs inside `tmux` or with `nohup`.

Disk: the base DB is about 5 GB at 10M keys. By default only one rebuilt copy
exists at a time, so allow about 3x the base size. `--keep-filter-dbs` keeps
a copy per filter configuration (about 20 in the default config).

## Configuration

Filter names are `none` or `<bloom|ribbon|cuckoo>-<bits_per_key>`, e.g.
`cuckoo-7.5`. For Ribbon, bits per key is *Bloom-equivalent* (same FP rate as
a Bloom filter of that size), so `ribbon-N` uses about 0.7 N real bits per
key; `ribbon-14.3` is about 10. Real bits per key for every configuration is
recorded in `filters.csv`.

Workloads:

| Workload | db_bench | Keys |
|---|---|---|
| `nonempty` | `readrandom` | all exist |
| `empty` | `readmissing` | none exist |
| `mixed-F` | `readrandom -read_missing_fraction=F` | fraction F missing |

Missing keys are existing keys with one byte appended, so they sort between
existing keys and SST key ranges cannot exclude them; only filters (or reading
data blocks) can.

`warmup` sets what runs before the measured pass: `lookups` (default) is one
pass of the measured benchmark; `scan` first reads the whole DB sequentially
(`readtocache`), so a block cache larger than the DB holds every data and index
block, then runs that pass (which loads the filter blocks).

Any other key under an experiment's `fixed` or `vary` is passed to db_bench
as `-key=value`. `"threads": "auto"` means powers of two up to the core count.

## In-memory experiment (E6)

`experiments_e6.json` is a separate config: same LSM and read settings, but a
1M-key base (~0.5 GB), a 1 GiB block cache and `"warmup": "scan"`, so every
lookup is served from memory and a false positive costs a cached data block
lookup rather than a disk read. Filters `none`, `bloom-10`, `ribbon-14.3`,
`cuckoo-10`; workloads `empty` and `mixed-0.5`; 1, 4 and 16 threads; 1M lookups
per thread. Give it its own DB root and results directory (`run_id` does not
include the key count):

```bash
python3 filter_project/harness.py load --config filter_project/experiments_e6.json --db-root /var/tmp/$USER/filterdbs_e6 --results filter_project/results_e6
python3 filter_project/harness.py run  --config filter_project/experiments_e6.json --db-root /var/tmp/$USER/filterdbs_e6 --results filter_project/results_e6
```

Each progress line shows data block misses per lookup; it should be 0 (every
block cached). Multi-threaded `mixed-F` runs need a `db_bench` built after the
fix to `-read_missing_fraction` (earlier builds raced on a shared key size and
exited with "-read_missing_fraction must be in [0, 1]").

## Build-cost experiment (E8)

`harness.py build` with `experiments_e8.json` loads a **fresh** DB per filter
configuration and repeat (same LSM settings, key/value sizes and seed as the base;
`filluniquerandom,flush,waitforcompaction`, compactions on), records the results in
`<results>/build.csv`, and deletes the DB. Configurations: `none`, `bloom-10`,
`ribbon-14.3` (Ribbon at every level), `ribbon-14.3-hybrid` (RocksDB's default,
`bloom_before_level=0`: Bloom for flushes) and `cuckoo-10`. Build configs are
listed under `build.configs`, either as a filter name or as
`{"name", "filter", "flags"}` with extra db_bench flags.

```bash
python3 filter_project/harness.py build --config filter_project/experiments_e8.json --db-root /var/tmp/$USER/filterdbs_e8 --results filter_project/results_e8
```

Each row has write throughput, `rocksdb.compaction.times.cpu_micros` (sum),
compaction wall time, `rocksdb.db.flush.micros` (sum), `rocksdb.stall.micros`,
and bytes written by flushes and compactions. Compaction scheduling depends on
timing, so the total compaction work varies by a few percent between repeats of
the same configuration: compare compaction CPU **per byte written**, not raw
totals. `--repeats N` adds repeats to an existing results file. Needs about 1.3x
the data size free (~6.5 GB at 10M keys); one DB exists at a time.

## Output

In the results directory (default `filter_project/results/`):

- `results.csv`: one row per measured run. Throughput, latency percentiles
  (`p50_us` ... `p9999_us`), filter checks per lookup, measured FPR
  (false positives / negative filter checks), block cache hit and miss counts
  and ratios for data, index and filter blocks, data block misses per lookup,
  real filter bits per key, the exact db_bench command, and its log path.
- `filters.csv`: one row per rebuild. Filter bytes in total and per level,
  real bits per key, and rebuild time. Rebuild time is dominated by rewriting
  data; use `filter_bench` (`-impl=1` Bloom, `2` Ribbon, `3` Cuckoo) to
  measure filter construction and query cost in isolation.
- `logs/`: full db_bench output for the load, every rebuild, and every run.

## Analysis

`analysis.ipynb` reads `results/results.csv` and `results/filters.csv`, makes one
section of plots and tables per experiment, and writes the figures to `figures/`
(PNG and PDF). It ends with a findings summary and helpers for exploring the data
interactively. To set up its environment (conda or mamba):

```bash
conda env create -f filter_project/environment.yml
conda activate rocksdb-filters
cd filter_project && jupyter lab analysis.ipynb
```

## Filter-only measurements (`filter_sweep.py`)

`filter_sweep.py` runs `filter_bench` (no database) for construction cost,
query CPU and FPR, mirroring the base DB's filters (~1910 keys per SST filter,
64-byte keys). Build a release `filter_bench` first
(`DEBUG_LEVEL=0 make filter_bench`).

```bash
python3 filter_project/filter_sweep.py calibrate   # bits/key setting per filter for each real bits/key target
python3 filter_project/filter_sweep.py run         # equal_bits + cuckoo sawtooth, 3 repeats
```

- `equal_bits`: Bloom, Ribbon, Cuckoo at 6, 8, 10, 12, 16, 20 real bits/key
  (`--targets`). Settings are calibrated by bisection on filter_bench's stored
  bits/key and cached per host in `results/filter_calibration.csv`. Bloom can
  only land within about +-0.13 bits/key of a target (whole 64-byte cache
  lines per filter), so plot against `real_bits`.
- `sawtooth`: Cuckoo over settings 6 to 24 in 0.25 steps (`--sawtooth`), with
  fingerprint width, load and model FPR in each row.
- Output: `results/filter_bench.csv`, logs in `results/logs/filter_bench/`.
  Resumable; `run_id` includes the host, so build and query times from
  different machines are kept apart (only compare within one host).
- About 15 minutes on an M-series Mac at the defaults.
