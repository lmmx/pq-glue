# 2026-12-24: Levels shared between leaf columns

Continues docs/journal/2026-10-24-writer-engines.md.

## Current State

Every figure here is local, from a shared 4-CPU container. The encoder follows the arrow-rs in
`Cargo.lock`, 60.2.0.

- `WriteOptions::shared_levels` (Python: `write_parquet(..., shared_levels=True)`), off by
  default, encodes row groups with src/write/shared.rs in place of arrow-rs's column writers.
  **The file is the same, byte for byte.** With the option off, nothing changes.
- The levels of each list and struct are computed once for all the leaf columns under it, and
  encoded once for those with no nulls of their own. arrow-rs computes and encodes them for each
  leaf column. The dictionary sample is the start of the dictionary, and a page's min and max come
  from the dictionary's entries.
- **It encodes** strings (`Utf8`, `LargeUtf8`), `Int64`, `Float64` and `Null` under structs and
  lists (`List`, `LargeList`), in one data page to a column chunk.
- **arrow-rs encodes everything else, a column at a time:** any other type, with all that is
  under it; a column of more than a page, or with a dictionary of more; a column of
  `column_encodings`; an extension type; a NaN; a null list that has items; levels over 100 deep. A
  top-level column goes whole if a field in it may not be null and is.
- `write::unshared_columns(schema)` (Python: `unshared_columns`) names the leaf columns of
  other types, so a caller that counts on the option can check its schema. Falling back is
  otherwise silent, as the file is right either way.
- The option has no effect with a compression other than zstd. The "pyarrow" engine rejects it.
- **With content-defined chunking** it encodes chunks of many pages
  (docs/journal/2026-12-24-shared-pages.md).
- It is about 1,270 lines of code, comments apart, and 400 of Rust tests. No crate is new to
  Cargo.lock: `zstd` and `arrow-buffer` were there through `parquet`.

## Why

wikidata-pq's claims have 93 leaf columns under a few lists and structs. A third of a split
worker's time went on writing them, and nearly three quarters of what sharing saves is levels. The
encoder was written there first, in its `reshape` crate (docs/journal/2026-12-24-claims-encoder*.md
there). It is here because this crate owns the writer it must agree with: the two are always built
with one arrow-rs, and `tests` compares them.

What changed on the way:

- a column it cannot take goes to arrow-rs by itself, where the whole table did;
- any number of row groups, of any size, and every option of the writer;
- 32-bit offsets, as Arrow's own `Utf8` and `List` have;
- rustc-hash and arrow-rs's own way of calling zstd, in place of a hash and a context of its own,
  and no cache of the empty columns' pages, which saved nothing.

## Speed

Thirteen of the split's claims tables (745,098 rows), one thread, zstd 1.5.7, seconds in three
rounds, the files the same:

| parquet | | | | |
|---|---|---|---|---|
| 60.2.0 | off | 2.67 | 2.65 | 2.64 |
|  | `shared_levels` | 1.28 | 1.20 | 1.17 |
| 60.0.0 | off | 2.78 | 2.76 | 2.83 |
|  | `shared_levels` | 1.10 | 1.06 | 1.09 |
|  | the encoder in wikidata-pq | 1.07 | 1.06 | 1.14 |

wikidata-pq's whole split, paired runs in a balanced order, every arm with this build on parquet 60.2.0
and only the option changed. Ratios with 95% intervals:

| corpus, CPUs, rounds | wall | CPU | peak RssAnon |
|---|---|---|---|
| 598 MB, 4, 8 | **0.836** [0.802, 0.871], 47.7 to 38.3 s | 0.829 [0.800, 0.859] | 0.915 [0.892, 0.939] |
| 598 MB, 2, 4 | **0.874** [0.827, 0.923], 75.3 to 66.9 s | 0.874 [0.831, 0.920] | 0.916 [0.896, 0.936] |
| large entities, 4, 8 | **0.860** [0.788, 0.939], 7.1 to 6.0 s | 0.857 [0.811, 0.905] | 0.933 [0.919, 0.946] |
| large entities, 2, 8 | **0.853** [0.774, 0.941], 7.5 to 6.4 s | 0.850 [0.789, 0.916] | 0.930 [0.911, 0.949] |

Every file of every run is the same with the option as without. An earlier set on 60.0.0 gave 0.769,
0.829 and 0.802 (598 MB at 4 CPUs, large entities at 4 and 2). The two
sets were not run side by side.

## Tests

- **Rust (`write::shared::tests`):** whole files compared with the option on and off, and the column
  chunks that arrow-rs encoded counted, so that a fallback that takes more than its column fails.
  19 other types each fall back alone: flat, in a struct in a list, and in several row groups. Maps
  do as a whole.
- **Python (`test_shared_levels.py`):** the edges (null and empty lists at every depth, values under
  null structs, runs of every length, the sample's and pages' limits, statistics cut in every width of
  UTF-8, NaN, -0.0), 13 other types, every option, errors the same, and random tables of random
  schemas and options: 150 in the suite, and 2,400 more run once, all the same files.

## Upgrading arrow-rs

What is repeated from arrow-rs is the version's in `Cargo.lock`. Another version may choose other bytes
for the same values, and then the comparison fails here, when `Cargo.lock` moves. This encoder was
written against 60.0.0; at 60.2.0, 6 of its 9 Rust tests failed until `chunk` followed three changes:

- a page is indexed as all null when its nulls are as many as its values, no longer its rows (60.0.0
  marked some nested pages as all null that hold values; those columns used to be left to arrow-rs);
- the dictionary page comes first in a chunk's encoding statistics;
- `RLE` is among a chunk's encodings only where it has levels.

The third was found by the tests alone: no column of the claims tables is without levels.

A crate that depends on this one can resolve a later `parquet` than Cargo.lock's. What is written is
then valid, but may not be the same as with the option off.

## Missing

- Columns of more than one page (without content-defined chunking), booleans, 32-bit integers and timestamps are arrow-rs's.
- Not measured: tables other than Wikidata's claims. A flat table has few levels to share.
