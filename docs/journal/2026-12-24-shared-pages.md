# 2026-12-24: Pages shared between leaf columns, with content-defined chunking

Continues docs/journal/2026-12-24-shared-levels.md.

## Current State

Every figure here is local, from a shared 4-CPU container, with parquet 60.2.0 in every arm.

- `shared_levels` now applies with `content_defined_chunking` too, where it had no effect.
  **The file is the same, byte for byte.**
- With that chunking arrow-rs hashes each leaf column's levels and values to find where its data
  pages end. src/write/chunker.rs repeats that hash. Columns of nulls alone under one list or struct
  have the same levels, so their pages are found, encoded and compressed once for all of them.
- src/write/shared.rs encodes chunks of any number of pages: one dictionary, each page's indices as wide
  as the dictionary was by its end, statistics by page, and the pages' order.
- arrow-rs still encodes, a column at a time, what it did, and here also a column with a page over
  1 MiB or a dictionary of more than 65,536 values. Its chunker is private to `ArrowWriter`, so such a
  column is written as a file of its own in memory, whose chunks are copied.
- A row group whose rows are in several record batches is arrow-rs's whole: it starts its count of a
  leaf's elements afresh with each batch.
- The dictionary sample no longer reads a leaf array again for each slice of one table, and skips
  nulls by their bitmap. This helps with the option off as well, and decides the same.

## Why

wikidata-pq's finalise writes the files it publishes with content-defined chunking. One sorted
bucket of scholarly claims (817,462 rows, 93 leaf columns, 1.36 GB in Arrow) took 5.4 CPU seconds to
encode, more than to read or to sort. Of that, 15% was the chunker's hash, 10% the dictionary sample
and 10% zstd: most of the rest was levels, for columns that are nearly all null.

## Speed

One sorted bucket of each set of claims, encoded by the call finalise makes, 4 CPUs, three writes each:

| bucket | | wall, s | CPU, s |
|---|---|---|---|
| scholarly, 817,462 rows | off | 1.44 to 1.68 | 4.25 to 4.73 |
|  | `shared_levels` | 0.67 to 0.68 | 2.39 to 2.45 |
| main, 1,049,593 rows | off | 1.39 to 1.68 | 4.12 to 4.88 |
|  | `shared_levels` | 0.79 to 0.85 | 2.82 to 3.07 |

"Off" has the cheaper sample already. The whole finalise is in wikidata-pq's
docs/journal/2026-12-24-claims-encode-shared.md.

arrow-rs still encoded 11 of the 930 column chunks of the first and 10 of the 651 of the second: the
`statement_id` of each row group (DELTA_BYTE_ARRAY), and 4 others.

What is left is zstd (about a fifth), the hash of the columns with values (a fifth) and their
dictionaries.

## What arrow-rs hashes

For a leaf under a list, `ContentDefinedChunker` counts elements from the start of the leaf array it is
given, not from the first element of the slice being written. A row group that is a slice of a larger
table is so cut by the hash of the table's first values and not its own. The pages are valid, and the
values right. But where a page ends in a later row group then depends on rows outside it, which is
what content-defined chunking is to avoid. This encoder does the same, to write the same bytes.
Two tables of two row groups that differ only in the first showed it: the second row group's column
chunk was the same in both when flat, and not when in lists.
Whether it costs deduplication was not measured. A caller can avoid it by giving each row group
arrays of its own.

## Tests

- **Rust:** every comparison of `write::shared::tests` is made with three sizes of chunk as well, down to
  40 to 400 bytes, and `pages_in_every_order` adds columns without nulls, and pages whose statistics
  ascend, descend, do neither, or are absent. Five faults put in by hand (the hash's limit off by one,
  another element hashed, levels hashed that a column does not have, one index width for all pages, the
  order of descending pages) are each caught.
- **Python:** every table of `test_shared_levels.py` with two sizes of chunk, and 3,600 more random ones
  run once.
- `test_other_types_beside_shared_ones[fixed list]` fails with pyarrow 25.0.1, which does not read
  back a null fixed-size list, whether the option is on or off. The files compare equal first.

## Missing

- Dictionaries of more than 65,536 values, and pages over 1 MiB, are arrow-rs's.
- Not measured: tables other than Wikidata's claims.

## On 0.5.0

Written against 0.4.0, whose figures those above are, and brought over to 0.5.0 and its dictionaries of
structs and lists on 2026-12-27. With content-defined chunking such a dictionary's values are written
out before they are encoded, by row, as they were in 0.5.0: the file is the same either way, which
`same_keyed` now checks with the three sizes of chunk too. Without it they are encoded by key as before.
