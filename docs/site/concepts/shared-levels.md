---
description: "What write_parquet's shared_levels does, which columns it is for, and what happens to the others."
---

# Shared levels

[`write_parquet`][pq_glue.write_parquet] takes a `shared_levels` option, off by default.
It changes how fast a nested table is written, and nothing else: the file is the same, byte
for byte.

## What it saves

Parquet stores a nested table as its leaf columns. Beside its values, each leaf column has
levels, small integers that say where each list begins and which value, struct or list is
null. The levels follow from the lists and structs above the column, so the columns under
one struct have nearly the same.

arrow-rs, which the "native" and "parallel" engines write with, computes and encodes the
levels of each leaf column on its own. With `shared_levels`, pq-glue does it once for each
list or struct, for all the columns under it. The more leaf columns lie under the same lists
and structs, the more it saves. A flat table has little to share.

## Which columns it is for

Columns of strings, 64-bit integers and 64-bit floats, or of nulls alone, at any depth of
lists and structs. Everything else is written by arrow-rs, as without the option:

- a column of any other type, such as a boolean, a 32-bit integer, a timestamp or a map;
- a column of more than a page (1 MiB) in a row group, or with a dictionary of more (or,
  with content-defined chunking, of more than 65,536 values);
- a column that `column_encoding` names, or that holds a NaN.

Each such column is left to arrow-rs by itself: the columns beside it keep the saving. The
file is right either way, so nothing fails if a new column is not one that it is for. To
find out, ask which columns of a schema are of other types:

```python
import pyarrow as pa
import pq_glue

snak = pa.struct([("property", pa.string()), ("rank", pa.int32())])
schema = pa.schema([("id", pa.string()), ("snaks", pa.list_(snak))])
```

```pycon
>>> pq_glue.unshared_columns(schema)
['snaks.list.element.rank']
```

It has no effect with a `compression` other than "zstd", and the "pyarrow" engine does not
have it.

## With content-defined chunking

`content_defined_chunking` ends a column's data pages where its own levels and values say,
which it finds by hashing them all. Columns of nulls alone under one list or struct have the
same levels, so with `shared_levels` their pages are found, encoded and compressed once.

A column may then have many pages: it is each page, not the column, that must be under 1 MiB.
A row group whose rows are in several record batches is left to arrow-rs whole.

## Structs that many rows repeat

Where many rows hold the same struct, as Wikidata's statements hold the same references, a
column can keep each struct once and give every row its number: an Arrow dictionary whose
values are structs (or lists).

[`write_parquet`][pq_glue.write_parquet] writes such a dictionary as its values. Parquet has
no other form for it, and the file is the one that the structs written out in full would
give, byte for byte, its Arrow schema included. With `shared_levels`, and the other options as
they are by default, the structs are never written out in memory. Each of their strings is
looked up once, and only the levels and the indices are made for each row. Without it, or
with more than one row group or `content_defined_chunking`, the structs are written out first.
