# write_parquet: structs by number

Follows [the shared levels](2026-12-24-shared-levels.md).

## Current State

- `write_parquet` and `write_batches` write a dictionary whose values are structs or lists as
  those values. arrow-rs refuses one. The file is that of the column written out in full, byte
  for byte, its Arrow schema included.
- With `shared_levels`, the adaptive dictionary, one row group, and leaf columns that are all of
  the types encoded there, the values are read where they are (`src/write/shared.rs`, `Keyed`).
  `gather_by_key` looks each distinct value up once, in the order rows first have it, then
  writes every row's index from its key.
- Any other options write the values out first (`only_array`, Arrow's `take`). So does a leaf
  column that goes to arrow-rs, by itself.
- On 11 row groups of Wikidata's claims (724,050 statements, about 1.9 million reference snaks),
  one thread: 1,089 ms of CPU with the references written out, 1,010 ms by number, the best of
  8 runs each. The rest of the gain is the caller's, which need not write them out or
  hold them.
- `tests::dictionaries_of_structs_are_their_values`, `whole_dictionaries` and
  `dictionaries_with_columns_that_are_arrow_rs_s` compare the files. So does
  `test_structs_by_number` in Python, with and without the levels shared.

## Missing

- A dictionary inside another is written out, not walked.
- A dictionary with null keys is written out.
- With more than one row group, the values are written out first.
