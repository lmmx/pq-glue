"""The compiled extension module (src/python.rs)."""

from collections.abc import Mapping, Sequence
from os import PathLike

__version__: str

def concat(sources: Sequence[str | PathLike[str]], dst: str | PathLike[str]) -> int:
    """Concatenate Parquet files that share one schema into one file.

    Each input's row groups are copied to `dst` as they are encoded (pages,
    dictionaries, statistics), in input order, without being decoded. The output has
    the first input's schema and key-value metadata, and the inputs' column orders,
    page indexes and bloom filters.

    Parameters
    ----------
    sources
        The Parquet files to concatenate, in order. Each must have the first one's
        Parquet schema, key-value metadata and column orders.
    dst
        The file to write, created or truncated. It is removed if the copy fails part
        way, and must not be one of `sources`.

    Returns
    -------
    int
        The number of rows written.

    Raises
    ------
    ValueError
        If there are no sources, `dst` is one of them, a source is not a Parquet file,
        or the sources differ in schema, key-value metadata or column orders.
    OSError
        If a source cannot be opened or `dst` cannot be written.
    """

def concat_many(
    jobs: Sequence[tuple[Sequence[str | PathLike[str]], str | PathLike[str]]],
) -> list[int]:
    """Concatenate many sets of Parquet files at once, each into its own file.

    Each job, `(sources, dst)`, is a `concat(sources, dst)`, with the same output; the
    jobs run in parallel, on a thread per CPU, with the GIL released for the whole
    batch. For many small concatenations (each a few files), whose time goes on opening
    files and writing footers more than on bytes copied, one call is quicker than a
    `concat` per job.

    Parameters
    ----------
    jobs
        `(sources, dst)` tuples, as `concat` takes them. No two jobs may have the same
        `dst`, nor one job's `dst` be another's source.

    Returns
    -------
    list[int]
        The number of rows written for each job, in the jobs' order.

    Raises
    ------
    ValueError
        For the first job (in the jobs' order) that fails as `concat` raises ValueError,
        naming its `dst`.
    OSError
        For the first job that fails as `concat` raises OSError, naming its `dst`.

    Notes
    -----
    Every job runs, whether or not another fails: a job that fails leaves no `dst`, as
    `concat` leaves none, and the others' are written.
    """

def write_parquet(
    data: object,
    path: str | PathLike[str],
    *,
    row_group_size: int | None = None,
    compression: str = "zstd",
    compression_level: int | None = None,
    spec_names: bool = True,
    adaptive_dictionary: bool = True,
    sorting_columns: Sequence[str | int | tuple[str | int, bool, bool]] | None = None,
    content_defined_chunking: bool | Mapping[str, int] | None = None,
    max_workers: int | None = None,
    column_encoding: Mapping[str, str] | None = None,
    shared_levels: bool = False,
) -> int:
    """Write Arrow data with arrow-rs: `pq_glue.write_parquet`'s native engines.

    The "native" and "parallel" engines of `pq_glue.write_parquet` (which see), on
    `max_workers` threads.

    Needs no pyarrow: `data` is read through the Arrow PyCapsule interface. Each row
    group's leaf columns are encoded in parallel; with content-defined chunking, whose
    chunker arrow-rs keeps to its own writer, row groups are encoded in parallel instead,
    each chunked afresh (as pyarrow chunks them), and glued in order.

    Parameters
    ----------
    data
        Any object with an `__arrow_c_stream__` method: a pyarrow table or record batch
        reader, a Polars data frame, ... A dictionary column whose values are structs or
        lists is written as those values.
    path
        The file to write, created or truncated. It is removed if the write fails.
    row_group_size
        Rows per row group; arrow-rs's default (1,048,576) if None.
    compression
        "zstd" (the default), "snappy" or "none".
    compression_level
        The zstd level; 1 by default.
    spec_names
        List and map groups take the Parquet specification's names (`list`, `element`,
        `key_value`), as pyarrow and Polars write them.
    adaptive_dictionary
        Leaf columns whose sampled values are more than three quarters distinct are not
        dictionary encoded; with False, every leaf column is.
    sorting_columns
        The sorting columns each row group declares: each a leaf column's path (`"id"`,
        `"a.b"`) or index, or a tuple of that, `descending` and `nulls_first`.
    content_defined_chunking
        Content-defined chunking of data pages, for deduplicating storage: True for
        arrow-rs's defaults (256 KiB minimum, 1 MiB maximum chunk, normalisation level
        0, as pyarrow's), or a dict of `min_chunk_size`, `max_chunk_size`, `norm_level`.
    max_workers
        Threads that encode at once; the calling pool's (one per CPU) if None.
    column_encoding
        Leaf columns written in an encoding of their own (by name, any case), with no
        dictionary: a dict of each leaf's path in the Parquet schema to its encoding,
        e.g. `{"statement_id": "DELTA_BYTE_ARRAY"}`. See `pq_glue.write_parquet`.
    shared_levels
        Encode the levels of a list or struct once for all the leaf columns under it: the
        same bytes, for less CPU. See `pq_glue.write_parquet`.

    Returns
    -------
    int
        The number of rows written.

    Raises
    ------
    TypeError
        If `data` is not Arrow data of the PyCapsule interface.
    ValueError
        If an option is invalid, or the data cannot be written.
    OSError
        If `path` cannot be written.
    """

def unshared_columns(schema: object, *, spec_names: bool = True) -> list[str]:
    """Name the leaf columns that `write_parquet`'s `shared_levels` does nothing for.

    They are of types it leaves to arrow-rs's own column writers. A caller that counts on
    `shared_levels` for its speed can check that its schema has none.

    Parameters
    ----------
    schema
        Any object with an `__arrow_c_schema__` method: a pyarrow schema or table, ...
    spec_names
        As `write_parquet`'s: how list and map groups are named in the paths.

    Returns
    -------
    list[str]
        The columns' paths in the Parquet schema (`"a.b"`, `"xs.list.element"`).

    Raises
    ------
    TypeError
        If `schema` is not an Arrow schema of the PyCapsule interface.
    ValueError
        If the schema has a type that Parquet does not.
    """

def read_parquet(
    path: str | PathLike[str], row_groups: Sequence[int] | None = None
) -> object:
    """Read a Parquet file's row groups, each decoded in parallel.

    Parameters
    ----------
    path
        The Parquet file, read into memory once.
    row_groups
        The row groups to read, in the order to return them; all of them, in order, if
        None.

    Returns
    -------
    object
        A PyCapsule named `arrow_array_stream` holding an Arrow C stream: the file's Arrow
        schema and one record batch per row group (`pq_glue.read_parquet` wraps it as a
        `pyarrow.Table`).

    Raises
    ------
    ValueError
        If the file is not Parquet, or a row group asked for is not in it.
    OSError
        If the file cannot be read.
    """
