"""write_parquet's shared_levels: the same files, byte for byte, as without it.

On tables made to probe the edges, on random tables of random schemas, and on types and
values that are left to arrow-rs's own writers, alone and beside columns that are not.
"""

import itertools
import os
import random

import polars as pl
import pq_glue
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

S, I, F, N = pa.large_string(), pa.int64(), pa.float64(), pa.null()
L = pa.large_list

# Random tables to compare, and the first one's seed
RANDOM = int(os.environ.get("PQ_GLUE_RANDOM", "150"))
SEED = int(os.environ.get("PQ_GLUE_SEED", "0"))

# Content-defined chunks of about 100 bytes, and of some thousands
CHUNKS = [
    {"min_chunk_size": 40, "max_chunk_size": 400},
    {"min_chunk_size": 1_000, "max_chunk_size": 9_000, "norm_level": 1},
]


@pytest.fixture
def check(tmp_path):
    """Write a table with the levels shared and not, and compare the files.

    With content-defined chunking too, of chunks small enough to be many, unless the
    options say how.
    """

    def check(name: str, table: pa.Table, **options) -> None:
        same(name, table, **options)
        if "content_defined_chunking" not in options:
            for sizes in CHUNKS:
                chunks = {"content_defined_chunking": sizes}
                same(f"{name}, chunks {sizes}", table, **options, **chunks)

    def same(name: str, table: pa.Table, **options) -> None:
        ours, theirs = tmp_path / "ours.parquet", tmp_path / "theirs.parquet"
        assert pq_glue.write_parquet(table, ours, shared_levels=True, **options) == len(
            table
        )
        pq_glue.write_parquet(table, theirs, **options)
        assert ours.read_bytes() == theirs.read_bytes(), f"{name}: another file"

    return check


def one(values, t, name="a") -> pa.Table:
    """Make a table of one column."""
    return pa.table({name: pa.array(values, t)})


REFS = L(
    pa.struct(
        [
            ("hash", S),
            (
                "snaks",
                L(
                    pa.struct(
                        [
                            ("key", S),
                            (
                                "value",
                                L(
                                    pa.struct(
                                        [
                                            ("property", S),
                                            (
                                                "datavalue",
                                                pa.struct(
                                                    [("n", I), ("x", F), ("none", N)]
                                                ),
                                            ),
                                        ]
                                    )
                                ),
                            ),
                        ]
                    )
                ),
            ),
        ]
    )
)


def test_nested_lists_and_structs(check):
    """Null and empty lists and structs at every depth."""
    v = {"property": "P1", "datavalue": {"n": 1, "x": 0.5, "none": None}}
    rows = [
        None,
        [],
        [None],
        [{"hash": None, "snaks": None}],
        [{"hash": "h", "snaks": []}],
        [
            {
                "hash": "h",
                "snaks": [
                    None,
                    {"key": "P1", "value": None},
                    {"key": "P2", "value": []},
                ],
            }
        ],
        [
            {
                "hash": "i",
                "snaks": [
                    {
                        "key": "P1",
                        "value": [None, v, v, {"property": None, "datavalue": None}],
                    }
                ],
            }
        ]
        * 3,
    ]
    check("nested", one(rows * 40, REFS))
    check("nested, one row", one(rows[-1:], REFS))
    for i, r in enumerate(rows):
        check(f"nested, row {i} alone", one([r], REFS))
        check(f"nested, row {i} many times", one([r] * 1000, REFS))
    check(
        "nested, in slices",
        pa.concat_tables(
            one(rows * 40, REFS).slice(a, n)
            for a, n in ((3, 9), (0, 1), (100, 57), (4, 0))
        ),
    )
    many = one(rows * 40, REFS)
    check(
        "nested, with empty batches",
        pa.Table.from_batches(
            [
                many.to_batches()[0].slice(0, 0),
                *many.to_batches(),
                many.to_batches()[0].slice(5, 0),
            ]
        ),
    )


def test_values_that_no_row_has(check):
    """Values under null structs, which no row has but the dictionary's sample counts."""
    n = 4000
    hidden = pa.StructArray.from_arrays(
        [
            pa.array([str(i if i % 2 else 0) for i in range(n)], S),
            pa.array(range(n), I),
            pa.array([i / 7 for i in range(n)], F),
        ],
        names=["s", "i", "f"],
        mask=pa.array([i % 2 == 1 for i in range(n)]),
    )
    check("values under null structs", pa.table({"a": hidden}))
    lists = pa.LargeListArray.from_arrays(pa.array(range(0, n + 1, 4), I), hidden)
    check("lists of them", pa.table({"a": lists}))
    check("lists of them, sliced", pa.table({"a": lists.slice(100, 700)}))
    masked = pa.LargeListArray.from_arrays(
        pa.array([0, 2, 4], I), pa.array([1, 2, 3, 4], I), mask=pa.array([True, False])
    )
    check("a null list with items", pa.table({"a": masked}))


def test_no_nulls_or_nothing_else(check):
    """No values at all, or none null, and columns that may not be null."""
    check(
        "all null",
        pa.table(
            {
                t: pa.nulls(500, y)
                for t, y in (
                    ("s", S),
                    ("i", I),
                    ("f", F),
                    ("n", N),
                    ("l", L(S)),
                    ("t", REFS),
                )
            }
        ),
    )
    check(
        "not nullable",
        pa.table(
            [
                pa.array(["x", "y"] * 90, S),
                pa.array([[1, 2], []] * 90, L(pa.field("item", I, nullable=False))),
            ],
            schema=pa.schema(
                [
                    pa.field("a", S, nullable=False),
                    pa.field(
                        "b", L(pa.field("item", I, nullable=False)), nullable=False
                    ),
                ]
            ),
        ),
    )
    check(
        "some nullable, some not",
        pa.table(
            [
                pa.array(
                    [{"x": "a", "y": "b", "z": None}] * 90,
                    pa.struct([("x", S), ("y", S), ("z", S)]),
                )
            ],
            schema=pa.schema(
                [
                    pa.field(
                        "a",
                        pa.struct(
                            [pa.field("x", S, nullable=False), ("y", S), ("z", S)]
                        ),
                    )
                ]
            ),
        ),
    )
    under = pa.schema([pa.field("a", pa.struct([pa.field("x", S, nullable=False)]))])
    check(
        "a null not allowed, under a null",
        pa.table(
            [pa.array([{"x": "a"}, None] * 90, under.field(0).type)], schema=under
        ),
    )
    check(
        "not nullable structs",
        pa.table(
            [pa.array([{"x": "a"}, {"x": None}] * 90, pa.struct([("x", S)]))],
            schema=pa.schema(
                [pa.field("a", pa.struct([("x", S)]), nullable=False)],
                metadata={"k": "v"},
            ),
        ),
    )


def test_runs_of_levels_and_indices(check):
    """The runs of the levels and indices, around every length that ends one."""
    for k in (
        1,
        2,
        7,
        8,
        9,
        15,
        16,
        17,
        63,
        64,
        503,
        504,
        505,
        511,
        512,
        513,
        1016,
        4096,
    ):
        check(
            f"runs of {k}, alternating",
            one([None if i % 2 else "a" for i in range(k)], S),
        )
        check(f"runs of {k}, then a tail", one(["a"] * k + ["b"] * 3 + [None] * k, S))
        check(
            f"runs of {k} after packed ones",
            one([i % 3 for i in range(504)] + [1] * k + [0, 1, 2] * k, I),
        )


def test_the_dictionary_sample(check):
    """The dictionary's sample (128 at least, three quarters distinct at most, of 16,384)."""
    for k in (95, 96, 97, 127, 128, 129):
        check(f"{k} distinct of 128", one([str(min(i, k)) for i in range(128)], S))
        check(f"{k} distinct of 127", one([min(i, k) for i in range(127)], I))
    for k in (12_287, 12_288, 12_289, 16_384):
        for rest in (0, 1, 5000):
            check(
                f"{k} distinct of 16,384 and {rest}",
                one([min(i, k) for i in range(16_384)] + list(range(rest)), I),
            )


def test_more_than_a_page(check):
    """Data pages and dictionaries over a page (arrow-rs's own writer)."""
    big = "x" * 900
    check("a PLAIN page", one([f"{i}{big}" for i in range(3000)], S))
    check("a dictionary page", one([f"{i // 2}{big}" for i in range(6000)], S))
    check(
        "a dictionary page within the sample",
        one([f"{i % 1500}{big}" for i in range(16_000)], S),
    )
    check(
        "a dictionary page within the sample, then distinct",
        one([f"{i}{big}" for i in range(1300)] + ["y"] * 200, S),
    )
    check("one value over a page", one(["z" * (1 << 21), None, "a"], S))
    check("a page of words", one([i * 7 for i in range(120_000)] + [1] * 2_880, I))
    check(
        "a page of indices",
        one([[i % 5000 for i in range(j, j + 60)] for j in range(12_000)], L(I)),
    )
    check(
        "nested, over a page",
        one(
            [
                [{"x": f"{i}{big}"}, None, {"x": None}] if i % 3 else None
                for i in range(3000)
            ],
            L(pa.struct([("x", S)])),
        ),
    )
    for size in range(1040, 1052):  # (1 MiB of 1,000 entries, just under and over)
        check(
            f"a dictionary of 1,000 of {size}",
            one([f"{i % 1000:04}".ljust(size, "k") for i in range(2000)], S),
        )
    check(
        "DELTA_BYTE_ARRAY",
        one(
            [
                f"Q{i // 5}$" + f"{i * 2654435761 % 2**32:08X}" * 4
                for i in range(50_000)
            ],
            S,
            "statement_id",
        ),
    )


def test_statistics(check):
    """Statistics."""
    for c in ("a", "é", "漢", "😀", "\x7f", "\u07ff", "\ud7ff", "\uffff", "\U0010ffff"):
        for lead in range(4):
            for k in (59, 60, 61, 62, 63, 64, 65, 66):
                check(
                    f"{c!r} {k} times after {lead}",
                    one(["b" * lead + (c * k)[:k], "c" * lead + c * k], S),
                )
    check(
        "only the highest code points", one(["\U0010ffff" * 40, "\U0010ffff" * 41], S)
    )
    check("empty strings", one(["", None, ""], S))
    check("integers' ends", one([2**63 - 1, -(2**63), 0, -1], I))
    for name, fs in {
        "zeros": [0.0, -0.0],
        "zeros the other way": [-0.0, 0.0],
        "infinities": [float("inf"), -float("inf"), 1.0],
        "NaN": [float("nan"), 1.0, None],
        "only NaN": [float("nan")] * 3,
        "tiny": [5e-324, -5e-324],
    }.items():
        check(name, one(fs * 200, F))
        check(f"{name}, once", one(fs, F))


OTHERS = {
    "int32": lambda n: pa.array([i % 9 for i in range(n)], pa.int32()),
    "uint64": lambda n: pa.array(range(n), pa.uint64()),
    "bool": lambda n: pa.array([i % 3 == 0 for i in range(n)]),
    "float": lambda n: pa.array([i / 4 for i in range(n)], pa.float32()),
    "timestamp": lambda n: pa.array(range(n), pa.timestamp("us")),
    "decimal": lambda n: pa.array(range(n), pa.int64()).cast(pa.decimal128(21, 2)),
    "binary": lambda n: pa.array([b"%d" % i for i in range(n)], pa.large_binary()),
    "string view": lambda n: pa.array([str(i % 9) for i in range(n)], pa.string_view()),
    "dictionary": lambda n: pa.array(
        [str(i % 9) for i in range(n)]
    ).dictionary_encode(),
    "fixed list": lambda n: pa.array([[i, None] for i in range(n)], pa.list_(I, 2)),
    "map": lambda n: pa.array(
        [[(str(i), i)] * (i % 3) for i in range(n)], pa.map_(pa.string(), I)
    ),
    "list of int32": lambda n: pa.array(
        [[i] * (i % 3) for i in range(n)], L(pa.int32())
    ),
    "json": lambda n: pa.array([str(i) for i in range(n)], pa.json_()),
}


@pytest.mark.parametrize("name", OTHERS)
def test_other_types_beside_shared_ones(check, tmp_path, name):
    """A type left to arrow-rs, on its own, in a struct and in a list of structs."""
    n = 1200
    other = OTHERS[name](n)
    beside = [
        pa.array([str(i % 50) for i in range(n)], S),
        other,
        pa.array(range(n), I),
    ]
    mask = pa.array([i % 7 == 2 for i in range(n)])
    struct = pa.StructArray.from_arrays(beside, names=["s", "x", "i"], mask=mask)
    lists = pa.LargeListArray.from_arrays(pa.array(range(0, n + 1, 2), I), struct)
    flat = pa.table({"s": beside[0], "x": other, "i": beside[2], "a": struct})
    check(name, flat)
    check(name, pa.table({"a": lists}))
    check(name, pa.table({"a": lists}), row_group_size=250)
    names = pq_glue.unshared_columns(flat.schema)
    if (
        name == "json"
    ):  # (strings to Arrow: the column is found to be JSON, if it is, as written)
        assert names == []
    else:
        assert names
        assert all(c.split(".")[0] == "x" or c.startswith("a.x") for c in names)
        nested = pq_glue.unshared_columns(pa.schema([("a", lists.type)]))
        assert nested
        assert all(c.startswith("a.list.element.x") for c in nested)
    path = tmp_path / "read.parquet"
    pq_glue.write_parquet(flat, path, shared_levels=True)
    if name == "fixed list":  # (pyarrow before 26 reads no null ones, its own included)
        read = pl.read_parquet(path).to_arrow()
    else:
        read = pq.read_table(path)
    assert read.to_pylist() == flat.to_pylist()


def test_unshared_columns():
    """None in a schema of the types it is for, and other data refused."""
    assert (
        pq_glue.unshared_columns(pa.schema([("refs", REFS), ("id", pa.string())])) == []
    )
    xs = pa.schema([("xs", pa.list_(pa.bool_()))])
    assert pq_glue.unshared_columns(xs) == ["xs.list.element"]
    assert pq_glue.unshared_columns(xs, spec_names=False) == ["xs.list.item"]
    with pytest.raises(TypeError, match="__arrow_c_schema__"):
        pq_glue.unshared_columns({"a": "b"})


def test_options(check):
    """Every option it goes with, and those it has no effect with."""
    n = 6000
    table = pa.table(
        {
            "id": pa.array([f"Q{i // 3}" for i in range(n)], S),
            "statement_id": pa.array(
                [f"Q{i // 3}${i * 2654435761 % 2**32:08X}" for i in range(n)], S
            ),
            "refs": pa.array(
                [[{"hash": str(i % 40)}] * (i % 3) for i in range(n)], REFS
            ),
        }
    )
    for options in [
        {"engine": "native"},
        {"max_workers": 3},
        {"row_group_size": 1000},
        {"row_group_size": 1000, "adaptive_dictionary": False},
        {"compression_level": 7},
        {"compression": "snappy"},
        {"compression": "none"},
        {"spec_names": False},
        {"adaptive_dictionary": False},
        {"sorting_columns": ["id", ("statement_id", True, True)]},
        {"column_encoding": {"statement_id": "DELTA_BYTE_ARRAY"}},
        {"column_encoding": {"refs.list.element.hash": "PLAIN"}, "row_group_size": 999},
        {"content_defined_chunking": True},
    ]:
        check(f"{options}", table, **options)
    with pytest.raises(ValueError, match="shared levels"):
        pq_glue.write_parquet(table, "x.parquet", engine="pyarrow", shared_levels=True)


def test_no_rows(check):
    """No rows, and no columns."""
    check("no rows", one([], S))
    check("no rows, nested", one([], REFS))
    check("no columns", pa.table({}))


def test_a_type_that_parquet_lacks(tmp_path):
    """Fails as without it, and leaves no file."""
    table = pa.table({"s": ["a"], "x": pa.nulls(1, pa.month_day_nano_interval())})
    path = tmp_path / "out.parquet"
    errors = []
    for shared_levels in (False, True):
        with pytest.raises(ValueError) as e:
            pq_glue.write_parquet(table, path, shared_levels=shared_levels)
        errors.append(str(e.value))
        assert not path.exists()
    assert errors[0] == errors[1]


def test_a_path_that_cannot_be_written(tmp_path):
    """An OSError, as without it."""
    with pytest.raises(OSError):
        pq_glue.write_parquet(one([1], I), tmp_path / "no" / "a", shared_levels=True)


def test_large_row_groups(check):
    """A row group of more rows than a level's run or a batch's."""
    n = 1_100_000
    lists = pa.LargeListArray.from_arrays(
        pa.array(range(0, n + 1, 11), I), pa.array([i // 1000 for i in range(n)], I)
    )
    check("lists", pa.table({"a": lists}))
    check("over a row group", pa.table({"a": pa.array([None, "b"] * (n // 2), S)}))


OTHER = [pa.int32(), pa.bool_(), pa.large_binary()]


def random_field(r: random.Random, name: str, depth: int) -> pa.Field:
    """Make a field of a random type."""
    kind = r.random()
    if depth and kind < 0.3:
        t = r.choice((L, pa.list_))(random_field(r, "item", depth - 1))
    elif depth and kind < 0.6:
        t = pa.struct(
            [random_field(r, f"f{i}", depth - 1) for i in range(r.randint(1, 4))]
        )
    else:
        t = r.choice([S, S, S, I, F, N, pa.string(), *OTHER])
    return pa.field(name, t, nullable=t == N or r.random() < 0.95)


def random_values(r: random.Random, field: pa.Field, n: int) -> list:
    """Make `n` values for `field`.

    From few or many distinct ones, with few or many nulls, in runs
    or not.
    """
    t = field.type
    nulls = r.choice([0, 0, 0.02, 0.5, 0.97, 1]) if field.nullable else 0
    if pa.types.is_null(t):
        return [None] * n
    if pa.types.is_large_list(t) or pa.types.is_list(t):
        sizes = [r.choice((0, 1, 1, 1, 2, 5)) for _ in range(n)]
        items = iter(random_values(r, t.value_field, sum(sizes)))
        out = [[next(items) for _ in range(s)] for s in sizes]
    elif pa.types.is_struct(t):
        columns = [random_values(r, f, n) for f in t]
        out = (
            [dict(zip([f.name for f in t], row)) for row in zip(*columns)] if n else []
        )
    else:
        distinct = r.choice((1, 2, 3, 40, 300, 70_000))
        few = r.random() < 0.3
        value = {
            pa.int32(): lambda i: i,
            pa.bool_(): lambda i: i % 2 == 0,
            pa.large_binary(): lambda i: b"%d" % i,
            pa.string(): lambda i: f"P{i}",
            S: lambda i: (
                ("http://www.wikidata.org/entity/Q" if few else "")
                + str(i) * r.choice((1, 1, 1, 30))
            ),
            I: lambda i: i - distinct // 2,
            F: lambda i: (i - distinct // 2) / 8,
        }[t]
        out, last = [], None
        runs = r.random() < 0.5
        for _ in range(n):
            if not runs or last is None or r.random() < 0.1:
                last = value(r.randrange(distinct))
            out.append(last)
    return [None if nulls and r.random() < nulls else v for v in out]


def test_random_tables(check):
    """Random tables of random schemas, in random batches, with random options."""
    for k in range(SEED, SEED + RANDOM):
        r = random.Random(k)
        fields = [random_field(r, f"c{i}", 4) for i in range(r.randint(1, 4))]
        n = r.choice((1, 5, 130, 1000, 1000, 6000))
        table = pa.table(
            [pa.array(random_values(r, f, n), f.type) for f in fields],
            schema=pa.schema(fields),
        )
        cuts = sorted(r.randint(0, n) for _ in range(r.randint(0, 5)))
        parts = [table.slice(a, b - a) for a, b in zip([0, *cuts], [*cuts, n])]
        if (
            len(parts) > 1 and r.random() < 0.3
        ):  # rows left out, as a row group's slices leave them
            parts.pop(r.randrange(len(parts)))
        table = pa.Table.from_batches(
            [b for p in parts for b in p.to_batches()], table.schema
        )
        options = {
            "row_group_size": r.choice((None, None, None, max(n // 3, 1))),
            "spec_names": r.random() < 0.7,
            "adaptive_dictionary": r.random() < 0.8,
        }
        check(f"random table {k}, {options}: {table.schema}", table, **options)


def test_readers_agree(tmp_path):
    """The values read back are those written, whoever reads."""
    n = 3000
    rows = [
        [{"hash": str(i % 70), "snaks": [{"key": "P1", "value": [None]}] * (i % 2)}]
        * (i % 4)
        for i in range(n)
    ]
    table = pa.table({"id": pa.array(range(n), I), "refs": pa.array(rows, REFS)})
    path = tmp_path / "a.parquet"
    pq_glue.write_parquet(table, path, shared_levels=True)
    assert pq.read_table(path).equals(table)
    assert pq_glue.read_parquet(path).equals(table)
    assert pl.read_parquet(path).equals(pl.DataFrame(table))


@pytest.mark.parametrize("rows", [0, 1, 3000, 20_000])
def test_structs_by_number(tmp_path, rows):
    """A dictionary of structs is written as its values, whatever encodes it."""
    rng = random.Random(rows)
    values = [
        {
            "hash": f"h{i}",
            "snaks": [
                {
                    "key": f"P{k}",
                    "value": [
                        {
                            "property": rng.choice([f"P{k}", None]),
                            "datavalue": rng.choice([None, {"n": i % 7, "x": i / 4}]),
                        }
                        for _ in range(rng.randint(0, 3))
                    ],
                }
                for k in range(rng.randint(0, 3))
            ],
        }
        for i in range(50)
    ]
    held = pa.array(values, REFS.value_type)
    lengths = [rng.choice([0, 1, 1, 4]) for _ in range(rows)]
    offsets = pa.array([0, *itertools.accumulate(lengths)], pa.int64())
    keys = pa.array([rng.randrange(50) for _ in range(sum(lengths))], pa.int32())
    by_number = pa.DictionaryArray.from_arrays(keys, held)
    ids = pa.array([f"Q{i}" for i in range(rows)], S)

    def table(items: pa.Array) -> pa.Table:
        return pa.table(
            {"id": ids, "refs": pa.LargeListArray.from_arrays(offsets, items)}
        )

    written_out = table(held.take(keys))

    def check(name: str, **options) -> None:
        ours, theirs = tmp_path / "ours.parquet", tmp_path / "theirs.parquet"
        pq_glue.write_parquet(table(by_number), ours, **options)
        pq_glue.write_parquet(written_out, theirs, **options)
        assert ours.read_bytes() == theirs.read_bytes(), f"{name}: another file"

    check("shared", shared_levels=True)
    check("not shared")
    check("one thread", engine="native")
    check("row groups", shared_levels=True, row_group_size=700)
