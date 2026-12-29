//! Row groups encoded with their levels shared ([`super::WriteOptions::shared_levels`]): the
//! files arrow-rs's column writers write, byte for byte, for a fraction of the CPU where many
//! leaf columns lie under a few lists and structs.
//!
//! arrow-rs computes and encodes the repetition and definition levels of each leaf column on
//! its own. Here
//!
//! - levels are computed once for each list or struct ([`Node`]) and shared by the leaves
//!   under it, encoded once where the leaves' levels are the same;
//! - the values hashed to decide whether a column takes a dictionary are the dictionary;
//! - a page's min and max come from its dictionary's entries, each compared once.
//!
//! With content-defined chunking a column has the pages its own values and levels say
//! ([`super::chunker`]). Columns with no values under one list or struct have the same levels
//! and so the same pages, which are found, encoded and compressed once.
//!
//! Only the plain case is encoded here: strings, 64-bit integers and floats, and nulls,
//! under structs and lists, in one data page to a column or those of content-defined chunking
//! (each under arrow-rs's limit of 1 MiB), with a dictionary under its limit of 1 MiB or none. Whatever else there is goes to
//! arrow-rs's own column writers ([`encode_by_arrow_rs`]) by itself, the columns beside it
//! still encoded here: a column of another type (with all that is under it), one with a page over
//! the limit, one with an encoding of its own or a NaN. So arrow-rs keeps the rules on where a
//! page ends and on every type not named above.
//!
//! A dictionary of structs or lists ([`super::plain_schema`]) is walked by its keys: a value
//! that many rows have is in memory once, its levels are read and its strings hashed from
//! there, and only the levels and the indices are written out for each row that has it.
//!
//! What is repeated from arrow-rs is what `tests::same_files` compares, file by file, with
//! the arrow-rs in Cargo.lock. Another version may choose other bytes for the same values, as
//! 60.2.0 did (it moved the dictionary page to the front of a chunk's encoding statistics):
//! the files written here are as valid with it, and the test says where they differ.

use std::borrow::Cow;
use std::cell::RefCell;
use std::io::Write;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array, ArrayRef, GenericListArray, OffsetSizeTrait, RecordBatch, StructArray};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field, FieldRef, Fields, Schema, SchemaRef};
use arrow_select::take::take;
use bytes::Bytes;
use parquet::arrow::arrow_writer::{compute_leaves, ArrowColumnChunk};
use parquet::arrow::{ArrowSchemaConverter, ArrowWriter};
use parquet::basic::{
    BoundaryOrder, Compression, Encoding, EncodingMask, LogicalType, PageType, Type,
};
use parquet::column::page::{CompressedPage, Page, PageWriter};
use parquet::column::writer::ColumnCloseResult;
use parquet::data_type::ByteArray;
use parquet::errors::{ParquetError, Result};
use parquet::file::metadata::{
    ColumnChunkMetaData, ColumnIndexBuilder, LevelHistogram, OffsetIndexBuilder, PageEncodingStats,
};
use parquet::file::properties::{CdcOptions, WriterProperties};
use parquet::file::statistics::{Statistics, ValueStatistics};
use parquet::file::writer::{SerializedPageWriter, TrackedWrite};
use parquet::schema::types::ColumnDescPtr;
use rayon::prelude::*;
use rustc_hash::FxHashSet;

use super::chunker::Chunker;
use super::{plain_field, plain_type, DICTIONARY_SAMPLE, SAMPLE_MIN};
use crate::input::Input;

/// arrow-rs's limits on a data page's and a dictionary page's bytes, and the length its
/// statistics' strings are cut to
const PAGE_LIMIT: usize = 1024 * 1024;
const STAT_BYTES: usize = 64;

/// The levels of lists and structs deeper than this are arrow-rs's to compute (a level is a
/// byte here, and each list adds up to two)
const DEEPEST: u8 = 100;

/// Whether each leaf column of `schema` is of a type encoded here, in Parquet's order, and
/// so that levels are shared for it.
pub(super) fn encoded_types(schema: &SchemaRef) -> Result<Vec<bool>> {
    fn add(field: &Field, encoded: &mut Vec<bool>) -> Result<()> {
        match field.data_type() {
            DataType::Struct(fields) if !fields.is_empty() => {
                fields.iter().try_for_each(|f| add(f, encoded))
            }
            DataType::List(item) | DataType::LargeList(item) => add(item, encoded),
            t if is_leaf(t) => {
                encoded.push(true);
                Ok(())
            }
            _ => {
                let one = Schema::new(vec![field.clone()]);
                let columns = ArrowSchemaConverter::new().convert(&one)?.num_columns();
                encoded.resize(encoded.len() + columns, false);
                Ok(())
            }
        }
    }
    let mut encoded = Vec::new();
    for field in schema.fields() {
        add(field, &mut encoded)?;
    }
    Ok(encoded)
}

/// Whether what [`super::unrepeated_leaves`] would say of a file's one row group can be found
/// while it is encoded: if its leaf columns are all of the types encoded here, no two of one
/// path.
pub(super) fn samples(schema: &SchemaRef) -> bool {
    let Ok(descr) = ArrowSchemaConverter::new().convert(schema) else {
        return false;
    };
    let mut paths = FxHashSet::default();
    encoded_types(schema).is_ok_and(|e| e.into_iter().all(|e| e))
        && descr
            .columns()
            .iter()
            .all(|c| paths.insert(c.path().string()))
}

fn is_leaf(t: &DataType) -> bool {
    use DataType::*;
    matches!(t, Null | Utf8 | LargeUtf8 | Int64 | Float64)
}

/// Write `row_groups` to `file`: what that [`super::write_columns`] writes, `props`
/// compressing with zstd, or `ArrowWriter` with content-defined chunking (for one row group,
/// of one record batch: arrow-rs's chunker starts each batch afresh, and goes on from one row
/// group to the next). `schema` is the file's, and a nested column it has may be a dictionary's
/// in the batches. With `sample` (for one row group), `props` do not say which leaf
/// columns take no dictionary, and that is decided here.
///
/// As there, up to a row group per thread is encoded at a time, each column a task. Returns
/// `file`, and how many column chunks were arrow-rs's to encode.
pub(super) fn write<W: Write + Send>(
    file: W,
    schema: &SchemaRef,
    row_groups: &[Vec<RecordBatch>],
    props: &WriterProperties,
    sample: bool,
) -> Result<(W, usize)> {
    debug_assert!(
        props.content_defined_chunking().is_none()
            || row_groups.is_empty()
            || (!sample && matches!(row_groups, [batches] if batches.len() == 1))
    );
    let mut by_arrow_rs = 0;
    let file = ArrowWriter::try_new(file, schema.clone(), Some(props.clone()))?;
    let (mut file, _) = file.into_serialized_writer()?;
    let descr = file.schema_descr().columns().to_vec();
    for groups in row_groups.chunks(rayon::current_num_threads().max(1)) {
        // Each top-level column's levels, then every part of it a task of its own
        let parts: Vec<Vec<Vec<Column>>> = groups
            .par_iter()
            .map(|batches| {
                (0..schema.fields().len())
                    .into_par_iter()
                    .with_max_len(1)
                    .map(|c| {
                        let arrays: Vec<ArrayRef> =
                            batches.iter().map(|b| b.column(c).clone()).collect();
                        // (whole, as arrow-rs's arrays are not cut where they break its rules)
                        if arrays.iter().any(|a| required_nulls(schema.field(c), a)) {
                            return vec![Column::Other(vec![c])];
                        }
                        let root = Arc::new(Node::root(&arrays));
                        let mut columns = Vec::new();
                        walk(
                            schema.field(c),
                            arrays,
                            &root,
                            None,
                            &mut vec![c],
                            &mut columns,
                        );
                        columns
                    })
                    .collect()
            })
            .collect();
        let mut tasks: Vec<(usize, usize, Column)> = Vec::new();
        for (g, columns) in parts.into_iter().enumerate() {
            let mut at = 0;
            for column in columns.into_iter().flatten() {
                let leaves = match &column {
                    Column::Leaf(_) => 1,
                    Column::Other(route) => {
                        let cut = cut_schema(schema, route);
                        let coerce = props.coerce_types();
                        let converter = ArrowSchemaConverter::new().with_coerce_types(coerce);
                        converter.convert(&cut)?.num_columns()
                    }
                };
                tasks.push((g, at, column));
                at += leaves;
            }
            if at != descr.len() {
                let what = format!("{at} leaf arrays for {} Parquet columns", descr.len());
                return Err(ParquetError::General(what));
            }
        }
        let chunks: Vec<(usize, Chunk)> = tasks
            .into_par_iter()
            .with_max_len(1)
            .map(|(g, at, column)| {
                let chunk = match column {
                    Column::Leaf(leaf) => {
                        one_leaf(schema, &groups[g], &leaf, &descr[at], props, sample)?
                    }
                    Column::Other(route) => {
                        let props = props.clone();
                        encode_by_arrow_rs(schema, &groups[g], &route, props, sample)?
                    }
                };
                Ok((g, chunk))
            })
            .collect::<Result<_>>()?;
        let mut chunks = chunks.into_iter().peekable();
        for g in 0..groups.len() {
            let mut group = file.next_row_group()?;
            while let Some((_, chunk)) = chunks.next_if(|(of, _)| *of == g) {
                match chunk {
                    Chunk::Shared(bytes, close) => group.append_column(&bytes, *close)?,
                    Chunk::ArrowRs(chunks) => {
                        by_arrow_rs += chunks.len();
                        for chunk in chunks {
                            chunk.append_to_row_group(&mut group)?;
                        }
                    }
                    Chunk::ArrowRsFile(bytes, columns) => {
                        by_arrow_rs += columns.len();
                        for close in columns {
                            group.append_column(&bytes, close)?;
                        }
                    }
                }
            }
            group.close()?;
        }
    }
    Ok((file.into_inner()?, by_arrow_rs))
}

/// An encoded column chunk, or those of all the leaf columns of a type not encoded here
enum Chunk {
    Shared(Bytes, Box<ColumnCloseResult>),
    ArrowRs(Vec<ArrowColumnChunk>),
    /// The same in a file of their own
    ArrowRsFile(Bytes, Vec<ColumnCloseResult>),
}

/// A leaf column's chunk, encoded here if it can be
fn one_leaf(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    leaf: &Leaf,
    descr: &ColumnDescPtr,
    props: &WriterProperties,
    sample: bool,
) -> Result<Chunk> {
    let path = descr.path();
    let mut props = props.clone();
    if props.encoding(path).is_none() {
        let known = (!sample).then(|| props.dictionary_enabled(path));
        let cdc = props.content_defined_chunking();
        let dictionary = match encode(leaf, descr, props.compression(path), known, cdc)? {
            Encoded::Chunk(bytes, close) => return Ok(Chunk::Shared(bytes, close)),
            Encoded::ForArrowRs { dictionary } => dictionary,
        };
        let builder = props.into_builder();
        props = builder
            .set_column_dictionary_enabled(path.clone(), dictionary)
            .build();
    }
    encode_by_arrow_rs(schema, batches, &leaf.route, props, false)
}

// ---------------------------------------------------------------------------- levels

/// The levels of a list's items or a struct's fields, for all the row group: what every
/// leaf under it starts from. An entry whose definition level is `present` stands for an
/// element of the arrays below, the next one in order; any other is a null or an empty
/// list further up.
struct Node {
    rep: Arc<Rep>,
    def: Vec<u8>,
    present: u8,
    parts: Vec<Part>,
    /// The definition levels encoded for a leaf whose every element here is null, and for
    /// one with no nulls (if it may not have any, and if it may)
    nulls: OnceLock<Levels>,
    valid: [OnceLock<Levels>; 2],
    /// What `met` finds
    met: OnceLock<Vec<Vec<u32>>>,
    /// With content-defined chunking, the pages of a leaf whose every element here is null
    null_pages: OnceLock<Vec<PageLevels<'static>>>,
    /// Those pages compressed: for a column with no dictionary, and for one with
    null_data: [OnceLock<Option<Vec<Bytes>>>; 2],
}

/// The repetition levels, shared by the structs of one list
struct Rep {
    max: u8,
    levels: Vec<u8>,
    encoded: OnceLock<Levels>,
}

/// One record batch's share of a [`Node`]
struct Part {
    /// Entries of `def`, and those of them present
    entries: usize,
    elements: usize,
    /// The elements' indexes in this batch's arrays: from `first` up, or as listed (in any
    /// order, and an index more than once, under a dictionary)
    first: usize,
    listed: Option<Vec<u32>>,
}

/// Encoded levels (RLE, with the length before them) and how many there are of each
#[derive(Clone)]
struct Levels {
    bytes: Vec<u8>,
    counts: Vec<i64>,
}

/// A data page's levels (none of a kind the column does not have)
struct PageLevels<'a> {
    entries: usize,
    rep: Option<Cow<'a, Levels>>,
    def: Option<Cow<'a, Levels>>,
}

impl PageLevels<'_> {
    /// How many entries are values
    fn values(&self) -> usize {
        let last = |def: &Cow<Levels>| *def.counts.last().unwrap() as usize;
        self.def.as_ref().map_or(self.entries, last)
    }

    fn rows(&self) -> usize {
        let first = |rep: &Cow<Levels>| rep.counts[0] as usize;
        self.rep.as_ref().map_or(self.entries, first)
    }

    /// The page's bytes, up to its values
    fn bytes(&self) -> Vec<u8> {
        let encoded = |levels: &'_ Option<Cow<Levels>>| match levels {
            Some(levels) => levels.bytes.clone(),
            None => Vec::new(),
        };
        let mut bytes = encoded(&self.rep);
        if let Some(def) = &self.def {
            bytes.extend_from_slice(&def.bytes);
        }
        bytes
    }
}

impl Node {
    fn new(rep: Arc<Rep>, def: Vec<u8>, present: u8, parts: Vec<Part>) -> Self {
        let (nulls, valid, met, null_pages, null_data) = Default::default();
        Node {
            rep,
            def,
            present,
            parts,
            nulls,
            valid,
            met,
            null_pages,
            null_data,
        }
    }

    fn root(arrays: &[ArrayRef]) -> Self {
        let rows = arrays.iter().map(|a| a.len()).sum();
        let parts = arrays
            .iter()
            .map(|a| Part {
                entries: a.len(),
                elements: a.len(),
                first: 0,
                listed: None,
            })
            .collect();
        let rep = Rep {
            max: 0,
            levels: Vec::new(),
            encoded: OnceLock::new(),
        };
        Node::new(Arc::new(rep), vec![0; rows], 0, parts)
    }

    /// The node for the values of a dictionary, whose keys are the elements here (none null)
    fn values(&self, keys: &[Vec<usize>]) -> Node {
        let parts = self.parts.iter().zip(keys);
        let parts = parts.map(|(part, keys)| Part {
            entries: part.entries,
            elements: part.elements,
            first: 0,
            listed: Some(part.elements().map(|i| keys[i] as u32).collect()),
        });
        let parts = parts.collect();
        Node::new(self.rep.clone(), self.def.clone(), self.present, parts)
    }

    /// The node for the fields of `arrays`, structs that are the elements here
    fn fields(&self, arrays: &[ArrayRef], nullable: bool) -> Node {
        if !nullable {
            // As its parent's, but for its own caches
            let parts = self.parts.iter().map(Part::copy).collect();
            return Node::new(self.rep.clone(), self.def.clone(), self.present, parts);
        }
        let nulls: Vec<Option<&NullBuffer>> = arrays.iter().map(|a| some_nulls(a)).collect();
        let def = self.def_below(&nulls);
        let parts = self
            .parts
            .iter()
            .zip(&nulls)
            .map(|(part, nulls)| match nulls {
                None => part.copy(),
                Some(nulls) => part.select(|i| nulls.is_valid(i)),
            });
        let parts = parts.collect();
        Node::new(self.rep.clone(), def, self.present + 1, parts)
    }

    /// The node for the items of `arrays`, lists that are the elements here; None if a
    /// null list has items, or there are more than are numbered here
    fn items<O: OffsetSizeTrait>(&self, arrays: &[ArrayRef], nullable: bool) -> Option<Node> {
        let lists: Vec<&GenericListArray<O>> = arrays.iter().map(|a| a.as_list::<O>()).collect();
        let empty = self.present + nullable as u8;
        let (first_rep, item_rep) = (self.rep.max, self.rep.max + 1);
        let size = self.def.len() + lists.iter().map(|l| l.values().len()).sum::<usize>();
        let (mut rep, mut def) = (Vec::with_capacity(size), Vec::with_capacity(size));
        if lists.iter().any(|l| l.values().len() > u32::MAX as usize) {
            return None;
        }
        let mut parts = Vec::with_capacity(self.parts.len());
        let mut at = 0;
        for (part, list) in self.parts.iter().zip(&lists) {
            let start = def.len();
            let offsets = list.offsets();
            let nulls = some_nulls(*list);
            let mut runs: Vec<(usize, usize)> = Vec::new();
            let mut elements = part.elements();
            for entry in at..at + part.entries {
                let r = if first_rep == 0 {
                    0
                } else {
                    self.rep.levels[entry]
                };
                if self.def[entry] != self.present {
                    rep.push(r);
                    def.push(self.def[entry]);
                    continue;
                }
                let i = elements.next().expect("an element for each entry present");
                let (from, to) = (offsets[i].as_usize(), offsets[i + 1].as_usize());
                if nulls.is_some_and(|n| n.is_null(i)) {
                    if to > from {
                        return None;
                    }
                    rep.push(r);
                    def.push(self.present);
                } else if to == from {
                    rep.push(r);
                    def.push(empty);
                } else {
                    rep.push(r);
                    rep.resize(rep.len() + to - from - 1, item_rep);
                    def.resize(def.len() + to - from, empty + 1);
                    match runs.last_mut() {
                        Some(run) if run.1 == from => run.1 = to,
                        _ => runs.push((from, to)),
                    }
                }
            }
            at += part.entries;
            let elements = runs.iter().map(|(a, b)| b - a).sum();
            parts.push(Part {
                entries: def.len() - start,
                elements,
                first: runs.first().map_or(0, |r| r.0),
                listed: (runs.len() > 1)
                    .then(|| runs.iter().flat_map(|&(a, b)| a as u32..b as u32).collect()),
            });
        }
        let rep = Rep {
            max: item_rep,
            levels: rep,
            encoded: OnceLock::new(),
        };
        Some(Node::new(Arc::new(rep), def, empty + 1, parts))
    }

    /// The definition levels of nullable elements, one higher where they are not null
    fn def_below(&self, nulls: &[Option<&NullBuffer>]) -> Vec<u8> {
        let mut def = Vec::with_capacity(self.def.len());
        let mut at = 0;
        for (part, nulls) in self.parts.iter().zip(nulls) {
            let entries = &self.def[at..at + part.entries];
            at += part.entries;
            match (nulls, &part.listed) {
                (None, _) => def.extend(entries.iter().map(|&d| d + (d == self.present) as u8)),
                (Some(nulls), None) => {
                    // The bit past the last element is never counted: `& p`
                    let (bits, last) = (nulls.inner(), nulls.len() - 1);
                    let mut i = part.first;
                    def.extend(entries.iter().map(|&d| {
                        let p = d == self.present;
                        let valid = bits.value(i.min(last));
                        i += p as usize;
                        d + (p & valid) as u8
                    }));
                }
                (Some(_), Some(listed)) if listed.is_empty() => def.extend(entries),
                (Some(nulls), Some(listed)) => {
                    // (likewise)
                    let (bits, last) = (nulls.inner(), listed.len() - 1);
                    let mut k = 0;
                    def.extend(entries.iter().map(|&d| {
                        let p = d == self.present;
                        let valid = bits.value(listed[k.min(last)] as usize);
                        k += p as usize;
                        d + (p & valid) as u8
                    }));
                }
            }
        }
        def
    }

    /// The same where none is null
    fn def_below_all(&self, nullable: bool) -> Vec<u8> {
        match nullable {
            true => self.def_below(&vec![None; self.parts.len()]),
            false => self.def.clone(),
        }
    }

    /// Each part's elements, each once, in the order the entries first have them, for the leaves under a dictionary,
    /// whose arrays are as long as `arrays`
    fn met(&self, arrays: &[ArrayRef]) -> &[Vec<u32>] {
        self.met.get_or_init(|| {
            let met = |(part, array): (&Part, &ArrayRef)| {
                let (mut firsts, mut seen) = (Vec::new(), vec![false; array.len()]);
                for i in part.elements() {
                    if !std::mem::replace(&mut seen[i], true) {
                        firsts.push(i as u32);
                    }
                }
                firsts
            };
            self.parts.iter().zip(arrays).map(met).collect()
        })
    }

    fn rep_levels(&self) -> &Levels {
        self.rep
            .encoded
            .get_or_init(|| encode_levels(&self.rep.levels, self.rep.max))
    }

    /// The one page of a leaf here whose definition levels, `def`, are at most `max_def`
    fn page<'a>(&'a self, def: &'a Levels, max_def: u8) -> PageLevels<'a> {
        PageLevels {
            entries: self.def.len(),
            rep: (self.rep.max > 0).then(|| Cow::Borrowed(self.rep_levels())),
            def: (max_def > 0).then_some(Cow::Borrowed(def)),
        }
    }

    /// Its pages, those after the first from the entries `starts`
    fn pages(&self, def: &[u8], max_def: u8, starts: &[usize]) -> Vec<PageLevels<'static>> {
        let ends = starts.iter().copied().chain([def.len()]);
        let mut from = 0;
        ends.map(|to| {
            let page = std::mem::replace(&mut from, to)..to;
            let encoded =
                |levels: &[u8], max| Cow::Owned(encode_levels(&levels[page.clone()], max));
            PageLevels {
                entries: page.len(),
                rep: (self.rep.max > 0).then(|| encoded(&self.rep.levels, self.rep.max)),
                def: (max_def > 0).then(|| encoded(def, max_def)),
            }
        })
        .collect()
    }
}

impl Part {
    fn copy(&self) -> Part {
        let &Part {
            entries,
            elements,
            first,
            ..
        } = self;
        Part {
            entries,
            elements,
            first,
            listed: self.listed.clone(),
        }
    }

    fn elements(&self) -> impl Iterator<Item = usize> + '_ {
        let listed = self.listed.as_deref();
        (0..self.elements).map(move |k| listed.map_or(self.first + k, |l| l[k] as usize))
    }

    fn select(&self, keep: impl Fn(usize) -> bool) -> Part {
        let listed: Vec<u32> = self
            .elements()
            .filter(|&i| keep(i))
            .map(|i| i as u32)
            .collect();
        let first = listed.first().map_or(0, |&i| i as usize);
        let run = listed
            .last()
            .is_none_or(|&l| l as usize + 1 == first + listed.len())
            && listed.windows(2).all(|w| w[1] == w[0] + 1);
        let elements = listed.len();
        Part {
            entries: self.entries,
            elements,
            first,
            listed: (!run).then_some(listed),
        }
    }
}

/// `array`'s nulls, if it has any
fn some_nulls(array: &dyn Array) -> Option<&NullBuffer> {
    array.nulls().filter(|n| n.null_count() > 0)
}

/// What a table's columns are encoded as
enum Column {
    Leaf(Leaf),
    /// The way to a field that is arrow-rs's to encode, with all that is under it
    Other(Vec<usize>),
}

/// A leaf column: its array in each batch, its node, and the way to it from the table
struct Leaf {
    node: Arc<Node>,
    arrays: Vec<ArrayRef>,
    nullable: bool,
    route: Vec<usize>,
    keyed: Option<Arc<Keyed>>,
}

/// A dictionary of structs or lists that leaves are under
struct Keyed {
    /// Each batch's keys and values, all it has
    keys: Vec<Vec<usize>>,
    values: Vec<ArrayRef>,
    /// The length of the way to it from the table
    depth: usize,
    /// Whether every key is a row's
    whole: bool,
}

impl Keyed {
    /// The dictionary that `arrays` are, for the elements of `node`; None if it has a null
    /// key, or more values than are numbered here
    fn new(arrays: &[ArrayRef], node: &Node, depth: usize) -> Option<Self> {
        let (mut keys, mut values) = (Vec::new(), Vec::new());
        for array in arrays {
            let array = array.as_any_dictionary();
            let (n, of) = (array.keys().len(), array.values());
            if array.keys().null_count() > 0 || of.len() > u32::MAX as usize {
                return None;
            }
            // (with no values there are no keys, which `normalized_keys` does not take)
            keys.push(if n == 0 {
                Vec::new()
            } else {
                array.normalized_keys()
            });
            values.push(of.clone());
        }
        let elements: usize = node.parts.iter().map(|p| p.elements).sum();
        Some(Keyed {
            whole: elements == keys.iter().map(Vec::len).sum::<usize>(),
            keys,
            values,
            depth,
        })
    }

    /// The lists on the way from batch `b`'s values to the leaf at `route`, and whether a
    /// struct on it is null somewhere
    fn lists(&self, b: usize, route: &[usize]) -> (Vec<&ArrayRef>, bool) {
        let (mut lists, mut nulls) = (Vec::new(), false);
        let (mut array, mut route) = (&self.values[b], &route[self.depth..]);
        loop {
            match array.data_type() {
                DataType::Struct(_) => {
                    nulls |= array.null_count() > 0;
                    array = array.as_struct().column(route[0]);
                    route = &route[1..];
                }
                DataType::List(_) | DataType::LargeList(_) => {
                    lists.push(array);
                    array = list_values(array);
                }
                _ => return (lists, nulls),
            }
        }
    }
}

/// The columns under `field`, in Parquet's order. A field is arrow-rs's if it is of a type
/// not encoded here, or a list that has items where it is null.
fn walk(
    field: &Field,
    arrays: Vec<ArrayRef>,
    node: &Arc<Node>,
    keyed: Option<&Arc<Keyed>>,
    route: &mut Vec<usize>,
    columns: &mut Vec<Column>,
) {
    let nullable = field.is_nullable();
    if node.present > DEEPEST {
        columns.push(Column::Other(route.clone()));
        return;
    }
    if arrays.iter().any(is_keyed) {
        // (one in another is arrow-rs's: `Keyed` counts on each key being one row's at most)
        let new = match keyed {
            None => Keyed::new(&arrays, node, route.len()),
            Some(_) => None,
        };
        match new {
            Some(new) => {
                let (node, values) = (Arc::new(node.values(&new.keys)), new.values.clone());
                walk(field, values, &node, Some(&Arc::new(new)), route, columns);
            }
            None => columns.push(Column::Other(route.clone())),
        }
        return;
    }
    let below = match field.data_type() {
        DataType::Struct(fields) if !fields.is_empty() => {
            let below = Arc::new(node.fields(&arrays, nullable));
            for (i, f) in fields.iter().enumerate() {
                let child = arrays.iter().map(|a| a.as_struct().column(i).clone());
                route.push(i);
                walk(f, child.collect(), &below, keyed, route, columns);
                route.pop();
            }
            return;
        }
        DataType::List(item) => node.items::<i32>(&arrays, nullable).map(|n| (item, n)),
        DataType::LargeList(item) => node.items::<i64>(&arrays, nullable).map(|n| (item, n)),
        t if is_leaf(t) => {
            let (node, route) = (node.clone(), route.clone());
            columns.push(Column::Leaf(Leaf {
                node,
                arrays,
                nullable,
                route,
                keyed: keyed.cloned(),
            }));
            return;
        }
        _ => None,
    };
    match below {
        Some((item, below)) => {
            let items = arrays.iter().map(|a| list_values(a).clone()).collect();
            walk(item, items, &Arc::new(below), keyed, route, columns)
        }
        None => columns.push(Column::Other(route.clone())),
    }
}

/// Whether a field of `array` that may not be null is, as Arrow lets it be where its parent
/// is
fn required_nulls(field: &Field, array: &ArrayRef) -> bool {
    if is_keyed(array) {
        return !field.is_nullable() && array.logical_null_count() > 0
            || required_nulls(field, array.as_any_dictionary().values());
    }
    !field.is_nullable() && array.logical_null_count() > 0
        || match field.data_type() {
            DataType::Struct(fields) => {
                let columns = array.as_struct().columns();
                fields
                    .iter()
                    .zip(columns)
                    .any(|(f, c)| required_nulls(f, c))
            }
            DataType::List(item) | DataType::LargeList(item) => {
                required_nulls(item, list_values(array))
            }
            _ => false,
        }
}

/// Whether `array` is a dictionary of structs or lists
fn is_keyed(array: &ArrayRef) -> bool {
    matches!(array.data_type(), DataType::Dictionary(_, v) if v.is_nested())
}

/// The items of a list array, of either width of offsets
fn list_values(array: &ArrayRef) -> &ArrayRef {
    match array.data_type() {
        DataType::List(_) => array.as_list::<i32>().values(),
        _ => array.as_list::<i64>().values(),
    }
}

/// Where the items of the lists `from..to` are among all the items
fn items_of(lists: &ArrayRef, from: usize, to: usize) -> (usize, usize) {
    fn at<O: OffsetSizeTrait>(lists: &ArrayRef, i: usize) -> usize {
        lists.as_list::<O>().value_offsets()[i].as_usize()
    }
    match lists.data_type() {
        DataType::List(_) => (at::<i32>(lists, from), at::<i32>(lists, to)),
        _ => (at::<i64>(lists, from), at::<i64>(lists, to)),
    }
}

fn bits(value: usize) -> usize {
    (usize::BITS - value.leading_zeros()) as usize
}

fn encode_levels(levels: &[u8], max: u8) -> Levels {
    let mut bytes = vec![0; 4];
    // (in 255s, which a byte counts, so the compiler counts many at once)
    let count = |l| {
        levels
            .chunks(255)
            .map(move |c| c.iter().map(|&v| (v == l) as u8).sum::<u8>())
    };
    let counts = (0..=max).map(|l| count(l).map(i64::from).sum()).collect();
    let width = bits(max as usize);
    let mut runs = Runs::new(&mut bytes, width);
    let mut at = 0;
    while let Some(group) = levels.get(at..at + 8) {
        let word = u64::from_le_bytes(group.try_into().unwrap());
        let same = (word & 0xff) * 0x0101_0101_0101_0101;
        if word != same {
            // Eight bytes' low `width` bits brought together, by pairs, fours and eights
            let twos = word & 0x00ff_00ff_00ff_00ff | (word & 0xff00_ff00_ff00_ff00) >> (8 - width);
            let fours =
                twos & 0xffff_0000_ffff | (twos & 0xffff_0000_ffff_0000) >> (16 - 2 * width);
            let packed = fours & 0xffff_ffff | (fours >> 32) << (4 * width);
            runs.packed(&packed.to_le_bytes()[..width]);
            at += 8;
            continue;
        }
        let (value, start) = (group[0], at);
        at += 8;
        while levels
            .get(at..at + 8)
            .is_some_and(|g| g == same.to_le_bytes())
        {
            at += 8;
        }
        while levels.get(at) == Some(&value) {
            at += 1;
        }
        runs.repeated(value as u64, at - start);
    }
    runs.finish(levels[at..].iter().map(|&v| v as u64));
    let len = (bytes.len() - 4) as u32;
    bytes[..4].copy_from_slice(&len.to_le_bytes());
    Levels { bytes, counts }
}

/// Parquet's RLE and bit-packing hybrid, cut into runs as arrow-rs's `RleEncoder` cuts
/// them: from the end of the last repeated run, each 8 values are a repeated run if they
/// are all the same, that goes on as long as they do, or 8 more of a bit-packed one, of
/// at most 63 eights.
struct Runs<'a> {
    out: &'a mut Vec<u8>,
    width: usize,
    /// The open bit-packed run: where its header is, and its eights
    open: Option<(usize, u8)>,
}

impl<'a> Runs<'a> {
    fn new(out: &'a mut Vec<u8>, width: usize) -> Self {
        Runs {
            out,
            width,
            open: None,
        }
    }

    fn close(&mut self) {
        if let Some((at, eights)) = self.open.take() {
            self.out[at] = eights << 1 | 1;
        }
    }

    /// Eight values, packed into `width` bytes
    fn packed(&mut self, eight: &[u8]) {
        let (at, eights) = self.open.unwrap_or_else(|| {
            self.out.push(0);
            (self.out.len() - 1, 0)
        });
        self.out.extend_from_slice(eight);
        self.open = Some((at, eights + 1));
        if eights + 1 == 63 {
            self.close();
        }
    }

    fn repeated(&mut self, value: u64, count: usize) {
        self.close();
        let mut header = (count as u64) << 1;
        while header >= 0x80 {
            self.out.push(header as u8 | 0x80);
            header >>= 7;
        }
        self.out.push(header as u8);
        self.out
            .extend_from_slice(&value.to_le_bytes()[..self.width.div_ceil(8)]);
    }

    /// The values left over, fewer than eight
    fn finish(mut self, rest: impl ExactSizeIterator<Item = u64> + Clone) {
        let count = rest.len();
        if count > 0 {
            let first = rest.clone().next().unwrap();
            if self.open.is_none() && rest.clone().all(|v| v == first) {
                self.repeated(first, count);
            } else {
                let mut eight = [0; 8];
                eight.iter_mut().zip(rest).for_each(|(e, v)| *e = v as u32);
                let packed = pack(&eight, self.width);
                self.packed(&packed.to_le_bytes()[..self.width]);
            }
        }
        self.close();
    }
}

/// The most bits [`pack`] takes to a value: a dictionary of 65,536 entries
const WIDEST: usize = 16;

/// Eight values of `width` bits (at most [`WIDEST`]) in a row
fn pack(eight: &[u32; 8], width: usize) -> u128 {
    let half = |v: &[u32]| {
        v.iter()
            .enumerate()
            .fold(0u64, |p, (i, &v)| p | (v as u64) << (i * width))
    };
    half(&eight[..4]) as u128 | (half(&eight[4..]) as u128) << (4 * width)
}

/// A dictionary page's indices, `width` bits each, after the byte that says so
fn encode_indices(indices: &[u32], width: usize, out: &mut Vec<u8>) {
    out.push(width as u8);
    let mut runs = Runs::new(out, width);
    let mut at = 0;
    while let Some(eight) = indices.get(at..at + 8) {
        let eight: &[u32; 8] = eight.try_into().unwrap();
        let value = eight[0];
        if eight.iter().fold(0, |d, &v| d | (v ^ value)) != 0 {
            runs.packed(&pack(eight, width).to_le_bytes()[..width]);
            at += 8;
            continue;
        }
        let start = at;
        at += 8;
        while indices.get(at) == Some(&value) {
            at += 1;
        }
        runs.repeated(value as u64, at - start);
    }
    runs.finish(indices[at..].iter().map(|&v| v as u64));
}

// ---------------------------------------------------------------------------- values

/// A dictionary's entries, found by hash: the page of them (PLAIN) and a table of
/// (32 bits of hash, entry + 1), 0 where there is none
struct Table {
    slots: Vec<u64>,
    entries: usize,
}

impl Table {
    fn new() -> Self {
        Table {
            slots: vec![0; 256],
            entries: 0,
        }
    }

    /// The entry with `hash` that `same` says is the value, or a new one (and true)
    #[inline]
    fn find(&mut self, hash: u64, same: impl Fn(u32) -> bool) -> (u32, bool) {
        let mask = self.slots.len() - 1;
        let tag = hash & 0xffff_ffff_0000_0000;
        let mut slot = (hash >> 32) as usize & mask;
        loop {
            let found = self.slots[slot];
            if found == 0 {
                break;
            }
            let entry = found as u32 - 1;
            if found & 0xffff_ffff_0000_0000 == tag && same(entry) {
                return (entry, false);
            }
            slot = (slot + 1) & mask;
        }
        let entry = self.entries as u32;
        self.slots[slot] = tag | (entry as u64 + 1);
        self.entries += 1;
        if self.entries * 2 > self.slots.len() {
            self.grow();
        }
        (entry, true)
    }

    fn grow(&mut self) {
        let size = self.slots.len() * 4;
        let old = std::mem::replace(&mut self.slots, vec![0; size]);
        for found in old.into_iter().filter(|&f| f != 0) {
            let mut slot = (found >> 32) as usize & (size - 1);
            while self.slots[slot] != 0 {
                slot = (slot + 1) & (size - 1);
            }
            self.slots[slot] = found;
        }
    }
}

fn hash_bytes(v: &[u8]) -> u64 {
    use std::hash::Hasher;
    let mut hasher = rustc_hash::FxHasher::default();
    hasher.write(v);
    hasher.finish()
}

/// A column's values as they are gathered
struct Values {
    /// PLAIN: the dictionary's entries or, without one, the values
    plain: Vec<u8>,
    /// Each value's entry in the dictionary, if it has one
    indices: Option<Vec<u32>>,
    entries: usize,
    pages: Vec<PageValues>,
    /// The lowest and highest, as PLAIN writes them (a string without its length)
    range: OwnBounds,
    order: BoundaryOrder,
}

/// One page of them
struct PageValues {
    /// Where they are in `indices` or, without a dictionary, in `plain`
    at: Range<usize>,
    /// The dictionary's entries by the end of the page
    entries: usize,
    range: OwnBounds,
    /// The strings' bytes
    bytes: Option<i64>,
}

impl Values {
    /// No values, in `pages` pages
    fn none(pages: usize, dictionary: bool, strings: bool) -> Self {
        let page = || PageValues {
            at: 0..0,
            entries: 0,
            range: None,
            bytes: strings.then_some(0),
        };
        Values {
            plain: Vec::new(),
            indices: dictionary.then(Vec::new),
            entries: 0,
            pages: (0..pages).map(|_| page()).collect(),
            range: None,
            order: BoundaryOrder::ASCENDING,
        }
    }
}

/// The lowest and highest of some values
type Bounds<'a> = Option<(&'a [u8], &'a [u8])>;

#[inline]
fn widen<'a, S: Source>(bounds: &mut Bounds<'a>, v: &'a [u8]) {
    match bounds {
        None => *bounds = Some((v, v)),
        Some((low, high)) => {
            if S::less(v, low) {
                *low = v;
            } else if S::less(high, v) {
                *high = v;
            }
        }
    }
}

/// The same, in memory of their own
type OwnBounds = Option<(Vec<u8>, Vec<u8>)>;

/// Those of all the pages, and the order the pages' own are in
fn over_pages<S: Source>(pages: &[Bounds]) -> (OwnBounds, BoundaryOrder) {
    let mut all: Bounds = None;
    let (mut ascending, mut descending) = (true, true);
    let mut last: Bounds = None;
    for &(low, high) in pages.iter().flatten() {
        if let Some((last_low, last_high)) = last {
            ascending &= !S::less(low, last_low) && !S::less(high, last_high);
            descending &= !S::less(last_low, low) && !S::less(last_high, high);
        }
        last = Some((low, high));
        widen::<S>(&mut all, low);
        widen::<S>(&mut all, high);
    }
    let order = match (ascending, descending) {
        (true, _) => BoundaryOrder::ASCENDING,
        (false, true) => BoundaryOrder::DESCENDING,
        (false, false) => BoundaryOrder::UNORDERED,
    };
    (owned(all), order)
}

fn owned(bounds: Bounds) -> OwnBounds {
    bounds.map(|(low, high)| (low.to_vec(), high.to_vec()))
}

enum Gathered {
    Values(Values),
    /// A page over the limit
    ForArrowRs {
        dictionary: bool,
    },
}

/// What differs between the leaves' types
trait Source {
    /// PLAIN's bytes for a value, and those of them that compare (a string's length does
    /// not)
    const STRINGS: bool;
    /// The bytes of a string's length before it
    const PREFIX: usize = if Self::STRINGS { 4 } else { 0 };
    fn value(&self, i: usize) -> &[u8];
    fn less(a: &[u8], b: &[u8]) -> bool;
}

struct Strings<'a, O> {
    offsets: &'a [O],
    bytes: &'a [u8],
}

fn strings<O: OffsetSizeTrait>(array: &ArrayRef) -> Strings<'_, O> {
    let array = array.as_string::<O>();
    let (offsets, bytes) = (array.value_offsets(), array.value_data());
    Strings { offsets, bytes }
}

impl<O: OffsetSizeTrait> Source for Strings<'_, O> {
    const STRINGS: bool = true;
    #[inline]
    fn value(&self, i: usize) -> &[u8] {
        &self.bytes[self.offsets[i].as_usize()..self.offsets[i + 1].as_usize()]
    }
    #[inline]
    fn less(a: &[u8], b: &[u8]) -> bool {
        // Eight bytes at a time: most differ in their first few, with no call to memcmp
        for (x, y) in a.as_chunks().0.iter().zip(b.as_chunks().0) {
            let (x, y) = (u64::from_be_bytes(*x), u64::from_be_bytes(*y));
            if x != y {
                return x < y;
            }
        }
        a < b
    }
}

struct Words<'a, T, const FLOAT: bool>(&'a [T]);

impl<T: parquet::data_type::AsBytes, const FLOAT: bool> Source for Words<'_, T, FLOAT> {
    const STRINGS: bool = false;
    #[inline]
    fn value(&self, i: usize) -> &[u8] {
        self.0[i].as_bytes()
    }
    #[inline]
    fn less(a: &[u8], b: &[u8]) -> bool {
        let (a, b): ([u8; 8], [u8; 8]) = (a.try_into().unwrap(), b.try_into().unwrap());
        if FLOAT {
            f64::from_le_bytes(a)
                .total_cmp(&f64::from_le_bytes(b))
                .is_lt()
        } else {
            i64::from_le_bytes(a) < i64::from_le_bytes(b)
        }
    }
}

/// Gather a leaf's values, `counts` of them to a page, with a dictionary unless its first are
/// mostly distinct (`dictionary` if that is known).
fn gather<S: Source>(
    leaf: &Leaf,
    sources: &[S],
    counts: &[usize],
    mut dictionary: Option<bool>,
) -> Gathered {
    let count: usize = counts.iter().sum();
    if dictionary.is_none() && count < SAMPLE_MIN {
        dictionary = Some(true);
    }
    let sample = count.min(DICTIONARY_SAMPLE);
    if leaf.keyed.is_some() && dictionary != Some(false) {
        match gather_by_key(leaf, sources, count) {
            Some(found) => {
                // (entries are numbered as they are first met)
                let met = || found.indices[..sample].iter().max().map_or(0, |&e| e + 1);
                if dictionary.unwrap_or_else(|| met() as usize * 4 <= sample * 3) {
                    return found.values::<S>(counts);
                }
                dictionary = Some(false);
            }
            None if dictionary == Some(true) => return Gathered::ForArrowRs { dictionary: true },
            None => {}
        }
    }
    if dictionary != Some(false) {
        let mut found = Entries::new(count);
        let mut full = false;
        each(leaf, |b, i| {
            let v = sources[b].value(i);
            let entry = found.entry::<S>(v, found.indices.last().copied());
            found.indices.push(entry);
            if found.indices.len() == sample && dictionary.is_none() {
                dictionary = Some(found.table.entries * 4 <= sample * 3);
            }
            full = found.plain.len() >= PAGE_LIMIT;
            !full && dictionary != Some(false)
        });
        if full && dictionary.is_none() {
            // The rest of the sample decides
            let mut left = sample - found.indices.len();
            let mut seen = FxHashSet::default();
            let mut skip = found.indices.len();
            let (table, starts, plain) = (&mut found.table, &found.starts, &found.plain);
            each(leaf, |b, i| {
                if skip > 0 {
                    skip -= 1;
                    return true;
                }
                let v = sources[b].value(i);
                let known = seen.contains(v) || {
                    let (_, new) = table.find(hash_bytes(v), |e| {
                        starts.get(e as usize + 1).is_some_and(|&to| {
                            &plain[starts[e as usize] as usize + S::PREFIX..to as usize] == v
                        })
                    });
                    !new
                };
                if !known {
                    seen.insert(v.to_vec());
                }
                left -= 1;
                left > 0
            });
            dictionary = Some(found.table.entries * 4 <= sample * 3);
        }
        if dictionary == Some(true) {
            if full {
                return Gathered::ForArrowRs { dictionary: true };
            }
            return found.values::<S>(counts);
        }
    }
    let mut plain: Vec<u8> = Vec::new();
    let mut pages: Vec<PageValues> = Vec::with_capacity(counts.len());
    let mut bounds: Vec<Bounds> = vec![None; counts.len()];
    let mut full = false;
    // The page, the values left to it, and their bytes so far
    let (mut left, mut from, mut bytes) = (counts[0], 0, 0);
    let mut end = |pages: &mut Vec<PageValues>, to: usize, bytes: &mut i64| {
        pages.push(PageValues {
            at: std::mem::replace(&mut from, to)..to,
            entries: 0,
            range: None,
            bytes: S::STRINGS.then_some(std::mem::take(bytes)),
        });
        counts.get(pages.len()).copied().unwrap_or(0)
    };
    each(leaf, |b, i| {
        while left == 0 {
            left = end(&mut pages, plain.len(), &mut bytes);
        }
        let v = sources[b].value(i);
        bytes += v.len() as i64;
        put::<S>(&mut plain, v);
        widen::<S>(&mut bounds[pages.len()], v);
        left -= 1;
        full = plain.len() - pages.last().map_or(0, |p| p.at.end) >= PAGE_LIMIT;
        !full
    });
    if full {
        return Gathered::ForArrowRs { dictionary: false };
    }
    while pages.len() < counts.len() {
        end(&mut pages, plain.len(), &mut bytes);
    }
    let (range, order) = over_pages::<S>(&bounds);
    for (page, bounds) in pages.iter_mut().zip(bounds) {
        page.range = owned(bounds);
    }
    Gathered::Values(Values {
        plain,
        indices: None,
        entries: 0,
        pages,
        range,
        order,
    })
}

/// Values that are `indices` to a dictionary, `plain`, whose entries are at `starts`
fn with_dictionary<S: Source>(
    plain: Vec<u8>,
    starts: &[u32],
    indices: Vec<u32>,
    counts: &[usize],
) -> Gathered {
    let prefix = if S::STRINGS { 4 } else { 0 };
    let entry = |e: usize| &plain[starts[e] as usize + prefix..starts[e + 1] as usize];
    let mut pages = Vec::with_capacity(counts.len());
    let mut bounds: Vec<Bounds> = vec![None; counts.len()];
    // The last page with each entry, counted from 1
    let mut seen = vec![0u32; starts.len() - 1];
    let (mut from, mut entries) = (0, 0);
    for (&count, bounds) in counts.iter().zip(&mut bounds) {
        let at = from..from + count;
        from = at.end;
        let page = pages.len() as u32 + 1;
        let mut bytes = 0;
        for &e in &indices[at.clone()] {
            let e = e as usize;
            bytes += (starts[e + 1] - starts[e]) as i64 - prefix as i64;
            if seen[e] != page {
                seen[e] = page;
                // (entries are numbered as they are first met)
                entries = entries.max(e + 1);
                widen::<S>(bounds, entry(e));
            }
        }
        // arrow-rs's estimate of the page, its RleEncoder::max_buffer_size
        let width = bits(entries.saturating_sub(1));
        let size = 1 + count.div_ceil(8) * (1 + width).max(1 + width.div_ceil(8));
        if size >= PAGE_LIMIT || width > WIDEST {
            return Gathered::ForArrowRs { dictionary: true };
        }
        pages.push(PageValues {
            at,
            entries,
            range: owned(*bounds),
            bytes: S::STRINGS.then_some(bytes),
        });
    }
    let (range, order) = over_pages::<S>(&bounds);
    Gathered::Values(Values {
        indices: Some(indices),
        entries: starts.len() - 1,
        pages,
        range,
        order,
        plain,
    })
}

/// A dictionary as it is made: its entries, and the index of each of the leaf's values
struct Entries {
    table: Table,
    plain: Vec<u8>,
    /// Where each entry is in `plain`, and where the last ends
    starts: Vec<u32>,
    indices: Vec<u32>,
}

impl Entries {
    fn new(count: usize) -> Self {
        Entries {
            table: Table::new(),
            plain: Vec::new(),
            starts: vec![0],
            indices: Vec::with_capacity(count),
        }
    }

    /// The entry of `v`, a new one if it has none. `last` is that of the value before it,
    /// which many a value is the same as.
    #[inline]
    fn entry<S: Source>(&mut self, v: &[u8], last: Option<u32>) -> u32 {
        let (plain, starts) = (&self.plain, &self.starts);
        let entry_is = |e: u32| {
            let (from, to) = (starts[e as usize], starts[e as usize + 1]);
            &plain[from as usize + S::PREFIX..to as usize] == v
        };
        let (entry, new) = match last {
            Some(last) if entry_is(last) => (last, false),
            _ => self.table.find(hash_bytes(v), entry_is),
        };
        if new {
            put::<S>(&mut self.plain, v);
            self.starts.push(self.plain.len() as u32);
        }
        entry
    }

    /// The column's values, `counts` of them to a page, if each page is under its limit (their
    /// dictionary being under its own)
    fn values<S: Source>(self, counts: &[usize]) -> Gathered {
        with_dictionary::<S>(self.plain, &self.starts, self.indices, counts)
    }
}

/// The dictionary of a leaf that is under one of structs or lists: each value those have is
/// looked up once, when it is first met, and every row's indices are written from where its
/// values are. None if the dictionary is over its limit.
fn gather_by_key<S: Source>(leaf: &Leaf, sources: &[S], count: usize) -> Option<Entries> {
    /// The entry of a null, which has no index
    const NULL: u32 = u32::MAX;
    let mut found = Entries::new(count);
    let (mut last, mut entries) = (None, Vec::new());
    let parts = leaf.node.parts.iter().zip(leaf.node.met(&leaf.arrays));
    for ((part, met), (array, source)) in parts.zip(leaf.arrays.iter().zip(sources)) {
        let nulls = some_nulls(array);
        entries.clear();
        entries.resize(array.len(), NULL);
        for i in met.iter().map(|&i| i as usize) {
            if nulls.is_some_and(|n| n.is_null(i)) {
                continue;
            }
            let v = source.value(i);
            let entry = found.entry::<S>(v, last);
            if found.plain.len() >= PAGE_LIMIT {
                return None;
            }
            (entries[i], last) = (entry, Some(entry));
        }
        if nulls.is_none() {
            found.indices.extend(part.elements().map(|i| entries[i]));
            continue;
        }
        // (each is written, and the next over it where it was a null: no branch on which)
        let mut at = found.indices.len();
        found.indices.resize(at + part.elements, 0);
        for i in part.elements() {
            found.indices[at] = entries[i];
            at += (entries[i] != NULL) as usize;
        }
        found.indices.truncate(at);
    }
    Some(found)
}

/// Append `v` as Parquet's PLAIN encoding has it
#[inline]
fn put<S: Source>(plain: &mut Vec<u8>, v: &[u8]) {
    if S::STRINGS {
        plain.extend_from_slice(&(v.len() as u32).to_le_bytes());
    }
    plain.extend_from_slice(v);
}

/// Call `f` with the batch and index of each of the leaf's values, until it returns false
#[inline]
fn each(leaf: &Leaf, mut f: impl FnMut(usize, usize) -> bool) {
    for (b, (part, array)) in leaf.node.parts.iter().zip(&leaf.arrays).enumerate() {
        let go = match (some_nulls(array), &part.listed) {
            (Some(nulls), None) => nulls
                .slice(part.first, part.elements)
                .valid_indices()
                .all(|k| f(b, part.first + k)),
            (Some(nulls), Some(listed)) => listed
                .iter()
                .all(|&i| nulls.is_null(i as usize) || f(b, i as usize)),
            (None, _) => part.elements().all(|i| f(b, i)),
        };
        if !go {
            return;
        }
    }
}

/// Whether [`super::unrepeated_leaves`] leaves a column its dictionary, asked apart where the
/// arrays have values that no row does (under a null struct, or outside a slice's lists):
/// its sample counts them, and the dictionary does not
fn sampled_repeats<S: Source>(sources: &[S], arrays: &[ArrayRef]) -> bool {
    let mut seen = FxHashSet::default();
    let mut sampled = 0;
    for (source, array) in sources.iter().zip(arrays) {
        for i in (0..array.len()).filter(|&i| array.is_valid(i)) {
            seen.insert(source.value(i));
            sampled += 1;
            if sampled == DICTIONARY_SAMPLE {
                return seen.len() * 4 <= sampled * 3;
            }
        }
    }
    sampled < SAMPLE_MIN || seen.len() * 4 <= sampled * 3
}

/// The same for a leaf under a dictionary: of the values its keys have, all of them, in the
/// keys' order
fn keyed_repeats<S: Source>(leaf: &Leaf, keyed: &Keyed, sources: &[S]) -> bool {
    let mut seen = FxHashSet::default();
    let mut sampled = 0;
    for (b, (source, array)) in sources.iter().zip(&leaf.arrays).enumerate() {
        let (lists, _) = keyed.lists(b, &leaf.route);
        // (a value met again is in `seen` already)
        let mut met = vec![false; array.len()];
        for &key in &keyed.keys[b] {
            let (from, to) = lists
                .iter()
                .fold((key, key + 1), |(from, to), list| items_of(list, from, to));
            for i in (from..to).filter(|&i| array.is_valid(i)) {
                if !std::mem::replace(&mut met[i], true) {
                    seen.insert(source.value(i));
                }
                sampled += 1;
                if sampled == DICTIONARY_SAMPLE {
                    return seen.len() * 4 <= sampled * 3;
                }
            }
        }
    }
    sampled < SAMPLE_MIN || seen.len() * 4 <= sampled * 3
}

// ---------------------------------------------------------------------------- pages

enum Encoded {
    Chunk(Bytes, Box<ColumnCloseResult>),
    /// With a page over the limit, or a value whose rules are arrow-rs's
    ForArrowRs {
        dictionary: bool,
    },
}

/// A leaf's column chunk, with a dictionary or not if that is `known`: one page, or with `cdc`
/// those of content-defined chunking
fn encode(
    leaf: &Leaf,
    descr: &ColumnDescPtr,
    compression: Compression,
    known: Option<bool>,
    cdc: Option<&CdcOptions>,
) -> Result<Encoded> {
    let node = &*leaf.node;
    let max_def = node.present + leaf.nullable as u8;
    debug_assert_eq!(max_def as i16, descr.max_def_level());
    debug_assert_eq!(node.rep.max as i16, descr.max_rep_level());
    let null = leaf
        .arrays
        .iter()
        .all(|a| a.logical_null_count() == a.len());
    let chunker = match cdc.map(Chunker::new) {
        Some(None) => {
            return Err(ParquetError::General(
                "content-defined chunking of sizes that arrow-rs refuses".to_string(),
            ))
        }
        chunker => chunker.flatten(),
    };
    if null && leaf.nullable {
        let dictionary = known != Some(false);
        let none = |pages| {
            let strings = descr.physical_type() == Type::BYTE_ARRAY;
            Values::none(pages, dictionary, strings)
        };
        let Some(chunker) = chunker else {
            let def = node.nulls.get_or_init(|| encode_levels(&node.def, max_def));
            let page = node.page(def, max_def);
            return chunk(descr, &[page], none(1), compression, None);
        };
        let pages = node.null_pages.get_or_init(|| {
            let (def, rep) = (&node.def, &node.rep.levels);
            let starts = chunker.page_starts(def, rep, max_def, 0, |_| &[]);
            node.pages(def, max_def, &starts)
        });
        let data = &node.null_data[dictionary as usize];
        return chunk(descr, pages, none(pages.len()), compression, Some(data));
    }
    if leaf.arrays.iter().any(|a| a.data_type() == &DataType::Null) {
        return Ok(Encoded::ForArrowRs {
            dictionary: known.unwrap_or(true),
        });
    }
    let valid = leaf.arrays.iter().all(|a| a.null_count() == 0);
    let below = || {
        if valid {
            return node.def_below_all(leaf.nullable);
        }
        let nulls: Vec<_> = leaf.arrays.iter().map(|a| some_nulls(a)).collect();
        node.def_below(&nulls)
    };
    let own;
    let pages = if let Some(chunker) = chunker {
        let def = below();
        let starts = match page_starts(chunker, leaf, descr, &def, max_def) {
            Some(starts) => starts,
            None => {
                return Ok(Encoded::ForArrowRs {
                    dictionary: known.unwrap_or(true),
                })
            }
        };
        node.pages(&def, max_def, &starts)
    } else {
        let def = if valid {
            node.valid[leaf.nullable as usize].get_or_init(|| encode_levels(&below(), max_def))
        } else {
            own = encode_levels(&below(), max_def);
            &own
        };
        vec![node.page(def, max_def)]
    };
    let counts: Vec<usize> = pages.iter().map(PageLevels::values).collect();
    let hidden = match &leaf.keyed {
        Some(k) => !k.whole || (0..k.keys.len()).any(|b| k.lists(b, &leaf.route).1),
        None => {
            let all = leaf.arrays.iter().map(|a| a.len() - a.null_count());
            counts.iter().sum::<usize>() != all.sum::<usize>()
        }
    };
    // What arrow-rs has rules of its own for: another meaning of the type (an extension
    // type's), NaNs and strings beyond 32 bits of offsets
    let for_arrow_rs = !matches!(descr.logical_type_ref(), None | Some(LogicalType::String))
        || leaf.arrays.iter().any(|a| match a.data_type() {
            DataType::LargeUtf8 => a.as_string::<i64>().value_data().len() > u32::MAX as usize,
            DataType::Float64 => {
                let values = a.as_primitive::<Float64Type>().values();
                values.iter().any(|v| v.is_nan())
            }
            _ => false,
        });
    macro_rules! gather {
        ($sources:expr) => {{
            let sources: Vec<_> = $sources.collect();
            let sampled = || match &leaf.keyed {
                Some(keyed) => keyed_repeats(leaf, keyed, &sources),
                None => sampled_repeats(&sources, &leaf.arrays),
            };
            if for_arrow_rs {
                let dictionary = known.unwrap_or_else(sampled);
                return Ok(Encoded::ForArrowRs { dictionary });
            }
            let known = known.or_else(|| hidden.then(sampled));
            gather(leaf, &sources, &counts, known)
        }};
    }
    let arrays = leaf.arrays.iter();
    let gathered = match leaf.arrays[0].data_type() {
        DataType::Utf8 => gather!(arrays.map(strings::<i32>)),
        DataType::LargeUtf8 => gather!(arrays.map(strings::<i64>)),
        DataType::Int64 => {
            gather!(arrays.map(|a| Words::<i64, false>(a.as_primitive::<Int64Type>().values())))
        }
        _ => {
            gather!(arrays.map(|a| Words::<f64, true>(a.as_primitive::<Float64Type>().values())))
        }
    };
    match gathered {
        Gathered::Values(values) => chunk(descr, &pages, values, compression, None),
        Gathered::ForArrowRs { dictionary } => Ok(Encoded::ForArrowRs { dictionary }),
    }
}

/// Where the pages after the first start for a leaf with values, as arrow-rs hashes them; None
/// if it is of a type not encoded here, or of arrays in several record batches
fn page_starts(
    chunker: Chunker,
    leaf: &Leaf,
    descr: &ColumnDescPtr,
    def: &[u8],
    max_def: u8,
) -> Option<Vec<usize>> {
    let [array] = &leaf.arrays[..] else {
        return None;
    };
    fn starts<S: Source>(
        chunker: Chunker,
        source: S,
        (def, rep): (&[u8], &[u8]),
        max_def: u8,
        items: u8,
    ) -> Vec<usize> {
        chunker.page_starts(def, rep, max_def, items, |i| source.value(i))
    }
    let levels = (def, &leaf.node.rep.levels[..]);
    let items = descr.repeated_ancestor_def_level() as u8;
    Some(match array.data_type() {
        DataType::Utf8 => starts(chunker, strings::<i32>(array), levels, max_def, items),
        DataType::LargeUtf8 => starts(chunker, strings::<i64>(array), levels, max_def, items),
        DataType::Int64 => {
            let words = Words::<i64, false>(array.as_primitive::<Int64Type>().values());
            starts(chunker, words, levels, max_def, items)
        }
        DataType::Float64 => {
            let words = Words::<f64, true>(array.as_primitive::<Float64Type>().values());
            starts(chunker, words, levels, max_def, items)
        }
        _ => return None,
    })
}

/// A chunk of these pages: its bytes, and what arrow-rs says of it in the footer. The data
/// pages are compressed into `shared`, or taken from it, if there is one.
fn chunk(
    descr: &ColumnDescPtr,
    pages: &[PageLevels],
    values: Values,
    compression: Compression,
    shared: Option<&OnceLock<Option<Vec<Bytes>>>>,
) -> Result<Encoded> {
    let Compression::ZSTD(level) = compression else {
        return Err(ParquetError::General(format!("not zstd: {compression}")));
    };
    let level = level.compression_level();
    // Each page's bytes, compressed, and how many they were
    let encode = |(page, of): (&PageLevels, &PageValues)| -> Result<(Bytes, usize)> {
        let mut bytes = page.bytes();
        match &values.indices {
            Some(indices) => {
                let width = bits(of.entries.saturating_sub(1));
                encode_indices(&indices[of.at.clone()], width, &mut bytes);
            }
            None => bytes.extend_from_slice(&values.plain[of.at.clone()]),
        }
        Ok((compress(&bytes, level)?, bytes.len()))
    };
    let each = pages.iter().zip(&values.pages);
    let data: Vec<(Bytes, usize)> = match shared {
        None => each.map(encode).collect::<Result<_>>()?,
        Some(shared) => {
            let compressed = shared.get_or_init(|| {
                let data: Result<Vec<_>> = each.map(encode).collect();
                Some(data.ok()?.into_iter().map(|(data, _)| data).collect())
            });
            let failed = || ParquetError::General("zstd failed".to_string());
            let compressed = compressed.as_ref().ok_or_else(failed)?.iter().cloned();
            let width = values.indices.is_some() as usize;
            let size = |p: &PageLevels| {
                let encoded = |l: &Option<Cow<Levels>>| l.as_ref().map_or(0, |l| l.bytes.len());
                encoded(&p.rep) + encoded(&p.def) + width
            };
            compressed.zip(pages.iter().map(size)).collect()
        }
    };

    let size: usize = data.iter().map(|(data, _)| data.len() + 64).sum();
    let mut out = TrackedWrite::new(Vec::with_capacity(size + values.plain.len() / 2 + 128));
    let mut sizes = (0, 0);
    let mut write = |page: CompressedPage| -> Result<(u64, usize)> {
        let spec = SerializedPageWriter::new(&mut out).write_page(page)?;
        sizes.0 += spec.uncompressed_size as i64;
        sizes.1 += spec.compressed_size as i64;
        Ok((spec.offset, spec.compressed_size))
    };
    let mut encodings = Vec::new();
    if descr.max_def_level() > 0 || descr.max_rep_level() > 0 {
        encodings.push(Encoding::RLE);
    }
    // In the order of the pages in the file
    let mut stats = Vec::new();
    let mut stat = |page_type, encoding, count| {
        encodings.push(encoding);
        stats.push(PageEncodingStats {
            page_type,
            encoding,
            count,
        });
    };
    let mut encoding = Encoding::PLAIN;
    let mut dictionary_offset = None;
    if values.indices.is_some() {
        encoding = Encoding::RLE_DICTIONARY;
        stat(PageType::DICTIONARY_PAGE, Encoding::PLAIN, 1);
        let page = Page::DictionaryPage {
            buf: compress(&values.plain, level)?,
            num_values: values.entries as u32,
            encoding: Encoding::PLAIN,
            is_sorted: false,
        };
        dictionary_offset = Some(write(CompressedPage::new(page, values.plain.len()))?.0 as i64);
    }
    stat(PageType::DATA_PAGE, encoding, pages.len() as i32);

    let mut index = ColumnIndexBuilder::new(descr.physical_type());
    let mut offsets = OffsetIndexBuilder::new();
    let mut data_offset = None;
    let (mut entries, mut rows, mut nulls) = (0, 0, 0);
    let mut counts: [Option<Vec<i64>>; 2] = [None, None];
    let nan_count = (descr.physical_type() == Type::DOUBLE).then_some(0i64);
    for ((page, of), (data, size)) in pages.iter().zip(&values.pages).zip(data) {
        let data = Page::DataPage {
            buf: data,
            num_values: page.entries as u32,
            encoding,
            def_level_encoding: Encoding::RLE,
            rep_level_encoding: Encoding::RLE,
            statistics: None,
        };
        let (offset, written) = write(CompressedPage::new(data, size))?;
        data_offset.get_or_insert(offset as i64);
        let page_nulls = page.entries - page.values();
        match &of.range {
            _ if page_nulls == page.entries => {
                index.append(true, vec![], vec![], page_nulls as i64, nan_count)
            }
            None => index.to_invalid(),
            Some((low, high)) => {
                let (low, high) = match descr.physical_type() {
                    Type::BYTE_ARRAY => (cut_low(low).0, cut_high(high).0),
                    _ => (low.clone(), high.clone()),
                };
                index.append(false, low, high, page_nulls as i64, nan_count);
            }
        }
        let levels = [&page.rep, &page.def].map(|l| l.as_ref().map(|l| &l.counts[..]));
        let [rep, def] = levels.map(histogram);
        index.append_histograms(&rep, &def);
        for (sum, page) in counts.iter_mut().zip(levels) {
            let Some(page) = page else { continue };
            let sum = sum.get_or_insert_with(|| vec![0; page.len()]);
            sum.iter_mut().zip(page).for_each(|(s, n)| *s += n);
        }
        offsets.append_row_count(page.rows() as i64);
        offsets.append_unencoded_byte_array_data_bytes(of.bytes);
        offsets.append_offset_and_size(offset as i64, written as i32);
        entries += page.entries;
        rows += page.rows();
        nulls += page_nulls;
    }
    index.set_boundary_order(values.order);

    let [rep, def] = counts.each_ref().map(|c| histogram(c.as_deref()));
    let bytes = values.pages.iter().map(|p| p.bytes).sum();
    let metadata = ColumnChunkMetaData::builder(descr.clone())
        .set_compression(compression)
        .set_encodings_mask(EncodingMask::new_from_encodings(encodings.iter()))
        .set_page_encoding_stats(stats)
        .set_total_uncompressed_size(sizes.0)
        .set_total_compressed_size(sizes.1)
        .set_num_values(entries as i64)
        .set_data_page_offset(data_offset.unwrap_or(0))
        .set_dictionary_page_offset(dictionary_offset)
        .set_statistics(statistics(descr, values.range, nulls as u64))
        .set_unencoded_byte_array_data_bytes(bytes)
        .set_repetition_level_histogram(rep)
        .set_definition_level_histogram(def)
        .build()?;
    let bytes: Bytes = out.into_inner()?.into();
    let close = ColumnCloseResult {
        bytes_written: bytes.len() as u64,
        rows_written: rows as u64,
        metadata,
        bloom_filter: None,
        column_index: if index.valid() {
            Some(index.build()?)
        } else {
            None
        },
        offset_index: Some(offsets.build()),
    };
    Ok(Encoded::Chunk(bytes, Box::new(close)))
}

/// The histogram of a column's levels, `counts` of each; None if it has no such levels
fn histogram(counts: Option<&[i64]>) -> Option<LevelHistogram> {
    let of = |counts: &[i64]| LevelHistogram::try_new(counts.len() as i16 - 1);
    let (Some(counts), Some(mut histogram)) = (counts, counts.and_then(of)) else {
        return None;
    };
    let each = counts.iter().enumerate();
    each.for_each(|(l, &n)| histogram.increment_by(l as i16, n));
    Some(histogram)
}

fn statistics(descr: &ColumnDescPtr, range: OwnBounds, nulls: u64) -> Statistics {
    let signed = descr.sort_order().is_signed();
    macro_rules! words {
        ($type:ty, $nans:expr) => {{
            let word = |b: &Vec<u8>| <$type>::from_le_bytes(b[..].try_into().unwrap());
            let (low, high) = (
                range.as_ref().map(|r| word(&r.0)),
                range.as_ref().map(|r| word(&r.1)),
            );
            ValueStatistics::new(low, high, None, Some(nulls), false)
                .with_nan_count($nans)
                .with_backwards_compatible_min_max(signed)
                .into()
        }};
    }
    match descr.physical_type() {
        Type::BYTE_ARRAY => match range {
            Some((low, high)) => {
                let ((low, low_cut), (high, high_cut)) = (cut_low(&low), cut_high(&high));
                Statistics::ByteArray(
                    ValueStatistics::new(
                        Some(low.into()),
                        Some(high.into()),
                        None,
                        Some(nulls),
                        signed,
                    )
                    .with_max_is_exact(!high_cut)
                    .with_min_is_exact(!low_cut),
                )
            }
            None => ValueStatistics::<ByteArray>::new(None, None, None, Some(nulls), false)
                .with_backwards_compatible_min_max(signed)
                .into(),
        },
        Type::INT32 => words!(i32, None),
        Type::DOUBLE => words!(f64, range.is_some().then_some(0)),
        _ => words!(i64, None),
    }
}

/// A string's first STAT_BYTES bytes at most, whole characters (and whether it was cut):
/// arrow-rs's `truncate_utf8`
fn cut_low(value: &[u8]) -> (Vec<u8>, bool) {
    if value.len() > STAT_BYTES {
        let text = std::str::from_utf8(value).expect("Arrow's strings are UTF-8");
        if let Some(at) = (1..=STAT_BYTES).rfind(|&i| text.is_char_boundary(i)) {
            return (value[..at].to_vec(), true);
        }
    }
    (value.to_vec(), false)
}

/// The same, with its last character that can be raised by one raised, so it is no lower:
/// arrow-rs's `truncate_and_increment_utf8`
fn cut_high(value: &[u8]) -> (Vec<u8>, bool) {
    if value.len() > STAT_BYTES {
        let text = std::str::from_utf8(value).expect("Arrow's strings are UTF-8");
        let end = (STAT_BYTES - 3..=STAT_BYTES).rfind(|&i| text.is_char_boundary(i));
        for (at, c) in text[..end.unwrap_or(0)].char_indices().rev() {
            let next = char::from_u32(c as u32 + 1).filter(|n| n.len_utf8() == c.len_utf8());
            if let Some(next) = next {
                let mut raised = text[..at].to_string();
                raised.push(next);
                return (raised.into_bytes(), true);
            }
        }
    }
    (value.to_vec(), false)
}

thread_local! {
    /// The level of the thread's last page, and its compressor
    static COMPRESSOR: RefCell<Option<(i32, zstd::bulk::Compressor<'static>)>> = const { RefCell::new(None) };
}

fn compress(data: &[u8], level: i32) -> Result<Bytes> {
    COMPRESSOR.with_borrow_mut(|last| {
        if last.as_ref().is_none_or(|(of, _)| *of != level) {
            *last = Some((level, zstd::bulk::Compressor::new(level)?));
        }
        let (_, compressor) = last.as_mut().expect("one was just made");
        Ok(compressor.compress(data)?.into())
    })
}

// ---------------------------------------------------------------------------- arrow-rs

/// The leaf columns under the field on `route` by arrow-rs's own writers: the table cut down
/// to that field, for which arrow-rs computes only its levels. With `sample`, `props` do not
/// say which take no dictionary. With content-defined chunking, which arrow-rs has in its
/// whole writer alone, they are written as a file.
fn encode_by_arrow_rs(
    schema: &SchemaRef,
    batches: &[RecordBatch],
    route: &[usize],
    mut props: WriterProperties,
    sample: bool,
) -> Result<Chunk> {
    let cut = cut_schema(schema, route);
    let columns: Vec<ArrayRef> = batches
        .iter()
        .map(|b| only_array(b.column(route[0]), &route[1..]))
        .collect::<Result<_>>()?;
    if sample {
        let batches: Vec<&[ArrayRef]> = columns.iter().map(std::slice::from_ref).collect();
        for path in super::unrepeated_leaves(&cut, props.coerce_types(), &batches) {
            let builder = props.into_builder();
            props = builder.set_column_dictionary_enabled(path, false).build();
        }
    }
    if props.content_defined_chunking().is_some() {
        // (the sorting columns are numbered in the whole schema)
        let props = props.into_builder().set_sorting_columns(None).build();
        let mut writer = ArrowWriter::try_new(Vec::new(), cut.clone(), Some(props))?;
        for column in &columns {
            writer.write(&RecordBatch::try_new(cut.clone(), vec![column.clone()])?)?;
        }
        let bytes = Bytes::from(writer.into_inner()?);
        return read_chunks(bytes);
    }
    let writer = ArrowWriter::try_new(std::io::sink(), cut.clone(), Some(props))?;
    let (_, factory) = writer.into_serialized_writer()?;
    let mut writers = factory.create_column_writers(0)?;
    for column in &columns {
        for (writer, leaf) in writers
            .iter_mut()
            .zip(compute_leaves(cut.field(0), column)?)
        {
            writer.write(&leaf)?;
        }
    }
    let chunks: Result<_> = writers.into_iter().map(|w| w.close()).collect();
    chunks.map(Chunk::ArrowRs)
}

/// The column chunks of a file of one row group
fn read_chunks(bytes: Bytes) -> Result<Chunk> {
    let input = Input::new(PathBuf::from("a row group"), bytes)
        .map_err(|e| ParquetError::General(e.to_string()))?;
    let [group] = input.metadata.row_groups() else {
        let what = "not one row group in a column's file";
        return Err(ParquetError::General(what.to_string()));
    };
    let chunks = (0..group.num_columns()).map(|c| input.chunk(0, c));
    let chunks = chunks.collect();
    Ok(Chunk::ArrowRsFile(input.file, chunks))
}

fn cut_schema(schema: &SchemaRef, route: &[usize]) -> SchemaRef {
    Arc::new(Schema::new(vec![only(schema.field(route[0]), &route[1..])]))
}

fn only(field: &Field, route: &[usize]) -> FieldRef {
    let t = match field.data_type() {
        DataType::Struct(fields) if !route.is_empty() => {
            DataType::Struct(Fields::from(vec![only(&fields[route[0]], &route[1..])]))
        }
        DataType::List(item) if !route.is_empty() => DataType::List(only(item, route)),
        DataType::LargeList(item) if !route.is_empty() => DataType::LargeList(only(item, route)),
        t => t.clone(),
    };
    Arc::new(field.clone().with_data_type(t))
}

/// `array` cut down to the field on `route`, its dictionaries of structs or lists written
/// out as their values
pub(super) fn only_array(array: &ArrayRef, route: &[usize]) -> Result<ArrayRef> {
    fn list<O: OffsetSizeTrait>(
        array: &ArrayRef,
        item: &Field,
        route: &[usize],
    ) -> Result<ArrayRef> {
        let list = array.as_list::<O>();
        let (offsets, nulls) = (list.offsets().clone(), list.nulls().cloned());
        let items = only_array(list.values(), route)?;
        let item = only(&plain_field(item), route);
        Ok(Arc::new(GenericListArray::try_new(
            item, offsets, items, nulls,
        )?))
    }
    if is_keyed(array) {
        let array = array.as_any_dictionary();
        return Ok(take(
            &only_array(array.values(), route)?,
            array.keys(),
            None,
        )?);
    }
    if route.is_empty() && plain_type(array.data_type()) == *array.data_type() {
        return Ok(array.clone());
    }
    match array.data_type() {
        DataType::Struct(fields) => {
            let array = array.as_struct();
            let cut: Vec<(usize, &[usize])> = match route {
                [] => (0..fields.len()).map(|i| (i, route)).collect(),
                [i, below @ ..] => vec![(*i, below)],
            };
            let of = |&(i, below): &(usize, _)| only(&plain_field(&fields[i]), below);
            let fields: Fields = cut.iter().map(of).collect();
            let columns = cut
                .iter()
                .map(|&(i, below)| only_array(array.column(i), below))
                .collect::<Result<_>>()?;
            let nulls = array.nulls().cloned();
            Ok(Arc::new(StructArray::try_new(fields, columns, nulls)?))
        }
        DataType::List(item) => list::<i32>(array, item, route),
        DataType::LargeList(item) => list::<i64>(array, item, route),
        _ => Ok(array.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::write::{properties, row_groups, unshared_columns, write_batches, WriteOptions};
    use arrow_array::{new_null_array, Float64Array, Int64Array, StringArray};
    use arrow_schema::TimeUnit;
    use parquet::basic::ZstdLevel;
    use tempfile::NamedTempFile;

    fn shared() -> WriteOptions {
        WriteOptions {
            shared_levels: true,
            ..WriteOptions::default()
        }
    }

    /// Content-defined chunks of about 100 bytes, of some thousands, and of the default sizes
    fn chunk_sizes() -> [CdcOptions; 3] {
        let sizes = |min_chunk_size, max_chunk_size, norm_level| CdcOptions {
            min_chunk_size,
            max_chunk_size,
            norm_level,
        };
        [
            sizes(40, 400, 0),
            sizes(1_000, 9_000, 1),
            CdcOptions::default(),
        ]
    }

    /// Write `batches` with the levels shared and not, and check that the files are the same,
    /// with content-defined chunking too; returns how many column chunks were arrow-rs's
    /// (without it: with it they are to be no more, in the row groups of one batch).
    fn same_files(name: &str, batches: &[RecordBatch], options: &WriteOptions) -> usize {
        let schema = batches[0].schema();
        let write = |shared_levels: bool, cdc: Option<CdcOptions>| {
            let options = WriteOptions {
                shared_levels,
                content_defined_chunking: cdc,
                ..options.clone()
            };
            let file = NamedTempFile::new().unwrap();
            write_batches(file.path(), schema.clone(), batches.to_vec(), &options).unwrap();
            std::fs::read(file.path()).unwrap()
        };
        assert!(
            write(true, None) == write(false, None),
            "{name}: another file"
        );
        // Once more, for the count
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let max_rows = options.max_row_group_rows.unwrap_or(usize::MAX);
        let sample = options.adaptive_dictionary && rows <= max_rows && samples(&schema);
        let props = properties(&schema, batches, options, !sample).unwrap();
        let groups = row_groups(batches.to_vec(), max_rows);
        let (_, by_arrow_rs) = super::write(Vec::new(), &schema, &groups, &props, sample).unwrap();
        for cdc in chunk_sizes() {
            assert!(
                write(true, Some(cdc)) == write(false, Some(cdc)),
                "{name}: another file with {cdc:?}"
            );
            let options = WriteOptions {
                content_defined_chunking: Some(cdc),
                ..options.clone()
            };
            let props = properties(&schema, batches, &options, true).unwrap();
            let single = groups.iter().filter(|batches| batches.len() == 1);
            let counts = single.map(|batches| {
                let group = std::slice::from_ref(batches);
                super::write(Vec::new(), &schema, group, &props, false)
                    .unwrap()
                    .1
            });
            assert!(
                counts.sum::<usize>() <= by_arrow_rs,
                "{name}: more are arrow-rs's with {cdc:?}"
            );
        }
        by_arrow_rs
    }

    fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter_with_nullable(columns.into_iter().map(|(n, a)| (n, a, true)))
            .unwrap()
    }

    fn strings(n: usize, distinct: usize) -> ArrayRef {
        let value = |i: usize| (i % 11 != 3).then(|| format!("value {}", i * 7919 % distinct));
        Arc::new(StringArray::from_iter((0..n).map(value)))
    }

    fn ints(n: usize) -> ArrayRef {
        Arc::new(Int64Array::from_iter(
            (0..n).map(|i| (i % 5 != 1).then_some(i as i64 % 40)),
        ))
    }

    /// `columns` as the fields of a struct, null in some rows
    fn in_struct(columns: Vec<(&str, ArrayRef)>) -> ArrayRef {
        let fields = columns
            .iter()
            .map(|(n, a)| Field::new(*n, a.data_type().clone(), true));
        let nulls = NullBuffer::from_iter((0..columns[0].1.len()).map(|i| i % 6 != 2));
        let arrays = columns.iter().map(|(_, a)| a.clone()).collect();
        Arc::new(StructArray::new(fields.collect(), arrays, Some(nulls)))
    }

    /// `items` in lists of none to three, null in some rows
    fn in_lists<O: OffsetSizeTrait>(items: ArrayRef) -> ArrayRef {
        let n = items.len();
        let mut lengths = Vec::new();
        let mut left = n;
        while left > 0 {
            let len = (lengths.len() * 7 % 4).min(left);
            lengths.push(len);
            left -= len;
        }
        let nulls =
            NullBuffer::from_iter(lengths.iter().enumerate().map(|(i, l)| *l > 0 || i % 3 > 0));
        let item = Arc::new(Field::new("item", items.data_type().clone(), true));
        let offsets = arrow_buffer::OffsetBuffer::from_lengths(lengths);
        Arc::new(GenericListArray::<O>::new(
            item,
            offsets,
            items,
            Some(nulls),
        ))
    }

    #[test]
    fn the_types_encoded_here_are() {
        let n = 3000;
        let floats = (0..n).map(|i| (i % 9 != 4).then_some(i as f64));
        let floats: ArrayRef = Arc::new(Float64Array::from_iter(floats));
        let large = arrow_cast::cast(&strings(n, 60), &DataType::LargeUtf8).unwrap();
        let fields = || {
            vec![
                ("s", strings(n, 50)),
                ("unrepeated", strings(n, n)),
                ("large", large.clone()),
                ("i", ints(n)),
                ("f", floats.clone()),
                ("no", new_null_array(&DataType::Null, n)),
                ("none", new_null_array(&DataType::Utf8, n)),
            ]
        };
        let nested = in_struct(fields());
        assert_eq!(same_files("flat", &[batch(fields())], &shared()), 0);
        assert_eq!(
            same_files("a struct", &[batch(vec![("a", nested.clone())])], &shared()),
            0
        );
        let lists = in_lists::<i32>(in_lists::<i64>(nested));
        let lists = batch(vec![("a", lists)]);
        assert_eq!(
            same_files("lists", std::slice::from_ref(&lists), &shared()),
            0
        );
        let rows = lists.num_rows();
        let parts = [
            lists.slice(9, 0),
            lists.slice(3, 200),
            lists.slice(200, rows - 200),
        ];
        assert_eq!(same_files("lists in slices", &parts, &shared()), 0);
        assert!(unshared_columns(&lists.schema(), true).unwrap().is_empty());
    }

    /// Each other type is arrow-rs's to encode, by itself: the columns beside it, and those
    /// it shares a struct in a list with, are still encoded here.
    #[test]
    fn other_types_are_arrow_rs_s_by_themselves() {
        let n = 2000;
        let cast = |a: ArrayRef, t: DataType| arrow_cast::cast(&a, &t).unwrap();
        let mut others: Vec<ArrayRef> = [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::UInt8,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Float32,
            DataType::Boolean,
            DataType::Date64,
            DataType::Timestamp(TimeUnit::Microsecond, None),
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            DataType::Time64(TimeUnit::Microsecond),
            DataType::Decimal128(12, 2),
        ]
        .into_iter()
        .map(|t| cast(ints(n), t))
        .collect();
        others.extend(
            [
                DataType::Binary,
                DataType::LargeBinary,
                DataType::Utf8View,
                DataType::BinaryView,
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            ]
            .map(|t| cast(strings(n, 300), t)),
        );
        let pairs = Arc::new(Field::new_fixed_size_list(
            "pair",
            Field::new("item", DataType::Int64, true),
            2,
            true,
        ));
        others.push(new_null_array(pairs.data_type(), n));
        for other in others {
            let t = other.data_type().clone();
            let name = format!("{t}");
            let beside = || vec![("s", strings(n, 50)), ("x", other.clone()), ("i", ints(n))];
            assert_eq!(
                same_files(&name, &[batch(beside())], &shared()),
                1,
                "{name}"
            );
            let nested = batch(vec![
                ("a", in_lists::<i32>(in_struct(beside()))),
                ("b", in_lists::<i32>(other.clone())),
            ]);
            // In row groups too, and with every setting that is still encoded here
            assert_eq!(
                same_files(&name, std::slice::from_ref(&nested), &shared()),
                2,
                "{name}"
            );
            let options = WriteOptions {
                max_row_group_rows: Some(400),
                spec_names: true,
                ..shared()
            };
            let groups = nested.num_rows().div_ceil(400);
            let batches = std::slice::from_ref(&nested);
            assert_eq!(same_files(&name, batches, &options), 2 * groups, "{name}");
            let columns = unshared_columns(&nested.schema(), true).unwrap();
            let paths = ["a.list.element.x", "b.list.element"];
            assert!(
                columns.iter().zip(paths).all(|(c, p)| c.starts_with(p)),
                "{name}: {columns:?}"
            );
            assert_eq!(columns.len(), 2);
        }
    }

    /// A type of several leaf columns is arrow-rs's as a whole.
    #[test]
    fn a_map_is_arrow_rs_s() {
        let n = 900;
        let keys = strings(n, n);
        let keys = cast_filled(&keys);
        let entries = StructArray::new(
            Fields::from(vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", DataType::Int64, true),
            ]),
            vec![keys, ints(n)],
            None,
        );
        let map = arrow_array::MapArray::new(
            Arc::new(Field::new("entries", entries.data_type().clone(), false)),
            arrow_buffer::OffsetBuffer::from_lengths(vec![3; n / 3]),
            entries,
            None,
            false,
        );
        let batch = batch(vec![("m", Arc::new(map)), ("i", ints(n / 3))]);
        assert_eq!(
            same_files("a map", std::slice::from_ref(&batch), &shared()),
            2
        );
        assert_eq!(
            unshared_columns(&batch.schema(), true).unwrap(),
            ["m.key_value.key", "m.key_value.value"]
        );
    }

    fn cast_filled(strings: &ArrayRef) -> ArrayRef {
        let filled = strings
            .as_string::<i32>()
            .iter()
            .map(|s| s.unwrap_or("none"));
        Arc::new(StringArray::from_iter_values(filled))
    }

    /// `values` in a dictionary of a key for each of `n` rows, in no order, most of them
    /// repeats; the last value is no key's
    fn keyed(values: ArrayRef, n: usize) -> ArrayRef {
        let last = values.len() - 1;
        let key = |i: usize| (if i % 4 == 3 { i / 4 } else { i * i / 7 }) % last;
        let keys = arrow_array::Int32Array::from_iter_values((0..n).map(|i| key(i) as i32));
        Arc::new(arrow_array::DictionaryArray::new(keys, values))
    }

    /// Write `batches` with their dictionaries of structs, and with the values written out by
    /// arrow-rs, and check that the files are the same; returns how many column chunks of the
    /// first were arrow-rs's, None if its dictionaries are written out first
    fn same_keyed(name: &str, batches: &[RecordBatch], options: &WriteOptions) -> Option<usize> {
        let schema = batches[0].schema();
        let plain = crate::write::plain_schema(&schema).expect("a dictionary of structs");
        let written_out = |b: &RecordBatch| {
            let columns = b.columns().iter().map(|c| only_array(c, &[]).unwrap());
            RecordBatch::try_new(plain.clone(), columns.collect()).unwrap()
        };
        let whole: Vec<RecordBatch> = batches.iter().map(written_out).collect();
        let write = |batches: &[RecordBatch], shared_levels: bool, cdc: Option<CdcOptions>| {
            let options = WriteOptions {
                shared_levels,
                content_defined_chunking: cdc,
                ..options.clone()
            };
            let file = NamedTempFile::new().unwrap();
            let schema = batches[0].schema();
            write_batches(file.path(), schema, batches.to_vec(), &options).unwrap();
            std::fs::read(file.path()).unwrap()
        };
        let want = write(&whole, false, None);
        assert!(write(batches, true, None) == want, "{name}: another file");
        assert!(
            write(batches, false, None) == want,
            "{name}: another file, plain"
        );
        for cdc in chunk_sizes() {
            let want = write(&whole, false, Some(cdc));
            for shared_levels in [true, false] {
                assert!(
                    write(batches, shared_levels, Some(cdc)) == want,
                    "{name}: another file with {cdc:?}, shared levels {shared_levels}"
                );
            }
        }
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let one = options.max_row_group_rows.is_none_or(|max| rows <= max);
        (options.adaptive_dictionary && one && samples(&plain)).then(|| {
            let props = properties(&plain, batches, options, false).unwrap();
            let groups = row_groups(batches.to_vec(), rows.max(1));
            let file = NamedTempFile::new().unwrap();
            super::write(file.reopen().unwrap(), &plain, &groups, &props, true)
                .unwrap()
                .1
        })
    }

    #[test]
    fn dictionaries_of_structs_are_their_values() {
        let fields = |n: usize| {
            let deep = in_struct(vec![("s", strings(3 * n, 40)), ("i", ints(3 * n))]);
            let deep = in_lists::<i64>(in_lists::<i32>(deep));
            let distinct = deep.len();
            vec![
                ("deep", deep),
                ("ids", strings(distinct, distinct)),
                ("s", strings(distinct, 9)),
                ("i", ints(distinct)),
                ("none", new_null_array(&DataType::Utf8, distinct)),
            ]
        };
        let beside = |a: ArrayRef| batch(vec![("i", ints(a.len())), ("a", a)]);
        for n in [30, 900, 9000] {
            let of = |rows| keyed(in_struct(fields(n)), rows);
            assert_eq!(same_keyed("rows", &[beside(of(4 * n))], &shared()), Some(0));
            let lists = beside(in_lists::<i64>(of(6 * n)));
            let rows = lists.num_rows();
            let one = std::slice::from_ref(&lists);
            assert_eq!(same_keyed("lists", one, &shared()), Some(0));
            // (batches of dictionaries of their own, cut anywhere)
            let parts = [
                lists.slice(n / 2, rows - n / 2),
                lists.slice(3, 0),
                beside(in_lists::<i64>(keyed(in_struct(fields(n / 3 + 1)), 2 * n))),
                lists.slice(0, n / 9),
            ];
            assert_eq!(same_keyed("slices", &parts, &shared()), Some(0));
            let columns = unshared_columns(&lists.schema(), true).unwrap();
            assert!(columns.is_empty(), "{columns:?}");
            for options in [
                WriteOptions {
                    max_row_group_rows: Some(rows / 3 + 1),
                    ..shared()
                },
                WriteOptions {
                    adaptive_dictionary: false,
                    spec_names: true,
                    ..shared()
                },
            ] {
                assert_eq!(same_keyed("written out", &parts, &options), None);
            }
        }
    }

    /// A struct of no nulls, each value a key's, has no hidden values to be sampled apart
    #[test]
    fn whole_dictionaries() {
        for n in [100, 5000, 30_000] {
            let columns = [
                ("ids", strings(n, n)),
                ("s", strings(n, 70)),
                ("i", ints(n)),
            ];
            let fields = columns
                .iter()
                .map(|(n, a)| Field::new(*n, a.data_type().clone(), true));
            let arrays = columns.iter().map(|(_, a)| a.clone()).collect();
            let values: ArrayRef = Arc::new(StructArray::new(fields.collect(), arrays, None));
            for every in [1, 2, 5] {
                let keys = (0..n * every).map(|i| (i / every) as i32);
                let keys = arrow_array::Int32Array::from_iter_values(keys);
                let keyed = arrow_array::DictionaryArray::new(keys, values.clone());
                let lists = in_lists::<i32>(Arc::new(keyed));
                let batch = batch(vec![("a", lists)]);
                let chunks = same_keyed("whole", std::slice::from_ref(&batch), &shared());
                assert_eq!(chunks, Some(0), "{n} {every}");
            }
        }
    }

    /// What arrow-rs encodes under a dictionary is written out for it, by itself.
    #[test]
    fn dictionaries_with_columns_that_are_arrow_rs_s() {
        let n = 40_000;
        let long: ArrayRef = Arc::new(StringArray::from_iter_values(
            (0..n).map(|i| format!("{i:060}")),
        ));
        let values = || in_struct(vec![("long", long.clone()), ("i", ints(n))]);
        let table = |a: ArrayRef| [batch(vec![("a", in_lists::<i32>(a))])];
        let over_a_page = table(keyed(values(), 2 * n));
        assert_eq!(same_keyed("over a page", &over_a_page, &shared()), Some(1));

        let keys = arrow_array::Int64Array::from_iter(
            (0..n).map(|i| (i % 9 != 5).then_some(i as i64 % 50)),
        );
        let nulls = arrow_array::DictionaryArray::new(keys, values());
        let chunks = same_keyed("null keys", &table(Arc::new(nulls)), &shared());
        assert_eq!(chunks, Some(2));

        let inner = keyed(in_struct(vec![("s", strings(50, 20))]), 300);
        let nested = keyed(in_struct(vec![("d", inner), ("i", ints(300))]), 2000);
        assert_eq!(same_keyed("two", &table(nested), &shared()), Some(1));

        // (of another type, and the whole table is written out: it is not sampled here)
        let small = arrow_cast::cast(&ints(500), &DataType::Int32).unwrap();
        let other = keyed(in_struct(vec![("x", small), ("i", ints(500))]), 4000);
        assert_eq!(same_keyed("another type", &table(other), &shared()), None);
    }

    /// What a column of an encoded type holds can still make it arrow-rs's.
    #[test]
    fn values_that_are_arrow_rs_s() {
        let n = 40_000;
        let one = |a: ArrayRef| [batch(vec![("a", a), ("i", ints(n))])];
        let nan = (0..n).map(|i| if i == 77 { f64::NAN } else { i as f64 % 9.0 });
        let nan: ArrayRef = Arc::new(Float64Array::from_iter_values(nan));
        assert_eq!(same_files("a NaN", &one(nan), &shared()), 1);
        let long = |distinct: usize| -> ArrayRef {
            let text = |i: usize| format!("{:060}", i * 7919 % distinct);
            Arc::new(StringArray::from_iter_values((0..n).map(text)))
        };
        assert_eq!(same_files("over a page", &one(long(n)), &shared()), 1);
        assert_eq!(
            same_files("over a dictionary", &one(long(n / 2)), &shared()),
            1
        );
        assert_eq!(same_files("under both", &one(long(n / 20)), &shared()), 0);
    }

    /// A nested column with as many nulls as rows, and values too: its page is not indexed as
    /// one of nothing but nulls (arrow-rs did so before 60.2.0, and a reader could skip it).
    #[test]
    fn as_many_nulls_as_rows_is_not_all_null() {
        let list = |items: Vec<Option<i64>>, lengths: Vec<usize>| -> ArrayRef {
            let item = Arc::new(Field::new("item", DataType::Int64, true));
            let offsets = arrow_buffer::OffsetBuffer::from_lengths(lengths);
            let items = Arc::new(Int64Array::from(items));
            Arc::new(GenericListArray::<i32>::new(item, offsets, items, None))
        };
        let same = list(vec![Some(1), None, None, Some(2)], vec![3, 1]);
        assert_eq!(
            same_files("as many", &[batch(vec![("a", same)])], &shared()),
            0
        );
        let more = list(vec![Some(1), None, None, None], vec![3, 1]);
        assert_eq!(
            same_files("more", &[batch(vec![("a", more)])], &shared()),
            0
        );
    }

    #[test]
    fn options() {
        let n = 5000;
        let columns = vec![
            ("s", strings(n, 50)),
            ("ids", strings(n, n)),
            ("i", ints(n)),
        ];
        let table = [batch(vec![("a", in_lists::<i32>(in_struct(columns)))])];
        let base = shared();
        let zstd = |level| Compression::ZSTD(ZstdLevel::try_new(level).unwrap());
        let encoded = vec![("a.list.element.ids".to_string(), Encoding::DELTA_BYTE_ARRAY)];
        let sorting = parquet::file::metadata::SortingColumn {
            column_idx: 1,
            descending: false,
            nulls_first: true,
        };
        for (name, by_arrow_rs, options) in [
            (
                "spec names",
                0,
                WriteOptions {
                    spec_names: true,
                    ..base.clone()
                },
            ),
            (
                "zstd 9",
                0,
                WriteOptions {
                    compression: zstd(9),
                    ..base.clone()
                },
            ),
            (
                "no sample",
                0,
                WriteOptions {
                    adaptive_dictionary: false,
                    ..base.clone()
                },
            ),
            (
                "sorted",
                0,
                WriteOptions {
                    sorting_columns: Some(vec![sorting]),
                    ..base.clone()
                },
            ),
            (
                "one thread",
                0,
                WriteOptions {
                    max_workers: Some(1),
                    ..base.clone()
                },
            ),
            (
                "an encoding of its own",
                1,
                WriteOptions {
                    spec_names: true,
                    column_encodings: encoded,
                    ..base.clone()
                },
            ),
        ] {
            assert_eq!(same_files(name, &table, &options), by_arrow_rs, "{name}");
        }
        // One row group sampled for all, and one with no values of a column that has them
        let mut parts = vec![batch(vec![("s", new_null_array(&DataType::Utf8, 700))])];
        parts.push(batch(vec![("s", strings(n, n))]));
        let options = WriteOptions {
            max_row_group_rows: Some(700),
            ..base.clone()
        };
        assert_eq!(same_files("row groups", &parts, &options), 0);
    }

    /// Columns of many pages: with no nulls allowed (so no definition levels, or fewer), and
    /// with their pages' statistics in every order, some pages all null.
    #[test]
    fn pages_in_every_order() {
        let n = 4000;
        let ints = |value: &dyn Fn(usize) -> Option<i64>| -> ArrayRef {
            Arc::new(Int64Array::from_iter((0..n).map(value)))
        };
        let texts = |value: &dyn Fn(usize) -> usize| -> ArrayRef {
            let text = |i| Some(format!("{:05}", value(i)));
            Arc::new(StringArray::from_iter((0..n).map(text)))
        };
        let columns: Vec<(&str, ArrayRef)> = vec![
            ("up", ints(&|i| Some(i as i64))),
            ("down", ints(&|i| Some(-(i as i64)))),
            ("one", ints(&|_| Some(7))),
            ("up in steps", ints(&|i| Some(i as i64 / 900))),
            ("down in steps", ints(&|i| Some(-(i as i64) / 900))),
            ("up and down", ints(&|i| Some((i as i64 - 2000).abs()))),
            ("text up", texts(&|i| i / 3)),
            ("text down", texts(&|i| (n - i) / 3)),
        ];
        let gaps = |i: usize| (i % 2000 < 1000).then_some(-(i as i64));
        let fields = columns.iter().map(|(name, column)| {
            // (only what has no nulls can be under a field that allows none)
            Field::new(*name, column.data_type().clone(), false)
        });
        let fields: Fields = fields.collect();
        let arrays: Vec<ArrayRef> = columns.iter().map(|(_, a)| a.clone()).collect();
        let nested = StructArray::new(fields.clone(), arrays.clone(), None);
        let item = Arc::new(Field::new("item", nested.data_type().clone(), false));
        let offsets = arrow_buffer::OffsetBuffer::from_lengths([4; 1000]);
        let lists = GenericListArray::<i32>::new(item, offsets, Arc::new(nested), None);
        let required = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap();
        let lists = RecordBatch::try_from_iter([("a", Arc::new(lists) as ArrayRef)]).unwrap();
        let mut nullable = columns;
        nullable.push(("gaps", ints(&gaps)));
        for adaptive_dictionary in [true, false] {
            for max_row_group_rows in [None, Some(700)] {
                let options = WriteOptions {
                    adaptive_dictionary,
                    max_row_group_rows,
                    ..shared()
                };
                for (name, batch) in [
                    ("required", &required),
                    ("nullable", &batch(nullable.clone())),
                    ("in lists", &lists),
                ] {
                    let batches = std::slice::from_ref(batch);
                    assert_eq!(same_files(name, batches, &options), 0, "{name}");
                }
            }
        }
    }

    /// Options the encoder does not take leave the whole write as it is without it.
    #[test]
    fn options_that_turn_it_off() {
        let table = batch(vec![("s", strings(900, 50))]);
        for options in [
            WriteOptions {
                compression: Compression::SNAPPY,
                ..shared()
            },
            WriteOptions {
                compression: Compression::UNCOMPRESSED,
                ..shared()
            },
        ] {
            let write = |options: &WriteOptions| {
                let file = NamedTempFile::new().unwrap();
                write_batches(file.path(), table.schema(), vec![table.clone()], options).unwrap();
                std::fs::read(file.path()).unwrap()
            };
            let off = WriteOptions {
                shared_levels: false,
                ..options.clone()
            };
            assert!(write(&options) == write(&off), "{options:?}");
        }
    }

    #[test]
    fn no_rows_and_no_columns() {
        let table = batch(vec![("s", strings(5, 5))]);
        assert_eq!(same_files("no rows", &[table.slice(0, 0)], &shared()), 0);
        let twice = Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("s", DataType::Utf8, true),
        ]);
        let twice = RecordBatch::try_new(Arc::new(twice), vec![strings(900, 900), strings(900, 9)]);
        same_files("two columns of a name", &[twice.unwrap()], &shared());
    }

    /// A type Parquet does not have fails as it does without the encoder, nothing left.
    #[test]
    fn a_type_that_cannot_be_written() {
        let t = DataType::Interval(arrow_schema::IntervalUnit::MonthDayNano);
        let schema = Arc::new(Schema::new(vec![
            Field::new("s", DataType::Utf8, true),
            Field::new("x", t.clone(), true),
        ]));
        let columns = vec![strings(9, 3), new_null_array(&t, 9)];
        let table = RecordBatch::try_new(schema.clone(), columns).unwrap();
        let error = |options: &WriteOptions| {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("a.parquet");
            let e = write_batches(&path, schema.clone(), vec![table.clone()], options);
            assert!(!path.exists());
            let name = path.display().to_string();
            e.map_err(|e| e.to_string().replace(&name, "")).unwrap_err()
        };
        assert_eq!(error(&shared()), error(&WriteOptions::default()));
    }
}
