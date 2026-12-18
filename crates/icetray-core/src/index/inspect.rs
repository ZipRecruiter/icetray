//! The footer stage of the index: the checks `FileIndex::inspect` makes on
//! a footer before any key chunk is fetched, the footer as kept, and every
//! tier's resident bytes predicted from it (RFD 017).

use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

use parquet::basic::Type as PhysicalType;
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::file::page_index::column_index::ColumnIndexMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::schema::types::{ColumnDescriptor, SchemaDescriptor};

use super::build::{OnDisk, Reuse, reusable_disk_chunks, verified_under};
use super::order_fences::{groups_heap, long_keys, long_orders, parts_heap};
use super::ordered::OrderVerified;
use super::record::FenceBytes;
use super::{
    FileFault, KeyShape, OrderLeaf, OrderShape, ResidentBytes, ResidentParts, ValueColumn,
    ValueShape, bits_per_key, file_fault, identity_of, record, saturating_sum, saturating_sum_all,
};
use crate::approx;
use crate::column;
use crate::config::Residency;
use crate::error::{Error, RefusalReason, Result};
use crate::key::{Key, KeyType, UUID_BYTES};
use crate::local::{ChunkRules, LocalDir, chunk_file_bytes};
use crate::manifest::TableLayout;
use crate::order::{self, Admit, OrderColumnLayout, OrderFacts, OrderType, OrderValue};
use crate::parquet_io::FileHandle;

/// A data file past the footer stage of `FileIndex::build`: its footer
/// checked and trimmed, its resident bytes predicted, and no key chunk
/// fetched yet. `build` is the chunk stage; between the two a caller holds
/// the level gate of RFD 020 and the budget check of RFD 017.
#[derive(Debug)]
pub(crate) struct Inspected {
    pub(super) table: String,
    pub(super) handle: Arc<FileHandle>,
    pub(super) metadata: Arc<ParquetMetaData>,
    pub(super) layout: Layout,
    pub(super) predicted: ResidentBytes,
    /// What `trusted_key_range` found in the local directory for the
    /// file, once it looked: `build` takes a trusted chunk file as it is
    /// and rewrites a rejected one, checking neither a second time.
    pub(super) reuse: Option<Reuse>,
}

impl Inspected {
    /// The footer as kept, which every page index the file has is read
    /// from.
    pub(crate) fn metadata(&self) -> &ParquetMetaData {
        &self.metadata
    }

    /// The key column's leaf in the footer's schema.
    pub(crate) fn key_leaf(&self) -> usize {
        self.layout.key_leaf
    }

    /// Each value column's leaf in the footer's schema, in the layout's
    /// order; `None` for a column the file was written before.
    pub(crate) fn value_leaves(&self) -> Vec<Option<usize>> {
        self.layout.value_leaves()
    }

    /// The order column's leaf in the footer's schema; `None` on a
    /// key-value table.
    pub(crate) fn order_leaf(&self) -> Option<usize> {
        self.layout.order_leaf()
    }

    /// Every tier's resident bytes for the file, from its footer alone.
    pub(crate) fn predicted(&self) -> &ResidentBytes {
        &self.predicted
    }

    /// The bytes a Disk-tier `build` would add to `local`'s `index/`: zero
    /// when a chunk file with this file's identity and verification context
    /// already stores exactly the chunks it verifies (`verified_ranges`),
    /// under the rules it verifies them by, since `build` reuses it and
    /// writes nothing, otherwise the chunk file `build` would write
    /// (`predicted().disk_bytes`), which is what `LocalDir::index_bytes_in_use`
    /// counts for the file once written, its verification record estimated,
    /// so the budget is checked in the units it is measured in. The disk
    /// budget is checked against this rather than against the prediction
    /// alone, so a restart over a directory that already holds the table's
    /// chunk files is not charged for them twice (RFD 017). Reads the chunk
    /// file's header and no payload byte; a chunk file that fails a check
    /// counts as absent. A file that passes the header's checks but fails
    /// its payload checksum at `build` counts zero here and is rewritten
    /// there over itself, at about the size `index/` already counts for it.
    pub(crate) fn disk_bytes_needed(&self, local: &LocalDir) -> Result<u64> {
        let ranges = self
            .layout
            .verified_ranges(&self.metadata, self.handle.size());
        let under = verified_under(self.layout.key_shape.key_type(), self.layout.rules());
        Ok(
            match reusable_disk_chunks(&self.handle, local, &ranges, under)? {
                OnDisk::Reusable(_) => 0,
                OnDisk::Absent | OnDisk::Stale(_) => self.predicted.disk_bytes,
            },
        )
    }
}

/// The key leaf of a file, each value column it holds, its order column
/// on an ordered table, and how each decodes, from the footer.
#[derive(Debug)]
pub(super) struct Layout {
    pub(super) key_leaf: usize,
    pub(super) key_shape: KeyShape,
    /// Per value column of the table's layout, in its order, the column
    /// the file holds; `None` for one it was written before.
    pub(super) values: Vec<Option<ValueColumn>>,
    /// The order column the file holds; `None` on a key-value table.
    pub(super) order: Option<OrderLeaf>,
}

impl Layout {
    /// Each value column's leaf, in the layout's order.
    pub(super) fn value_leaves(&self) -> Vec<Option<usize>> {
        self.values
            .iter()
            .map(|value| value.map(|value| value.leaf))
            .collect()
    }

    /// The leaves of the value columns the file holds, the ones whose
    /// offset index the footer keeps (`kept_footer`).
    pub(super) fn held_value_leaves(&self) -> Vec<usize> {
        self.values
            .iter()
            .flatten()
            .map(|value| value.leaf)
            .collect()
    }

    /// The order column's leaf; `None` on a key-value table.
    pub(super) fn order_leaf(&self) -> Option<usize> {
        self.order.map(|order| order.leaf)
    }

    /// The rules the file's chunks are verified under, and its chunk file
    /// named by: the ordered rules with the order column's field id on an
    /// ordered table, the key-value rules otherwise (RFD 025, Load).
    pub(super) fn rules(&self) -> ChunkRules {
        rules_of(self.order)
    }

    /// The column chunks a build fetches and verifies, and a Disk-tier
    /// chunk file stores: every key column chunk, then on an ordered table
    /// every order column chunk, each in row group order (RFD 025, Load).
    pub(super) fn verified_ranges(
        &self,
        metadata: &ParquetMetaData,
        file_size: u64,
    ) -> Vec<Range<u64>> {
        let mut ranges = column_chunk_ranges(metadata, self.key_leaf, file_size);
        if let Some(order) = self.order {
            ranges.extend(column_chunk_ranges(metadata, order.leaf, file_size));
        }
        ranges
    }

    /// The checks `FileIndex::inspect` makes on the footer, in order: every
    /// column resolves under `layout`, the snapshot's (`column::resolve`),
    /// the key's physical type matches the key type, each value column's
    /// is a byte array, the order column's is one its order type admits
    /// (`order_leaf`), the file has rows and its row counts agree, and the
    /// key column, the order column, and every value column the file holds
    /// have an offset index that describes their pages.
    pub(super) fn inspect(
        table: &str,
        handle: &FileHandle,
        metadata: &ParquetMetaData,
        layout: &TableLayout,
    ) -> Result<Self> {
        let path = handle.location.as_str();
        let size = handle.size();
        let schema = metadata.file_metadata().schema_descr();
        let columns = column::resolve(table, path, schema, layout)?;
        let key_leaf = columns.key_leaf;
        let key_shape = key_shape(table, path, layout.key_type, &schema.column(key_leaf))?;
        let values = columns
            .value_leaves
            .iter()
            .map(|leaf| {
                leaf.map(|leaf| {
                    value_shape(path, &schema.column(leaf)).map(|shape| ValueColumn { leaf, shape })
                })
                .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let order = order_leaf(
            table,
            path,
            schema,
            layout.order.as_ref(),
            columns.order_leaf,
        )?;
        if metadata.file_metadata().num_rows() == 0 {
            return Err(file_fault(path, FileFault::NoRows));
        }
        check_row_counts(path, metadata)?;
        check_offset_index(path, metadata, key_leaf, size)?;
        if let Some(order) = order {
            check_offset_index(path, metadata, order.leaf, size)?;
        }
        for value in values.iter().flatten() {
            check_offset_index(path, metadata, value.leaf, size)?;
        }
        Ok(Self {
            key_leaf,
            key_shape,
            values,
            order,
        })
    }
}

/// The order column `order` of the table, which the file at `path` holds
/// at `leaf` of `schema` (`column::resolve`), with how it decodes, or
/// `RefusalReason::OrderTypeMismatch` under `table` when its Parquet type
/// is not one the order type admits (`OrderType::admits`). `None` on a
/// key-value table, where both are `None`.
pub(super) fn order_leaf(
    table: &str,
    path: &str,
    schema: &SchemaDescriptor,
    order: Option<&OrderColumnLayout>,
    leaf: Option<usize>,
) -> Result<Option<OrderLeaf>> {
    order
        .zip(leaf)
        .map(|(order, leaf)| {
            order_shape(table, path, order.order_type, &schema.column(leaf)).map(|shape| {
                OrderLeaf {
                    leaf,
                    shape,
                    field_id: order.field_id,
                }
            })
        })
        .transpose()
}

/// How an order column of `order_type` stored as `descr` decodes, or
/// `RefusalReason::OrderTypeMismatch` when the type does not admit it.
fn order_shape(
    table: &str,
    path: &str,
    order_type: OrderType,
    descr: &ColumnDescriptor,
) -> Result<OrderShape> {
    match order_type.admits(descr) {
        Admit::Exact => Ok(match order_type {
            OrderType::Int | OrderType::Date => OrderShape::Int32,
            OrderType::Long
            | OrderType::Timestamp
            | OrderType::TimestampTz
            | OrderType::TimestampNs
            | OrderType::TimestampTzNs => OrderShape::Int64,
            OrderType::String => OrderShape::Str,
            OrderType::Binary => OrderShape::Bin,
            OrderType::Fixed(width) => OrderShape::Fixed(width),
        }),
        Admit::PromotedFromInt => Ok(OrderShape::Int32),
        Admit::Mismatch => Err(Error::refused(
            table,
            RefusalReason::OrderTypeMismatch {
                path: path.to_string(),
                expected: order_type,
                got: order::stored_type(descr),
            },
        )),
    }
}

/// How the key column decodes, or `RefusalReason::KeyTypeMismatch` when its
/// physical type is not the one `key_type` maps to: a uuid is a
/// `FIXED_LEN_BYTE_ARRAY` of `UUID_BYTES`, and a binary key's
/// `FIXED_LEN_BYTE_ARRAY` is at least one byte wide. A width of 0 holds
/// one distinct value, so it cannot key a table of more than one row, and
/// parquet's fixed-width decoder asserts a width above 0.
fn key_shape(
    table: &str,
    path: &str,
    key_type: KeyType,
    descr: &ColumnDescriptor,
) -> Result<KeyShape> {
    let physical = descr.physical_type();
    let width = usize::try_from(descr.type_length());
    let uuid_width = width.is_ok_and(|len| len == UUID_BYTES);
    let keying_width = width.is_ok_and(|len| len > 0);
    let shape = match (key_type, physical) {
        (KeyType::Long, PhysicalType::INT64) => Some(KeyShape::Long),
        (KeyType::String, PhysicalType::BYTE_ARRAY) => Some(KeyShape::Str),
        (KeyType::Binary, PhysicalType::BYTE_ARRAY) => Some(KeyShape::Bin),
        (KeyType::Binary, PhysicalType::FIXED_LEN_BYTE_ARRAY) if keying_width => {
            Some(KeyShape::FixedBin)
        }
        (KeyType::Uuid, PhysicalType::FIXED_LEN_BYTE_ARRAY) if uuid_width => Some(KeyShape::Uuid),
        (
            KeyType::Long | KeyType::String | KeyType::Binary | KeyType::Uuid,
            PhysicalType::BOOLEAN
            | PhysicalType::INT32
            | PhysicalType::INT64
            | PhysicalType::INT96
            | PhysicalType::FLOAT
            | PhysicalType::DOUBLE
            | PhysicalType::BYTE_ARRAY
            | PhysicalType::FIXED_LEN_BYTE_ARRAY,
        ) => None,
    };
    shape.ok_or_else(|| {
        Error::refused(
            table,
            RefusalReason::KeyTypeMismatch {
                path: path.to_string(),
                expected: key_type,
                got: physical,
            },
        )
    })
}

/// How a value column decodes, or `FileFault::ValuePhysicalType` when it
/// is not a byte array of either width, or `FileFault::ZeroWidthValue` for
/// a `FIXED_LEN_BYTE_ARRAY` of width 0.
fn value_shape(path: &str, descr: &ColumnDescriptor) -> Result<ValueShape> {
    let physical = descr.physical_type();
    match physical {
        PhysicalType::BYTE_ARRAY => Ok(ValueShape::Variable),
        PhysicalType::FIXED_LEN_BYTE_ARRAY if descr.type_length() > 0 => Ok(ValueShape::Fixed),
        PhysicalType::FIXED_LEN_BYTE_ARRAY => Err(file_fault(path, FileFault::ZeroWidthValue)),
        PhysicalType::BOOLEAN
        | PhysicalType::INT32
        | PhysicalType::INT64
        | PhysicalType::INT96
        | PhysicalType::FLOAT
        | PhysicalType::DOUBLE => Err(file_fault(
            path,
            FileFault::ValuePhysicalType { got: physical },
        )),
    }
}

/// The footer's row counts, checked once so that the lookup path converts
/// its numbers with no fallible step: the file's count and every row
/// group's are non-negative and the row groups sum to the file's, as the
/// format requires. A footer that disagrees with itself is
/// `FileFault::InconsistentRowCounts`.
fn check_row_counts(path: &str, metadata: &ParquetMetaData) -> Result<()> {
    let rows = metadata.file_metadata().num_rows();
    let group_rows = metadata.row_groups().iter().try_fold(0i64, |sum, group| {
        let rows = group.num_rows();
        (rows >= 0).then(|| sum.checked_add(rows)).flatten()
    });
    if rows < 0 || group_rows != Some(rows) {
        return Err(file_fault(path, FileFault::InconsistentRowCounts));
    }
    Ok(())
}

/// The offset index of `leaf` in every row group of a file of `file_size`
/// bytes, checked once so that the lookup path converts its numbers with no
/// fallible step: an index is present, the column chunk has a non-negative
/// offset and size and ends at or before the file's last byte, every page
/// has a non-negative offset and a size above zero, since its size counts
/// its header, and lies inside the chunk, the first page is at row zero,
/// first rows are strictly increasing and inside the row group, and a row
/// group with rows has a page. A footer without
/// the index is `FileFault::MissingPageIndex`; one whose index fails a
/// check is `FileFault::InconsistentOffsetIndex`.
fn check_offset_index(
    path: &str,
    metadata: &ParquetMetaData,
    leaf: usize,
    file_size: u64,
) -> Result<()> {
    let offset_index = metadata
        .offset_index()
        .ok_or_else(|| file_fault(path, FileFault::MissingPageIndex))?;
    for (row_group, group) in metadata.row_groups().iter().enumerate() {
        let inconsistent = || file_fault(path, FileFault::InconsistentOffsetIndex { row_group });
        let rows = group.num_rows();
        let locations = offset_index
            .get(row_group)
            .and_then(|columns| columns.get(leaf))
            .ok_or_else(|| file_fault(path, FileFault::MissingPageIndex))?
            .page_locations();
        if rows > 0 && locations.is_empty() {
            return Err(inconsistent());
        }
        let chunk = chunk_range(group.column(leaf), file_size).ok_or_else(inconsistent)?;
        let mut previous: Option<i64> = None;
        for location in locations {
            let in_chunk = u64::try_from(location.offset).is_ok_and(|start| {
                u64::try_from(location.compressed_page_size).is_ok_and(|len| {
                    len > 0 && start >= chunk.start && start.saturating_add(len) <= chunk.end
                })
            });
            let in_group = location.first_row_index >= 0 && location.first_row_index < rows;
            let in_order = previous.map_or(location.first_row_index == 0, |first| {
                first < location.first_row_index
            });
            if !in_chunk || !in_group || !in_order {
                return Err(inconsistent());
            }
            previous = Some(location.first_row_index);
        }
    }
    Ok(())
}

/// The footer as the index keeps it: a copy of `metadata` with the column
/// index of every column but the key replaced by `NONE` in every row group,
/// so the page minimums and maximums of the value columns, which the reader
/// never consults and which dominate the index of a large-value table, are
/// not resident (RFD 017), nor those of an ordered table's order column,
/// whose pages the order fences place (RFD 025); and the offset index of
/// every column but the key, `order_leaf`, an ordered table's order
/// column, and `value_leaves`, the value columns the table serves that the
/// file holds, replaced by an empty one, so a column the table does not
/// serve costs nothing resident however wide the file (RFD 004, RFD 022).
/// A replaced entry stays in its place, so every kept one is still found
/// at its leaf. Always a copy, never the footer moved: the bytes
/// `ParquetMetaData::memory_size` reports follow each vector's capacity,
/// which a copy sets from its contents alone, so the footer as kept and a
/// copy of the footer as loaded measure the same and
/// `predicted_resident_bytes` is exact from either.
pub(super) fn kept_footer(
    metadata: &ParquetMetaData,
    key_leaf: usize,
    order_leaf: Option<usize>,
    value_leaves: &[usize],
) -> ParquetMetaData {
    let mut builder = metadata.clone().into_builder();
    if let Some(mut column_index) = builder.take_column_index() {
        for row_group in &mut column_index {
            for (leaf, entry) in row_group.iter_mut().enumerate() {
                if leaf != key_leaf {
                    *entry = ColumnIndexMetaData::NONE;
                }
            }
        }
        builder = builder.set_column_index(Some(column_index));
    }
    let offsets =
        |leaf: usize| leaf == key_leaf || order_leaf == Some(leaf) || value_leaves.contains(&leaf);
    if let Some(mut offset_index) = builder.take_offset_index() {
        for row_group in &mut offset_index {
            for (leaf, entry) in row_group.iter_mut().enumerate() {
                if !offsets(leaf) {
                    *entry = OffsetIndexMetaData {
                        page_locations: Vec::new(),
                        unencoded_byte_array_data_bytes: None,
                    };
                }
            }
        }
        builder = builder.set_offset_index(Some(offset_index));
    }
    builder.build()
}

/// The byte range of a column chunk from its footer fields: from the
/// dictionary page when the chunk has one, else the first data page, for
/// the chunk's compressed size. `None` when a field is negative or the
/// chunk ends past `file_size`, the file's last byte, so no chunk range the
/// index reads claims more bytes than the file holds. Parquet's `byte_range`
/// asserts on a negative field, so every chunk the index reads goes
/// through this check at build, before anything asks parquet for its
/// range.
fn chunk_range(chunk: &ColumnChunkMetaData, file_size: u64) -> Option<Range<u64>> {
    let negative = chunk.data_page_offset() < 0
        || chunk.compressed_size() < 0
        || chunk
            .dictionary_page_offset()
            .is_some_and(|offset| offset < 0);
    if negative {
        return None;
    }
    let (start, len) = chunk.byte_range();
    let end = start.checked_add(len)?;
    (end <= file_size).then_some(start..end)
}

/// The byte range of column `leaf`'s chunk in every row group of a file
/// of `file_size` bytes, in row group order: the key column's, or an
/// ordered table's order column's. `inspect` checked every such chunk's
/// offset and size against that size (`check_offset_index`).
pub(super) fn column_chunk_ranges(
    metadata: &ParquetMetaData,
    leaf: usize,
    file_size: u64,
) -> Vec<Range<u64>> {
    metadata
        .row_groups()
        .iter()
        .map(|group| {
            chunk_range(group.column(leaf), file_size)
                .expect("column chunk offsets and sizes were checked at build")
        })
        .collect()
}

/// The rules a file with order column `order` is verified under:
/// `ChunkRules::Ordered` by its field id, or `ChunkRules::KeyValue` without
/// one.
pub(super) fn rules_of(order: Option<OrderLeaf>) -> ChunkRules {
    order.map_or(ChunkRules::KeyValue, |order| ChunkRules::Ordered {
        order_field_id: order.field_id,
    })
}

/// The byte range of a bloom filter from its footer fields, `None` when the
/// offset is negative, the length is absent or negative, or the filter ends
/// past `file_size`, the file's last byte.
fn filter_range(offset: i64, length: Option<i32>, file_size: u64) -> Option<Range<u64>> {
    let start = u64::try_from(offset).ok()?;
    let end = start.checked_add(u64::try_from(length?).ok()?)?;
    (end <= file_size).then_some(start..end)
}

/// The byte range of the key column's bloom filter in every row group. The
/// Bloom tier stands the filter in for the key chunk, so a row group without
/// one is `RefusalReason::NoBloomFilter`, and one whose filter the footer
/// places nowhere the file holds, with a negative offset, no length, a
/// negative length, or an end past the file's last byte, is
/// `FileFault::UnplaceableBloomFilter`.
pub(super) fn bloom_ranges(
    table: &str,
    handle: &FileHandle,
    metadata: &ParquetMetaData,
    key_leaf: usize,
) -> Result<Vec<Range<u64>>> {
    let path = handle.location.as_str();
    metadata
        .row_groups()
        .iter()
        .enumerate()
        .map(|(row_group, group)| {
            let column = group.column(key_leaf);
            let Some(offset) = column.bloom_filter_offset() else {
                return Err(Error::refused(
                    table,
                    RefusalReason::NoBloomFilter {
                        path: path.to_string(),
                        row_group,
                    },
                ));
            };
            filter_range(offset, column.bloom_filter_length(), handle.size())
                .ok_or_else(|| file_fault(path, FileFault::UnplaceableBloomFilter { row_group }))
        })
        .collect()
}

/// The parts every tier's resident bytes are made of, from the footer, so
/// `predicted_resident_bytes` and `resident_bytes` cannot drift; the doc of
/// the former says which are exact and which estimated. The parts are sums
/// over row groups of footer numbers, and they saturate: a key chunk or
/// filter is bounded by the file's size, but a footer may place every row
/// group's chunk over the same bytes, and the fence estimate multiplies a
/// footer's byte count, so the sum of a footer that lies is bounded by
/// nothing, and one that would wrap stays at `u64::MAX` instead of wrapping
/// to a small number.
pub(super) struct ResidentSet {
    footer: u64,
    key_chunks: u64,
    chunk_file: u64,
    fences: u64,
    /// An ordered file's order facts (`OrderFacts`); zero for a key-value
    /// file.
    order_facts: u64,
    /// An ordered file's order fences (`OrderFences`); zero for a
    /// key-value file.
    order_fences: u64,
    filters: Option<u64>,
    rows: u64,
}

/// What a built index holds exactly that the footer only estimates: its
/// fences, and an ordered file's order facts and order fences.
pub(super) type Built<'a> = (&'a [Vec<Key>], Option<&'a OrderVerified>);

impl ResidentSet {
    /// From `metadata` of the file `handle` opens, keyed by `key_type`, its
    /// footer as kept with `order`'s leaf and `value_leaves` (`kept_footer`),
    /// with the fences and the order facts exact when `built` gives them and
    /// estimated from the footer otherwise, the order fences as the key
    /// fences are (`estimated_order_fences`). A key or order chunk
    /// `chunk_range` cannot place counts as zero and is left out of the
    /// chunk file, which an ordered file's order chunks are part of and
    /// which is named by the rules it is verified under (`rules_of`), and
    /// whose verification record is estimated from the footer
    /// (`record::estimated_len`), and the filters are `None` when any row
    /// group's filter is one `filter_range` cannot place.
    pub(super) fn from_footer(
        metadata: &ParquetMetaData,
        key_leaf: usize,
        order: Option<OrderLeaf>,
        value_leaves: &[usize],
        key_type: KeyType,
        handle: &FileHandle,
        built: Option<Built<'_>>,
    ) -> Self {
        let file_size = handle.size();
        let key_columns = || {
            metadata
                .row_groups()
                .iter()
                .map(|group| group.column(key_leaf))
        };
        let filters = saturating_sum_all(key_columns().map(|column| {
            let range = filter_range(
                column.bloom_filter_offset()?,
                column.bloom_filter_length(),
                file_size,
            )?;
            Some(range.end - range.start)
        }));
        let placed: Vec<Range<u64>> = key_columns()
            .filter_map(|column| chunk_range(column, file_size))
            .collect();
        let key_chunks = saturating_sum(placed.iter().map(|range| range.end - range.start));
        let mut stored = placed;
        let key_fences = estimated_fence_keys(metadata, key_leaf);
        let mut record = record::estimated_len(
            key_fences
                .iter()
                .map(|&(pages, key_bytes)| (approx::count(pages), key_bytes)),
        );
        let (mut order_facts, mut order_fences) = (0, 0);
        if let Some(order) = order {
            stored.extend(
                metadata
                    .row_groups()
                    .iter()
                    .filter_map(|group| chunk_range(group.column(order.leaf), file_size)),
            );
            let values = estimated_order_bytes(metadata, order);
            let fences = estimated_order_fences(metadata, &key_fences, order);
            record = record.saturating_add(record::estimated_order_len(
                metadata
                    .row_groups()
                    .iter()
                    .map(|group| approx::measured(group.num_rows())),
                values,
                fences.iter().copied(),
            ));
            (order_facts, order_fences) = match built.and_then(|(_, order)| order) {
                Some(order) => (
                    exact_order_fact_bytes(&order.facts),
                    order.fences.heap_bytes(),
                ),
                None => (
                    order_fact_bytes(
                        metadata.num_row_groups(),
                        values.map(|bytes| order.shape.heap_bytes(bytes)),
                    ),
                    order_fence_bytes(&fences, long_keys(key_type), long_orders(order.shape)),
                ),
            };
        }
        Self {
            footer: approx::count(
                kept_footer(
                    metadata,
                    key_leaf,
                    order.map(|order| order.leaf),
                    value_leaves,
                )
                .memory_size(),
            ),
            key_chunks,
            chunk_file: chunk_file_bytes(
                &identity_of(handle),
                verified_under(key_type, rules_of(order)),
                &stored,
                record,
            ),
            fences: built.map_or_else(
                || estimated_fence_bytes(metadata, key_leaf, &key_fences),
                |(fences, _)| exact_fence_bytes(fences),
            ),
            order_facts,
            order_fences,
            filters,
            rows: approx::measured(metadata.file_metadata().num_rows()),
        }
    }

    /// The parts `residency` holds (`ResidentParts`), with the footer split
    /// over `kept`, the footer as kept that `footer` measures; `None` only
    /// for Bloom when the filters are. Each footer part is what `kept`
    /// loses without it, removed in turn: the key column's column index,
    /// the only one kept, then the offset indexes, so the footer parts sum
    /// to `footer`.
    pub(super) fn parts(
        &self,
        kept: &ParquetMetaData,
        residency: Residency,
    ) -> Option<ResidentParts> {
        let size = |metadata: ParquetMetaData| approx::count(metadata.memory_size());
        let without_column_index = size(kept.clone().into_builder().set_column_index(None).build());
        let without_page_index = size(
            kept.clone()
                .into_builder()
                .set_column_index(None)
                .set_offset_index(None)
                .build(),
        );
        let (key_chunks, filters) = match residency {
            Residency::Full => (self.key_chunks, 0),
            Residency::Disk => (0, 0),
            Residency::Bloom => (0, self.filters?),
        };
        Some(ResidentParts {
            footer: without_page_index,
            key_column_index: self.footer.saturating_sub(without_column_index),
            offset_indexes: without_column_index.saturating_sub(without_page_index),
            key_fences: self.fences,
            order_facts: self.order_facts,
            order_fences: self.order_fences,
            key_chunks,
            filters,
        })
    }
}

/// The tiers' totals from their parts, saturating as the parts do. Every
/// tier holds an ordered file's order facts and order fences with its key
/// fences.
pub(super) fn tiers(set: &ResidentSet) -> ResidentBytes {
    let footer_and_fences = set
        .footer
        .saturating_add(set.fences)
        .saturating_add(set.order_facts)
        .saturating_add(set.order_fences);
    ResidentBytes {
        full: footer_and_fences.saturating_add(set.key_chunks),
        disk_memory: footer_and_fences,
        disk_bytes: set.chunk_file,
        bloom: set
            .filters
            .map(|filters| footer_and_fences.saturating_add(filters)),
        bloom_bits_per_key: set.filters.map(|filters| bits_per_key(filters, set.rows)),
        key_chunk_bytes: set.key_chunks,
        filter_bytes: set.filters,
    }
}

/// The heap an ordered file's `OrderFacts` hold: a `u64` per row group of
/// distinct keys, and what the least and greatest order value hold, `heap`
/// (none for a long). The facts are built with exact allocations.
fn order_fact_bytes(row_groups: usize, heap: [u64; 2]) -> u64 {
    approx::count(row_groups * size_of::<u64>())
        .saturating_add(heap[0])
        .saturating_add(heap[1])
}

/// `order_fact_bytes` of facts already recorded.
fn exact_order_fact_bytes(facts: &OrderFacts) -> u64 {
    let heap = |value: &OrderValue| match value {
        OrderValue::Long(_) => 0,
        OrderValue::Str(text) => approx::count(text.len()),
        OrderValue::Bytes(bytes) => approx::count(bytes.len()),
    };
    order_fact_bytes(
        facts.distinct_keys.len(),
        [heap(&facts.min), heap(&facts.max)],
    )
}

/// The bytes of the least and greatest order value of the file `order` is
/// the order column of, before any is decoded: for a byte array the
/// chunks' mean uncompressed bytes per value for both, since the footer as
/// kept holds no order column index (RFD 025, Load); for a fixed-width
/// column its width; for an integer the eight bytes of a long.
fn estimated_order_bytes(metadata: &ParquetMetaData, order: OrderLeaf) -> [u64; 2] {
    let bytes = order.shape.fixed_bytes().unwrap_or_else(|| {
        let chunks = || {
            metadata
                .row_groups()
                .iter()
                .map(|group| group.column(order.leaf))
        };
        let encoded =
            saturating_sum(chunks().map(|chunk| approx::measured(chunk.uncompressed_size())));
        let values = saturating_sum(chunks().map(|chunk| approx::measured(chunk.num_values())));
        // A column of no values has no mean.
        encoded.checked_div(values).unwrap_or(0)
    });
    [bytes; 2]
}

/// Per row group, the order fences of the file `order` is the order column
/// of, before any is decoded, as the record stores them (`FenceBytes`): a
/// fence per order page from the offset index; its key at the row group's
/// mean bytes per key fence, which `key_fences` gives
/// (`estimated_fence_keys`); and its order value at the bytes every value
/// of the shape takes (`OrderShape::fixed_bytes`), or for a byte array at
/// the chunk's uncompressed bytes per value (`mean_value_bytes`). A fence
/// keeps a prefix of its page's first value; the chunk's bytes per value
/// covers a plain chunk's values on average, and a dictionary-encoded
/// chunk's values only as far as its dictionary holds them, so the built
/// fences are charged exactly (RFD 025, Load).
fn estimated_order_fences(
    metadata: &ParquetMetaData,
    key_fences: &[(usize, u64)],
    order: OrderLeaf,
) -> Vec<FenceBytes> {
    metadata
        .row_groups()
        .iter()
        .zip(key_fences)
        .enumerate()
        .map(|(row_group, (group, &(key_pages, key_bytes)))| {
            let count = approx::count(offset_pages(metadata, row_group, order.leaf));
            let key_mean = key_bytes.checked_div(approx::count(key_pages)).unwrap_or(0);
            let orders = count.saturating_mul(
                order
                    .shape
                    .fixed_bytes()
                    .unwrap_or_else(|| mean_value_bytes(group.column(order.leaf))),
            );
            FenceBytes {
                pages: count,
                keys: count.saturating_mul(key_mean),
                orders,
            }
        })
        .collect()
}

/// The heap order fences of `groups` hold (`OrderFences::heap_bytes`):
/// each row group's entry, and its parts, longs for long keys and integer
/// order values (`long_keys`, `long_orders`) and bytes otherwise.
fn order_fence_bytes(groups: &[FenceBytes], long_keys: bool, long_orders: bool) -> u64 {
    groups
        .iter()
        .fold(groups_heap(groups.len()), |total, group| {
            total
                .saturating_add(parts_heap(long_keys, group.pages, group.keys))
                .saturating_add(parts_heap(long_orders, group.pages, group.orders))
        })
}

/// The fence array's bytes: one `Key` per key page plus what each key holds
/// on the heap. The fences are built with exact allocations.
fn exact_fence_bytes(fences: &[Vec<Key>]) -> u64 {
    fences
        .iter()
        .flatten()
        .map(|key| {
            let heap = match key {
                Key::Long(_) | Key::Uuid(_) => 0,
                Key::Str(text) => text.len(),
                Key::Bytes(raw) => raw.len(),
            };
            approx::count(size_of::<Key>() + heap)
        })
        .sum()
}

/// The fence array's bytes before the keys are decoded: one `Key` per key
/// page from the offset index plus, per page, the heap a first key of the
/// column's physical type would hold, as `predicted_resident_bytes`
/// documents: its encoded bytes, `key_fences` (`estimated_fence_keys`),
/// but none for a long, which a `Key` holds inline.
fn estimated_fence_bytes(
    metadata: &ParquetMetaData,
    key_leaf: usize,
    key_fences: &[(usize, u64)],
) -> u64 {
    let inline = metadata
        .file_metadata()
        .schema_descr()
        .column(key_leaf)
        .physical_type()
        == PhysicalType::INT64;
    key_fences
        .iter()
        .fold(0, |total: u64, &(pages, key_bytes)| {
            let heap = if inline { 0 } else { key_bytes };
            total
                .saturating_add(approx::count(pages * size_of::<Key>()))
                .saturating_add(heap)
        })
}

/// Per row group, its key pages from the offset index and the bytes the
/// first keys of those pages hold as encoded, before the keys are decoded:
/// eight per page for a long, the column's width for a fixed-width key, and
/// for a byte-array key the estimate `byte_array_fence_heap` makes.
fn estimated_fence_keys(metadata: &ParquetMetaData, key_leaf: usize) -> Vec<(usize, u64)> {
    let descr = metadata.file_metadata().schema_descr().column(key_leaf);
    let mut groups = Vec::with_capacity(metadata.num_row_groups());
    for (row_group, group) in metadata.row_groups().iter().enumerate() {
        let pages = offset_pages(metadata, row_group, key_leaf);
        let column_index = metadata
            .column_index()
            .and_then(|index| index.get(row_group))
            .and_then(|columns| columns.get(key_leaf));
        let key_bytes = match descr.physical_type() {
            PhysicalType::BYTE_ARRAY => {
                byte_array_fence_heap(column_index, group.column(key_leaf), pages)
            }
            PhysicalType::FIXED_LEN_BYTE_ARRAY => {
                approx::count(pages).saturating_mul(approx::measured(descr.type_length()))
            }
            PhysicalType::INT64 => approx::count(pages * size_of::<i64>()),
            PhysicalType::BOOLEAN
            | PhysicalType::INT32
            | PhysicalType::INT96
            | PhysicalType::FLOAT
            | PhysicalType::DOUBLE => 0,
        };
        groups.push((pages, key_bytes));
    }
    groups
}

/// The heap bytes the fences of one row group of a `BYTE_ARRAY` key column
/// would hold: the page minimums' lengths from the column index when the
/// file has one, else the chunk's mean encoded bytes per value for every
/// page.
fn byte_array_fence_heap(
    column_index: Option<&ColumnIndexMetaData>,
    chunk: &ColumnChunkMetaData,
    pages: usize,
) -> u64 {
    match column_index {
        Some(ColumnIndexMetaData::BYTE_ARRAY(index)) => index
            .min_values_iter()
            .map(|min| approx::count(min.map_or(0, <[u8]>::len)))
            .sum(),
        None
        | Some(
            ColumnIndexMetaData::NONE
            | ColumnIndexMetaData::BOOLEAN(_)
            | ColumnIndexMetaData::INT32(_)
            | ColumnIndexMetaData::INT64(_)
            | ColumnIndexMetaData::INT96(_)
            | ColumnIndexMetaData::FLOAT(_)
            | ColumnIndexMetaData::DOUBLE(_)
            | ColumnIndexMetaData::FIXED_LEN_BYTE_ARRAY(_),
        ) => approx::count(pages).saturating_mul(mean_value_bytes(chunk)),
    }
}

/// The pages of column `leaf` of `row_group` in `metadata`'s offset index;
/// none where the offset index does not hold them.
fn offset_pages(metadata: &ParquetMetaData, row_group: usize, leaf: usize) -> usize {
    metadata
        .offset_index()
        .and_then(|index| index.get(row_group))
        .and_then(|columns| columns.get(leaf))
        .map_or(0, |column| column.page_locations().len())
}

/// The mean uncompressed bytes per value of `chunk`; zero for a chunk of
/// no values, which has no mean.
fn mean_value_bytes(chunk: &ColumnChunkMetaData) -> u64 {
    let encoded = approx::measured(chunk.uncompressed_size());
    let values = approx::measured(chunk.num_values());
    encoded.checked_div(values).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use parquet::file::metadata::{FileMetaData, ParquetMetaDataBuilder};
    use parquet::file::properties::{DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH, EnabledStatistics};

    use super::*;
    use crate::approx::count;
    use crate::column::ColumnMismatch;
    use crate::config::Residency;
    use crate::contract::{PAGE_ROWS, VALUE_PAGE_BYTES};
    use crate::generation::testing::{self, Bloom, KeyColumn, TABLE, page_rows, refusal_of};
    use crate::index::testing::{
        FEW_ROWS, FIXED_KEY_BYTES, Fixture, Opened, PAGES_PER_GROUP, ROW_GROUPS, SMALL_BATCH,
        ValueColumn, contract_rows, fault_of, key_for, location, longs, pages_of, predicted_of,
        stepped, store, value_of_len, with_column_chunk, with_group_rows, with_pages,
    };
    use crate::index::{FileFault, FileIndex};
    use crate::manifest::testing::{self as manifest_testing, KEY_COLUMN, VALUE_COLUMN};

    /// A column name no fixture has.
    const ABSENT_COLUMN: &str = "absent";
    /// The value column's leaf in every fixture file: the second column.
    const VALUE_LEAF: usize = 1;
    /// A footer offset or size no file can mean: before the file's first byte.
    const NEGATIVE_OFFSET: i64 = -1;
    /// Bytes per value where value pages must be bounded by bytes.
    const LARGE_VALUE_BYTES: usize = 4096;
    /// `metadata` with the file's row count replaced.
    fn with_file_rows(metadata: &ParquetMetaData, rows: i64) -> ParquetMetaData {
        let file = metadata.file_metadata();
        let file = FileMetaData::new(
            file.version(),
            rows,
            file.created_by().map(str::to_string),
            file.key_value_metadata().cloned(),
            file.schema_descr_ptr(),
            file.column_orders().cloned(),
        );
        ParquetMetaDataBuilder::new(file)
            .set_row_groups(metadata.row_groups().to_vec())
            .set_column_index(metadata.column_index().cloned())
            .set_offset_index(metadata.offset_index().cloned())
            .build()
    }

    #[tokio::test]
    async fn test_build_refuses_a_key_column_of_the_wrong_physical_type() {
        let cases = [
            (KeyColumn::Int64, KeyType::String, PhysicalType::INT64),
            (KeyColumn::Int64, KeyType::Uuid, PhysicalType::INT64),
            (KeyColumn::Utf8, KeyType::Long, PhysicalType::BYTE_ARRAY),
            (KeyColumn::Binary, KeyType::Uuid, PhysicalType::BYTE_ARRAY),
            (
                KeyColumn::FixedBinary(FIXED_KEY_BYTES),
                KeyType::Uuid,
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
            ),
            (
                KeyColumn::FixedBinary(FIXED_KEY_BYTES),
                KeyType::String,
                PhysicalType::FIXED_LEN_BYTE_ARRAY,
            ),
        ];
        for (column, key_type, got) in cases {
            let keys = match column {
                KeyColumn::Int64 => longs(&[1, 2, 3]),
                KeyColumn::Utf8 => (0..FEW_ROWS)
                    .map(|i| Some(key_for(i, KeyType::String)))
                    .collect(),
                KeyColumn::Binary => (0..FEW_ROWS)
                    .map(|i| Some(key_for(i, KeyType::Binary)))
                    .collect(),
                KeyColumn::FixedBinary(_) => (0..FEW_ROWS)
                    .map(|i| Some(Key::Bytes(count(stepped(i)).to_be_bytes().to_vec())))
                    .collect(),
            };
            let opened = store(&Fixture::with_keys(column, keys)).await;
            assert_eq!(
                refusal_of(opened.build(key_type, Residency::Full, None).await),
                RefusalReason::KeyTypeMismatch {
                    path: location(),
                    expected: key_type,
                    got,
                }
            );
            assert_eq!(opened.stats().gets(), 1, "refused at the footer");
        }
    }

    /// A binary key stored as a `FIXED_LEN_BYTE_ARRAY` of width 0 holds one
    /// distinct value, the empty key, so it cannot key a table of more than
    /// one row, and is refused at the footer as a type mismatch even when
    /// the file holds that one row.
    #[tokio::test]
    async fn test_build_refuses_a_zero_width_fixed_key_column() {
        let zero_width = 0;
        let opened = store(&Fixture::with_keys(
            KeyColumn::FixedBinary(zero_width),
            vec![Some(Key::Bytes(Vec::new()))],
        ))
        .await;
        for residency in Residency::ALL {
            assert_eq!(
                refusal_of(opened.build(KeyType::Binary, residency, None).await),
                RefusalReason::KeyTypeMismatch {
                    path: location(),
                    expected: KeyType::Binary,
                    got: PhysicalType::FIXED_LEN_BYTE_ARRAY,
                }
            );
        }
        assert_eq!(
            opened.stats().gets(),
            count(Residency::ALL.len()),
            "refused at the footer"
        );
    }

    #[tokio::test]
    async fn test_build_an_int64_value_column_is_a_file_fault() {
        let mut fixture = Fixture::contract(KeyType::Long, FEW_ROWS);
        fixture.value_column = ValueColumn::Int64;
        let opened = store(&fixture).await;
        assert_eq!(
            fault_of(opened.build(KeyType::Long, Residency::Full, None).await),
            FileFault::ValuePhysicalType {
                got: PhysicalType::INT64,
            }
        );
        assert_eq!(opened.stats().gets(), 1, "faulted at the footer");
    }

    /// A value column stored as a `FIXED_LEN_BYTE_ARRAY` of width 0, on
    /// which parquet's decoder asserts a width above zero when it decodes a
    /// value, is a file fault at the footer in every tier, before any chunk
    /// is read.
    #[tokio::test]
    async fn test_build_a_zero_width_fixed_value_column_is_a_file_fault() {
        let zero_width = 0;
        let mut fixture = Fixture::contract(KeyType::Long, FEW_ROWS);
        fixture.value_column = ValueColumn::FixedBinary(zero_width);
        fixture.values = vec![Some(Vec::new()); FEW_ROWS];
        let opened = store(&fixture).await;
        for residency in Residency::ALL {
            let dir = tempfile::tempdir().unwrap();
            assert_eq!(
                fault_of(opened.build_in(KeyType::Long, residency, dir.path()).await),
                FileFault::ZeroWidthValue,
                "{residency:?}"
            );
        }
        assert_eq!(
            opened.stats().gets(),
            count(Residency::ALL.len()),
            "faulted at the footer"
        );
    }

    /// The fixture's file records no field ids, so a configured column it
    /// lacks may have been renamed rather than added, and is refused at the
    /// footer whichever column it is (RFD 023).
    #[tokio::test]
    async fn test_build_a_column_absent_from_a_file_without_field_ids_is_refused() {
        let opened = store(&Fixture::contract(KeyType::Long, FEW_ROWS)).await;
        let layout = manifest_testing::layout(KeyType::Long, None);
        let cases = [(ABSENT_COLUMN, VALUE_COLUMN), (KEY_COLUMN, ABSENT_COLUMN)];
        let footers_read = count(cases.len());
        for (key_column, value_column) in cases {
            let layout = TableLayout {
                key_column: key_column.to_string(),
                value_columns: vec![manifest_testing::binary_column(
                    value_column,
                    manifest_testing::VALUE_FIELD_ID,
                )],
                ..layout.clone()
            };
            let result = FileIndex::build(
                TABLE,
                Arc::clone(&opened.handle),
                &layout,
                Residency::Full,
                None,
            )
            .await;
            assert_eq!(
                refusal_of(result),
                RefusalReason::ColumnMismatch {
                    column: ABSENT_COLUMN.to_string(),
                    path: Some(opened.handle.location.clone()),
                    mismatch: ColumnMismatch::AbsentWithoutFieldIds,
                }
            );
        }
        assert_eq!(
            opened.stats().gets(),
            footers_read,
            "each build is refused at its footer, one GET"
        );
    }

    #[tokio::test]
    async fn test_build_without_page_index_is_a_file_fault() {
        let mut fixture = Fixture::contract(KeyType::Long, FEW_ROWS);
        fixture.layout.offset_index = false;
        fixture.layout.statistics = EnabledStatistics::None;
        let opened = store(&fixture).await;
        assert_eq!(
            fault_of(opened.build(KeyType::Long, Residency::Full, None).await),
            FileFault::MissingPageIndex
        );
        assert_eq!(opened.stats().gets(), 1, "refused at the footer");
    }

    #[tokio::test]
    async fn test_inspect_refuses_row_counts_that_disagree() {
        let opened = store(&Fixture::contract(KeyType::Long, contract_rows())).await;
        let loaded = opened.handle.load_metadata().await.unwrap();
        let inspect = |metadata: &ParquetMetaData| {
            super::Layout::inspect(
                TABLE,
                &opened.handle,
                metadata,
                &manifest_testing::layout(KeyType::Long, None),
            )
            .map(|layout| (layout.key_leaf, layout.value_leaves()))
        };
        assert_eq!(inspect(&loaded).unwrap(), (0, vec![Some(VALUE_LEAF)]));
        let rows = loaded.file_metadata().num_rows();
        let disagreeing = [
            with_file_rows(&loaded, -1),
            with_file_rows(&loaded, rows + 1),
            with_group_rows(&loaded, 1, -1),
            with_group_rows(&loaded, 1, PAGE_ROWS),
        ];
        for patched in &disagreeing {
            assert_eq!(fault_of(inspect(patched)), FileFault::InconsistentRowCounts);
        }
        assert_eq!(
            FileIndex::predicted_resident_bytes(
                &disagreeing[0],
                0,
                None,
                &[VALUE_LEAF],
                KeyType::Long,
                &opened.handle
            )
            .bloom_bits_per_key,
            Some(0.0),
            "a negative row count estimates as no rows"
        );
    }

    #[tokio::test]
    async fn test_check_offset_index_refuses_an_index_that_contradicts_its_pages() {
        let opened = store(&Fixture::contract(KeyType::Long, contract_rows())).await;
        let loaded = opened.handle.load_metadata().await.unwrap();
        let path = location();
        let size = opened.handle.size();
        for leaf in [0, 1] {
            assert!(check_offset_index(&path, &loaded, leaf, size).is_ok());
            let pages = pages_of(&loaded, leaf);
            assert_eq!(pages.len(), PAGES_PER_GROUP);
            let (chunk_start, chunk_len) = loaded.row_group(0).column(leaf).byte_range();
            let mut first_row_one = pages.clone();
            first_row_one[0].first_row_index = 1;
            let mut negative_offset = pages.clone();
            negative_offset[0].offset = -1;
            let mut negative_size = pages.clone();
            negative_size[1].compressed_page_size = -1;
            let mut zero_size = pages.clone();
            zero_size[1].compressed_page_size = 0;
            let mut before_chunk = pages.clone();
            before_chunk[0].offset = i64::try_from(chunk_start).unwrap() - 1;
            let mut past_chunk = pages.clone();
            past_chunk[1].offset = i64::try_from(chunk_start + chunk_len).unwrap();
            let mut not_increasing = pages.clone();
            not_increasing[1].first_row_index = 0;
            let mut past_group = pages.clone();
            past_group[1].first_row_index = loaded.row_group(0).num_rows();
            for contradicting in [
                first_row_one,
                negative_offset,
                negative_size,
                zero_size,
                before_chunk,
                past_chunk,
                not_increasing,
                past_group,
                Vec::new(),
            ] {
                let patched = with_pages(&loaded, leaf, contradicting);
                assert_eq!(
                    fault_of(check_offset_index(&path, &patched, leaf, size)),
                    FileFault::InconsistentOffsetIndex { row_group: 0 }
                );
            }
            let restored = with_pages(&loaded, leaf, pages);
            assert!(check_offset_index(&path, &restored, leaf, size).is_ok());
        }
    }

    /// A column chunk whose footer fields are negative is refused where the
    /// offset index is checked against it, before anything asks parquet for
    /// the chunk's byte range, which asserts on a negative field.
    #[tokio::test]
    async fn test_check_offset_index_refuses_a_column_chunk_with_a_negative_offset_or_size() {
        let opened = store(&Fixture::contract(KeyType::Long, contract_rows())).await;
        let loaded = opened.handle.load_metadata().await.unwrap();
        let path = location();
        for leaf in [0, 1] {
            let negative = [
                with_column_chunk(&loaded, 0, leaf, |chunk| chunk.set_data_page_offset(-1)),
                with_column_chunk(&loaded, 0, leaf, |chunk| {
                    chunk.set_dictionary_page_offset(Some(-1))
                }),
                with_column_chunk(&loaded, 0, leaf, |chunk| {
                    chunk.set_total_compressed_size(-1)
                }),
            ];
            for patched in &negative {
                assert_eq!(
                    fault_of(check_offset_index(
                        &path,
                        patched,
                        leaf,
                        opened.handle.size()
                    )),
                    FileFault::InconsistentOffsetIndex { row_group: 0 }
                );
            }
        }
    }

    /// A column chunk the footer places past the file's last byte is refused
    /// at the footer, before any range is read, so no reader sizes a buffer
    /// by the claim; a chunk that ends at the last byte is accepted.
    #[tokio::test]
    async fn test_inspect_refuses_a_column_chunk_that_runs_past_the_file() {
        let opened = store(&Fixture::contract(KeyType::Long, contract_rows())).await;
        let loaded = opened.handle.load_metadata().await.unwrap();
        let size = opened.handle.size();
        let inspect = |metadata: &ParquetMetaData| {
            super::Layout::inspect(
                TABLE,
                &opened.handle,
                metadata,
                &manifest_testing::layout(KeyType::Long, None),
            )
            .map(|layout| layout.key_leaf)
        };
        for leaf in [0, 1] {
            let (start, _) = loaded.row_group(0).column(leaf).byte_range();
            let sized = |len: i64| {
                with_column_chunk(&loaded, 0, leaf, |chunk| {
                    chunk.set_total_compressed_size(len)
                })
            };
            let ending_at = |end: u64| sized(i64::try_from(end - start).unwrap());
            assert!(
                inspect(&ending_at(size)).is_ok(),
                "a chunk may end at the file's last byte"
            );
            let past_the_end = [
                ending_at(size + 1),
                sized(i64::MAX - i64::try_from(start).unwrap()),
            ];
            for patched in &past_the_end {
                assert_eq!(
                    fault_of(inspect(patched)),
                    FileFault::InconsistentOffsetIndex { row_group: 0 }
                );
            }
        }
    }

    #[tokio::test]
    async fn test_build_zero_rows_is_a_file_fault() {
        let opened = store(&Fixture::with_keys(KeyColumn::Int64, Vec::new())).await;
        assert_eq!(
            fault_of(opened.build(KeyType::Long, Residency::Full, None).await),
            FileFault::NoRows
        );
    }

    #[tokio::test]
    async fn test_build_drops_the_value_column_index_and_resident_bytes_are_as_predicted() {
        let rows = contract_rows();
        let mut fixture = Fixture::contract(KeyType::Long, rows);
        fixture.values = (0..rows)
            .map(|i| Some(value_of_len(i, LARGE_VALUE_BYTES)))
            .collect();
        fixture.layout.page_bytes = approx::length(VALUE_PAGE_BYTES);
        fixture.layout.write_batch = SMALL_BATCH;
        let opened = store(&fixture).await;
        let loaded = opened.handle.load_metadata().await.unwrap();
        let index = opened.index(KeyType::Long).await;
        let kept = index.metadata();
        let mut value_pages = 0;
        for row_group in 0..ROW_GROUPS {
            let column_index = &kept.column_index().unwrap()[row_group];
            assert_eq!(
                column_index[index.value_leaf(0).unwrap()],
                ColumnIndexMetaData::NONE
            );
            assert!(matches!(
                column_index[index.key_leaf()],
                ColumnIndexMetaData::INT64(_)
            ));
            assert!(matches!(
                loaded.column_index().unwrap()[row_group][index.value_leaf(0).unwrap()],
                ColumnIndexMetaData::BYTE_ARRAY(_)
            ));
            value_pages += kept.offset_index().unwrap()[row_group][index.value_leaf(0).unwrap()]
                .page_locations()
                .len();
        }
        assert!(
            value_pages > rows / page_rows() * PAGES_PER_GROUP,
            "{value_pages} value pages"
        );
        // The dropped index held a truncated minimum and maximum per value page.
        let truncated = DEFAULT_COLUMN_INDEX_TRUNCATE_LENGTH.unwrap();
        assert!(loaded.memory_size() - kept.memory_size() >= value_pages * 2 * truncated);
        // The budget check at the footer stage holds the footer as loaded;
        // its prediction is the kept footer's, and what the index reports.
        let from_loaded = FileIndex::predicted_resident_bytes(
            &loaded,
            index.key_leaf(),
            index.order_column(),
            &[VALUE_LEAF],
            KeyType::Long,
            &opened.handle,
        );
        assert_eq!(from_loaded, predicted_of(&index));
        assert_eq!(from_loaded.full, count(index.resident_bytes()));
    }

    /// The offset index of every column the layout does not serve is
    /// dropped at build, as the column index of every column but the key
    /// is (RFD 004, RFD 022): a file wider than its layout keeps no more
    /// resident than one that is not, the prediction from the footer as
    /// loaded is what the index keeps, and a lookup still reads the served
    /// column. A layout of no value columns keeps the key's alone.
    #[tokio::test]
    async fn test_build_drops_the_offset_index_of_every_column_not_served() {
        let rows = contract_rows();
        let mut wide = Fixture::contract(KeyType::Long, rows);
        wide.extra_columns = 2;
        let opened = store(&wide).await;
        let loaded = opened.handle.load_metadata().await.unwrap();
        let extra_leaves = [VALUE_LEAF + 1, VALUE_LEAF + 2];
        let index = opened.index(KeyType::Long).await;
        let kept = index.metadata();
        for row_group in 0..ROW_GROUPS {
            let offsets = &kept.offset_index().unwrap()[row_group];
            assert!(!offsets[index.key_leaf()].page_locations().is_empty());
            assert!(!offsets[VALUE_LEAF].page_locations().is_empty());
            for leaf in extra_leaves {
                assert!(
                    offsets[leaf].page_locations().is_empty(),
                    "row group {row_group} leaf {leaf}"
                );
                assert!(
                    !loaded.offset_index().unwrap()[row_group][leaf]
                        .page_locations()
                        .is_empty(),
                    "the file has the index the build dropped"
                );
            }
        }
        let from_loaded = FileIndex::predicted_resident_bytes(
            &loaded,
            index.key_leaf(),
            index.order_column(),
            &[VALUE_LEAF],
            KeyType::Long,
            &opened.handle,
        );
        assert_eq!(from_loaded, predicted_of(&index));
        assert_eq!(from_loaded.full, count(index.resident_bytes()));
        let serving_every_column = kept_footer(
            &loaded,
            index.key_leaf(),
            None,
            &[VALUE_LEAF, extra_leaves[0], extra_leaves[1]],
        );
        assert!(
            kept.memory_size() < serving_every_column.memory_size(),
            "the extra columns' offset indexes are not resident"
        );
        let row = super::super::RowRef {
            row_group: 0,
            row: 0,
        };
        let (value, _) = index.read_value(row, None).await.unwrap().unwrap();
        assert_eq!(
            value.unwrap(),
            crate::index::testing::value_for(0).as_slice()
        );

        let presence_only = TableLayout {
            value_columns: Vec::new(),
            ..manifest_testing::layout(KeyType::Long, None)
        };
        let keyed = FileIndex::build(
            TABLE,
            Arc::clone(&opened.handle),
            &presence_only,
            Residency::Full,
            None,
        )
        .await
        .unwrap();
        let offsets = &keyed.metadata().offset_index().unwrap()[0];
        assert!(!offsets[keyed.key_leaf()].page_locations().is_empty());
        for leaf in [VALUE_LEAF, extra_leaves[0], extra_leaves[1]] {
            assert!(offsets[leaf].page_locations().is_empty(), "leaf {leaf}");
        }
        assert_eq!(
            predicted_of(&keyed).full,
            count(keyed.resident_bytes()),
            "the prediction stays exact with no value column"
        );
    }

    /// The contract layout serving no value column, with the fixture's
    /// value column as an order column of `order_type`.
    fn ordered_layout(order_type: OrderType) -> TableLayout {
        TableLayout {
            value_columns: Vec::new(),
            order: Some(OrderColumnLayout {
                name: VALUE_COLUMN.to_string(),
                field_id: manifest_testing::VALUE_FIELD_ID,
                order_type,
            }),
            ..manifest_testing::layout(KeyType::Long, None)
        }
    }

    /// A contract fixture of `contract_rows` whose value column is a plain
    /// `INT64`, which an ordered layout serves as a `long` order column.
    async fn long_order_file() -> Opened {
        let mut fixture = Fixture::contract(KeyType::Long, contract_rows());
        fixture.value_column = ValueColumn::Int64;
        store(&fixture).await
    }

    /// An ordered table keeps the offset index of its order column, which
    /// a Scan and the check across files read its pages by, and not its
    /// column index, whose pages the order fences place (RFD 025), where a
    /// key-value table keeps neither for a column it does not serve; the
    /// prediction from the footer as loaded stays exact.
    #[tokio::test]
    async fn test_build_keeps_the_offset_index_of_the_order_column_alone() {
        let opened = long_order_file().await;
        let loaded = opened.handle.load_metadata().await.unwrap();
        let index = FileIndex::build(
            TABLE,
            Arc::clone(&opened.handle),
            &ordered_layout(OrderType::Long),
            Residency::Full,
            None,
        )
        .await
        .unwrap();
        assert_eq!(index.order_leaf(), Some(VALUE_LEAF));
        let kept = index.metadata();
        for row_group in 0..ROW_GROUPS {
            assert!(
                matches!(
                    loaded.column_index().unwrap()[row_group][VALUE_LEAF],
                    ColumnIndexMetaData::INT64(_)
                ),
                "row group {row_group}: the writer wrote one"
            );
            assert_eq!(
                kept.column_index().unwrap()[row_group][VALUE_LEAF],
                ColumnIndexMetaData::NONE,
                "row group {row_group}"
            );
            let pages = kept.offset_index().unwrap()[row_group][VALUE_LEAF].page_locations();
            assert!(!pages.is_empty(), "row group {row_group}");
            assert_eq!(
                pages,
                loaded.offset_index().unwrap()[row_group][VALUE_LEAF].page_locations()
            );
        }
        let from_loaded = FileIndex::predicted_resident_bytes(
            &loaded,
            index.key_leaf(),
            index.order_column(),
            &[],
            KeyType::Long,
            &opened.handle,
        );
        assert_eq!(from_loaded, predicted_of(&index));
        assert_eq!(from_loaded.full, count(index.resident_bytes()));
        let key_value = kept_footer(&loaded, index.key_leaf(), None, &[]);
        assert!(
            key_value.memory_size() < kept.memory_size(),
            "the order column's offset index is resident"
        );
        for row_group in 0..ROW_GROUPS {
            assert_eq!(
                key_value.column_index().unwrap()[row_group][VALUE_LEAF],
                ColumnIndexMetaData::NONE
            );
        }
    }

    /// A file whose order column is stored as another Parquet type than
    /// its order type admits is refused at the footer, naming the type
    /// expected; a plain `INT64` is a `long` and nothing else.
    #[tokio::test]
    async fn test_build_refuses_an_order_column_its_type_does_not_admit() {
        let opened = long_order_file().await;
        let mismatched = [
            OrderType::Int,
            OrderType::Date,
            OrderType::Timestamp,
            OrderType::TimestampNs,
            OrderType::String,
        ];
        for order_type in mismatched {
            let result = FileIndex::build(
                TABLE,
                Arc::clone(&opened.handle),
                &ordered_layout(order_type),
                Residency::Full,
                None,
            )
            .await;
            let reason = refusal_of(result);
            assert!(
                matches!(
                    &reason,
                    RefusalReason::OrderTypeMismatch { path, expected, .. }
                        if *path == location() && *expected == order_type
                ),
                "{order_type}: {reason:?}"
            );
        }
        assert_eq!(
            opened.stats().gets(),
            count(mismatched.len()),
            "each refused at its footer"
        );
    }

    /// The order column's offset index is required as the key's is: a
    /// footer without it is a file fault for an ordered table, and the same
    /// footer serves a key-value table, which reads no order column.
    #[tokio::test]
    async fn test_inspect_without_an_order_offset_index_is_a_file_fault() {
        let opened = long_order_file().await;
        let loaded = opened.handle.load_metadata().await.unwrap();
        let mut builder = ParquetMetaData::clone(&loaded).into_builder();
        let mut offset_index = builder.take_offset_index().unwrap();
        for row_group in &mut offset_index {
            row_group.truncate(VALUE_LEAF);
        }
        let key_alone = builder.set_offset_index(Some(offset_index)).build();
        assert_eq!(
            fault_of(Layout::inspect(
                TABLE,
                &opened.handle,
                &key_alone,
                &ordered_layout(OrderType::Long)
            )),
            FileFault::MissingPageIndex
        );
        let presence_only = TableLayout {
            value_columns: Vec::new(),
            ..manifest_testing::layout(KeyType::Long, None)
        };
        assert!(Layout::inspect(TABLE, &opened.handle, &key_alone, &presence_only).is_ok());
    }

    #[tokio::test]
    async fn test_predicted_resident_bytes_counts_an_unplaceable_key_chunk_as_zero() {
        let opened = store(&Fixture::contract(KeyType::Long, contract_rows())).await;
        let loaded = opened.handle.load_metadata().await.unwrap();
        let index = opened.index(KeyType::Long).await;
        let key_leaf = index.key_leaf();
        let size = opened.handle.size();
        let intact = FileIndex::predicted_resident_bytes(
            &loaded,
            key_leaf,
            None,
            &[VALUE_LEAF],
            KeyType::Long,
            &opened.handle,
        );
        let first_chunk = loaded.row_group(0).column(key_leaf).compressed_size();
        let unplaceable = [NEGATIVE_OFFSET, i64::try_from(size).unwrap(), i64::MAX / 2];
        for claimed in unplaceable {
            let patched = with_column_chunk(&loaded, 0, key_leaf, |chunk| {
                chunk.set_total_compressed_size(claimed)
            });
            let estimated = FileIndex::predicted_resident_bytes(
                &patched,
                key_leaf,
                None,
                &[VALUE_LEAF],
                KeyType::Long,
                &opened.handle,
            );
            assert_eq!(
                estimated.full,
                intact.full - approx::measured(first_chunk),
                "the chunk the footer cannot place counts for nothing: {claimed}"
            );
        }
    }

    #[tokio::test]
    async fn test_bloom_tier_refuses_a_file_without_a_filter_that_full_serves() {
        let mut fixture = Fixture::contract(KeyType::Long, FEW_ROWS);
        fixture.layout.bloom = Bloom::Off;
        let opened = store(&fixture).await;
        assert_eq!(
            refusal_of(opened.build(KeyType::Long, Residency::Bloom, None).await),
            RefusalReason::NoBloomFilter {
                path: location(),
                row_group: 0,
            }
        );
        assert_eq!(
            opened.stats().gets(),
            1,
            "refused at the footer, no chunk fetched"
        );
        let index = opened.index(KeyType::Long).await;
        assert_eq!(index.residency(), Residency::Full);
        assert_eq!(predicted_of(&index).bloom, None);
    }

    #[tokio::test]
    async fn test_bloom_ranges_with_a_negative_filter_offset_is_a_file_fault() {
        let opened = store(&Fixture::contract(KeyType::Long, FEW_ROWS)).await;
        let index = opened.index(KeyType::Long).await;
        let key_leaf = index.key_leaf();
        let patched = with_column_chunk(index.metadata(), 0, key_leaf, |chunk| {
            chunk.set_bloom_filter_offset(Some(NEGATIVE_OFFSET))
        });
        let result = bloom_ranges(TABLE, &opened.handle, &patched, key_leaf);
        let Err(Error::File { path, fault }) = result else {
            panic!("expected a file fault, got {result:?}");
        };
        assert_eq!(path, location());
        assert_eq!(fault, FileFault::UnplaceableBloomFilter { row_group: 0 });
    }

    #[tokio::test]
    async fn test_bloom_ranges_without_a_filter_length_is_a_file_fault() {
        let opened = store(&Fixture::contract(KeyType::Long, FEW_ROWS)).await;
        let index = opened.index(KeyType::Long).await;
        let key_leaf = index.key_leaf();
        let patched = with_column_chunk(index.metadata(), 0, key_leaf, |chunk| {
            chunk.set_bloom_filter_length(None)
        });
        let result = bloom_ranges(TABLE, &opened.handle, &patched, key_leaf);
        let Err(Error::File { path, fault }) = result else {
            panic!("expected a file fault, got {result:?}");
        };
        assert_eq!(path, location());
        assert_eq!(fault, FileFault::UnplaceableBloomFilter { row_group: 0 });
        assert_eq!(
            FileIndex::predicted_resident_bytes(
                &patched,
                key_leaf,
                None,
                &[VALUE_LEAF],
                KeyType::Long,
                &opened.handle
            )
            .bloom,
            None
        );
        assert!(bloom_ranges(TABLE, &opened.handle, index.metadata(), key_leaf).is_ok());
    }

    /// A bloom filter the footer places past the file's last byte is
    /// refused before any range is read; one that ends at the last byte is
    /// placed.
    #[tokio::test]
    async fn test_bloom_ranges_with_a_filter_past_the_file_is_a_file_fault() {
        let opened = store(&Fixture::contract(KeyType::Long, FEW_ROWS)).await;
        let index = opened.index(KeyType::Long).await;
        let key_leaf = index.key_leaf();
        let size = opened.handle.size();
        let offset = index
            .metadata()
            .row_group(0)
            .column(key_leaf)
            .bloom_filter_offset()
            .unwrap();
        let sized = |len: i32| {
            with_column_chunk(index.metadata(), 0, key_leaf, |chunk| {
                chunk.set_bloom_filter_length(Some(len))
            })
        };
        let ending_at =
            |end: u64| sized(i32::try_from(end - u64::try_from(offset).unwrap()).unwrap());
        let ranges =
            |metadata: &ParquetMetaData| bloom_ranges(TABLE, &opened.handle, metadata, key_leaf);
        assert!(ranges(&ending_at(size)).is_ok());
        for patched in [ending_at(size + 1), sized(i32::MAX)] {
            assert_eq!(
                fault_of(ranges(&patched)),
                FileFault::UnplaceableBloomFilter { row_group: 0 }
            );
            assert_eq!(
                FileIndex::predicted_resident_bytes(
                    &patched,
                    key_leaf,
                    None,
                    &[VALUE_LEAF],
                    KeyType::Long,
                    &opened.handle
                )
                .bloom,
                None
            );
        }
    }

    /// The footer stage over the fixture: `FileIndex::inspect` for `opened`.
    async fn inspect(opened: &Opened, key_type: KeyType) -> Inspected {
        FileIndex::inspect(
            TABLE,
            Arc::clone(&opened.handle),
            &manifest_testing::layout(key_type, None),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn test_inspect_costs_the_footer_alone_and_predicts_what_build_keeps() {
        let opened = store(&Fixture::contract(KeyType::Long, contract_rows())).await;
        let inspected = inspect(&opened, KeyType::Long).await;
        assert_eq!(opened.stats().gets(), 1, "the footer alone");
        assert!(Arc::ptr_eq(&inspected.handle, &opened.handle));
        let predicted = *inspected.predicted();
        let index = inspected.build(Residency::Full, None, None).await.unwrap();
        assert_eq!(
            opened.stats().gets(),
            1 + count(ROW_GROUPS),
            "then the chunks"
        );
        assert_eq!(predicted, predicted_of(&index));
        assert_eq!(count(index.resident_bytes()), predicted.full);
    }

    #[tokio::test]
    async fn test_disk_bytes_needed_is_zero_with_a_matching_chunk_file_and_the_prediction_without()
    {
        let dir = tempfile::tempdir().unwrap();
        let opened = store(&Fixture::contract(KeyType::Long, contract_rows())).await;
        let local = testing::local_dir(dir.path(), opened.stats(), None);
        let fresh = inspect(&opened, KeyType::Long).await;
        let predicted = *fresh.predicted();
        assert!(predicted.disk_bytes > predicted.key_chunk_bytes);
        let needed = fresh.disk_bytes_needed(&local).unwrap();
        assert_eq!(
            needed, predicted.disk_bytes,
            "an empty directory takes the whole chunk file the doctor reports"
        );
        fresh
            .build(Residency::Disk, Some(&local), None)
            .await
            .unwrap();
        assert_eq!(
            local.index_bytes_in_use().unwrap(),
            needed,
            "the budget check predicts the bytes the directory then holds"
        );
        assert_eq!(
            inspect(&opened, KeyType::Long)
                .await
                .disk_bytes_needed(&local)
                .unwrap(),
            0,
            "the chunk file written is reused"
        );

        // Another file at the same location: the chunk file on disk has
        // another identity and counts as absent.
        let other = store(&Fixture::contract(
            KeyType::Long,
            contract_rows() + page_rows(),
        ))
        .await;
        let stale = inspect(&other, KeyType::Long).await;
        assert_eq!(
            stale.disk_bytes_needed(&local).unwrap(),
            stale.predicted().disk_bytes
        );
        assert_eq!(other.stats().gets(), 1, "no chunk is read for the check");
    }

    #[tokio::test]
    async fn test_predicted_disk_bytes_is_the_chunk_file_written_for_the_contract_fixtures() {
        // Every contract fixture's keys are of one width within the column
        // index's truncation, so the record's estimate is exact.
        for key_type in KeyType::ALL {
            let dir = tempfile::tempdir().unwrap();
            let opened = store(&Fixture::contract(key_type, contract_rows())).await;
            let local = testing::local_dir(dir.path(), opened.stats(), None);
            let inspected = inspect(&opened, key_type).await;
            let predicted = inspected.predicted().disk_bytes;
            inspected
                .build(Residency::Disk, Some(&local), None)
                .await
                .unwrap();
            assert_eq!(local.index_bytes_in_use().unwrap(), predicted, "{key_type}");
        }
    }

    #[tokio::test]
    async fn test_predicted_resident_bytes_agrees_with_resident_bytes_per_tier_and_type() {
        let rows = contract_rows();
        let dir = tempfile::tempdir().unwrap();
        for key_type in KeyType::ALL {
            let opened = store(&Fixture::contract(key_type, rows)).await;
            for residency in Residency::ALL {
                let index = opened
                    .build_in(key_type, residency, dir.path())
                    .await
                    .unwrap();
                let predicted = predicted_of(&index);
                let expected = predicted.in_tier(residency).unwrap();
                // A uuid key is held inline; the estimate counts the column's width per page.
                let fence_over = match key_type {
                    KeyType::Uuid => count(ROW_GROUPS * PAGES_PER_GROUP * UUID_BYTES),
                    KeyType::Long | KeyType::String | KeyType::Binary => 0,
                };
                assert_eq!(
                    count(index.resident_bytes()) + fence_over,
                    expected,
                    "{key_type} {residency}"
                );
                assert!(predicted.disk_bytes > 0 && predicted.disk_memory < predicted.full);
                assert!(predicted.bloom_bits_per_key.unwrap() > 0.0);
            }
            let stats = opened.stats();
            let local = testing::local_dir(dir.path(), opened.stats(), None);
            let disk = opened
                .build(key_type, Residency::Disk, Some(&local))
                .await
                .unwrap();
            let before = stats.local_bytes();
            disk.key_chunks_for_verification().await.unwrap();
            assert_eq!(
                stats.local_bytes() - before,
                predicted_of(&disk).key_chunk_bytes
            );
        }
    }

    #[tokio::test]
    async fn test_predicted_resident_bytes_without_a_column_index_is_within_the_fence_estimate() {
        let rows = contract_rows();
        let mut fixture = Fixture::contract(KeyType::String, rows);
        fixture.layout.statistics = EnabledStatistics::None;
        let opened = store(&fixture).await;
        let index = opened.index(KeyType::String).await;
        let predicted = predicted_of(&index).full;
        let resident = count(index.resident_bytes());
        let pages = count(ROW_GROUPS * PAGES_PER_GROUP);
        let bound = pages * count(index.max_key_bytes());
        assert!(
            predicted.abs_diff(resident) <= bound,
            "{predicted} predicted, {resident} resident"
        );
    }
}
