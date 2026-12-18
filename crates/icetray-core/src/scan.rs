//! What a Scan answers and what makes a Scan request malformed (RFD 025,
//! Wire, Paging, Limits): the rows of one key in the requested direction
//! with the bound of the next page, the answers of a `MultiScan` from one
//! snapshot, the checks a request meets before any read, and the merge of
//! the rows each file holding the key gave into one answer. A key-value
//! table never reaches this module.

use std::fmt;

use bytes::Bytes;

use crate::error::Error;
use crate::key::Key;
use crate::manifest::{CheckedReads, ColumnRead, check_column_reads};
use crate::order::{Direction, OrderValue, OrderVariant, ScanBounds};
use crate::snapshot::SnapshotId;

/// One row a Scan returns: its order value and one value per requested
/// column, in the order the Scan named them, each the column's bytes or
/// `None` for a null.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanRow {
    /// The row's order value.
    pub order: OrderValue,
    /// One value per requested column.
    pub values: Vec<Option<Bytes>>,
}

/// What a Scan of one key answers: the rows in the requested direction, at
/// most the limit, and the next page's bound, present exactly when live
/// rows remain inside the bounds past the last row returned. A key with no
/// rows answers none, with no `next`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Scanned {
    /// The rows, in the requested direction.
    pub rows: Vec<ScanRow>,
    /// The bound of the next page in the same direction, present exactly
    /// when live rows remain inside the bounds past the last row, and
    /// following it (`next_bound`): reading newest first the last row's
    /// order value, the next page's `before`; reading oldest first its
    /// successor, the next page's `start`.
    pub next: Option<OrderValue>,
}

/// One Scan's answer and the snapshot it came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScanLookup {
    /// The answer.
    pub scanned: Scanned,
    /// The snapshot the answer was read from.
    pub snapshot_id: SnapshotId,
}

/// A `MultiScan`'s answers from one snapshot, one per key in the order the
/// keys were asked, a key listed twice answered at each position. Fails as a
/// whole if any key's read fails, as a `MultiGet` does (RFD 010).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MultiScanLookup {
    /// One answer per key, in order.
    pub results: Vec<Scanned>,
    /// The snapshot every answer was read from.
    pub snapshot_id: SnapshotId,
}

/// Which of a Scan request's two bounds a fault names. Display gives the
/// field's name in the contract.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoundSide {
    /// `start`: inclusive, at or below every row returned.
    Start,
    /// `before`: exclusive, above every row returned.
    Before,
}

impl fmt::Display for BoundSide {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Start => "start",
            Self::Before => "before",
        })
    }
}

/// What makes a Scan or `MultiScan` request malformed (RFD 025, Wire), each
/// found before any read. Display gives the fault for
/// `Error::ScanRequest`'s message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanRequestFault {
    /// The limit is 0: a Scan and each key of a `MultiScan` reads at least
    /// one row, a fault of the request alone, whatever its table.
    LimitZero,
    /// The limit is above the table's `max_scan_rows`.
    LimitAboveMax {
        /// The limit asked.
        limit: u32,
        /// The table's `max_scan_rows`.
        max: u32,
    },
    /// A bound is an order value of another variant than the table's
    /// order type takes.
    BoundVariant {
        /// The bound that carries it.
        bound: BoundSide,
        /// The variant the table's order type travels as.
        expected: OrderVariant,
        /// The variant the bound carries.
        got: OrderVariant,
    },
    /// `start` is at or above `before`, an empty window: no order value
    /// is at or above the one and below the other.
    EmptyWindow,
    /// A `MultiScan`'s keys times its limit times one more than its
    /// requested columns is above `server.max_multi_scan_values`.
    TooManyValues {
        /// The keys asked.
        keys: usize,
        /// The limit, resolved.
        limit: u32,
        /// The columns requested.
        columns: usize,
        /// The values the request asks for: keys times limit times one
        /// more than the columns, saturating.
        values: usize,
        /// `server.max_multi_scan_values`.
        max: usize,
    },
}

impl fmt::Display for ScanRequestFault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LimitZero => {
                f.write_str("limit is 0: a Scan or MultiScan reads at least one row per key")
            }
            Self::LimitAboveMax { limit, max } => {
                write!(f, "limit {limit} is above max_scan_rows {max}")
            }
            Self::BoundVariant {
                bound,
                expected,
                got,
            } => write!(
                f,
                "{bound} is an order value of variant {got}, not the table's variant, {expected}"
            ),
            Self::EmptyWindow => {
                f.write_str("start is at or above before, so the window holds no order value")
            }
            Self::TooManyValues {
                keys,
                limit,
                columns,
                values,
                max,
            } => write!(
                f,
                "{keys} {} at limit {limit}, each row with {columns} {} and its order value, ask for {values} values, above max_multi_scan_values {max}",
                plural(*keys, "key", "keys"),
                plural(*columns, "column", "columns"),
            ),
        }
    }
}

/// `one` for a count of 1, else `many`.
fn plural(count: usize, one: &'static str, many: &'static str) -> &'static str {
    if count == 1 { one } else { many }
}

/// `ScanRequestFault::LimitAboveMax` for a limit `bounds` asks for above
/// `max_scan_rows`. A limit of 0 is the request's own fault
/// (`check_scan_request`), refused before the table is looked up.
pub(crate) fn check_limit(bounds: &ScanBounds, max_scan_rows: u32) -> Result<(), ScanRequestFault> {
    if bounds.limit > max_scan_rows {
        return Err(ScanRequestFault::LimitAboveMax {
            limit: bounds.limit,
            max: max_scan_rows,
        });
    }
    Ok(())
}

/// The faults a Scan or `MultiScan` request of `table` reading `columns`
/// under `bounds` holds whatever the table is, checked before the table is
/// looked up: `Error::ScanRequest` with `ScanRequestFault::LimitZero` for a
/// limit of 0, then with `ScanRequestFault::EmptyWindow` for a `start` at
/// or above a `before` of its variant (`check_window`), then the faults
/// `check_column_reads` names, whose checked reads it returns. A key-value
/// table takes no Scan, so these come before `Error::WrongTableKind` too.
pub fn check_scan_request<'r>(
    table: &str,
    columns: &'r [ColumnRead<'r>],
    bounds: &ScanBounds,
) -> crate::error::Result<CheckedReads<'r>> {
    let refused = |fault| Error::ScanRequest {
        table: table.to_string(),
        fault,
    };
    if bounds.limit == 0 {
        return Err(refused(ScanRequestFault::LimitZero));
    }
    check_window(bounds).map_err(refused)?;
    check_column_reads(table, columns)
}

/// `ScanRequestFault::EmptyWindow` for a `start` at or above `before` when
/// both are of one variant, which compares the same under every order type
/// that travels as it. Bounds of two variants are a `BoundVariant` fault
/// for the one the table's order type does not take
/// (`check_bound_variants`), so their window is never compared.
fn check_window(bounds: &ScanBounds) -> Result<(), ScanRequestFault> {
    if let (Some(start), Some(before)) = (&bounds.start, &bounds.before)
        && start.variant() == before.variant()
        && start >= before
    {
        return Err(ScanRequestFault::EmptyWindow);
    }
    Ok(())
}

/// `ScanRequestFault::BoundVariant` for a bound of another variant than
/// `expected`, `start` first. A bound past the range of an `int` or `date`
/// column is no fault: it admits every row on its side.
pub(crate) fn check_bound_variants(
    bounds: &ScanBounds,
    expected: OrderVariant,
) -> Result<(), ScanRequestFault> {
    for (side, bound) in [
        (BoundSide::Start, &bounds.start),
        (BoundSide::Before, &bounds.before),
    ] {
        if let Some(bound) = bound
            && bound.variant() != expected
        {
            return Err(ScanRequestFault::BoundVariant {
                bound: side,
                expected,
                got: bound.variant(),
            });
        }
    }
    Ok(())
}

/// `ScanRequestFault::TooManyValues` when `keys` keys at `limit` naming
/// `columns` columns ask for more than `max` values, each row counting its
/// order value and one value per column (RFD 025, Limits).
pub(crate) fn check_multi_scan_values(
    keys: usize,
    limit: u32,
    columns: usize,
    max: usize,
) -> Result<(), ScanRequestFault> {
    let rows = usize::try_from(limit).unwrap_or(usize::MAX);
    let values = keys
        .saturating_mul(rows)
        .saturating_mul(columns.saturating_add(1));
    if values > max {
        return Err(ScanRequestFault::TooManyValues {
            keys,
            limit,
            columns,
            values,
            max,
        });
    }
    Ok(())
}

/// What one file holding the key answered: up to the limit's rows in the
/// Scan's direction, and whether a live row lies past them inside the
/// bounds.
pub(crate) struct FileAnswer {
    /// The rows taken, in the Scan's direction.
    pub(crate) rows: Vec<ScanRow>,
    /// Whether the file holds a live row inside the bounds past the rows
    /// taken.
    pub(crate) beyond: bool,
}

/// The rows every file holding the key answered merged into one Scan's
/// answer: ordered by order value in `bounds.direction`, cut to
/// `bounds.limit`, and `next` set when a row was cut or any file holds a
/// live row inside the bounds past those it gave (`next_bound`). Live pairs
/// are unique across files (RFD 025, Uniqueness), so no row is dropped as a
/// repeat. One file's rows, as a compacted table's key answers, are already
/// in the direction and at most the limit, so they are the answer as given.
/// A row past which no bound lies, with a live row after it in the answer
/// or past it, is `Error::NoNextBound` for `key` of `table`: the two rows
/// repeat a pair, and a page that ends on the first has no `next` to give.
pub(crate) fn merge(
    mut files: Vec<FileAnswer>,
    bounds: &ScanBounds,
    table: &str,
    key: &Key,
) -> crate::error::Result<Scanned> {
    let (rows, beyond) = if files.len() == 1
        && let Some(file) = files.pop()
    {
        (file.rows, file.beyond)
    } else {
        let limit = usize::try_from(bounds.limit).unwrap_or(usize::MAX);
        let beyond_a_file = files.iter().any(|file| file.beyond);
        let mut rows: Vec<ScanRow> =
            Vec::with_capacity(files.iter().map(|file| file.rows.len()).sum());
        for file in files {
            rows.extend(file.rows);
        }
        match bounds.direction {
            Direction::OldestFirst => rows.sort_by(|a, b| a.order.cmp(&b.order)),
            Direction::NewestFirst => rows.sort_by(|a, b| b.order.cmp(&a.order)),
        }
        let cut = rows.len() > limit;
        rows.truncate(limit);
        (rows, cut || beyond_a_file)
    };
    // The last row a live row follows, in the answer or past it. The rows
    // are in the direction, and every row after one with no bound past it
    // is at its order value, so when any row a live row follows has no
    // bound past it, this one has none.
    let followed = rows.len().checked_sub(if beyond { 1 } else { 2 });
    let bound = followed
        .map(|at| {
            let order = &rows[at].order;
            next_bound(order, bounds.direction).ok_or_else(|| Error::NoNextBound {
                table: table.to_string(),
                key: Box::new(key.clone()),
                order: Box::new(order.clone()),
            })
        })
        .transpose()?;
    Ok(Scanned {
        rows,
        next: bound.filter(|_| beyond),
    })
}

/// The next page's bound after a page whose last row is at `last`, read in
/// `direction` with live rows past it (RFD 025, Paging): newest first `last`
/// itself, the next page's exclusive `before`; oldest first its successor,
/// the next page's inclusive `start`, so a row a later snapshot adds
/// between `last` and the next row the page did not return is read.
/// `None` oldest first at a `last` of `i64::MAX`: no order value lies past
/// it, so no live row does where pairs are unique (RFD 025, Uniqueness).
#[must_use]
pub fn next_bound(last: &OrderValue, direction: Direction) -> Option<OrderValue> {
    match direction {
        Direction::NewestFirst => Some(last.clone()),
        Direction::OldestFirst => last.successor(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generation::testing::TABLE;

    /// A table's `max_scan_rows` in these tests.
    const MAX: u32 = 10;

    /// A limit under `MAX`.
    const UNDER: u32 = 3;

    fn bounds(limit: u32, start: Option<OrderValue>, before: Option<OrderValue>) -> ScanBounds {
        ScanBounds {
            direction: Direction::NewestFirst,
            limit,
            start,
            before,
        }
    }

    fn row(order: i64) -> ScanRow {
        ScanRow {
            order: OrderValue::Long(order),
            values: Vec::new(),
        }
    }

    fn orders(scanned: &Scanned) -> Vec<i64> {
        scanned
            .rows
            .iter()
            .map(|row| match row.order {
                OrderValue::Long(order) => order,
                OrderValue::Str(_) | OrderValue::Bytes(_) => panic!("a long order value"),
            })
            .collect()
    }

    #[test]
    fn test_check_limit_refuses_only_above_max() {
        for limit in [0, 1, UNDER, MAX] {
            assert_eq!(check_limit(&bounds(limit, None, None), MAX), Ok(()));
        }
        assert_eq!(
            check_limit(&bounds(MAX + 1, None, None), MAX),
            Err(ScanRequestFault::LimitAboveMax {
                limit: MAX + 1,
                max: MAX
            })
        );
    }

    #[test]
    fn test_check_bound_variants_refuses_another_variant_in_either_position() {
        let long = |value| Some(OrderValue::Long(value));
        assert_eq!(
            check_bound_variants(&bounds(0, long(1), long(2)), OrderVariant::Long),
            Ok(())
        );
        assert_eq!(
            check_bound_variants(
                &bounds(0, None, Some(OrderValue::Str("a".to_string()))),
                OrderVariant::Long
            ),
            Err(ScanRequestFault::BoundVariant {
                bound: BoundSide::Before,
                expected: OrderVariant::Long,
                got: OrderVariant::Str,
            })
        );
        assert_eq!(
            check_bound_variants(
                &bounds(0, Some(OrderValue::Bytes(vec![1])), None),
                OrderVariant::Str
            ),
            Err(ScanRequestFault::BoundVariant {
                bound: BoundSide::Start,
                expected: OrderVariant::Str,
                got: OrderVariant::Bin,
            })
        );
        assert_eq!(
            check_bound_variants(&bounds(0, long(3), long(2)), OrderVariant::Long),
            Ok(()),
            "an empty window is check_window's"
        );
    }

    #[test]
    fn test_check_window_refuses_start_at_or_above_before_of_one_variant() {
        let long = |value| Some(OrderValue::Long(value));
        for (start, before) in [(2, 2), (3, 2), (i64::MAX, i64::MAX), (i64::MAX, i64::MIN)] {
            assert_eq!(
                check_window(&bounds(0, long(start), long(before))),
                Err(ScanRequestFault::EmptyWindow),
                "{start} {before}"
            );
        }
        let text = |value: &str| Some(OrderValue::Str(value.to_string()));
        assert_eq!(
            check_window(&bounds(0, text("a"), text("a"))),
            Err(ScanRequestFault::EmptyWindow),
            "a window of one string holds nothing: before excludes what start includes"
        );
        assert_eq!(
            check_window(&bounds(0, text("a"), text("a\0"))),
            Ok(()),
            "the least string above \"a\" admits \"a\" alone"
        );
        assert_eq!(
            check_window(&bounds(0, long(i64::MIN), long(i64::MAX))),
            Ok(())
        );
        for (start, before) in [(None, long(0)), (long(0), None), (None, None)] {
            assert_eq!(check_window(&bounds(0, start, before)), Ok(()));
        }
        assert_eq!(
            check_window(&bounds(0, text("a"), long(0))),
            Ok(()),
            "bounds of two variants are never compared"
        );
    }

    #[test]
    fn test_check_scan_request_refuses_a_zero_limit_then_an_empty_window_then_a_repeated_column() {
        let long = |value| Some(OrderValue::Long(value));
        let repeated = [ColumnRead::whole("a"), ColumnRead::whole("a")];
        let fault_of = |bounds: &ScanBounds| match check_scan_request(TABLE, &repeated, bounds) {
            Err(Error::ScanRequest { table, fault }) => {
                assert_eq!(table, TABLE);
                Some(fault)
            }
            Err(error) => panic!("a scan request fault, got {error:?}"),
            Ok(_) => None,
        };
        assert_eq!(
            fault_of(&bounds(0, long(2), long(2))),
            Some(ScanRequestFault::LimitZero),
            "a limit of 0 whatever else the request holds"
        );
        assert_eq!(
            fault_of(&bounds(UNDER, long(2), long(2))),
            Some(ScanRequestFault::EmptyWindow)
        );
        let Err(Error::ColumnRequest { column, fault, .. }) =
            check_scan_request(TABLE, &repeated, &bounds(UNDER, long(1), long(2)))
        else {
            panic!("a repeated column is refused");
        };
        assert_eq!(
            (column.as_str(), fault),
            ("a", crate::manifest::ColumnRequestFault::Repeated)
        );
        assert!(
            check_scan_request(TABLE, &repeated[..1], &bounds(UNDER, long(1), long(2))).is_ok()
        );
    }

    #[test]
    fn test_check_multi_scan_values_counts_the_order_value_beside_each_column() {
        let keys = 2;
        let columns = 1;
        let max = 2 * usize::try_from(MAX).unwrap() * (columns + 1);
        assert_eq!(check_multi_scan_values(keys, MAX, columns, max), Ok(()));
        assert_eq!(
            check_multi_scan_values(keys + 1, MAX, columns, max),
            Err(ScanRequestFault::TooManyValues {
                keys: keys + 1,
                limit: MAX,
                columns,
                values: (keys + 1) * usize::try_from(MAX).unwrap() * (columns + 1),
                max
            })
        );
        assert_eq!(
            check_multi_scan_values(usize::MAX, u32::MAX, usize::MAX, max),
            Err(ScanRequestFault::TooManyValues {
                keys: usize::MAX,
                limit: u32::MAX,
                columns: usize::MAX,
                values: usize::MAX,
                max
            }),
            "the product saturates rather than wrapping"
        );
    }

    /// The order values two files hold of one key, newest first, which
    /// interleave.
    const FIRST_FILE: [i64; 2] = [9, 5];
    const SECOND_FILE: [i64; 2] = [8, 6];

    /// Every order value of `FIRST_FILE` and `SECOND_FILE`, newest first.
    const MERGED: [i64; 4] = [9, 8, 6, 5];

    /// `FIRST_FILE` and `SECOND_FILE` as answers read in `direction`,
    /// nothing past either.
    fn two_files(direction: Direction) -> Vec<FileAnswer> {
        [FIRST_FILE, SECOND_FILE]
            .into_iter()
            .map(|orders| {
                let mut rows: Vec<ScanRow> = orders.into_iter().map(row).collect();
                if direction == Direction::OldestFirst {
                    rows.reverse();
                }
                FileAnswer {
                    rows,
                    beyond: false,
                }
            })
            .collect()
    }

    /// The key the merge tests read.
    const KEY: Key = Key::Long(1);

    /// `merge` of `files` under `bounds` for `KEY`, which these files'
    /// unique rows always answer.
    fn merge_unique(files: Vec<FileAnswer>, bounds: &ScanBounds) -> Scanned {
        merge(files, bounds, TABLE, &KEY).unwrap()
    }

    /// The bounds of a merge read in `direction` at `limit`.
    fn reading(direction: Direction, limit: u32) -> ScanBounds {
        ScanBounds {
            direction,
            ..bounds(limit, None, None)
        }
    }

    /// The next bound after a page ending at `last`: `last` newest first,
    /// one above it oldest first.
    fn next_after(direction: Direction, last: i64) -> OrderValue {
        OrderValue::Long(match direction {
            Direction::NewestFirst => last,
            Direction::OldestFirst => last + 1,
        })
    }

    #[test]
    fn test_merge_orders_across_files_and_sets_next_from_a_cut_or_any_files_row_beyond() {
        let under = usize::try_from(UNDER).unwrap();
        for direction in [Direction::NewestFirst, Direction::OldestFirst] {
            let mut merged = MERGED;
            if direction == Direction::OldestFirst {
                merged.reverse();
            }
            let all = merge_unique(two_files(direction), &reading(direction, MAX));
            assert_eq!(orders(&all), merged, "{direction:?}");
            assert_eq!(all.next, None, "{direction:?}");
            let cut = merge_unique(two_files(direction), &reading(direction, UNDER));
            assert_eq!(orders(&cut), merged[..under], "{direction:?}");
            assert_eq!(
                cut.next,
                Some(next_after(direction, merged[under - 1])),
                "{direction:?}: a cut sets next from the last row returned"
            );
            for beyond_at in 0..2 {
                let mut files = two_files(direction);
                files[beyond_at].beyond = true;
                let past = merge_unique(files, &reading(direction, MAX));
                assert_eq!(orders(&past), merged, "{direction:?}");
                assert_eq!(
                    past.next,
                    Some(next_after(direction, merged[MERGED.len() - 1])),
                    "{direction:?}: file {beyond_at} holds a row past those it gave"
                );
            }
        }
        let none = merge_unique(Vec::new(), &reading(Direction::OldestFirst, MAX));
        assert!(none.rows.is_empty() && none.next.is_none());
    }

    #[test]
    fn test_merge_answers_one_files_rows_as_given() {
        for direction in [Direction::NewestFirst, Direction::OldestFirst] {
            let file = |beyond| FileAnswer {
                rows: FIRST_FILE.into_iter().map(row).collect(),
                beyond,
            };
            let alone = merge_unique(vec![file(false)], &reading(direction, MAX));
            assert_eq!(orders(&alone), FIRST_FILE);
            assert_eq!(alone.next, None);
            let beyond = merge_unique(vec![file(true)], &reading(direction, MAX));
            assert_eq!(orders(&beyond), FIRST_FILE);
            assert_eq!(
                beyond.next,
                Some(next_after(direction, FIRST_FILE[1])),
                "{direction:?}"
            );
        }
    }

    /// Oldest first, the next bound is the successor of the last row
    /// returned in every variant: one more for a long, a zero byte appended
    /// for a string or bytes.
    #[test]
    fn test_merge_oldest_first_next_is_the_successor_of_the_last_row() {
        let cases = [
            (OrderValue::Long(-1), OrderValue::Long(0)),
            (
                OrderValue::Str("a".to_string()),
                OrderValue::Str("a\0".to_string()),
            ),
            (OrderValue::Bytes(vec![7]), OrderValue::Bytes(vec![7, 0])),
        ];
        for (last, next) in cases {
            let file = FileAnswer {
                rows: vec![ScanRow {
                    order: last.clone(),
                    values: Vec::new(),
                }],
                beyond: true,
            };
            let oldest = merge_unique(vec![file], &reading(Direction::OldestFirst, 1));
            assert_eq!(oldest.next, Some(next), "{last}");
        }
    }

    #[test]
    fn test_next_bound_oldest_first_past_the_greatest_long_is_none() {
        let greatest = OrderValue::Long(i64::MAX);
        assert_eq!(next_bound(&greatest, Direction::OldestFirst), None);
        assert_eq!(
            next_bound(&greatest, Direction::NewestFirst),
            Some(greatest.clone())
        );
        assert_eq!(
            next_bound(&OrderValue::Long(i64::MAX - 1), Direction::OldestFirst),
            Some(greatest)
        );
    }

    /// Oldest first, a live row after one at the greatest long repeats its
    /// pair, which no correct load serves: whether the merge cut it, a file
    /// holds it past its rows, or it is in the answer, the merge refuses
    /// the Scan naming the key and the order value, rather than answer a
    /// page with no `next`. At the greatest long with nothing after it, the
    /// answer is as any other.
    #[test]
    fn test_merge_refuses_a_live_row_past_the_greatest_long() {
        let greatest = i64::MAX;
        let file = |orders: &[i64], beyond| FileAnswer {
            rows: orders.iter().copied().map(row).collect(),
            beyond,
        };
        let repeated = [
            (vec![file(&[greatest], false), file(&[greatest], false)], 1),
            (vec![file(&[greatest], false), file(&[greatest], false)], 2),
            (vec![file(&[greatest - 1, greatest], true)], 2),
            (
                vec![file(&[greatest], true), file(&[greatest - 1], false)],
                2,
            ),
        ];
        for (at, (files, limit)) in repeated.into_iter().enumerate() {
            let refused = merge(files, &reading(Direction::OldestFirst, limit), TABLE, &KEY);
            let Err(Error::NoNextBound { table, key, order }) = refused else {
                panic!("case {at}: expected no_next_bound, got {refused:?}");
            };
            assert_eq!(
                (table.as_str(), *key, *order),
                (TABLE, KEY, OrderValue::Long(greatest)),
                "case {at}"
            );
        }
        let last = merge_unique(
            vec![file(&[greatest - 1, greatest], false)],
            &reading(Direction::OldestFirst, 2),
        );
        assert_eq!(orders(&last), [greatest - 1, greatest]);
        assert_eq!(last.next, None);
        let newest = merge_unique(
            vec![file(&[greatest], false), file(&[greatest - 1], false)],
            &reading(Direction::NewestFirst, 1),
        );
        assert_eq!(orders(&newest), [greatest]);
        assert_eq!(newest.next, Some(OrderValue::Long(greatest)));
    }
}
