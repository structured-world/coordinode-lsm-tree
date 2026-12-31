use super::*;
use crate::table::column_type::{ByteOrder, Number, NumberKind};
use crate::vlog::ValueHandle;
use test_log::test;

fn indirection(blob_file_id: u64, frame: u32, size: u32) -> BlobIndirection {
    BlobIndirection {
        vhandle: ValueHandle {
            blob_file_id,
            frame,
            index: 0,
        },
        size,
        stored: crate::blob_tree::handle::Stored::Frames(size),
    }
}

fn reference(indirection: BlobIndirection) -> RowCell<'static> {
    RowCell::Ref {
        indirection,
        owner: false,
    }
}

/// The key of a row under test.
fn row_key() -> crate::key::InternalKey {
    crate::key::InternalKey::new(*b"k", 7, crate::ValueType::CellRow)
}

fn u64_le() -> TypeTag {
    TypeTag::Number(Number::new(NumberKind::Unsigned, 8, ByteOrder::Little).unwrap())
}

/// The first field id, under the name the tests use for it.
const C: u16 = FIRST_FIELD_COLUMN;

/// A row of values and references decodes to the same fields, references
/// marked as such, so the engine can list them without the caller's schema.
#[test]
fn a_row_round_trips_its_values_and_references() {
    let payload = indirection(7, 40, 1_000);
    let row = encode_row(&[
        RowField::bytes(C, RowCell::Value(b"status")),
        RowField::bytes(C + 6, reference(payload)),
        RowField::bytes(C + 9, RowCell::Value(b"")),
    ])
    .unwrap();
    let fields = decode_row(&row).unwrap();
    assert_eq!(fields.len(), 3);
    assert_eq!(
        fields.iter().map(|f| f.column).collect::<Vec<_>>(),
        [C, C + 6, C + 9]
    );
    assert!(matches!(fields[0].cell, RowCell::Value(b"status")));
    assert!(matches!(
        fields[1].cell,
        RowCell::Ref { indirection, owner: false } if indirection.vhandle == payload.vhandle
    ));
    assert!(matches!(fields[2].cell, RowCell::Value(b"")));
    let refs = row_refs(&row).unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].0.vhandle, payload.vhandle);
    assert!(!refs[0].1);
}

/// Each field's type comes back as written, fixed-width numbers included, so
/// a stored row reads with the layout it was written with.
#[test]
fn a_row_round_trips_its_field_types() {
    let tags = [
        TypeTag::Bytes,
        TypeTag::Fixed(3),
        u64_le(),
        TypeTag::Number(Number::new(NumberKind::Float, 4, ByteOrder::Big).unwrap()),
    ];
    let (eight, four) = ([1u8; 8], [2u8; 4]);
    let values: [&[u8]; 4] = [b"var", b"abc", &eight, &four];
    let fields: Vec<_> = tags
        .iter()
        .zip(values)
        .zip(C..)
        .map(|((tag, value), column)| RowField {
            column,
            tag: *tag,
            cell: RowCell::Value(value),
        })
        .collect();
    let row = encode_row(&fields).unwrap();
    let decoded = decode_row(&row).unwrap();
    assert_eq!(decoded.iter().map(|f| f.tag).collect::<Vec<_>>(), tags);
}

/// Ownership is per field: the owning reference and the borrowed one come
/// back as written, so the GC charges an object only through its owner.
#[test]
fn ownership_round_trips_per_reference() {
    let owned = indirection(4, 0, 30);
    let borrowed = indirection(4, 1, 40);
    let row = encode_row(&[
        RowField::bytes(
            C,
            RowCell::Ref {
                indirection: owned,
                owner: true,
            },
        ),
        RowField::bytes(C + 1, reference(borrowed)),
    ])
    .unwrap();
    let refs = row_refs(&row).unwrap();
    assert_eq!(refs.len(), 2);
    assert_eq!((refs[0].0.vhandle, refs[0].1), (owned.vhandle, true));
    assert_eq!((refs[1].0.vhandle, refs[1].1), (borrowed.vhandle, false));
}

/// Past eight fields both bitmaps span a second byte; a reference in it, and
/// its ownership, are still found.
#[test]
fn a_reference_past_the_eighth_field_is_found() {
    let far = indirection(3, 6, 10);
    let mut fields: Vec<RowField<'_>> = (C..C + 9)
        .map(|column| RowField::bytes(column, RowCell::Value(b"x")))
        .collect();
    fields.push(RowField::bytes(
        C + 9,
        RowCell::Ref {
            indirection: far,
            owner: true,
        },
    ));
    let row = encode_row(&fields).unwrap();
    let refs = row_refs(&row).unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].0.vhandle, far.vhandle);
    assert!(refs[0].1);
}

/// A truncated or padded row is refused rather than read as fewer or more
/// fields than it holds.
#[test]
fn a_malformed_row_is_refused() {
    let row = encode_row(&[
        RowField::bytes(C, RowCell::Value(b"abc")),
        RowField::bytes(C + 1, reference(indirection(1, 0, 5))),
    ])
    .unwrap();
    for cut in 0..row.len() {
        assert!(
            decode_row(&row[..cut]).is_err(),
            "a row cut to {cut} bytes decoded"
        );
    }
    let mut padded = row;
    padded.push(0);
    assert!(decode_row(&padded).is_err(), "trailing bytes decoded");
}

/// A row of more fields than its `u16` count can name is refused rather than
/// written with a count that wraps.
#[test]
fn a_row_of_more_than_u16_max_fields_is_refused() {
    let fields: Vec<RowField<'_>> = (0..=usize::from(u16::MAX))
        .map(|_| RowField::bytes(C, RowCell::Value(b"")))
        .collect();
    assert!(matches!(encode_row(&fields), Err(Error::InvalidHeader(_))));
}

/// A row whose cells each fit a `u32` but whose encoding does not is refused
/// before any of it is written: stored, it is a value past what an entry can
/// hold, and a batch applying it would panic after it was accepted. The two
/// fields share one zeroed buffer whose pages the refusal never touches.
#[cfg(target_pointer_width = "64")]
#[test]
fn a_row_whose_encoding_exceeds_u32_is_refused() {
    let half = alloc::vec![0_u8; 1 << 31];
    let fields = [
        RowField::bytes(C, RowCell::Value(&half)),
        RowField::bytes(C + 1, RowCell::Value(&half)),
    ];
    assert!(matches!(encode_row(&fields), Err(Error::InvalidHeader(_))));
}

/// Near the limit a reference is counted at its exact length: here the values
/// and the row's framing come to 2^32 - 6 bytes and only the reference's five
/// bytes (and its length) take the row past `u32::MAX`, so it is refused.
#[cfg(target_pointer_width = "64")]
#[test]
fn a_reference_that_takes_a_row_past_u32_is_refused() {
    let half = alloc::vec![0_u8; 1 << 31];
    let fields = [
        RowField::bytes(C, RowCell::Value(&half)),
        RowField::bytes(C + 1, RowCell::Value(&half[..(1 << 31) - 30])),
        RowField::bytes(C + 2, reference(indirection(1, 0, 5))),
    ];
    assert!(matches!(encode_row(&fields), Err(Error::InvalidHeader(_))));
}

/// A reference cell holds exactly one indirection: bytes after it are damage,
/// refused rather than read past.
#[test]
fn a_reference_cell_with_trailing_bytes_is_refused() {
    let row = encode_row(&[RowField::bytes(C, reference(indirection(1, 0, 5)))]).unwrap();
    // Count, two one-byte bitmaps, one four-byte descriptor, then the cell's
    // length and the indirection; grow the cell by one byte.
    let len_at = 2 + 2 + DESCRIPTOR_LEN;
    let len = u32::from_le_bytes(row[len_at..len_at + 4].try_into().unwrap());
    let mut padded = row[..len_at].to_vec();
    padded.extend_from_slice(&(len + 1).to_le_bytes());
    padded.extend_from_slice(&row[len_at + 4..]);
    padded.push(0);
    assert!(matches!(decode_row(&padded), Err(Error::InvalidHeader(_))));
}

/// An owner bit on a value field names no object: the row is damaged, and is
/// refused rather than read with the bit ignored.
#[test]
fn an_owning_value_field_is_refused() {
    let mut row = encode_row(&[RowField::bytes(C, RowCell::Value(b"abc"))]).unwrap();
    // Count (2 bytes), reference bitmap (1 byte), then the owner bitmap.
    row[3] |= 1;
    assert!(matches!(decode_row(&row), Err(Error::InvalidHeader(_))));
}

/// A descriptor naming a type that does not exist is damage, refused rather
/// than read with some other layout.
#[test]
fn an_unknown_field_type_is_refused() {
    let mut row = encode_row(&[RowField::bytes(C, RowCell::Value(b"abc"))]).unwrap();
    // Count, two one-byte bitmaps, then the column id; the tag follows it.
    row[6] = 0xFF;
    assert!(matches!(decode_row(&row), Err(Error::InvalidHeader(_))));
}

/// A stored row whose fields are out of column order, repeat a column or name
/// an id that is not a field's is damage: every written row is in ascending
/// field order, which is what lets a columnar table give it back as written.
#[test]
fn a_stored_row_out_of_field_order_is_refused() {
    for columns in [[C + 1, C], [C, C], [0, C], [C, u16::MAX]] {
        let row = encode_row(&[
            RowField::bytes(columns[0], RowCell::Value(b"a")),
            RowField::bytes(columns[1], RowCell::Value(b"b")),
        ])
        .unwrap();
        assert!(
            matches!(decode_row(&row), Err(Error::InvalidHeader(_))),
            "{columns:?} decoded"
        );
    }
}

/// Fields given in any order are stored in ascending column order.
#[test]
fn fields_are_put_in_column_order() {
    let mut fields = [
        RowField::bytes(C + 7, RowCell::Value(b"c")),
        RowField::bytes(C, RowCell::Value(b"a")),
        RowField::bytes(C + 2, RowCell::Value(b"b")),
    ];
    order_fields(&mut fields).unwrap();
    assert_eq!(fields.map(|f| f.column), [C, C + 2, C + 7]);
}

/// Two fields in one column would make the row's layout ambiguous: the
/// write is refused.
#[test]
fn two_fields_in_one_column_are_refused() {
    let result = order_fields(&mut [
        RowField::bytes(C + 1, RowCell::Value(b"a")),
        RowField::bytes(C, RowCell::Value(b"x")),
        RowField::bytes(C + 1, RowCell::Value(b"b")),
    ]);
    assert!(matches!(result, Err(Error::CellRow(_))), "{result:?}");
}

/// A column id that is not a field id (an intrinsic column's, or one a
/// columnar table keeps whole values or references under) is refused.
#[test]
fn a_column_that_is_not_a_field_id_is_refused() {
    for column in [0, 1, 2, RESERVED_COLUMNS, u16::MAX] {
        let result = order_fields(&mut [RowField::bytes(column, RowCell::Value(b"a"))]);
        assert!(
            matches!(result, Err(Error::CellRow(_))),
            "{column}: {result:?}"
        );
    }
    assert!(
        order_fields(&mut [RowField::bytes(RESERVED_COLUMNS - 1, RowCell::Value(b"a"))]).is_ok()
    );
}

/// A fixed-width field whose value, or whose referenced object, is not its
/// type's width is refused; one of the right width passes.
#[test]
fn a_fixed_width_field_of_another_width_is_refused() {
    let field = |cell| RowField {
        column: C,
        tag: u64_le(),
        cell,
    };
    assert!(order_fields(&mut [field(RowCell::Value(&[0; 8]))]).is_ok());
    for cell in [
        RowCell::Value(&[0; 7]),
        RowCell::Value(&[0; 9]),
        reference(indirection(1, 0, 4)),
    ] {
        let result = order_fields(&mut [field(cell)]);
        assert!(matches!(result, Err(Error::CellRow(_))), "{result:?}");
    }
    assert!(order_fields(&mut [field(reference(indirection(1, 0, 8)))]).is_ok());
}

/// A stored fixed-width field whose value, or whose referenced object, is not
/// its type's width is damage, refused on read as the write refuses it: read
/// on, the row would be framed with the wrong field boundaries.
#[test]
fn a_stored_fixed_width_field_of_another_width_is_refused() {
    for cell in [
        RowCell::Value(&[0; 7]),
        RowCell::Value(&[0; 9]),
        reference(indirection(1, 0, 4)),
    ] {
        let row = encode_row(&[RowField {
            column: C,
            tag: u64_le(),
            cell,
        }])
        .unwrap();
        let result = decode_row(&row);
        assert!(matches!(result, Err(Error::InvalidHeader(_))), "{result:?}");
    }
}

/// A zero-width fixed type has no wire form: a row holding it would not
/// decode, so the write is refused.
#[test]
fn a_zero_width_fixed_field_is_refused() {
    let result = order_fields(&mut [RowField {
        column: C,
        tag: TypeTag::Fixed(0),
        cell: RowCell::Value(b""),
    }]);
    assert!(matches!(result, Err(Error::CellRow(_))), "{result:?}");
}

/// The logical value is the fields in order with references replaced by
/// their objects, a variable-width field length-prefixed and a fixed-width
/// one bare: the framing the columnar format gives a row's value sub-columns.
#[test]
fn a_row_resolves_to_its_fields_with_objects_in_place() {
    let object = crate::Slice::from(vec![b'p'; 5]);
    let row = encode_row(&[
        RowField::bytes(C, RowCell::Value(b"ab")),
        RowField {
            column: C + 1,
            tag: u64_le(),
            cell: RowCell::Value(&[7, 0, 0, 0, 0, 0, 0, 0]),
        },
        RowField::bytes(C + 2, reference(indirection(1, 0, 5))),
    ])
    .unwrap();
    let value = resolve_row(&row_key(), &row, |_| Ok(object.clone())).unwrap();
    assert_eq!(value, b"\x02\0\0\0ab\x07\0\0\0\0\0\0\0\x05\0\0\0ppppp");
    assert_eq!(logical_len(&row).unwrap() as usize, value.len());
}

/// Separation is decided per column: a field goes to a blob file at or above
/// its own column's threshold, wherever it sits in the row.
#[test]
fn separation_follows_the_column_threshold() {
    let row = encode_row(&[
        RowField::bytes(C, RowCell::Value(b"tiny")),
        RowField::bytes(C + 5, RowCell::Value(b"large-but-kept")),
    ])
    .unwrap();
    let mut written = Vec::new();
    let separated = separate_row(
        &row,
        |column| if column == C { 0 } else { u32::MAX },
        |bytes| {
            written.push(bytes.to_vec());
            Ok(indirection(1, 0, 4))
        },
    )
    .unwrap()
    .unwrap();
    assert_eq!(written, [b"tiny".to_vec()]);
    let fields = decode_row(&separated).unwrap();
    assert!(matches!(fields[0].cell, RowCell::Ref { owner: true, .. }));
    assert_eq!(fields[0].column, C);
    assert!(matches!(fields[1].cell, RowCell::Value(b"large-but-kept")));
}

/// Setting a column's threshold again replaces it, and a column never set
/// follows the tree's threshold.
#[test]
fn a_column_threshold_set_again_replaces_the_first() {
    let opts = crate::KvSeparationOptions::default()
        .separation_threshold(100)
        .cell_separation_threshold(C, 10)
        .cell_separation_threshold(C, 20);
    assert_eq!(opts.cell_separation_thresholds, [(C, 20)]);
    assert_eq!(opts.cell_threshold(C), 20);
    assert_eq!(opts.cell_threshold(C + 1), 100);
}

/// An object whose length differs from the size its reference records is an
/// error: a dangling or mis-typed reference never reads as some other value.
#[test]
fn an_object_of_another_size_is_an_error() {
    let row = encode_row(&[RowField::bytes(C, reference(indirection(1, 0, 5)))]).unwrap();
    let result = resolve_row(&row_key(), &row, |_| Ok(crate::Slice::from(vec![b'p'; 4])));
    assert!(matches!(result, Err(Error::InvalidHeader(_))), "{result:?}");
}

/// Marking a row's lost objects leaves its other fields as they are, and hands
/// out the references it gave up, once.
#[test]
fn mark_lost_cells_marks_the_lost_references_alone() {
    let (lost, kept) = (indirection(1, 0, 5), indirection(1, 80, 6));
    let owned = RowCell::Ref {
        indirection: lost,
        owner: true,
    };
    let row = encode_row(&[
        RowField::bytes(C, RowCell::Value(b"ab")),
        RowField::bytes(C + 1, owned),
        RowField::bytes(C + 2, reference(kept)),
    ])
    .unwrap();
    assert!(!holds_lost_cell(&row).unwrap());

    let marked = mark_lost_cells(&row, |found| found.vhandle == lost.vhandle)
        .unwrap()
        .unwrap();
    assert!(holds_lost_cell(&marked.row).unwrap());
    let fields = decode_row(&marked.row).unwrap();
    assert!(matches!(fields[0].cell, RowCell::Value(b"ab")));
    assert!(matches!(fields[1].cell, RowCell::Lost { size: 5 }));
    assert!(matches!(
        fields[2].cell,
        RowCell::Ref { indirection, owner: false } if indirection.vhandle == kept.vhandle
    ));
    // The row is as long as it was: its size is known without the object.
    assert_eq!(
        logical_len(&marked.row).unwrap(),
        logical_len(&row).unwrap()
    );
    assert_eq!(row_refs(&marked.row).unwrap().len(), 1);
    let released = row_refs(&marked.released).unwrap();
    assert_eq!(released.len(), 1);
    assert!(released[0].0.vhandle == lost.vhandle && released[0].1);

    assert!(mark_lost_cells(&marked.row, |_| false).unwrap().is_none());
}

/// A row with a lost cell reads whole as damaged at its own key and seqno.
#[test]
fn resolve_row_over_a_lost_cell_fails_as_damaged() {
    let row = encode_row(&[
        RowField::bytes(C, RowCell::Value(b"ab")),
        RowField::bytes(C + 1, RowCell::Lost { size: 5 }),
    ])
    .unwrap();
    let result = resolve_row(&row_key(), &row, |_| unreachable!("no reference is left"));
    let Err(Error::Damaged(range)) = result else {
        panic!("{result:?}");
    };
    assert_eq!(range.start().as_ref(), b"k");
    assert_eq!((range.lowest_seqno(), range.highest_seqno()), (7, 7));
}

/// Keeps every column of the base, reading the one an operand names.
struct KeepAll;

impl crate::MergeOperator for KeepAll {
    fn merge(&self, _: &[u8], _: Option<&[u8]>, _: &[&[u8]]) -> crate::Result<crate::UserValue> {
        Err(Error::MergeOperator)
    }

    fn merges_cells(&self) -> bool {
        true
    }

    fn merge_cells(
        &self,
        _: &[u8],
        base: Option<&BaseCells<'_>>,
        operands: &[&[u8]],
    ) -> crate::Result<Vec<MergedCell>> {
        let base = base.unwrap();
        for operand in operands {
            base.cell(C + u16::from(operand[0]))?;
        }
        assert_eq!(
            base.columns().map(|c| c.len).collect::<Vec<_>>(),
            [2, 5],
            "a lost cell shows its size"
        );
        Ok(base.columns().map(|c| MergedCell::Kept(c.column)).collect())
    }
}

/// A merge keeps a lost cell lost, and fails as damaged only when it asks for
/// the bytes.
#[test]
fn merge_cells_over_a_lost_cell_fails_only_when_it_reads_it() {
    struct NoObjects;
    impl ObjectSource for NoObjects {
        fn object(&self, _: &[u8], _: &BlobIndirection) -> crate::Result<crate::UserValue> {
            unreachable!("no reference is left")
        }
    }
    let row = encode_row(&[
        RowField::bytes(C, RowCell::Value(b"ab")),
        RowField::bytes(C + 1, RowCell::Lost { size: 5 }),
    ])
    .unwrap();
    let merged = merge_cells(&KeepAll, b"k", Some(&row), &[&[0]], &NoObjects).unwrap();
    assert_eq!(merged, row);
    let result = merge_cells(&KeepAll, b"k", Some(&row), &[&[1]], &NoObjects);
    let Err(Error::Damaged(range)) = result else {
        panic!("{result:?}");
    };
    assert_eq!(range.start().as_ref(), b"k");
}

/// A lost cell of a fixed-width type has the size the type has.
#[test]
fn a_lost_number_of_another_width_is_refused() {
    let lost = |size| RowField {
        column: C,
        tag: u64_le(),
        cell: RowCell::Lost { size },
    };
    let row = encode_row(&[lost(8)]).unwrap();
    assert!(matches!(
        decode_row(&row).unwrap()[0].cell,
        RowCell::Lost { size: 8 }
    ));
    let mut fields = [lost(7)];
    let result = order_fields(&mut fields);
    assert!(matches!(result, Err(Error::CellRow(_))), "{result:?}");
    let row = encode_row(&fields).unwrap();
    let result = decode_row(&row);
    assert!(matches!(result, Err(Error::InvalidHeader(_))), "{result:?}");
}

/// A lost cell that is not one size, and a row cut inside its bitmaps, are
/// refused.
#[test]
fn a_malformed_lost_cell_is_refused() {
    let row = encode_row(&[RowField::bytes(C, RowCell::Lost { size: 5 })]).unwrap();
    // One field: its count, a byte each of references and owners.
    assert!(holds_lost_cell(&row).unwrap());
    for cut in 0..4 {
        let result = holds_lost_cell(&row[..cut]);
        assert!(matches!(result, Err(Error::InvalidHeader(_))), "{cut}");
    }
    let mut short = encode_row(&[RowField::bytes(C, RowCell::Value(b"abc"))]).unwrap();
    // The owner bit makes a lost cell of the three bytes.
    short[3] |= 1;
    let result = decode_row(&short);
    assert!(matches!(result, Err(Error::InvalidHeader(_))), "{result:?}");
}

/// Two references are the same object when they name the same place in the
/// same file, whichever key they were read from; two values of one block are
/// two objects.
#[test]
fn references_to_one_place_are_equal() {
    let at = |frame, index| BlobRef {
        indirection: BlobIndirection {
            vhandle: ValueHandle {
                blob_file_id: 2,
                frame,
                index,
            },
            size: 9,
            stored: crate::blob_tree::handle::Stored::Frames(9),
        },
        key: b"k",
        tree: 0,
        source: 0,
    };
    assert_eq!(at(12, 0), at(12, 0));
    assert_ne!(at(12, 0), at(13, 0));
    assert_ne!(at(12, 0), at(12, 1));
}
