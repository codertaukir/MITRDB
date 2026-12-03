use mitrdb_common::INVALID_LSN;
use mitrdb_storage::wal::LogRecord;

#[test]
fn v2_non_clr_header_is_39() {
    let begin = LogRecord::new_begin(1, 1);
    assert_eq!(begin.serialized_size(), 39 + 4);
    let upd = LogRecord::new_update(2, 1, 1, 1, 0, vec![0u8; 10], vec![0u8; 5]);
    assert_eq!(upd.serialized_size(), 39 + 15 + 4);
    let commit = LogRecord::new_commit(3, 1, 2);
    assert_eq!(commit.serialized_size(), 39 + 4);
    let ckpt = LogRecord::new_checkpoint(4, &[(1, 10)]);
    assert_eq!(ckpt.serialized_size(), 39 + 12 + 4);
}

#[test]
fn v2_clr_header_is_47_and_preserves_undo_next() {
    let clr = LogRecord::new_clr(5, 1, 4, 1, 0, 12345, vec![0u8; 10]);
    assert_eq!(clr.serialized_size(), 47 + 10 + 4);
    let back = LogRecord::deserialize(&clr.serialize()).unwrap();
    assert_eq!(back.undo_next_lsn, 12345);
    assert_eq!(back.redo_data.len(), 10);
}

#[test]
fn v2_roundtrip_all_types() {
    let recs = vec![
        LogRecord::new_begin(1, 1),
        LogRecord::new_update(2, 1, 1, 1, 0, vec![1, 2, 3], vec![4, 5]),
        LogRecord::new_commit(3, 1, 2),
        LogRecord::new_abort(4, 1, 2),
        LogRecord::new_clr(5, 1, 4, 1, 0, 2, vec![9, 9]),
        LogRecord::new_checkpoint(6, &[(1, 10), (2, 20)]),
    ];
    for r in recs {
        let back = LogRecord::deserialize(&r.serialize()).unwrap();
        assert_eq!(back, r);
        if back.record_type != mitrdb_storage::wal::LogRecordType::Clr {
            assert_eq!(back.undo_next_lsn, INVALID_LSN);
        }
    }
}
