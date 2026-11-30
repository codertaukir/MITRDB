//! Regression tests for scan read tracking. A non-Serializable scan records only a
//! prefix-only sentinel in `read_keys`; that must still be enough for
//! `has_active_tree_references` and `purge_tree_state`.
use std::path::PathBuf;
use std::sync::Arc;

use mitrdb_common::Error;
use mitrdb_storage::btree::BPlusTree;
use mitrdb_storage::buffer_pool::BufferPoolManager;
use mitrdb_storage::disk::DiskManager;
use mitrdb_storage::wal::WalManager;
use mitrdb_txn::{IsolationLevel, TxnManager};

struct Env {
    temp_dir: PathBuf,
    _disk: Arc<DiskManager>,
    _wal: Arc<WalManager>,
    _bpm: Arc<BufferPoolManager>,
    txn_mgr: TxnManager,
    tree1: Arc<BPlusTree>,
    tree2: Arc<BPlusTree>,
}

impl Env {
    fn new(tag: &str) -> Self {
        let temp_dir =
            std::env::temp_dir().join(format!("mitrdb_scan_track_{}_{}", tag, std::process::id()));
        let db_path = temp_dir.join("test.db");
        let wal_path = temp_dir.join("test.wal");
        let _ = std::fs::remove_dir_all(&temp_dir);

        let disk = Arc::new(DiskManager::open_or_create(db_path.as_path()).unwrap());
        let wal = Arc::new(WalManager::open_or_create(wal_path.as_path()).unwrap());
        let bpm = Arc::new(BufferPoolManager::new(disk.clone(), 16));
        let tree1 = Arc::new(BPlusTree::create(bpm.clone(), Some(wal.clone()), 4).unwrap());
        let tree2 = Arc::new(BPlusTree::create(bpm.clone(), Some(wal.clone()), 4).unwrap());
        let txn_mgr = TxnManager::with_storage(wal.clone(), bpm.clone());
        Env {
            temp_dir,
            _disk: disk,
            _wal: wal,
            _bpm: bpm,
            txn_mgr,
            tree1,
            tree2,
        }
    }

    fn seed_tree1(&self) {
        let t = self.txn_mgr.begin().unwrap();
        for k in [b"k1", b"k2", b"k3"] {
            self.txn_mgr.put(t, &self.tree1, k, b"v").unwrap();
        }
        self.txn_mgr.commit(t).unwrap();
    }
}

impl Drop for Env {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.temp_dir);
    }
}

#[test]
fn si_scan_registers_tree_reference_and_blocks_purge() {
    let env = Env::new("si_scan");
    env.seed_tree1();

    let t = env.txn_mgr.begin().unwrap();
    let rows = env.txn_mgr.scan(t, &env.tree1).unwrap();
    assert_eq!(rows.len(), 3);

    assert!(env.txn_mgr.has_active_tree_references(&env.tree1));
    assert!(!env.txn_mgr.has_active_tree_references(&env.tree2));
    assert!(matches!(
        env.txn_mgr.purge_tree_state(&env.tree1),
        Err(Error::WriteConflict(_))
    ));

    env.txn_mgr.commit(t).unwrap();
    assert!(!env.txn_mgr.has_active_tree_references(&env.tree1));
    assert!(env.txn_mgr.purge_tree_state(&env.tree1).is_ok());
}

#[test]
fn si_scan_of_empty_tree_registers_tree_reference() {
    let env = Env::new("si_empty");

    let t = env.txn_mgr.begin().unwrap();
    let rows = env.txn_mgr.scan(t, &env.tree1).unwrap();
    assert!(rows.is_empty());
    assert!(env.txn_mgr.has_active_tree_references(&env.tree1));

    env.txn_mgr.commit(t).unwrap();
    assert!(!env.txn_mgr.has_active_tree_references(&env.tree1));
}

#[test]
fn serializable_scan_registers_tree_reference_and_blocks_purge() {
    let env = Env::new("ser_scan");
    env.seed_tree1();

    let t = env
        .txn_mgr
        .begin_with_isolation(IsolationLevel::Serializable)
        .unwrap();
    let rows = env.txn_mgr.scan(t, &env.tree1).unwrap();
    assert_eq!(rows.len(), 3);

    assert!(env.txn_mgr.has_active_tree_references(&env.tree1));
    assert!(matches!(
        env.txn_mgr.purge_tree_state(&env.tree1),
        Err(Error::WriteConflict(_))
    ));

    env.txn_mgr.abort(t).unwrap();
    assert!(!env.txn_mgr.has_active_tree_references(&env.tree1));
}

#[test]
fn si_scan_protects_only_the_scanned_tree() {
    let env = Env::new("si_isolated");
    env.seed_tree1();

    let t = env.txn_mgr.begin().unwrap();
    let _ = env.txn_mgr.scan(t, &env.tree1).unwrap();

    assert!(env.txn_mgr.has_active_tree_references(&env.tree1));
    assert!(!env.txn_mgr.has_active_tree_references(&env.tree2));
    assert!(env.txn_mgr.purge_tree_state(&env.tree2).is_ok());

    env.txn_mgr.commit(t).unwrap();
}
