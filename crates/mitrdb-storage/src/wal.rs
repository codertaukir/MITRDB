use parking_lot::{Condvar, Mutex, MutexGuard};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use mitrdb_common::{Error, INVALID_LSN, Lsn, MAGIC_BYTES, PageId, Result, TxnId};
use mitrdb_observe::GLOBAL_METRICS;

use crate::crc32c::{self, Crc32cHasher};
pub const DEFAULT_WAL_SEGMENT_BYTES: u64 = 64 * 1024 * 1024; // 64 MB (High-throughput production standard)
pub const MIN_WAL_SEGMENT_BYTES: u64 = 64;
const CHECKPOINT_META_VERSION: u32 = 2;
const CHECKPOINT_META_SIZE: usize = 60;
const SYS_TXN_ID_MIN: TxnId = 1_000_000_000;
/// Fixed (non-payload) part of a serialized log record, excluding the trailing CRC.
/// WAL v2: CLR keeps 47-byte header (undo_next_lsn), others use 39-byte header.
const LOG_RECORD_BASE_HEADER: usize = 4 + 8 + 8 + 8 + 1 + 4 + 2 + 2 + 2;
const LOG_RECORD_CLR_HEADER: usize = LOG_RECORD_BASE_HEADER + 8;
/// Initial capacity of the pending-bytes arena.
const PENDING_ARENA_INITIAL_CAPACITY: usize = 64 * 1024;
/// Above this capacity an emptied arena is shrunk back (a bulk statement can grow it to tens of MB).
const ARENA_SHRINK_MIN_CAPACITY: usize = 4 * 1024 * 1024;
/// Default max adaptive group-commit linger window (200 us).
const DEFAULT_GROUP_COMMIT_LINGER_MICROS: u64 = 200;
/// Default max commit records coalesced before flushing immediately without waiting.
const DEFAULT_GROUP_COMMIT_MAX_BATCH: usize = 64;
/// If commits arrive within this horizon, treat traffic as an active burst eligible for linger coalescing.
const GROUP_COMMIT_BURST_HORIZON: std::time::Duration = std::time::Duration::from_millis(10);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointMetadata {
    pub checkpoint_lsn: Lsn,
    pub min_recovery_lsn: Lsn,
    pub min_retained_segment_id: u64,
    pub checkpoint_segment_id: u64,
    pub max_user_txn_id: TxnId,
    pub max_sys_txn_id: TxnId,
    pub segments_reclaimed: usize,
}

#[cfg(target_os = "linux")]
fn set_nocow(file: &std::fs::File) {
    use std::os::unix::io::AsRawFd;
    const FS_IOC_GETFLAGS: u64 = 0x80086601;
    const FS_IOC_SETFLAGS: u64 = 0x40086602;
    const FS_NOCOW_FL: i64 = 0x00800000;
    unsafe extern "C" {
        fn ioctl(fd: i32, request: u64, ...) -> i32;
    }
    unsafe {
        let mut flags: i64 = 0;
        if ioctl(file.as_raw_fd(), FS_IOC_GETFLAGS, &mut flags as *mut i64) == 0
            && flags & FS_NOCOW_FL == 0
        {
            flags |= FS_NOCOW_FL;
            let _ = ioctl(file.as_raw_fd(), FS_IOC_SETFLAGS, &flags as *const i64);
        }
    }
}
#[cfg(not(target_os = "linux"))]
fn set_nocow(_file: &std::fs::File) {}

fn wal_open_opts() -> OpenOptions {
    use std::os::unix::fs::OpenOptionsExt;
    let mut o = OpenOptions::new();
    o.mode(0o600);
    o
}

impl CheckpointMetadata {
    pub fn serialize(&self) -> [u8; CHECKPOINT_META_SIZE] {
        let mut buf = [0u8; CHECKPOINT_META_SIZE];
        buf[0..4].copy_from_slice(&MAGIC_BYTES.to_le_bytes());
        buf[4..8].copy_from_slice(&CHECKPOINT_META_VERSION.to_le_bytes());
        buf[8..16].copy_from_slice(&self.checkpoint_lsn.to_le_bytes());
        buf[16..24].copy_from_slice(&self.min_recovery_lsn.to_le_bytes());
        buf[24..32].copy_from_slice(&self.min_retained_segment_id.to_le_bytes());
        buf[32..40].copy_from_slice(&self.checkpoint_segment_id.to_le_bytes());
        buf[40..48].copy_from_slice(&self.max_user_txn_id.to_le_bytes());
        buf[48..56].copy_from_slice(&self.max_sys_txn_id.to_le_bytes());
        let crc = crc32c::checksum(&buf[0..56]);
        buf[56..60].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn deserialize(buf: &[u8]) -> Result<Self> {
        if buf.len() != CHECKPOINT_META_SIZE {
            return Err(Error::WalCorrupted(format!(
                "Checkpoint metadata size mismatch: expected {}, got {}",
                CHECKPOINT_META_SIZE,
                buf.len()
            )));
        }
        let magic = u32::from_le_bytes(buf[0..4].try_into().unwrap());
        if magic != MAGIC_BYTES {
            return Err(Error::WalCorrupted(
                "Invalid checkpoint metadata magic".to_string(),
            ));
        }
        let version = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        if version != CHECKPOINT_META_VERSION {
            return Err(Error::WalCorrupted(format!(
                "Unsupported checkpoint metadata version {}",
                version
            )));
        }
        let stored_crc = u32::from_le_bytes(buf[56..60].try_into().unwrap());
        let computed_crc = crc32c::checksum(&buf[0..56]);
        if stored_crc != computed_crc {
            return Err(Error::WalCorrupted(format!(
                "Checkpoint metadata CRC32C mismatch: stored {:#x}, computed {:#x}",
                stored_crc, computed_crc
            )));
        }
        let checkpoint_lsn = u64::from_le_bytes(buf[8..16].try_into().unwrap());
        let min_recovery_lsn = u64::from_le_bytes(buf[16..24].try_into().unwrap());
        let min_retained_segment_id = u64::from_le_bytes(buf[24..32].try_into().unwrap());
        let checkpoint_segment_id = u64::from_le_bytes(buf[32..40].try_into().unwrap());
        let max_user_txn_id = u64::from_le_bytes(buf[40..48].try_into().unwrap());
        let max_sys_txn_id = u64::from_le_bytes(buf[48..56].try_into().unwrap());

        if checkpoint_lsn == INVALID_LSN
            || min_recovery_lsn == INVALID_LSN
            || min_recovery_lsn > checkpoint_lsn
        {
            return Err(Error::WalCorrupted(
                "Invalid LSN bounds in checkpoint metadata".to_string(),
            ));
        }
        if min_retained_segment_id > checkpoint_segment_id {
            return Err(Error::WalCorrupted(
                "Invalid segment bounds in checkpoint metadata".to_string(),
            ));
        }

        Ok(CheckpointMetadata {
            checkpoint_lsn,
            min_recovery_lsn,
            min_retained_segment_id,
            checkpoint_segment_id,
            max_user_txn_id,
            max_sys_txn_id,
            segments_reclaimed: 0,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum LogRecordType {
    Begin = 1,
    Update = 2,
    Commit = 3,
    Abort = 4,
    Clr = 5,
    Checkpoint = 6,
    Logical = 7,
    UpdateLogical = 8,
}

impl LogRecordType {
    pub fn from_u8(val: u8) -> Result<Self> {
        match val {
            1 => Ok(LogRecordType::Begin),
            2 => Ok(LogRecordType::Update),
            3 => Ok(LogRecordType::Commit),
            4 => Ok(LogRecordType::Abort),
            5 => Ok(LogRecordType::Clr),
            6 => Ok(LogRecordType::Checkpoint),
            7 => Ok(LogRecordType::Logical),
            8 => Ok(LogRecordType::UpdateLogical),
            _ => Err(Error::WalCorrupted(format!(
                "Unknown log record type: {}",
                val
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogRecord {
    pub lsn: Lsn,
    pub prev_lsn: Lsn,
    pub txn_id: TxnId,
    pub record_type: LogRecordType,
    pub page_id: PageId,
    pub offset: u16,
    pub undo_next_lsn: Lsn,
    pub redo_data: Vec<u8>,
    pub undo_data: Vec<u8>,
}

/// (key, physical_redo, logical_kind, logical_undo, physical_undo) for a coalesced record.
pub type UpdateLogicalParts = (Vec<u8>, Vec<u8>, u8, Vec<u8>, Vec<u8>);

/// Args for new_update_logical — 10 fields ek struct me taaki clippy too_many_arguments na aaye.
#[derive(Debug)]
pub struct UpdateLogicalArgs {
    pub lsn: Lsn,
    pub txn_id: TxnId,
    pub prev_lsn: Lsn,
    pub page_id: PageId,
    pub offset: u16,
    pub physical_redo: Vec<u8>,
    pub physical_undo: Vec<u8>,
    pub key: Vec<u8>,
    pub logical_kind: u8,
    pub logical_undo: Vec<u8>,
}

impl LogRecord {
    pub fn new_begin(lsn: Lsn, txn_id: TxnId) -> Self {
        LogRecord {
            lsn,
            prev_lsn: INVALID_LSN,
            txn_id,
            record_type: LogRecordType::Begin,
            page_id: 0,
            offset: 0,
            undo_next_lsn: INVALID_LSN,
            redo_data: Vec::new(),
            undo_data: Vec::new(),
        }
    }

    pub fn new_update(
        lsn: Lsn,
        txn_id: TxnId,
        prev_lsn: Lsn,
        page_id: PageId,
        offset: u16,
        redo: Vec<u8>,
        undo: Vec<u8>,
    ) -> Self {
        LogRecord {
            lsn,
            prev_lsn,
            txn_id,
            record_type: LogRecordType::Update,
            page_id,
            offset,
            undo_next_lsn: INVALID_LSN,
            redo_data: redo,
            undo_data: undo,
        }
    }

    pub fn new_logical(
        lsn: Lsn,
        txn_id: TxnId,
        prev_lsn: Lsn,
        page_id: PageId,
        key: Vec<u8>,
    ) -> Self {
        LogRecord {
            lsn,
            prev_lsn,
            txn_id,
            record_type: LogRecordType::Logical,
            page_id,
            offset: 0,
            undo_next_lsn: INVALID_LSN,
            redo_data: key,
            undo_data: Vec::new(),
        }
    }

    pub fn new_logical_restore(
        lsn: Lsn,
        txn_id: TxnId,
        prev_lsn: Lsn,
        page_id: PageId,
        key: Vec<u8>,
        old_value: Vec<u8>,
    ) -> Self {
        LogRecord {
            lsn,
            prev_lsn,
            txn_id,
            record_type: LogRecordType::Logical,
            page_id,
            offset: 1,
            undo_next_lsn: INVALID_LSN,
            redo_data: key,
            undo_data: old_value,
        }
    }

    /// Delta restore: offset=2, undo = [start:u32, new_len:u32, old_bytes...].
    /// Server::open reads current value, replaces current[start..start+new_len]
    /// with old_bytes to get old_value. Only for UPDATE where key still exists.
    pub fn new_logical_restore_delta(
        lsn: Lsn,
        txn_id: TxnId,
        prev_lsn: Lsn,
        page_id: PageId,
        key: Vec<u8>,
        delta: Vec<u8>,
    ) -> Self {
        LogRecord {
            lsn,
            prev_lsn,
            txn_id,
            record_type: LogRecordType::Logical,
            page_id,
            offset: 2,
            undo_next_lsn: INVALID_LSN,
            redo_data: key,
            undo_data: delta,
        }
    }

    /// Coalesced Update + Logical: one header for both.
    /// redo = [key_len:u16][key][physical_redo]
    /// undo = [logical_kind:u8][logical_undo_len:u16][logical_undo][physical_undo]
    /// logical_kind: 0=plain, 1=restore, 2=restore_delta.
    pub fn new_update_logical(args: UpdateLogicalArgs) -> Self {
        let UpdateLogicalArgs {
            lsn,
            txn_id,
            prev_lsn,
            page_id,
            offset,
            physical_redo,
            physical_undo,
            key,
            logical_kind,
            logical_undo,
        } = args;
        let mut redo = Vec::with_capacity(2 + key.len() + physical_redo.len());
        redo.extend_from_slice(&(key.len() as u16).to_le_bytes());
        redo.extend_from_slice(&key);
        redo.extend_from_slice(&physical_redo);
        let mut undo = Vec::with_capacity(3 + logical_undo.len() + physical_undo.len());
        undo.push(logical_kind);
        undo.extend_from_slice(&(logical_undo.len() as u16).to_le_bytes());
        undo.extend_from_slice(&logical_undo);
        undo.extend_from_slice(&physical_undo);
        LogRecord {
            lsn,
            prev_lsn,
            txn_id,
            record_type: LogRecordType::UpdateLogical,
            page_id,
            offset,
            undo_next_lsn: INVALID_LSN,
            redo_data: redo,
            undo_data: undo,
        }
    }

    /// Returns (key, physical_redo, logical_kind, logical_undo, physical_undo).
    pub fn split_update_logical(&self) -> Result<UpdateLogicalParts> {
        if self.record_type != LogRecordType::UpdateLogical {
            return Err(Error::WalCorrupted(
                "split_update_logical on non-UpdateLogical record".to_string(),
            ));
        }
        if self.redo_data.len() < 2 {
            return Err(Error::WalCorrupted(
                "UpdateLogical redo too short".to_string(),
            ));
        }
        let key_len = u16::from_le_bytes(self.redo_data[0..2].try_into().unwrap()) as usize;
        if 2 + key_len > self.redo_data.len() {
            return Err(Error::WalCorrupted(
                "UpdateLogical key out of bounds".to_string(),
            ));
        }
        let key = self.redo_data[2..2 + key_len].to_vec();
        let physical_redo = self.redo_data[2 + key_len..].to_vec();
        if self.undo_data.len() < 3 {
            return Err(Error::WalCorrupted(
                "UpdateLogical undo too short".to_string(),
            ));
        }
        let logical_kind = self.undo_data[0];
        if logical_kind > 2 {
            return Err(Error::WalCorrupted(format!(
                "UpdateLogical bad logical kind {}",
                logical_kind
            )));
        }
        let logical_undo_len =
            u16::from_le_bytes(self.undo_data[1..3].try_into().unwrap()) as usize;
        if 3 + logical_undo_len > self.undo_data.len() {
            return Err(Error::WalCorrupted(
                "UpdateLogical logical undo out of bounds".to_string(),
            ));
        }
        let logical_undo = self.undo_data[3..3 + logical_undo_len].to_vec();
        let physical_undo = self.undo_data[3 + logical_undo_len..].to_vec();
        Ok((
            key,
            physical_redo,
            logical_kind,
            logical_undo,
            physical_undo,
        ))
    }

    pub fn new_commit(lsn: Lsn, txn_id: TxnId, prev_lsn: Lsn) -> Self {
        LogRecord {
            lsn,
            prev_lsn,
            txn_id,
            record_type: LogRecordType::Commit,
            page_id: 0,
            offset: 0,
            undo_next_lsn: INVALID_LSN,
            redo_data: Vec::new(),
            undo_data: Vec::new(),
        }
    }

    pub fn new_abort(lsn: Lsn, txn_id: TxnId, prev_lsn: Lsn) -> Self {
        LogRecord {
            lsn,
            prev_lsn,
            txn_id,
            record_type: LogRecordType::Abort,
            page_id: 0,
            offset: 0,
            undo_next_lsn: INVALID_LSN,
            redo_data: Vec::new(),
            undo_data: Vec::new(),
        }
    }

    pub fn new_clr(
        lsn: Lsn,
        txn_id: TxnId,
        prev_lsn: Lsn,
        page_id: PageId,
        offset: u16,
        undo_next_lsn: Lsn,
        redo: Vec<u8>,
    ) -> Self {
        LogRecord {
            lsn,
            prev_lsn,
            txn_id,
            record_type: LogRecordType::Clr,
            page_id,
            offset,
            undo_next_lsn,
            redo_data: redo,
            undo_data: Vec::new(),
        }
    }

    pub fn new_checkpoint(lsn: Lsn, dirty_pages: &[(PageId, Lsn)]) -> Self {
        let mut redo = Vec::with_capacity(dirty_pages.len() * 12);
        for &(pid, rec_lsn) in dirty_pages {
            redo.extend_from_slice(&pid.to_le_bytes());
            redo.extend_from_slice(&rec_lsn.to_le_bytes());
        }
        LogRecord {
            lsn,
            prev_lsn: INVALID_LSN,
            txn_id: 0,
            record_type: LogRecordType::Checkpoint,
            page_id: 0,
            offset: 0,
            undo_next_lsn: INVALID_LSN,
            redo_data: redo,
            undo_data: Vec::new(),
        }
    }

    pub fn checkpoint_dirty_pages(&self) -> Result<Vec<(PageId, Lsn)>> {
        if self.record_type != LogRecordType::Checkpoint {
            return Err(Error::WalCorrupted(
                "Not a checkpoint log record".to_string(),
            ));
        }
        if !self.redo_data.len().is_multiple_of(12) {
            return Err(Error::WalCorrupted(
                "Corrupted checkpoint dirty page table payload".to_string(),
            ));
        }
        let mut out = Vec::with_capacity(self.redo_data.len() / 12);
        for chunk in self.redo_data.as_chunks::<12>().0 {
            let pid = u32::from_le_bytes(chunk[0..4].try_into().unwrap());
            let rec_lsn = u64::from_le_bytes(chunk[4..12].try_into().unwrap());
            out.push((pid, rec_lsn));
        }
        Ok(out)
    }

    /// Exact number of bytes `serialize_append` / `serialize_into` will produce.
    pub fn header_len(&self) -> usize {
        if self.record_type == LogRecordType::Clr {
            LOG_RECORD_CLR_HEADER
        } else {
            LOG_RECORD_BASE_HEADER
        }
    }

    pub fn serialized_size(&self) -> usize {
        self.header_len() + self.redo_data.len() + self.undo_data.len() + 4
    }

    /// Appends this record's serialized bytes to the END of `buf` (existing
    /// contents are preserved). The CRC covers only the bytes appended here.
    pub fn serialize_append_without_crc(&self, buf: &mut Vec<u8>) {
        let total_size = self.serialized_size();
        buf.reserve(total_size);

        if self.record_type == LogRecordType::Clr {
            let mut hdr = [0u8; 47];
            hdr[0..4].copy_from_slice(&(total_size as u32).to_le_bytes());
            hdr[4..12].copy_from_slice(&self.lsn.to_le_bytes());
            hdr[12..20].copy_from_slice(&self.prev_lsn.to_le_bytes());
            hdr[20..28].copy_from_slice(&self.txn_id.to_le_bytes());
            hdr[28] = self.record_type as u8;
            hdr[29..33].copy_from_slice(&self.page_id.to_le_bytes());
            hdr[33..35].copy_from_slice(&self.offset.to_le_bytes());
            hdr[35..43].copy_from_slice(&self.undo_next_lsn.to_le_bytes());
            hdr[43..45].copy_from_slice(&(self.redo_data.len() as u16).to_le_bytes());
            hdr[45..47].copy_from_slice(&(self.undo_data.len() as u16).to_le_bytes());
            buf.extend_from_slice(&hdr);
        } else {
            let mut hdr = [0u8; 39];
            hdr[0..4].copy_from_slice(&(total_size as u32).to_le_bytes());
            hdr[4..12].copy_from_slice(&self.lsn.to_le_bytes());
            hdr[12..20].copy_from_slice(&self.prev_lsn.to_le_bytes());
            hdr[20..28].copy_from_slice(&self.txn_id.to_le_bytes());
            hdr[28] = self.record_type as u8;
            hdr[29..33].copy_from_slice(&self.page_id.to_le_bytes());
            hdr[33..35].copy_from_slice(&self.offset.to_le_bytes());
            hdr[35..37].copy_from_slice(&(self.redo_data.len() as u16).to_le_bytes());
            hdr[37..39].copy_from_slice(&(self.undo_data.len() as u16).to_le_bytes());
            buf.extend_from_slice(&hdr);
        }
        buf.extend_from_slice(&self.redo_data);
        buf.extend_from_slice(&self.undo_data);
        buf.extend_from_slice(&[0u8; 4]);
    }

    pub fn serialize_append(&self, buf: &mut Vec<u8>) {
        let start = buf.len();
        self.serialize_append_without_crc(buf);
        let crc_pos = buf.len() - 4;
        let crc = crc32c::checksum(&buf[start..crc_pos]);
        buf[crc_pos..].copy_from_slice(&crc.to_le_bytes());
    }

    pub fn serialize_into(&self, buf: &mut Vec<u8>) {
        buf.clear();
        self.serialize_append(buf);
    }

    pub fn serialize(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(self.serialized_size());
        self.serialize_append(&mut buf);
        buf
    }

    pub fn deserialize(buf: &[u8]) -> Result<Self> {
        if buf.len() < 43 {
            return Err(Error::WalCorrupted(
                "Log record buffer too short".to_string(),
            ));
        }
        let total_size = u32::from_le_bytes(buf[0..4].try_into().unwrap()) as usize;
        if buf.len() != total_size {
            return Err(Error::WalCorrupted(format!(
                "Log record size mismatch: expected {}, got {}",
                total_size,
                buf.len()
            )));
        }
        let stored_crc = u32::from_le_bytes(buf[total_size - 4..total_size].try_into().unwrap());
        let computed_crc = crc32c::checksum(&buf[0..total_size - 4]);
        if stored_crc != computed_crc {
            return Err(Error::WalCorrupted(format!(
                "WAL CRC32C mismatch: stored {:#x}, computed {:#x}",
                stored_crc, computed_crc
            )));
        }

        let lsn = u64::from_le_bytes(buf[4..12].try_into().unwrap());
        let prev_lsn = u64::from_le_bytes(buf[12..20].try_into().unwrap());
        let txn_id = u64::from_le_bytes(buf[20..28].try_into().unwrap());
        let record_type = LogRecordType::from_u8(buf[28])?;
        let page_id = u32::from_le_bytes(buf[29..33].try_into().unwrap());
        let offset = u16::from_le_bytes(buf[33..35].try_into().unwrap());
        let (undo_next_lsn, redo_len, undo_len, payload_start) = if record_type
            == LogRecordType::Clr
        {
            if buf.len() < 51 {
                return Err(Error::WalCorrupted(
                    "Log record buffer too short for CLR".to_string(),
                ));
            }
            (
                u64::from_le_bytes(buf[35..43].try_into().unwrap()),
                u16::from_le_bytes(buf[43..45].try_into().unwrap()) as usize,
                u16::from_le_bytes(buf[45..47].try_into().unwrap()) as usize,
                47,
            )
        } else {
            if buf.len() >= 47 && buf[35..43] == [0xFF; 8] {
                return Err(Error::WalCorrupted(
                    "WAL format v1 (47-byte header) no longer supported, delete WAL and re-create DB - v2 uses 39-byte header for non-CLR".to_string(),
                ));
            }
            (
                INVALID_LSN,
                u16::from_le_bytes(buf[35..37].try_into().unwrap()) as usize,
                u16::from_le_bytes(buf[37..39].try_into().unwrap()) as usize,
                39,
            )
        };
        let redo_end = payload_start + redo_len;
        let undo_end = redo_end + undo_len;

        if undo_end + 4 != total_size {
            return Err(Error::WalCorrupted("Invalid payload bounds".to_string()));
        }

        let redo_data = buf[payload_start..redo_end].to_vec();
        let undo_data = buf[redo_end..undo_end].to_vec();

        Ok(LogRecord {
            lsn,
            prev_lsn,
            txn_id,
            record_type,
            page_id,
            offset,
            undo_next_lsn,
            redo_data,
            undo_data,
        })
    }
}

fn sync_parent_dir(path: &Path) -> Result<()> {
    {
        if let Some(parent) = path.parent() {
            let dir_path = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            let dir = File::open(dir_path)?;
            dir.sync_all()?;
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
struct WalSegmentMeta {
    segment_id: u64,
    path: PathBuf,
    first_lsn: Option<Lsn>,
    last_lsn: Option<Lsn>,
    flushed_bytes: u64,
    written_bytes: u64,
    planned_bytes: u64,
}

/// A record that has been appended but not yet flushed. Its serialized bytes live in
/// `WalInner::pending_bytes` at absolute offset `start` (see `WalInner::pending_base`),
/// `len` bytes long. Storing offsets instead of an owned `Vec<u8>` removes one heap
/// allocation per appended record.
#[derive(Debug, Clone)]
struct PendingRecord {
    lsn: Lsn,
    segment_id: u64,
    start: u64,
    len: u32,
    is_commit_or_abort: bool,
}

/// Work item describing one WAL segment's pending byte range in the flushed arena.
struct FlushSegmentWork {
    segment_id: u64,
    path: PathBuf,
    prev_flushed_bytes: u64,
    existed_before: bool,
    slice_start: usize,
    slice_end: usize,
}

/// Standalone batch handed off to the group-commit flush leader.
struct FlushBatch {
    segments: Vec<FlushSegmentWork>,
    arena: Vec<u8>,
    drained_records: Vec<PendingRecord>,
    bytes_by_seg: HashMap<u64, u64>,
}

#[derive(Debug, Clone, Copy)]
struct WalTxnTracker {
    first_lsn: Lsn,
    last_lsn: Lsn,
    terminated: bool,
}

struct WalInner {
    segments: Vec<WalSegmentMeta>,
    max_segment_bytes: u64,
    next_lsn: Lsn,
    flushed_lsn: Lsn,
    written_lsn: Lsn,
    pending: Vec<PendingRecord>,
    /// Contiguous serialized bytes of all `pending` records, in LSN order.
    /// Invariant: `pending[0].start == pending_base` and the arena holds exactly
    /// the bytes of `pending` back to back.
    pending_bytes: Vec<u8>,
    /// Standby arena for zero-copy ping-pong swap during group commits.
    standby_arena: Vec<u8>,
    /// Absolute offset (in "all bytes ever appended" space) of `pending_bytes[0]`.
    pending_base: u64,
    checkpoint_meta: Option<CheckpointMetadata>,
    txn_trackers: HashMap<TxnId, WalTxnTracker>,
    max_user_txn_id: TxnId,
    max_sys_txn_id: TxnId,
    backup_pins: HashMap<u64, Lsn>,
    next_pin_id: u64,
    flush_in_progress: bool,
    pending_commits: usize,
    last_commit_at: Option<std::time::Instant>,
    recent_commit_burst: bool,
    quiesce_waiters: usize,
}

impl WalInner {
    /// Removes the first `count` pending records and their arena bytes.
    fn drain_pending(&mut self, count: usize) {
        if count == 0 {
            return;
        }
        let total: u64 = self.pending[..count].iter().map(|p| p.len as u64).sum();
        let drained_commits: usize = self.pending[..count]
            .iter()
            .filter(|p| p.is_commit_or_abort)
            .count();
        self.pending_commits = self.pending_commits.saturating_sub(drained_commits);
        self.pending.drain(0..count);
        self.pending_bytes.drain(0..total as usize);
        self.pending_base += total;
        // Vec::drain never returns capacity; give it back once the arena is mostly empty.
        if self.pending_bytes.capacity() > ARENA_SHRINK_MIN_CAPACITY
            && self.pending_bytes.len() < self.pending_bytes.capacity() / 4
        {
            let keep = self.pending_bytes.len().max(PENDING_ARENA_INITIAL_CAPACITY);
            self.pending_bytes.shrink_to(keep);
        }
    }

    fn track_record(&mut self, record: &LogRecord) {
        if record.txn_id != 0 {
            if record.txn_id < SYS_TXN_ID_MIN {
                if record.txn_id > self.max_user_txn_id {
                    self.max_user_txn_id = record.txn_id;
                }
            } else if record.txn_id > self.max_sys_txn_id {
                self.max_sys_txn_id = record.txn_id;
            }

            match record.record_type {
                LogRecordType::Begin => {
                    if let Some(entry) = self.txn_trackers.get_mut(&record.txn_id) {
                        if entry.terminated {
                            entry.first_lsn = record.lsn;
                            entry.terminated = false;
                        } else {
                            entry.first_lsn = entry.first_lsn.min(record.lsn);
                        }
                        entry.last_lsn = record.lsn;
                    } else {
                        self.txn_trackers.insert(
                            record.txn_id,
                            WalTxnTracker {
                                first_lsn: record.lsn,
                                last_lsn: record.lsn,
                                terminated: false,
                            },
                        );
                    }
                }
                LogRecordType::Update
                | LogRecordType::Clr
                | LogRecordType::Logical
                | LogRecordType::UpdateLogical => {
                    if let Some(entry) = self.txn_trackers.get_mut(&record.txn_id) {
                        entry.last_lsn = record.lsn;
                    } else {
                        self.txn_trackers.insert(
                            record.txn_id,
                            WalTxnTracker {
                                first_lsn: record.lsn,
                                last_lsn: record.lsn,
                                terminated: false,
                            },
                        );
                    }
                }
                LogRecordType::Commit | LogRecordType::Abort => {
                    let entry = self
                        .txn_trackers
                        .entry(record.txn_id)
                        .or_insert(WalTxnTracker {
                            first_lsn: record.lsn,
                            last_lsn: record.lsn,
                            terminated: true,
                        });
                    entry.last_lsn = record.lsn;
                    entry.terminated = true;
                }
                LogRecordType::Checkpoint => {}
            }
        }
    }
}

pub struct WalManager {
    inner: Mutex<WalInner>,
    /// Signaled when a group-commit flush completes (success or failure).
    flush_cv: Condvar,
    /// Signaled when a lingering group-commit leader should wake early (batch full or quiesce).
    linger_cv: Condvar,
    /// Max linger duration in microseconds (0 = disabled).
    group_commit_linger_us: std::sync::atomic::AtomicU64,
    /// Max commit/abort records per coalesced group-commit batch.
    group_commit_max_batch: std::sync::atomic::AtomicUsize,
    path: PathBuf,
    bpm_listeners: Mutex<Vec<std::sync::Weak<crate::buffer_pool::BufferPoolManager>>>,
    /// (segment_id, open_file_handle) cached for fast sequential append & flush.
    active_segment_file: Mutex<Option<(u64, std::fs::File)>>,
    /// Pages whose page_lsn is <= this value get a full-page image on their next logged write.
    ckpt_full_image_threshold: std::sync::atomic::AtomicU64,
    /// Test-only: allow n appends, then fail one (-1 = off).
    #[cfg(feature = "fault-injection")]
    fail_append_after: std::sync::atomic::AtomicI64,
}

impl WalManager {
    pub fn open_or_create<P: AsRef<Path>>(path: P) -> Result<Self> {
        Self::open_with_segment_size(path, DEFAULT_WAL_SEGMENT_BYTES)
    }

    pub fn open_with_segment_size<P: AsRef<Path>>(path: P, max_segment_bytes: u64) -> Result<Self> {
        if max_segment_bytes < MIN_WAL_SEGMENT_BYTES {
            return Err(Error::WalCorrupted(format!(
                "WAL max_segment_bytes {} is smaller than minimum {}",
                max_segment_bytes, MIN_WAL_SEGMENT_BYTES
            )));
        }
        let path_buf = path.as_ref().to_path_buf();
        if let Some(parent) = path_buf.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let mgr = WalManager {
            inner: Mutex::new(WalInner {
                segments: Vec::new(),
                max_segment_bytes,
                next_lsn: 1,
                flushed_lsn: 0,
                written_lsn: 0,
                pending: Vec::new(),
                pending_bytes: Vec::with_capacity(PENDING_ARENA_INITIAL_CAPACITY),
                standby_arena: Vec::with_capacity(PENDING_ARENA_INITIAL_CAPACITY),
                pending_base: 0,
                checkpoint_meta: None,
                txn_trackers: HashMap::new(),
                max_user_txn_id: 0,
                max_sys_txn_id: 0,
                backup_pins: HashMap::new(),
                next_pin_id: 1,
                flush_in_progress: false,
                pending_commits: 0,
                last_commit_at: None,
                recent_commit_burst: false,
                quiesce_waiters: 0,
            }),
            flush_cv: Condvar::new(),
            linger_cv: Condvar::new(),
            group_commit_linger_us: std::sync::atomic::AtomicU64::new(
                DEFAULT_GROUP_COMMIT_LINGER_MICROS,
            ),
            group_commit_max_batch: std::sync::atomic::AtomicUsize::new(
                DEFAULT_GROUP_COMMIT_MAX_BATCH,
            ),
            path: path_buf,
            bpm_listeners: Mutex::new(Vec::new()),
            active_segment_file: Mutex::new(None),
            ckpt_full_image_threshold: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "fault-injection")]
            fail_append_after: std::sync::atomic::AtomicI64::new(-1),
        };
        let _ = mgr.truncate_torn_tail()?;
        let startup_ckpt = mgr
            .inner
            .lock()
            .checkpoint_meta
            .map(|m| m.checkpoint_lsn)
            .unwrap_or(0);
        mgr.ckpt_full_image_threshold
            .store(startup_ckpt, std::sync::atomic::Ordering::Relaxed);
        Ok(mgr)
    }

    /// Locks `inner` and waits until no group-commit leader is mid-I/O.
    ///
    /// A leader can only be elected while holding `inner`, and it sets
    /// `flush_in_progress` before releasing the lock. So once this returns, no
    /// flush I/O is running, and none can start until the caller drops the guard.
    /// Paths that perform WAL file I/O while holding the lock (`flush_up_to_locked`
    /// callers) must use this instead of `self.inner.lock()`, otherwise they can
    /// write/truncate the same segment concurrently with the leader.
    /// Configures adaptive group-commit coalescing parameters at runtime.
    pub fn set_group_commit_linger(
        &self,
        max_linger: std::time::Duration,
        max_batch_commits: usize,
    ) {
        let micros = max_linger.as_micros().min(u64::MAX as u128) as u64;
        self.group_commit_linger_us
            .store(micros, std::sync::atomic::Ordering::Relaxed);
        self.group_commit_max_batch.store(
            max_batch_commits.max(1),
            std::sync::atomic::Ordering::Relaxed,
        );
        self.linger_cv.notify_all();
    }

    /// Returns the current `(max_linger_duration, max_batch_commits)` setting.
    pub fn group_commit_linger(&self) -> (std::time::Duration, usize) {
        let micros = self
            .group_commit_linger_us
            .load(std::sync::atomic::Ordering::Relaxed);
        let max_batch = self
            .group_commit_max_batch
            .load(std::sync::atomic::Ordering::Relaxed);
        (std::time::Duration::from_micros(micros), max_batch)
    }

    fn lock_quiesced(&self) -> MutexGuard<'_, WalInner> {
        let mut inner = self.inner.lock();
        if inner.flush_in_progress {
            inner.quiesce_waiters += 1;
            self.linger_cv.notify_all();
            while inner.flush_in_progress {
                self.flush_cv.wait(&mut inner);
            }
            inner.quiesce_waiters -= 1;
        }
        inner
    }

    /// Test hook: allow `n` more appends, then fail one (-1 = off).
    #[cfg(feature = "fault-injection")]
    pub fn set_fail_append_after(&self, n: i64) {
        self.fail_append_after
            .store(n, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(feature = "fault-injection")]
    fn inject_append_fail(&self) -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let inj = self.fail_append_after.load(Relaxed);
        if inj >= 0 {
            if inj == 0 {
                self.fail_append_after.store(-1, Relaxed);
                return Err(Error::Io("injected wal append failure".to_string()));
            }
            self.fail_append_after.store(inj - 1, Relaxed);
        }
        Ok(())
    }

    /// True if the next logged write to a page with this LSN must carry a full-page image
    /// (first write since the last checkpoint). Hot path: one relaxed atomic load.
    pub fn needs_full_page_image(&self, page_lsn: Lsn) -> bool {
        page_lsn
            <= self
                .ckpt_full_image_threshold
                .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn register_bpm(&self, bpm: &std::sync::Arc<crate::buffer_pool::BufferPoolManager>) {
        let mut listeners = self.bpm_listeners.lock();
        listeners.retain(|w| w.strong_count() > 0);
        if !listeners
            .iter()
            .any(|w| w.as_ptr() == std::sync::Arc::as_ptr(bpm))
        {
            listeners.push(std::sync::Arc::downgrade(bpm));
        }
    }

    /// Notify registered buffer pools after a transaction reaches a final state.
    /// All listeners are attempted; the first reclamation error is returned.
    pub fn notify_txn_finalized(&self, txn_id: TxnId) -> Result<()> {
        let upgraded: Vec<std::sync::Arc<crate::buffer_pool::BufferPoolManager>> = {
            let mut listeners = self.bpm_listeners.lock();
            listeners.retain(|w| w.strong_count() > 0);
            listeners.iter().filter_map(|w| w.upgrade()).collect()
        };
        let mut first_error = None;
        for bpm in upgraded {
            if let Err(err) = bpm.finalize_free_pages(txn_id) {
                if first_error.is_none() {
                    first_error = Some(err);
                }
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    fn base_file_name(base_path: &Path) -> Result<&str> {
        base_path
            .file_name()
            .and_then(|s| s.to_str())
            .ok_or_else(|| Error::WalCorrupted("Invalid WAL file path".to_string()))
    }

    fn segment_path(base_path: &Path, segment_id: u64) -> PathBuf {
        if segment_id == 0 {
            base_path.to_path_buf()
        } else {
            let name = base_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("wal");
            base_path.with_file_name(format!("{}.{:08}", name, segment_id))
        }
    }

    fn ckpt_path(base_path: &Path) -> PathBuf {
        let name = base_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("wal");
        base_path.with_file_name(format!("{}.ckpt", name))
    }

    fn ckpt_tmp_path(base_path: &Path) -> PathBuf {
        let name = base_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("wal");
        base_path.with_file_name(format!("{}.ckpt.tmp", name))
    }

    fn discover_segments_on_disk(&self) -> Result<Vec<(u64, PathBuf)>> {
        let base_name = Self::base_file_name(&self.path)?;
        let parent_dir = match self.path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        if !parent_dir.exists() {
            return Ok(Vec::new());
        }

        let prefix = format!("{}.", base_name);
        let mut found = Vec::new();
        for entry_res in std::fs::read_dir(parent_dir)? {
            let entry = entry_res?;
            let fname_os = entry.file_name();
            let Some(fname) = fname_os.to_str() else {
                continue;
            };
            if fname == base_name {
                found.push((0u64, entry.path()));
            } else if let Some(suffix) = fname.strip_prefix(&prefix) {
                if suffix == "ckpt" || suffix == "ckpt.tmp" {
                    continue;
                }
                if suffix.len() >= 8 && suffix.bytes().all(|b| b.is_ascii_digit()) {
                    let seg_id = suffix.parse::<u64>().map_err(|_| {
                        Error::WalCorrupted(format!("Invalid WAL segment suffix: {}", suffix))
                    })?;
                    if seg_id == 0 {
                        return Err(Error::WalCorrupted(
                            "Duplicate segment 0 suffix file detected".to_string(),
                        ));
                    }
                    found.push((seg_id, entry.path()));
                }
            }
        }
        found.sort_by_key(|(id, _)| *id);
        Ok(found)
    }

    fn load_checkpoint_metadata_from_disk(&self) -> Result<Option<CheckpointMetadata>> {
        let tmp_path = Self::ckpt_tmp_path(&self.path);
        if tmp_path.exists() {
            let _ = std::fs::remove_file(&tmp_path);
        }
        let ckpt_path = Self::ckpt_path(&self.path);
        if !ckpt_path.exists() {
            return Ok(None);
        }
        let bytes = std::fs::read(&ckpt_path)?;
        let meta = CheckpointMetadata::deserialize(&bytes)?;
        Ok(Some(meta))
    }

    fn write_checkpoint_metadata_to_disk(&self, meta: &CheckpointMetadata) -> Result<()> {
        let tmp_path = Self::ckpt_tmp_path(&self.path);
        let ckpt_path = Self::ckpt_path(&self.path);
        let bytes = meta.serialize();
        {
            let mut tmp_opts = OpenOptions::new();
            tmp_opts.read(true).write(true).create(true).truncate(true);
            {
                use std::os::unix::fs::OpenOptionsExt;
                tmp_opts.mode(0o600);
            }
            let mut tmp_file = tmp_opts.open(&tmp_path)?;
            tmp_file.write_all(&bytes)?;
            tmp_file.flush()?;
            tmp_file.sync_all()?;
        }
        std::fs::rename(&tmp_path, &ckpt_path)?;
        sync_parent_dir(&ckpt_path)?;
        Ok(())
    }

    fn tail_is_zero(file: &mut std::fs::File, from: u64, file_len: u64) -> Result<bool> {
        use std::io::{Read, Seek, SeekFrom};
        file.seek(SeekFrom::Start(from.min(file_len)))?;
        let mut buf = vec![0u8; 64 * 1024];
        let mut left = file_len.saturating_sub(from);
        while left > 0 {
            let n = (left as usize).min(buf.len());
            file.read_exact(&mut buf[..n])?;
            if buf[..n].iter().any(|&x| x != 0) {
                return Ok(false);
            }
            left -= n as u64;
        }
        Ok(true)
    }

    pub fn truncate_torn_tail(&self) -> Result<Vec<LogRecord>> {
        let mut inner = self.inner.lock();
        let ckpt_meta = self.load_checkpoint_metadata_from_disk()?;
        let mut discovered = self.discover_segments_on_disk()?;

        if let Some(ref meta) = ckpt_meta {
            let mut removed_obsolete = false;
            let mut retained = Vec::with_capacity(discovered.len());
            for (seg_id, seg_path) in discovered {
                if seg_id < meta.min_retained_segment_id {
                    let _ = std::fs::remove_file(&seg_path);
                    removed_obsolete = true;
                } else {
                    retained.push((seg_id, seg_path));
                }
            }
            if removed_obsolete {
                sync_parent_dir(&self.path)?;
            }
            discovered = retained;
        }

        if discovered.is_empty() {
            if let Some(ref meta) = ckpt_meta {
                return Err(Error::WalCorrupted(format!(
                    "Missing required WAL segment {} referenced by checkpoint",
                    meta.min_retained_segment_id
                )));
            }
            let seg0_path = Self::segment_path(&self.path, 0);
            let _file = wal_open_opts()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&seg0_path)?;
            set_nocow(&_file);
            sync_parent_dir(&seg0_path)?;
            if inner.pending.is_empty() {
                inner.segments = vec![WalSegmentMeta {
                    segment_id: 0,
                    path: seg0_path,
                    first_lsn: None,
                    last_lsn: None,
                    flushed_bytes: 0,
                    written_bytes: 0,
                    planned_bytes: 0,
                }];
                inner.next_lsn = 1;
                inner.flushed_lsn = 0;
                inner.written_lsn = 0;
                inner.checkpoint_meta = None;
                self.ckpt_full_image_threshold
                    .store(0, std::sync::atomic::Ordering::Relaxed);
                inner.txn_trackers.clear();
                inner.max_user_txn_id = 0;
                inner.max_sys_txn_id = 0;
            }
            return Ok(Vec::new());
        }

        let expected_start_seg = ckpt_meta
            .as_ref()
            .map(|m| m.min_retained_segment_id)
            .unwrap_or(0);
        if discovered[0].0 != expected_start_seg {
            return Err(Error::WalCorrupted(format!(
                "Missing required WAL segment {} (first found is {})",
                expected_start_seg, discovered[0].0
            )));
        }
        for pair in discovered.windows(2) {
            let expected_next = pair[0]
                .0
                .checked_add(1)
                .ok_or_else(|| Error::WalCorrupted("Segment ID overflow".to_string()))?;
            if pair[1].0 != expected_next {
                return Err(Error::WalCorrupted(format!(
                    "Missing required WAL segment {} between {} and {}",
                    expected_next, pair[0].0, pair[1].0
                )));
            }
        }
        if let Some(ref meta) = ckpt_meta {
            let max_seg_id = discovered.last().unwrap().0;
            if max_seg_id < meta.checkpoint_segment_id {
                return Err(Error::WalCorrupted(format!(
                    "Missing checkpoint WAL segment {} (max found is {})",
                    meta.checkpoint_segment_id, max_seg_id
                )));
            }
        }

        let mut records = Vec::new();
        let mut scanned_segments = Vec::with_capacity(discovered.len());
        let mut expected_next_lsn: Option<Lsn> = None;
        let num_discovered = discovered.len();

        for (idx, (seg_id, seg_path)) in discovered.into_iter().enumerate() {
            let is_last_segment = idx + 1 == num_discovered;
            let mut file = OpenOptions::new().read(true).write(true).open(&seg_path)?;
            let file_len = file.metadata()?.len();
            if !is_last_segment && file_len == 0 {
                return Err(Error::WalCorrupted(format!(
                    "Empty non-final WAL segment {}",
                    seg_id
                )));
            }
            file.seek(SeekFrom::Start(0))?;
            let mut offset = 0u64;
            let mut seg_first_lsn = None;
            let mut seg_last_lsn = None;

            while offset < file_len {
                let remaining = file_len - offset;
                if remaining < 4 {
                    if is_last_segment {
                        file.set_len(offset)?;
                        file.sync_all()?;
                        break;
                    }
                    return Err(Error::WalCorrupted(format!(
                        "Truncated record length in non-final WAL segment {}",
                        seg_id
                    )));
                }

                let mut size_buf = [0u8; 4];
                file.read_exact(&mut size_buf)?;
                let total_size = u32::from_le_bytes(size_buf) as usize;
                if !(43..=131_121).contains(&total_size) {
                    if is_last_segment {
                        file.set_len(offset)?;
                        file.sync_all()?;
                        break;
                    }
                    return Err(Error::WalCorrupted(format!(
                        "Record length less than minimum header or exceeds bounds in non-final WAL segment {}",
                        seg_id
                    )));
                }

                if (total_size as u64) > remaining {
                    if !is_last_segment {
                        return Err(Error::WalCorrupted(format!(
                            "Truncated record body in non-final WAL segment {}",
                            seg_id
                        )));
                    }
                    if remaining >= 47 {
                        let mut hdr = [0u8; 43];
                        file.read_exact(&mut hdr)?;
                        let rec_type = LogRecordType::from_u8(hdr[24])?;
                        let (hdr_len, redo_len, undo_len) = if rec_type == LogRecordType::Clr {
                            (
                                47,
                                u16::from_le_bytes(hdr[39..41].try_into().unwrap()) as usize,
                                u16::from_le_bytes(hdr[41..43].try_into().unwrap()) as usize,
                            )
                        } else {
                            (
                                39,
                                u16::from_le_bytes(hdr[31..33].try_into().unwrap()) as usize,
                                u16::from_le_bytes(hdr[33..35].try_into().unwrap()) as usize,
                            )
                        };
                        if hdr_len + redo_len + undo_len + 4 != total_size {
                            return Err(Error::WalCorrupted(
                                "Invalid payload bounds in WAL header".to_string(),
                            ));
                        }
                    }
                    file.set_len(offset)?;
                    file.sync_all()?;
                    break;
                }

                let mut record_buf = vec![0u8; total_size];
                record_buf[0..4].copy_from_slice(&size_buf);
                file.read_exact(&mut record_buf[4..])?;

                let record = match LogRecord::deserialize(&record_buf) {
                    Ok(r) => r,
                    Err(e) => {
                        // Torn tail: record is complete by length but its data never reached
                        // disk (power loss). Only the last segment, and only if nothing but
                        // zeros follows. Anything else is real corruption and stays an error.
                        let torn = is_last_segment
                            && matches!(e, Error::WalCorrupted(_))
                            && Self::tail_is_zero(&mut file, offset + total_size as u64, file_len)?;
                        if torn {
                            file.set_len(offset)?;
                            file.sync_all()?;
                            break;
                        }
                        return Err(e);
                    }
                };
                if let Some(exp_lsn) = expected_next_lsn {
                    if record.lsn != exp_lsn {
                        return Err(Error::WalCorrupted(format!(
                            "WAL LSN discontinuity: expected {}, got {}",
                            exp_lsn, record.lsn
                        )));
                    }
                } else if let Some(ref meta) = ckpt_meta {
                    if record.lsn == INVALID_LSN || record.lsn > meta.min_recovery_lsn {
                        return Err(Error::WalCorrupted(format!(
                            "WAL starts at LSN {} which exceeds checkpoint min_recovery_lsn {}",
                            record.lsn, meta.min_recovery_lsn
                        )));
                    }
                } else if record.lsn != 1 {
                    return Err(Error::WalCorrupted(format!(
                        "Initial WAL segment 0 must start at LSN 1, found {}",
                        record.lsn
                    )));
                }

                expected_next_lsn = Some(
                    record
                        .lsn
                        .checked_add(1)
                        .ok_or_else(|| Error::WalCorrupted("LSN overflow".to_string()))?,
                );
                if seg_first_lsn.is_none() {
                    seg_first_lsn = Some(record.lsn);
                }
                seg_last_lsn = Some(record.lsn);
                records.push(record);
                offset = offset
                    .checked_add(total_size as u64)
                    .ok_or_else(|| Error::WalCorrupted("Segment offset overflow".to_string()))?;
            }

            if !is_last_segment && seg_first_lsn.is_none() {
                return Err(Error::WalCorrupted(format!(
                    "Non-final WAL segment {} has no records",
                    seg_id
                )));
            }

            scanned_segments.push(WalSegmentMeta {
                segment_id: seg_id,
                path: seg_path,
                first_lsn: seg_first_lsn,
                last_lsn: seg_last_lsn,
                flushed_bytes: offset,
                written_bytes: offset,
                planned_bytes: offset,
            });
        }

        if let Some(ref meta) = ckpt_meta {
            let has_ckpt = records.iter().any(|r| {
                r.lsn == meta.checkpoint_lsn && r.record_type == LogRecordType::Checkpoint
            });
            if !has_ckpt {
                return Err(Error::WalCorrupted(format!(
                    "Checkpoint record at LSN {} missing from WAL segments",
                    meta.checkpoint_lsn
                )));
            }
        }

        if inner.pending.is_empty() {
            let max_lsn = records
                .last()
                .map(|r| r.lsn)
                .or_else(|| ckpt_meta.as_ref().map(|m| m.checkpoint_lsn))
                .unwrap_or(0);
            inner.next_lsn = max_lsn
                .checked_add(1)
                .ok_or_else(|| Error::WalCorrupted("LSN overflow".to_string()))?;
            inner.flushed_lsn = max_lsn;
            inner.written_lsn = inner.written_lsn.max(max_lsn);
            inner.segments = scanned_segments;
            inner.checkpoint_meta = ckpt_meta;
            self.ckpt_full_image_threshold.store(
                ckpt_meta.as_ref().map(|m| m.checkpoint_lsn).unwrap_or(0),
                std::sync::atomic::Ordering::Relaxed,
            );
            inner.txn_trackers.clear();
            inner.max_user_txn_id = ckpt_meta.as_ref().map(|m| m.max_user_txn_id).unwrap_or(0);
            inner.max_sys_txn_id = ckpt_meta.as_ref().map(|m| m.max_sys_txn_id).unwrap_or(0);
            for r in &records {
                inner.track_record(r);
            }
        }

        Ok(records)
    }

    pub fn next_lsn(&self) -> Lsn {
        self.inner.lock().next_lsn
    }

    pub fn flushed_lsn(&self) -> Lsn {
        self.inner.lock().flushed_lsn
    }

    pub fn written_lsn(&self) -> Lsn {
        self.inner.lock().written_lsn
    }

    pub fn max_segment_bytes(&self) -> u64 {
        self.inner.lock().max_segment_bytes
    }

    pub fn set_max_segment_bytes(&self, max_segment_bytes: u64) -> Result<()> {
        if max_segment_bytes < MIN_WAL_SEGMENT_BYTES {
            return Err(Error::WalCorrupted(format!(
                "WAL max_segment_bytes {} is smaller than minimum {}",
                max_segment_bytes, MIN_WAL_SEGMENT_BYTES
            )));
        }
        self.inner.lock().max_segment_bytes = max_segment_bytes;
        Ok(())
    }

    pub fn active_segment_id(&self) -> u64 {
        self.inner
            .lock()
            .segments
            .last()
            .map(|s| s.segment_id)
            .unwrap_or(0)
    }

    pub fn segment_ids(&self) -> Vec<u64> {
        self.inner
            .lock()
            .segments
            .iter()
            .map(|s| s.segment_id)
            .collect()
    }

    /// Flush ka intezaar karte (buffered) WAL bytes. Bulk statements isse memory pressure dekhte hain.
    pub fn pending_bytes_len(&self) -> usize {
        self.inner.lock().pending_bytes.len()
    }

    pub fn segment_count(&self) -> usize {
        self.inner.lock().segments.len()
    }

    pub fn segment_path_for_id(&self, segment_id: u64) -> PathBuf {
        Self::segment_path(&self.path, segment_id)
    }

    pub fn checkpoint_meta_path(&self) -> PathBuf {
        Self::ckpt_path(&self.path)
    }

    pub fn checkpoint_metadata(&self) -> Option<CheckpointMetadata> {
        self.inner.lock().checkpoint_meta
    }

    pub fn max_user_txn_id(&self) -> TxnId {
        self.inner.lock().max_user_txn_id
    }

    pub fn max_sys_txn_id(&self) -> TxnId {
        self.inner.lock().max_sys_txn_id
    }

    pub fn rotate_segment(&self) -> Result<u64> {
        self.flush_all()?;
        let mut inner = self.inner.lock();
        let Some(last_seg) = inner.segments.last() else {
            return Err(Error::WalCorrupted("WAL has no active segment".to_string()));
        };
        if last_seg.planned_bytes == 0 {
            return Ok(last_seg.segment_id);
        }
        let next_seg_id = last_seg
            .segment_id
            .checked_add(1)
            .ok_or_else(|| Error::WalCorrupted("Segment ID overflow".to_string()))?;
        let next_path = Self::segment_path(&self.path, next_seg_id);
        let file = wal_open_opts()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&next_path)?;
        set_nocow(&file);
        file.sync_all()?;
        sync_parent_dir(&next_path)?;
        inner.segments.push(WalSegmentMeta {
            segment_id: next_seg_id,
            path: next_path,
            first_lsn: None,
            last_lsn: None,
            flushed_bytes: 0,
            written_bytes: 0,
            planned_bytes: 0,
        });
        GLOBAL_METRICS.record_wal_rotation();
        Ok(next_seg_id)
    }

    pub fn append_records_batch(&self, records: &mut [LogRecord]) -> Result<Lsn> {
        if records.is_empty() {
            return Ok(INVALID_LSN);
        }
        if records.len() == 1 {
            return self.append_record_ref(&mut records[0]);
        }
        let profiling = mitrdb_observe::profiling_enabled();
        let append_started = profiling.then(std::time::Instant::now);
        #[cfg(feature = "fault-injection")]
        self.inject_append_fail()?;
        let total_batch_bytes: usize = records.iter().map(|r| r.serialized_size()).sum();
        let mut inner = self.inner.lock();
        inner.pending_bytes.reserve(total_batch_bytes);
        inner.pending.reserve(records.len());
        let mut last_lsn = INVALID_LSN;
        let mut last_tracked_update: Option<(TxnId, Lsn)> = None;

        for record in records.iter_mut() {
            let assigned_lsn = inner.next_lsn;
            let next_lsn = assigned_lsn
                .checked_add(1)
                .ok_or_else(|| Error::WalCorrupted("LSN overflow".to_string()))?;
            if record.prev_lsn == INVALID_LSN {
                if last_lsn != INVALID_LSN {
                    record.prev_lsn = last_lsn;
                } else if record.txn_id != 0 && record.record_type != LogRecordType::Begin {
                    // Single-range batch: caller ne INVALID diya, txn ka last_lsn tracker se lo.
                    // Extra I/O nahi, sirf hashmap lookup, sirf INVALID case me.
                    if let Some(e) = inner.txn_trackers.get(&record.txn_id) {
                        if e.last_lsn != INVALID_LSN {
                            record.prev_lsn = e.last_lsn;
                        }
                    }
                }
            }
            record.lsn = assigned_lsn;
            let rec_len = record.serialized_size() as u64;

            if inner.segments.is_empty() {
                let seg0_path = Self::segment_path(&self.path, 0);
                inner.segments.push(WalSegmentMeta {
                    segment_id: 0,
                    path: seg0_path,
                    first_lsn: None,
                    last_lsn: None,
                    flushed_bytes: 0,
                    written_bytes: 0,
                    planned_bytes: 0,
                });
            }

            let max_seg_bytes = inner.max_segment_bytes;
            let should_rotate = {
                let active = inner.segments.last().unwrap();
                let projected = active.planned_bytes.checked_add(rec_len).ok_or_else(|| {
                    Error::WalCorrupted("Segment byte count overflow".to_string())
                })?;
                active.planned_bytes > 0 && projected > max_seg_bytes
            };

            if should_rotate {
                let prev_id = inner.segments.last().unwrap().segment_id;
                let next_seg_id = prev_id
                    .checked_add(1)
                    .ok_or_else(|| Error::WalCorrupted("Segment ID overflow".to_string()))?;
                let next_path = Self::segment_path(&self.path, next_seg_id);
                inner.segments.push(WalSegmentMeta {
                    segment_id: next_seg_id,
                    path: next_path,
                    first_lsn: None,
                    last_lsn: None,
                    flushed_bytes: 0,
                    written_bytes: 0,
                    planned_bytes: 0,
                });
                GLOBAL_METRICS.record_wal_rotation();
            }

            let seg_id = {
                let active = inner.segments.last_mut().unwrap();
                active.planned_bytes =
                    active.planned_bytes.checked_add(rec_len).ok_or_else(|| {
                        Error::WalCorrupted("Segment byte count overflow".to_string())
                    })?;
                if active.first_lsn.is_none() {
                    active.first_lsn = Some(assigned_lsn);
                }
                active.last_lsn = Some(assigned_lsn);
                active.segment_id
            };

            let start = inner.pending_base + inner.pending_bytes.len() as u64;
            record.serialize_append(&mut inner.pending_bytes);
            if record.txn_id != 0
                && matches!(
                    record.record_type,
                    LogRecordType::Begin
                        | LogRecordType::Update
                        | LogRecordType::Clr
                        | LogRecordType::UpdateLogical
                )
            {
                if let Some((prev_tid, _)) = last_tracked_update
                    && prev_tid == record.txn_id
                {
                    last_tracked_update = Some((record.txn_id, assigned_lsn));
                } else {
                    if let Some((prev_tid, prev_lsn_val)) = last_tracked_update.take()
                        && let Some(e) = inner.txn_trackers.get_mut(&prev_tid)
                    {
                        e.last_lsn = prev_lsn_val;
                    }
                    inner.track_record(record);
                    last_tracked_update = Some((record.txn_id, assigned_lsn));
                }
            } else {
                if let Some((prev_tid, prev_lsn_val)) = last_tracked_update.take()
                    && let Some(e) = inner.txn_trackers.get_mut(&prev_tid)
                {
                    e.last_lsn = prev_lsn_val;
                }
                inner.track_record(record);
            }
            let is_commit_or_abort = matches!(
                record.record_type,
                LogRecordType::Commit | LogRecordType::Abort
            );
            if is_commit_or_abort {
                let now = std::time::Instant::now();
                inner.recent_commit_burst = inner
                    .last_commit_at
                    .is_some_and(|prev| now.duration_since(prev) <= GROUP_COMMIT_BURST_HORIZON);
                inner.last_commit_at = Some(now);
                inner.pending_commits += 1;
            }
            inner.next_lsn = next_lsn;
            inner.pending.push(PendingRecord {
                lsn: assigned_lsn,
                segment_id: seg_id,
                start,
                len: rec_len as u32,
                is_commit_or_abort,
            });
            GLOBAL_METRICS.record_wal_append();
            last_lsn = assigned_lsn;
        }
        if let Some((prev_tid, prev_lsn_val)) = last_tracked_update
            && let Some(e) = inner.txn_trackers.get_mut(&prev_tid)
        {
            e.last_lsn = prev_lsn_val;
        }
        let max_batch = self
            .group_commit_max_batch
            .load(std::sync::atomic::Ordering::Relaxed);
        if inner.flush_in_progress && inner.pending_commits >= max_batch {
            self.linger_cv.notify_one();
        }

        if let Some(started) = append_started {
            mitrdb_observe::record_profile_duration(
                mitrdb_observe::ProfilePhase::WalAppend,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }
        Ok(last_lsn)
    }

    pub fn append_record(&self, mut record: LogRecord) -> Result<Lsn> {
        self.append_record_ref(&mut record)
    }

    pub fn append_record_ref(&self, record: &mut LogRecord) -> Result<Lsn> {
        let profiling = mitrdb_observe::profiling_enabled();
        let append_started = profiling.then(std::time::Instant::now);
        #[cfg(feature = "fault-injection")]
        self.inject_append_fail()?;
        let rec_len = record.serialized_size() as u64;
        thread_local! {
            static WAL_SCRATCH: std::cell::RefCell<Vec<u8>> = std::cell::RefCell::new(Vec::with_capacity(512));
        }
        WAL_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            scratch.clear();
            record.serialize_append_without_crc(&mut scratch);
        });

        let mut inner = self.inner.lock();
        if record.prev_lsn == INVALID_LSN
            && record.txn_id != 0
            && record.record_type != LogRecordType::Begin
        {
            if let Some(e) = inner.txn_trackers.get(&record.txn_id) {
                if e.last_lsn != INVALID_LSN {
                    record.prev_lsn = e.last_lsn;
                }
            }
        }
        let assigned_lsn = inner.next_lsn;
        let next_lsn = assigned_lsn
            .checked_add(1)
            .ok_or_else(|| Error::WalCorrupted("LSN overflow".to_string()))?;
        record.lsn = assigned_lsn;

        if inner.segments.is_empty() {
            let seg0_path = Self::segment_path(&self.path, 0);
            inner.segments.push(WalSegmentMeta {
                segment_id: 0,
                path: seg0_path,
                first_lsn: None,
                last_lsn: None,
                flushed_bytes: 0,
                written_bytes: 0,
                planned_bytes: 0,
            });
        }

        let max_seg_bytes = inner.max_segment_bytes;
        let should_rotate = {
            let active = inner.segments.last().unwrap();
            let projected = active
                .planned_bytes
                .checked_add(rec_len)
                .ok_or_else(|| Error::WalCorrupted("Segment byte count overflow".to_string()))?;
            active.planned_bytes > 0 && projected > max_seg_bytes
        };

        if should_rotate {
            let prev_id = inner.segments.last().unwrap().segment_id;
            let next_seg_id = prev_id
                .checked_add(1)
                .ok_or_else(|| Error::WalCorrupted("Segment ID overflow".to_string()))?;
            let next_path = Self::segment_path(&self.path, next_seg_id);
            inner.segments.push(WalSegmentMeta {
                segment_id: next_seg_id,
                path: next_path,
                first_lsn: None,
                last_lsn: None,
                flushed_bytes: 0,
                written_bytes: 0,
                planned_bytes: 0,
            });
            GLOBAL_METRICS.record_wal_rotation();
        }

        let seg_id = {
            let active = inner.segments.last_mut().unwrap();
            active.planned_bytes = active
                .planned_bytes
                .checked_add(rec_len)
                .ok_or_else(|| Error::WalCorrupted("Segment byte count overflow".to_string()))?;
            if active.first_lsn.is_none() {
                active.first_lsn = Some(assigned_lsn);
            }
            active.last_lsn = Some(assigned_lsn);
            active.segment_id
        };

        // Patch assigned LSN + CRC into pre-serialized thread-local buffer and copy into arena.
        let start = inner.pending_base + inner.pending_bytes.len() as u64;
        WAL_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            let total_len = scratch.len();
            scratch[4..12].copy_from_slice(&assigned_lsn.to_le_bytes());
            // prev_lsn fill lock ke baad hua, serialize pehle hua tha — isliye scratch me bhi patch karo.
            // Layout: LSN 4..12, prev_lsn 12..20 (Clr + normal dono me same).
            scratch[12..20].copy_from_slice(&record.prev_lsn.to_le_bytes());
            let crc = crc32c::checksum(&scratch[..total_len - 4]);
            scratch[total_len - 4..total_len].copy_from_slice(&crc.to_le_bytes());
            inner.pending_bytes.extend_from_slice(&scratch);
        });

        inner.track_record(record);
        let is_commit_or_abort = matches!(
            record.record_type,
            LogRecordType::Commit | LogRecordType::Abort
        );
        if is_commit_or_abort {
            let now = std::time::Instant::now();
            inner.recent_commit_burst = inner
                .last_commit_at
                .is_some_and(|prev| now.duration_since(prev) <= GROUP_COMMIT_BURST_HORIZON);
            inner.last_commit_at = Some(now);
            inner.pending_commits += 1;
        }
        inner.next_lsn = next_lsn;
        inner.pending.push(PendingRecord {
            lsn: assigned_lsn,
            segment_id: seg_id,
            start,
            len: rec_len as u32,
            is_commit_or_abort,
        });
        let max_batch = self
            .group_commit_max_batch
            .load(std::sync::atomic::Ordering::Relaxed);
        if inner.flush_in_progress && inner.pending_commits >= max_batch {
            self.linger_cv.notify_one();
        }
        GLOBAL_METRICS.record_wal_append();
        if let Some(started) = append_started {
            mitrdb_observe::record_profile_duration(
                mitrdb_observe::ProfilePhase::WalAppend,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }
        Ok(assigned_lsn)
    }

    pub fn commit(&self, txn_id: TxnId, prev_lsn: Lsn) -> Result<Lsn> {
        let lsn = self.append_record(LogRecord::new_commit(0, txn_id, prev_lsn))?;
        self.flush_up_to(lsn)?;
        self.notify_txn_finalized(txn_id)?;
        Ok(lsn)
    }

    pub fn abort(&self, txn_id: TxnId, prev_lsn: Lsn) -> Result<Lsn> {
        let lsn = self.append_record(LogRecord::new_abort(0, txn_id, prev_lsn))?;
        self.flush_up_to(lsn)?;
        self.notify_txn_finalized(txn_id)?;
        Ok(lsn)
    }

    pub fn flush_up_to_written(&self, target_lsn: Lsn) -> Result<()> {
        let flush_started = std::time::Instant::now();
        let mut inner = self.inner.lock();
        loop {
            if target_lsn == 0 || target_lsn <= inner.written_lsn {
                GLOBAL_METRICS.record_wal_flush_total_ns(
                    flush_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
                return Ok(());
            }
            if target_lsn >= inner.next_lsn {
                GLOBAL_METRICS.record_wal_flush_total_ns(
                    flush_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
                return Err(Error::WalCorrupted(format!(
                    "Cannot flush WAL up to unwritten LSN {} (next_lsn is {})",
                    target_lsn, inner.next_lsn
                )));
            }
            if inner.flush_in_progress {
                self.flush_cv.wait(&mut inner);
                continue;
            }
            inner.flush_in_progress = true;
            let latest_appended_lsn = inner.next_lsn.saturating_sub(1);
            let flush_target = target_lsn.max(latest_appended_lsn);
            let mut batch = Self::collect_flush_batch(&mut inner, flush_target);
            drop(inner);
            let io_result = self.perform_write_io(&batch);
            inner = self.inner.lock();
            match io_result {
                Ok(()) => {
                    for (seg_id, nbytes) in batch.bytes_by_seg {
                        if let Some(seg) =
                            inner.segments.iter_mut().find(|s| s.segment_id == seg_id)
                        {
                            seg.written_bytes = seg.written_bytes.saturating_add(nbytes);
                        }
                    }
                    if let Some(last) = batch.drained_records.last() {
                        inner.written_lsn = inner.written_lsn.max(last.lsn);
                    }
                    GLOBAL_METRICS.record_wal_flush();
                    batch.arena.clear();
                    if batch.arena.capacity() > ARENA_SHRINK_MIN_CAPACITY {
                        batch.arena.shrink_to(PENDING_ARENA_INITIAL_CAPACITY);
                    }
                    inner.standby_arena = batch.arena;
                    inner.flush_in_progress = false;
                    self.flush_cv.notify_all();
                }
                Err(e) => {
                    let drained_bytes: u64 =
                        batch.drained_records.iter().map(|p| p.len as u64).sum();
                    let restored_commits: usize = batch
                        .drained_records
                        .iter()
                        .filter(|p| p.is_commit_or_abort)
                        .count();
                    inner.pending_base = inner.pending_base.saturating_sub(drained_bytes);
                    inner.pending_commits += restored_commits;
                    let current_records = std::mem::take(&mut inner.pending);
                    inner.pending = batch.drained_records;
                    inner.pending.extend(current_records);
                    let current_bytes = std::mem::take(&mut inner.pending_bytes);
                    batch.arena.extend_from_slice(&current_bytes);
                    inner.pending_bytes = batch.arena;
                    inner.flush_in_progress = false;
                    self.flush_cv.notify_all();
                    GLOBAL_METRICS.record_wal_flush_total_ns(
                        flush_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    );
                    return Err(e);
                }
            }
        }
    }

    pub fn sync_written(&self) -> Result<()> {
        let (target_lsn, targets) = {
            let inner = self.inner.lock();
            let mut v = Vec::new();
            for seg in &inner.segments {
                if seg.written_bytes > seg.flushed_bytes {
                    v.push((seg.segment_id, seg.path.clone(), seg.written_bytes));
                }
            }
            (inner.written_lsn, v)
        };
        if targets.is_empty() {
            return Ok(());
        }
        for (_seg_id, path, _target_bytes) in &targets {
            let file = wal_open_opts()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)?;
            let sync_started = std::time::Instant::now();
            file.sync_data()?;
            GLOBAL_METRICS
                .record_wal_sync_ns(sync_started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
        }
        let mut inner = self.inner.lock();
        for (seg_id, _path, target_bytes) in targets {
            if let Some(seg) = inner.segments.iter_mut().find(|s| s.segment_id == seg_id) {
                if seg.written_bytes >= target_bytes {
                    seg.flushed_bytes = seg.flushed_bytes.max(target_bytes);
                }
            }
        }
        inner.flushed_lsn = inner.flushed_lsn.max(target_lsn);
        GLOBAL_METRICS.record_wal_flush();
        Ok(())
    }

    pub fn spawn_background_sync(self: &std::sync::Arc<Self>) {
        let weak = std::sync::Arc::downgrade(self);
        std::thread::spawn(move || {
            loop {
                std::thread::sleep(std::time::Duration::from_millis(10));
                let Some(mgr) = weak.upgrade() else {
                    break;
                };
                if mgr.written_lsn() > mgr.flushed_lsn() {
                    let _ = mgr.sync_written();
                }
            }
        });
    }

    pub fn flush_up_to(&self, target_lsn: Lsn) -> Result<()> {
        let profiling = mitrdb_observe::profiling_enabled();
        let started = profiling.then(std::time::Instant::now);
        let result = self.flush_up_to_inner(target_lsn);
        if let Some(started) = started {
            mitrdb_observe::record_profile_duration(
                mitrdb_observe::ProfilePhase::WalFlush,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }
        result
    }

    fn flush_up_to_inner(&self, target_lsn: Lsn) -> Result<()> {
        let flush_started = std::time::Instant::now();
        let lock_wait_started = std::time::Instant::now();
        let mut inner = self.inner.lock();
        GLOBAL_METRICS.record_wal_flush_lock_wait_ns(
            lock_wait_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
        );

        // Group commit protocol:
        // 1. Wait until our target LSN is durable, or become the flush leader.
        // 2. The leader batches every pending record appended so far (not only
        //    its own target), performs write+fsync *outside* the mutex, then
        //    publishes the new flushed_lsn and wakes waiters.
        // 3. Concurrent appends continue under the mutex while the leader syncs.
        // A commit still returns only after its own target LSN is durable.
        //
        // Any other path that does WAL file I/O under the mutex (flush_all,
        // checkpoint, backup) must call `lock_quiesced()` so it never overlaps
        // with a leader's outside-the-lock I/O.
        //
        // On leader I/O failure the leader returns the error; waiters re-evaluate
        // (their LSN may still be pending) and a new leader will retry. The error
        // is not sticky across independent flush attempts.
        loop {
            if target_lsn == 0 || target_lsn <= inner.flushed_lsn {
                GLOBAL_METRICS.record_wal_flush_total_ns(
                    flush_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
                return Ok(());
            }
            if target_lsn <= inner.written_lsn {
                drop(inner);
                let sync_res = self.sync_written();
                inner = self.inner.lock();
                if let Err(e) = sync_res {
                    GLOBAL_METRICS.record_wal_flush_total_ns(
                        flush_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    );
                    return Err(e);
                }
                continue;
            }
            if target_lsn >= inner.next_lsn {
                GLOBAL_METRICS.record_wal_flush_total_ns(
                    flush_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
                return Err(Error::WalCorrupted(format!(
                    "Cannot flush WAL up to unwritten LSN {} (next_lsn is {})",
                    target_lsn, inner.next_lsn
                )));
            }
            if inner.flush_in_progress {
                self.flush_cv.wait(&mut inner);
                continue;
            }

            // Become the group-commit leader.
            inner.flush_in_progress = true;

            // Adaptive linger: when concurrent/burst commits are active, wait up to
            // `linger_window` (or until `max_batch` commits accumulate) so multiple
            // transactions share a single fsync without penalizing idle single-writer latency.
            let (linger_window, max_batch) = self.group_commit_linger();
            if !linger_window.is_zero()
                && max_batch > 1
                && inner.quiesce_waiters == 0
                && inner.pending_commits < max_batch
                && (inner.pending_commits > 1 || inner.recent_commit_burst)
            {
                let deadline = std::time::Instant::now() + linger_window;
                while inner.pending_commits < max_batch && inner.quiesce_waiters == 0 {
                    let rem = deadline.saturating_duration_since(std::time::Instant::now());
                    if rem.is_zero() {
                        break;
                    }
                    self.linger_cv.wait_for(&mut inner, rem);
                }
            }

            let latest_appended_lsn = inner.next_lsn.saturating_sub(1);
            let flush_target = target_lsn.max(latest_appended_lsn);

            let mut batch = Self::collect_flush_batch(&mut inner, flush_target);
            drop(inner);

            let io_result = self.perform_flush_io(&batch);

            inner = self.inner.lock();
            match io_result {
                Ok(()) => {
                    for (seg_id, nbytes) in batch.bytes_by_seg {
                        if let Some(seg) =
                            inner.segments.iter_mut().find(|s| s.segment_id == seg_id)
                        {
                            seg.flushed_bytes = seg.flushed_bytes.saturating_add(nbytes);
                            seg.written_bytes = seg.written_bytes.saturating_add(nbytes);
                        }
                    }
                    if let Some(last) = batch.drained_records.last() {
                        inner.flushed_lsn = inner.flushed_lsn.max(last.lsn);
                        inner.written_lsn = inner.written_lsn.max(last.lsn);
                    }
                    GLOBAL_METRICS.record_wal_flush();

                    batch.arena.clear();
                    if batch.arena.capacity() > ARENA_SHRINK_MIN_CAPACITY {
                        batch.arena.shrink_to(PENDING_ARENA_INITIAL_CAPACITY);
                    }
                    inner.standby_arena = batch.arena;

                    inner.flush_in_progress = false;
                    self.flush_cv.notify_all();
                }
                Err(e) => {
                    let drained_bytes: u64 =
                        batch.drained_records.iter().map(|p| p.len as u64).sum();
                    let restored_commits: usize = batch
                        .drained_records
                        .iter()
                        .filter(|p| p.is_commit_or_abort)
                        .count();
                    inner.pending_base = inner.pending_base.saturating_sub(drained_bytes);
                    inner.pending_commits += restored_commits;

                    let current_records = std::mem::take(&mut inner.pending);
                    inner.pending = batch.drained_records;
                    inner.pending.extend(current_records);

                    let current_bytes = std::mem::take(&mut inner.pending_bytes);
                    batch.arena.extend_from_slice(&current_bytes);
                    inner.pending_bytes = batch.arena;

                    inner.flush_in_progress = false;
                    self.flush_cv.notify_all();
                    GLOBAL_METRICS.record_wal_flush_total_ns(
                        flush_started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                    );
                    return Err(e);
                }
            }
        }
    }

    fn collect_flush_batch(inner: &mut WalInner, target_lsn: Lsn) -> FlushBatch {
        let mut runs: Vec<(u64, u64, u64)> = Vec::new();
        let mut drained_count = 0usize;
        let mut bytes_by_seg: HashMap<u64, u64> = HashMap::new();

        for item in &inner.pending {
            if item.lsn > target_lsn {
                break;
            }
            let end = item.start + item.len as u64;
            match runs.last_mut() {
                Some(last) if last.0 == item.segment_id && last.2 == item.start => {
                    last.2 = end;
                }
                _ => runs.push((item.segment_id, item.start, end)),
            }
            *bytes_by_seg.entry(item.segment_id).or_insert(0) += item.len as u64;
            drained_count += 1;
        }

        let mut by_seg: Vec<FlushSegmentWork> = Vec::with_capacity(runs.len());
        for (segment_id, start, end) in runs {
            let seg = inner.segments.iter().find(|s| s.segment_id == segment_id);
            let (path, flushed_bytes) = match seg {
                Some(s) => (s.path.clone(), s.written_bytes),
                None => continue,
            };
            let existed = if flushed_bytes > 0 {
                true
            } else {
                path.exists()
            };
            let slice_start = (start - inner.pending_base) as usize;
            let slice_end = (end - inner.pending_base) as usize;

            by_seg.push(FlushSegmentWork {
                segment_id,
                path,
                prev_flushed_bytes: flushed_bytes,
                existed_before: existed,
                slice_start,
                slice_end,
            });
        }

        let mut batch_arena = std::mem::take(&mut inner.standby_arena);
        std::mem::swap(&mut inner.pending_bytes, &mut batch_arena);

        let drained_records: Vec<PendingRecord> = inner.pending.drain(0..drained_count).collect();
        let drained_commits: usize = drained_records
            .iter()
            .filter(|p| p.is_commit_or_abort)
            .count();
        inner.pending_commits = inner.pending_commits.saturating_sub(drained_commits);
        let total_bytes: u64 = drained_records.iter().map(|p| p.len as u64).sum();
        inner.pending_base += total_bytes;

        FlushBatch {
            segments: by_seg,
            arena: batch_arena,
            drained_records,
            bytes_by_seg,
        }
    }

    fn perform_write_io(&self, batch: &FlushBatch) -> Result<()> {
        let mut active_slot = self.active_segment_file.lock();
        for seg in &batch.segments {
            if seg.slice_start == seg.slice_end {
                continue;
            }
            let needs_reopen = match active_slot.as_ref() {
                Some((id, _)) => *id != seg.segment_id,
                None => true,
            };
            if needs_reopen {
                let file = wal_open_opts()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&seg.path)?;
                set_nocow(&file);
                if !seg.existed_before {
                    set_nocow(&file);
                    sync_parent_dir(&seg.path)?;
                }
                *active_slot = Some((seg.segment_id, file));
            }
            let file = &mut active_slot.as_mut().unwrap().1;
            let payload = &batch.arena[seg.slice_start..seg.slice_end];
            file.seek(SeekFrom::Start(seg.prev_flushed_bytes))?;
            if let Err(e) = file.write_all(payload) {
                let _ = file.set_len(seg.prev_flushed_bytes);
                *active_slot = None;
                return Err(e.into());
            }
        }
        Ok(())
    }

    fn perform_flush_io(&self, batch: &FlushBatch) -> Result<()> {
        let mut active_slot = self.active_segment_file.lock();
        for seg in &batch.segments {
            if seg.slice_start == seg.slice_end {
                continue;
            }
            let needs_reopen = match active_slot.as_ref() {
                Some((id, _)) => *id != seg.segment_id,
                None => true,
            };
            if needs_reopen {
                let file = wal_open_opts()
                    .read(true)
                    .write(true)
                    .create(true)
                    .truncate(false)
                    .open(&seg.path)?;
                set_nocow(&file);
                if !seg.existed_before {
                    set_nocow(&file);
                    sync_parent_dir(&seg.path)?;
                }
                *active_slot = Some((seg.segment_id, file));
            }
            let file = &mut active_slot.as_mut().unwrap().1;
            let payload = &batch.arena[seg.slice_start..seg.slice_end];
            let sync_started = std::time::Instant::now();
            file.seek(SeekFrom::Start(seg.prev_flushed_bytes))?;
            if let Err(e) = file.write_all(payload) {
                let _ = file.set_len(seg.prev_flushed_bytes);
                *active_slot = None;
                return Err(e.into());
            }
            if let Err(e) = file.sync_data() {
                *active_slot = None;
                return Err(e.into());
            }
            GLOBAL_METRICS
                .record_wal_sync_ns(sync_started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
        }
        Ok(())
    }

    /// Synchronous flush performed entirely under the WAL mutex.
    ///
    /// Callers MUST obtain `inner` via `lock_quiesced()`: this function writes to
    /// segment files and drains `pending`, which would race with a group-commit
    /// leader doing the same outside the lock.
    fn flush_up_to_locked(&self, inner: &mut WalInner, target_lsn: Lsn) -> Result<()> {
        debug_assert!(
            !inner.flush_in_progress,
            "flush_up_to_locked called while a group-commit leader is active"
        );
        if target_lsn == 0 || target_lsn <= inner.flushed_lsn {
            return Ok(());
        }
        if target_lsn >= inner.next_lsn {
            return Err(Error::WalCorrupted(format!(
                "Cannot flush WAL up to unwritten LSN {} (next_lsn is {})",
                target_lsn, inner.next_lsn
            )));
        }

        let mut target_segments: Vec<u64> = Vec::new();
        for item in &inner.pending {
            if item.lsn <= target_lsn {
                if target_segments.last().copied() != Some(item.segment_id) {
                    target_segments.push(item.segment_id);
                }
            } else {
                break;
            }
        }

        for seg_id in target_segments {
            let seg_idx = inner
                .segments
                .iter()
                .position(|s| s.segment_id == seg_id)
                .ok_or_else(|| {
                    Error::WalCorrupted(format!("Missing metadata for WAL segment {}", seg_id))
                })?;
            let seg_path = inner.segments[seg_idx].path.clone();
            let prev_flushed_bytes = inner.segments[seg_idx].flushed_bytes;
            let existed_before = seg_path.exists();

            let mut file = wal_open_opts()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&seg_path)?;
            set_nocow(&file);
            if !existed_before {
                sync_parent_dir(&seg_path)?;
            }

            file.seek(SeekFrom::Start(prev_flushed_bytes))?;

            // Previous segments of this flush were already drained, so this segment's
            // records are at the front of `pending` and their bytes are contiguous at
            // the front of the arena: write them with a single write_all.
            let mut count_in_seg = 0usize;
            let mut bytes_in_seg = 0u64;
            let mut max_lsn_in_seg = inner.flushed_lsn;
            for item in &inner.pending {
                if item.lsn <= target_lsn && item.segment_id == seg_id {
                    bytes_in_seg = bytes_in_seg.checked_add(item.len as u64).ok_or_else(|| {
                        Error::WalCorrupted("Segment byte count overflow".to_string())
                    })?;
                    max_lsn_in_seg = item.lsn;
                    count_in_seg += 1;
                } else {
                    break;
                }
            }

            if let Err(e) = file.write_all(&inner.pending_bytes[..bytes_in_seg as usize]) {
                let _ = file.set_len(prev_flushed_bytes);
                return Err(e.into());
            }

            let sync_started = std::time::Instant::now();
            let sync_result = file.sync_data();
            GLOBAL_METRICS
                .record_wal_sync_ns(sync_started.elapsed().as_nanos().min(u64::MAX as u128) as u64);
            if let Err(e) = sync_result {
                let _ = file.set_len(prev_flushed_bytes);
                return Err(e.into());
            }

            inner.segments[seg_idx].flushed_bytes = prev_flushed_bytes
                .checked_add(bytes_in_seg)
                .ok_or_else(|| Error::WalCorrupted("Segment byte count overflow".to_string()))?;
            inner.segments[seg_idx].written_bytes = inner.segments[seg_idx].flushed_bytes;
            inner.drain_pending(count_in_seg);
            inner.flushed_lsn = max_lsn_in_seg;
            inner.written_lsn = inner.written_lsn.max(max_lsn_in_seg);
            GLOBAL_METRICS.record_wal_flush();
        }

        Ok(())
    }

    pub fn flush_all(&self) -> Result<()> {
        let mut inner = self.lock_quiesced();
        let last_lsn = inner.next_lsn.saturating_sub(1);
        if last_lsn > 0 {
            self.flush_up_to_locked(&mut inner, last_lsn)?;
        }
        Ok(())
    }

    pub fn record_checkpoint_and_reclaim(
        &self,
        checkpoint_lsn: Lsn,
        dirty_pages: &[(PageId, Lsn)],
    ) -> Result<CheckpointMetadata> {
        let (meta, _) =
            self.record_checkpoint_and_reclaim_with_pin(checkpoint_lsn, dirty_pages, false)?;
        Ok(meta)
    }

    pub fn record_checkpoint_and_reclaim_with_pin(
        &self,
        checkpoint_lsn: Lsn,
        dirty_pages: &[(PageId, Lsn)],
        pin_backup: bool,
    ) -> Result<(CheckpointMetadata, Option<u64>)> {
        let mut inner = self.lock_quiesced();
        self.flush_up_to_locked(&mut inner, checkpoint_lsn)?;

        let min_active_txn_lsn = inner
            .txn_trackers
            .values()
            .filter(|t| !t.terminated && t.first_lsn <= checkpoint_lsn)
            .map(|t| t.first_lsn)
            .min();
        let min_dirty_page_lsn = dirty_pages
            .iter()
            .map(|&(_, rec_lsn)| rec_lsn)
            .filter(|&lsn| lsn > 0)
            .min();

        let min_recovery_lsn = [min_active_txn_lsn, min_dirty_page_lsn, Some(checkpoint_lsn)]
            .into_iter()
            .flatten()
            .min()
            .unwrap_or(checkpoint_lsn);

        let allocated_pin_id = if pin_backup {
            let pin_id = inner.next_pin_id;
            inner.next_pin_id += 1;
            inner.backup_pins.insert(pin_id, min_recovery_lsn);
            Some(pin_id)
        } else {
            None
        };

        let ckpt_seg_id = inner
            .segments
            .iter()
            .find(|s| {
                if let (Some(first), Some(last)) = (s.first_lsn, s.last_lsn) {
                    first <= checkpoint_lsn && checkpoint_lsn <= last
                } else {
                    false
                }
            })
            .map(|s| s.segment_id)
            .ok_or_else(|| {
                if let Some(pid) = allocated_pin_id {
                    inner.backup_pins.remove(&pid);
                }
                Error::WalCorrupted(format!(
                    "Checkpoint LSN {} not found in any tracked WAL segment",
                    checkpoint_lsn
                ))
            })?;

        let min_pinned_lsn = inner.backup_pins.values().copied().min();
        let effective_min_rec_lsn = match min_pinned_lsn {
            Some(pin_lsn) => min_recovery_lsn.min(pin_lsn),
            None => min_recovery_lsn,
        };

        let min_rec_seg_id = inner
            .segments
            .iter()
            .find(|s| {
                if let (Some(first), Some(last)) = (s.first_lsn, s.last_lsn) {
                    first <= effective_min_rec_lsn && effective_min_rec_lsn <= last
                } else {
                    false
                }
            })
            .map(|s| s.segment_id)
            .ok_or_else(|| {
                if let Some(pid) = allocated_pin_id {
                    inner.backup_pins.remove(&pid);
                }
                Error::WalCorrupted(format!(
                    "Minimum recovery LSN {} not found in any tracked WAL segment",
                    effective_min_rec_lsn
                ))
            })?;

        let active_seg_id = inner
            .segments
            .last()
            .map(|s| s.segment_id)
            .unwrap_or(ckpt_seg_id);
        let min_retained_segment_id = min_rec_seg_id.min(ckpt_seg_id).min(active_seg_id);

        let mut meta = CheckpointMetadata {
            checkpoint_lsn,
            min_recovery_lsn,
            min_retained_segment_id,
            checkpoint_segment_id: ckpt_seg_id,
            max_user_txn_id: inner.max_user_txn_id,
            max_sys_txn_id: inner.max_sys_txn_id,
            segments_reclaimed: 0,
        };

        if let Err(e) = self.write_checkpoint_metadata_to_disk(&meta) {
            if let Some(pid) = allocated_pin_id {
                inner.backup_pins.remove(&pid);
            }
            return Err(e);
        }

        let mut reclaimed_count = 0usize;
        let old_segments = std::mem::take(&mut inner.segments);
        let mut retained_segments = Vec::with_capacity(old_segments.len());
        let mut seg_iter = old_segments.into_iter();
        while let Some(seg) = seg_iter.next() {
            if seg.segment_id < min_retained_segment_id {
                if seg.path.exists()
                    && let Err(e) = std::fs::remove_file(&seg.path)
                {
                    retained_segments.push(seg);
                    retained_segments.extend(seg_iter);
                    inner.segments = retained_segments;
                    if let Some(pid) = allocated_pin_id {
                        inner.backup_pins.remove(&pid);
                    }
                    return Err(e.into());
                }
                reclaimed_count += 1;
            } else {
                retained_segments.push(seg);
            }
        }
        inner.segments = retained_segments;
        if reclaimed_count > 0 {
            if let Err(e) = sync_parent_dir(&self.path) {
                if let Some(pid) = allocated_pin_id {
                    inner.backup_pins.remove(&pid);
                }
                return Err(e);
            }
            GLOBAL_METRICS.record_wal_segments_reclaimed(reclaimed_count as u64);
        }

        inner
            .txn_trackers
            .retain(|_, t| !t.terminated || t.last_lsn >= min_recovery_lsn);
        meta.segments_reclaimed = reclaimed_count;
        inner.checkpoint_meta = Some(meta);
        self.ckpt_full_image_threshold
            .store(meta.checkpoint_lsn, std::sync::atomic::Ordering::Relaxed);
        Ok((meta, allocated_pin_id))
    }

    pub fn read_all_records(&self) -> Result<Vec<LogRecord>> {
        let inner = self.inner.lock();
        let ckpt_meta = self.load_checkpoint_metadata_from_disk()?;
        let discovered = self.discover_segments_on_disk()?;
        if discovered.is_empty() {
            if let Some(ref meta) = ckpt_meta {
                return Err(Error::WalCorrupted(format!(
                    "Missing required WAL segment {} referenced by checkpoint",
                    meta.min_retained_segment_id
                )));
            }
            return Ok(Vec::new());
        }

        let expected_start_seg = ckpt_meta
            .as_ref()
            .map(|m| m.min_retained_segment_id)
            .or_else(|| inner.segments.first().map(|s| s.segment_id))
            .unwrap_or(0);

        let filtered: Vec<(u64, PathBuf)> = discovered
            .into_iter()
            .filter(|(seg_id, _)| *seg_id >= expected_start_seg)
            .collect();

        if filtered.is_empty() || filtered[0].0 != expected_start_seg {
            return Err(Error::WalCorrupted(format!(
                "Missing required WAL segment {}",
                expected_start_seg
            )));
        }
        for pair in filtered.windows(2) {
            let expected_next = pair[0]
                .0
                .checked_add(1)
                .ok_or_else(|| Error::WalCorrupted("Segment ID overflow".to_string()))?;
            if pair[1].0 != expected_next {
                return Err(Error::WalCorrupted(format!(
                    "Missing required WAL segment {} between {} and {}",
                    expected_next, pair[0].0, pair[1].0
                )));
            }
        }

        let mut records = Vec::new();
        let mut expected_next_lsn: Option<Lsn> = None;
        let num_filtered = filtered.len();

        for (idx, (seg_id, seg_path)) in filtered.into_iter().enumerate() {
            let is_last_segment = idx + 1 == num_filtered;
            let mut file = File::open(&seg_path)?;
            let file_len = file.metadata()?.len();
            if !is_last_segment && file_len == 0 {
                return Err(Error::WalCorrupted(format!(
                    "Empty non-final WAL segment {}",
                    seg_id
                )));
            }
            file.seek(SeekFrom::Start(0))?;

            loop {
                let mut size_buf = [0u8; 4];
                let n = file.read(&mut size_buf)?;
                if n == 0 {
                    break;
                }
                if n < 4 {
                    return Err(Error::WalCorrupted(
                        "Incomplete record length field".to_string(),
                    ));
                }
                let total_size = u32::from_le_bytes(size_buf) as usize;
                if !(43..=131_121).contains(&total_size) {
                    return Err(Error::WalCorrupted(
                        "Record length less than minimum header".to_string(),
                    ));
                }

                let mut record_buf = vec![0u8; total_size];
                record_buf[0..4].copy_from_slice(&size_buf);
                if let Err(e) = file.read_exact(&mut record_buf[4..]) {
                    if e.kind() == std::io::ErrorKind::UnexpectedEof {
                        return Err(Error::WalCorrupted("Truncated WAL record body".to_string()));
                    }
                    return Err(e.into());
                }

                let record = LogRecord::deserialize(&record_buf)?;
                if let Some(exp_lsn) = expected_next_lsn {
                    if record.lsn != exp_lsn {
                        return Err(Error::WalCorrupted(format!(
                            "WAL LSN discontinuity: expected {}, got {}",
                            exp_lsn, record.lsn
                        )));
                    }
                } else if let Some(ref meta) = ckpt_meta {
                    if record.lsn == INVALID_LSN || record.lsn > meta.min_recovery_lsn {
                        return Err(Error::WalCorrupted(format!(
                            "WAL starts at LSN {} which exceeds checkpoint min_recovery_lsn {}",
                            record.lsn, meta.min_recovery_lsn
                        )));
                    }
                } else if record.lsn != 1 {
                    return Err(Error::WalCorrupted(format!(
                        "Initial WAL segment 0 must start at LSN 1, found {}",
                        record.lsn
                    )));
                }
                expected_next_lsn = Some(
                    record
                        .lsn
                        .checked_add(1)
                        .ok_or_else(|| Error::WalCorrupted("LSN overflow".to_string()))?,
                );
                records.push(record);
            }
        }

        Ok(records)
    }

    pub fn pin_backup_horizon(&self, min_lsn: Lsn) -> u64 {
        let mut inner = self.inner.lock();
        let pin_id = inner.next_pin_id;
        inner.next_pin_id += 1;
        inner.backup_pins.insert(pin_id, min_lsn);
        pin_id
    }

    pub fn unpin_backup_horizon(&self, pin_id: u64) {
        let mut inner = self.inner.lock();
        inner.backup_pins.remove(&pin_id);
    }

    pub fn list_retained_segments(&self) -> Result<Vec<(u64, PathBuf)>> {
        let inner = self.inner.lock();
        Ok(inner
            .segments
            .iter()
            .map(|s| (s.segment_id, s.path.clone()))
            .collect())
    }

    pub fn copy_checkpoint_meta_to<P: AsRef<Path>>(
        &self,
        dest_path: P,
    ) -> Result<Option<(u64, u32)>> {
        let src_ckpt = Self::ckpt_path(&self.path);
        if !src_ckpt.exists() {
            return Ok(None);
        }
        let data = std::fs::read(&src_ckpt)?;
        let crc = crc32c::checksum(&data);
        let path_ref = dest_path.as_ref();
        if let Some(parent) = path_ref.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        let mut dest_file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path_ref)?;
        dest_file.write_all(&data)?;
        dest_file.sync_all()?;
        sync_parent_dir(path_ref)?;
        Ok(Some((data.len() as u64, crc)))
    }

    pub fn copy_segment_to<P: AsRef<Path>>(
        &self,
        segment_id: u64,
        dest_path: P,
    ) -> Result<(u64, u32)> {
        let path_ref = dest_path.as_ref();
        if let Some(parent) = path_ref.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }

        let (seg_path, target_len) = {
            let inner = self.inner.lock();
            match inner.segments.iter().find(|s| s.segment_id == segment_id) {
                Some(s) => (s.path.clone(), Some(s.flushed_bytes)),
                None => (Self::segment_path(&self.path, segment_id), None),
            }
        };

        Self::copy_segment_file_prefix(&seg_path, segment_id, target_len, path_ref)
    }

    fn copy_segment_file_prefix(
        seg_path: &Path,
        segment_id: u64,
        exact_bytes: Option<u64>,
        dest_path: &Path,
    ) -> Result<(u64, u32)> {
        if !seg_path.exists() {
            return Err(Error::WalCorrupted(format!(
                "WAL segment {} not found on disk at {}",
                segment_id,
                seg_path.display()
            )));
        }

        let mut src_file = OpenOptions::new().read(true).open(seg_path)?;
        let file_len = src_file.metadata()?.len();
        let len = match exact_bytes {
            Some(target) => {
                if file_len < target {
                    return Err(Error::WalCorrupted(format!(
                        "WAL segment {} on disk ({} bytes) is shorter than flushed_bytes ({})",
                        segment_id, file_len, target
                    )));
                }
                target
            }
            None => file_len,
        };
        let mut dest_file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(dest_path)?;

        let mut hasher = Crc32cHasher::new();
        let mut buf = [0u8; 64 * 1024];
        let mut remaining = len;
        while remaining > 0 {
            let to_read = (buf.len() as u64).min(remaining) as usize;
            src_file.read_exact(&mut buf[..to_read])?;
            dest_file.write_all(&buf[..to_read])?;
            hasher.update(&buf[..to_read]);
            remaining -= to_read as u64;
        }
        dest_file.sync_all()?;
        sync_parent_dir(dest_path)?;
        Ok((len, hasher.finalize()))
    }

    #[allow(clippy::type_complexity)]
    pub fn flush_all_and_capture_cutoff<F, R>(
        &self,
        staging_dir: &Path,
        sync_db_fn: F,
    ) -> Result<(Lsn, TxnId, TxnId, u64, Vec<(String, u64, u32)>, R)>
    where
        F: FnOnce(Lsn) -> Result<R>,
    {
        let mut inner = self.lock_quiesced();
        let last_lsn = inner.next_lsn.saturating_sub(1);
        if last_lsn > 0 {
            self.flush_up_to_locked(&mut inner, last_lsn)?;
        }
        let backup_end_lsn = inner.flushed_lsn;
        let max_user_txn_id = inner.max_user_txn_id;
        let max_sys_txn_id = inner.max_sys_txn_id;
        let max_segment_bytes = inner.max_segment_bytes;

        let db_res = sync_db_fn(backup_end_lsn)?;

        let mut copied_segments = Vec::with_capacity(inner.segments.len());
        for seg in &inner.segments {
            let seg_fname = seg
                .path
                .file_name()
                .and_then(|s| s.to_str())
                .ok_or_else(|| Error::BackupError("Invalid WAL segment file name".to_string()))?
                .to_string();
            let dest_seg_path = staging_dir.join(&seg_fname);
            let (seg_size, seg_crc) = Self::copy_segment_file_prefix(
                &seg.path,
                seg.segment_id,
                Some(seg.flushed_bytes),
                &dest_seg_path,
            )?;
            copied_segments.push((seg_fname, seg_size, seg_crc));
        }

        Ok((
            backup_end_lsn,
            max_user_txn_id,
            max_sys_txn_id,
            max_segment_bytes,
            copied_segments,
            db_res,
        ))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_wal_record_serialization_and_crc() {
        let rec = LogRecord::new_update(
            10,
            1,
            5,
            42,
            128,
            b"new value".to_vec(),
            b"old value".to_vec(),
        );
        let bytes = rec.serialize();
        let decoded = LogRecord::deserialize(&bytes).unwrap();
        assert_eq!(decoded, rec);
    }

    #[test]
    fn test_wal_arena_capacity_released_after_bulk_flush() {
        let dir = std::env::temp_dir().join(format!("mitrdb_wal_arena_cap_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let wal = WalManager::open_or_create(dir.join("t.wal")).unwrap();
        let target = 18 * 1024 * 1024;
        while wal.pending_bytes_len() < target {
            wal.append_record(LogRecord::new_update(
                0,
                1,
                0,
                1,
                0,
                vec![7u8; 1000],
                Vec::new(),
            ))
            .unwrap();
        }
        let cap_before = wal.inner.lock().pending_bytes.capacity();
        wal.flush_all().unwrap();
        let (len_after, cap_after) = {
            let g = wal.inner.lock();
            (g.pending_bytes.len(), g.pending_bytes.capacity())
        };
        println!(
            "ARENA before_flush cap={}MB after_flush len={}B cap={}MB",
            cap_before / (1024 * 1024),
            len_after,
            cap_after / (1024 * 1024)
        );
        assert_eq!(len_after, 0);
        assert!(
            cap_after < 4 * 1024 * 1024,
            "arena capacity stayed at {} bytes after flush",
            cap_after
        );
        drop(wal);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_wal_record_corruption_detection() {
        let rec = LogRecord::new_begin(1, 100);
        let mut bytes = rec.serialize();
        bytes[10] ^= 0x55;
        let err = LogRecord::deserialize(&bytes).unwrap_err();
        match err {
            Error::WalCorrupted(msg) => assert!(msg.contains("CRC32C")),
            _ => panic!("Expected WalCorrupted error"),
        }
    }

    #[test]
    fn test_wal_serialize_append_matches_serialize_and_keeps_prefix() {
        let rec = LogRecord::new_update(
            7,
            3,
            2,
            9,
            16,
            b"redo-bytes".to_vec(),
            b"undo-bytes".to_vec(),
        );
        let standalone = rec.serialize();
        assert_eq!(standalone.len(), rec.serialized_size());

        // Appending after existing bytes must not disturb them, and the CRC must
        // cover only the appended record (so it decodes exactly like a standalone one).
        let mut arena = b"PREFIX-BYTES".to_vec();
        let prefix_len = arena.len();
        rec.serialize_append(&mut arena);
        assert_eq!(&arena[..prefix_len], b"PREFIX-BYTES");
        assert_eq!(&arena[prefix_len..], standalone.as_slice());
        assert_eq!(LogRecord::deserialize(&arena[prefix_len..]).unwrap(), rec);
    }

    #[test]
    fn test_async_written_then_sync() {
        let dir = std::env::temp_dir().join(format!("mitrdb_wal_async_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let wal = WalManager::open_or_create(dir.join("t.wal")).unwrap();
        let l1 = wal
            .append_record(LogRecord::new_update(
                0,
                1,
                0,
                1,
                0,
                b"v1".to_vec(),
                Vec::new(),
            ))
            .unwrap();
        let l2 = wal
            .append_record(LogRecord::new_update(
                0,
                1,
                0,
                1,
                0,
                b"v2".to_vec(),
                Vec::new(),
            ))
            .unwrap();
        let l3 = wal.append_record(LogRecord::new_commit(0, 1, l2)).unwrap();
        // Async: sirf write, flushed peeche rahega
        wal.flush_up_to_written(l3).unwrap();
        assert_eq!(wal.written_lsn(), l3);
        assert!(
            wal.flushed_lsn() < l3,
            "flushed should lag written after async, flushed={} written={}",
            wal.flushed_lsn(),
            wal.written_lsn()
        );
        // Sync: ab disk pe jayega, barabar ho jayega
        wal.sync_written().unwrap();
        assert_eq!(wal.flushed_lsn(), l3);
        assert_eq!(wal.written_lsn(), l3);
        // Sync commit Async ke baad bhi sahi: dobara write nahi, sirf sync
        let l4 = wal
            .append_record(LogRecord::new_update(
                0,
                1,
                0,
                1,
                0,
                b"v3".to_vec(),
                Vec::new(),
            ))
            .unwrap();
        wal.flush_up_to(l4).unwrap();
        assert_eq!(wal.flushed_lsn(), l4);
        assert_eq!(wal.written_lsn(), l4);
        let _ = l1;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_wal_append_flush_and_read_all() {
        let temp_dir =
            std::env::temp_dir().join(format!("mitrdb_wal_test1_{}", std::process::id()));
        let wal_path = temp_dir.join("test.wal");
        let _ = std::fs::remove_dir_all(&temp_dir);

        let wal = WalManager::open_or_create(wal_path.as_path()).unwrap();
        let lsn1 = wal.append_record(LogRecord::new_begin(0, 101)).unwrap();
        let lsn2 = wal
            .append_record(LogRecord::new_update(
                0,
                101,
                lsn1,
                0,
                32,
                b"redo".to_vec(),
                b"undo".to_vec(),
            ))
            .unwrap();
        let lsn3 = wal
            .append_record(LogRecord::new_commit(0, 101, lsn2))
            .unwrap();

        assert_eq!(lsn1, 1);
        assert_eq!(lsn2, 2);
        assert_eq!(lsn3, 3);

        assert_eq!(wal.flushed_lsn(), 0);
        wal.flush_up_to(lsn3).unwrap();
        assert_eq!(wal.flushed_lsn(), 3);

        let records = wal.read_all_records().unwrap();
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].lsn, 1);
        assert_eq!(records[1].lsn, 2);
        assert_eq!(records[2].lsn, 3);

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn test_wal_incomplete_tail_rejection() {
        let temp_dir =
            std::env::temp_dir().join(format!("mitrdb_wal_test2_{}", std::process::id()));
        let wal_path = temp_dir.join("test.wal");
        let _ = std::fs::remove_dir_all(&temp_dir);

        let wal = WalManager::open_or_create(wal_path.as_path()).unwrap();
        wal.append_record(LogRecord::new_begin(0, 200)).unwrap();
        wal.flush_all().unwrap();

        let mut file = OpenOptions::new().append(true).open(&wal_path).unwrap();
        file.write_all(&[0x10, 0x00, 0x00]).unwrap();
        file.sync_all().unwrap();
        drop(file);

        let read_res = wal.read_all_records();
        assert!(read_res.is_err());
        drop(wal);

        let reopened = WalManager::open_or_create(wal_path.as_path()).unwrap();
        let recovered_records = reopened.read_all_records().unwrap();
        assert_eq!(recovered_records.len(), 1);
        assert_eq!(recovered_records[0].txn_id, 200);

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn test_wal_arena_interleaved_append_flush_and_rotation() {
        // Small segments force rotation; interleaving appends with both flush paths
        // (leader path via flush_up_to, locked path via flush_all) exercises the
        // arena offsets, drains and base tracking.
        let temp_dir =
            std::env::temp_dir().join(format!("mitrdb_wal_arena_{}", std::process::id()));
        let wal_path = temp_dir.join("test.wal");
        let _ = std::fs::remove_dir_all(&temp_dir);

        let wal = WalManager::open_with_segment_size(wal_path.as_path(), 512).unwrap();
        let mut total = 0u64;
        let mut prev = INVALID_LSN;

        let append_batch = |wal: &WalManager, n: u64, prev: &mut Lsn| -> Lsn {
            let mut last = 0;
            for i in 0..n {
                let payload = vec![(i % 251) as u8; 20 + (i % 7) as usize];
                last = wal
                    .append_record(LogRecord::new_update(
                        0,
                        42,
                        *prev,
                        (i % 13) as u32,
                        8,
                        payload.clone(),
                        payload,
                    ))
                    .unwrap();
                *prev = last;
            }
            last
        };

        let l1 = append_batch(&wal, 40, &mut prev);
        total += 40;
        wal.flush_up_to(l1 / 2).unwrap(); // leader batches everything pending
        assert!(wal.flushed_lsn() >= l1 / 2);

        let l2 = append_batch(&wal, 30, &mut prev);
        total += 30;
        wal.flush_all().unwrap(); // locked path
        assert_eq!(wal.flushed_lsn(), l2);

        let l3 = append_batch(&wal, 25, &mut prev);
        total += 25;
        wal.flush_up_to(l3).unwrap();
        assert_eq!(wal.flushed_lsn(), l3);

        assert!(wal.segment_count() > 1, "expected WAL rotation");

        // read_all_records enforces CRC and LSN continuity across segments.
        let records = wal.read_all_records().unwrap();
        assert_eq!(records.len() as u64, total);
        for (i, r) in records.iter().enumerate() {
            assert_eq!(r.lsn, i as u64 + 1);
            // payload must survive the arena round-trip intact (redo == undo, uniform fill)
            assert_eq!(r.redo_data, r.undo_data);
            assert!(r.redo_data.iter().all(|b| *b == r.redo_data[0]));
        }
        drop(wal);

        let reopened = WalManager::open_with_segment_size(wal_path.as_path(), 512).unwrap();
        assert_eq!(reopened.read_all_records().unwrap().len() as u64, total);

        let _ = std::fs::remove_dir_all(&temp_dir);
    }

    #[test]
    fn test_flush_all_races_with_group_commit_leader() {
        use std::sync::Arc;
        use std::thread;

        let temp_dir = std::env::temp_dir().join(format!("mitrdb_wal_race_{}", std::process::id()));
        let wal_path = temp_dir.join("test.wal");
        let _ = std::fs::remove_dir_all(&temp_dir);

        let wal = Arc::new(WalManager::open_or_create(wal_path.as_path()).unwrap());
        let mut handles = Vec::new();

        for t in 0..4u64 {
            let w = Arc::clone(&wal);
            handles.push(thread::spawn(move || {
                for i in 0..500u64 {
                    let txn = t * 10_000 + i + 1;
                    let b = w.append_record(LogRecord::new_begin(0, txn)).unwrap();
                    w.commit(txn, b).unwrap();
                }
            }));
        }
        let w = Arc::clone(&wal);
        handles.push(thread::spawn(move || {
            for _ in 0..300 {
                w.flush_all().unwrap();
            }
        }));
        for h in handles {
            h.join().unwrap();
        }
        wal.flush_all().unwrap();
        drop(wal);

        // read_all_records already enforces CRC + LSN continuity.
        let reopened = WalManager::open_or_create(wal_path.as_path()).unwrap();
        let records = reopened.read_all_records().unwrap();
        assert_eq!(records.len(), 4 * 500 * 2);

        let _ = std::fs::remove_dir_all(&temp_dir);
    }
}
