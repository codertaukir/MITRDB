#![allow(
    clippy::type_complexity,
    clippy::match_like_matches_macro,
    clippy::collapsible_if,
    clippy::too_many_arguments
)]
use mitrdb_storage::{
    INLINE_BLOB_MAX_BYTES, MAX_INLINE_TUPLE_BYTES, MAX_OVERFLOW_PAYLOAD_BYTES,
    OVERFLOW_DESCRIPTOR_LEN, OVERFLOW_DESCRIPTOR_V2_LEN, OverflowDescriptor, TUPLE_TAG_BOOL,
    TUPLE_TAG_BYTES, TUPLE_TAG_FLOAT, TUPLE_TAG_INT64, TUPLE_TAG_NULL, TUPLE_TAG_OVERFLOW_BLOB,
    TUPLE_TAG_OVERFLOW_BYTES, TUPLE_TAG_OVERFLOW_TEXT, TUPLE_TAG_OVERFLOW_TUPLE, TUPLE_TAG_TEXT,
    TUPLE_TAG_UUID,
};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BinaryHeap, HashSet};
use std::sync::Arc;

use mitrdb_common::{Error, Result, TxnId};
use mitrdb_query::{
    AggregateFunc, BoundAggregate, BoundFilter, BoundGroupOrderBy, BoundHavingPredicate,
    BoundPredicate, BoundSelectItem, Catalog, ColumnDef, CompareOp, DataType, IndexPredicate,
    JoinProjSource, JoinType, PhysicalPlan, QueryEngine, TableSchema, UpsertValue, Value,
};
use mitrdb_txn::{IsolationLevel, KeyBound, KeyRange, LockKey, LockMode, TxnManager};

thread_local! {
    static FORCE_ASYNC_COMMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}
/// While alive, autocommit on this thread uses commit_async. Payment/important must NOT use this.
pub struct ForceAsyncCommit(bool);
impl ForceAsyncCommit {
    pub fn new() -> Self {
        ForceAsyncCommit(FORCE_ASYNC_COMMIT.with(|c| c.replace(true)))
    }
}

impl Default for ForceAsyncCommit {
    fn default() -> Self {
        Self::new()
    }
}
impl Drop for ForceAsyncCommit {
    fn drop(&mut self) {
        FORCE_ASYNC_COMMIT.with(|c| c.set(self.0));
    }
}
fn is_async_forced() -> bool {
    FORCE_ASYNC_COMMIT.with(|c| c.get())
}

const MULTI_PK_TAG: u8 = 0xFF;
/// Index head value whose PK list continues in overflow keys: [tag][n_overflow u16 LE][first chunk].
const CHUNKED_PK_TAG: u8 = 0xFD;
/// Overflow key prefix: [tag] + head_key + [chunk_no u16 BE]. Real key tags are 0..=4.
const OVERFLOW_KEY_TAG: u8 = 0xFE;
const IDX_CHUNK_BUDGET: usize = 2048;
/// Bulk DELETE/UPDATE: flush the WAL arena mid-statement once it holds more than this many bytes.
const WAL_PRESSURE_LIMIT_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionResult {
    Ok,
    Affected(usize),
    Explained(String),
    Rows {
        columns: Vec<String>,
        rows: Vec<Vec<Value>>,
    },
}

struct DdlTableLockGuard<'a> {
    txn_mgr: &'a TxnManager,
    tid: TxnId,
    active: bool,
}

#[allow(dead_code)]
impl<'a> DdlTableLockGuard<'a> {
    fn acquire(txn_mgr: &'a TxnManager, table_id: u32) -> Result<Self> {
        let tid = txn_mgr.begin_with_isolation(IsolationLevel::Serializable)?;
        match txn_mgr
            .lock_manager()
            .acquire(tid, LockKey::Table(table_id), LockMode::Exclusive)
        {
            Ok(_) => Ok(Self {
                txn_mgr,
                tid,
                active: true,
            }),
            Err(e) => {
                let _ = txn_mgr.abort(tid);
                match e {
                    Error::LockTimeout => Err(Error::WriteConflict(
                        "Table lock timeout: referenced by active transaction".to_string(),
                    )),
                    Error::Deadlock => Err(Error::WriteConflict(
                        "Table lock deadlock detected".to_string(),
                    )),
                    Error::WriteConflict(msg) => Err(Error::WriteConflict(msg)),
                    other => Err(other),
                }
            }
        }
    }

    fn commit(mut self) -> Result<u64> {
        self.active = false;
        Self::commit_or_abort(self.txn_mgr, self.tid)
    }

    fn commit_or_abort(txn_mgr: &TxnManager, tid: TxnId) -> Result<u64> {
        match txn_mgr.commit(tid) {
            Ok(ts) => Ok(ts),
            Err(e) => {
                let _ = txn_mgr.abort(tid);
                Err(e)
            }
        }
    }

    fn commit_or_abort_async(txn_mgr: &TxnManager, tid: TxnId) -> Result<u64> {
        match txn_mgr.commit_async(tid) {
            Ok(ts) => Ok(ts),
            Err(e) => {
                let _ = txn_mgr.abort(tid);
                Err(e)
            }
        }
    }
}

impl<'a> Drop for DdlTableLockGuard<'a> {
    fn drop(&mut self) {
        if self.active {
            let _ = self.txn_mgr.abort(self.tid);
        }
    }
}

struct TopNCandidate<'a> {
    tuple: Vec<Value>,
    sort_keys: &'a [(usize, bool)],
    pk_idx: usize,
}

impl PartialEq for TopNCandidate<'_> {
    fn eq(&self, other: &Self) -> bool {
        Executor::cmp_tuples(&self.tuple, &other.tuple, self.sort_keys, self.pk_idx)
            == Ordering::Equal
    }
}

impl Eq for TopNCandidate<'_> {}

impl PartialOrd for TopNCandidate<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TopNCandidate<'_> {
    fn cmp(&self, other: &Self) -> Ordering {
        Executor::cmp_tuples(&self.tuple, &other.tuple, self.sort_keys, self.pk_idx)
    }
}

enum AggAccumulator {
    CountStar(i64),
    Count {
        col_idx: usize,
        count: i64,
    },
    Sum {
        col_idx: usize,
        sum: Option<i64>,
    },
    Avg {
        col_idx: usize,
        sum: i128,
        count: i128,
    },
    SumF {
        col_idx: usize,
        sum: Option<f64>,
    },
    AvgF {
        col_idx: usize,
        sum: f64,
        count: i64,
    },
    Min {
        col_idx: usize,
        val: Option<Value>,
    },
    Max {
        col_idx: usize,
        val: Option<Value>,
    },
}

/// Float aggregate result; inf/NaN (overflow) is an error.
fn agg_float(f: f64) -> Result<Value> {
    if f.is_finite() {
        Ok(Value::Float(mitrdb_query::F64::new(f)))
    } else {
        Err(Error::TransactionError(
            "Float overflow in aggregation".to_string(),
        ))
    }
}

impl AggAccumulator {
    fn new(agg: &BoundAggregate) -> Self {
        match agg.func {
            AggregateFunc::CountStar => AggAccumulator::CountStar(0),
            AggregateFunc::Count => AggAccumulator::Count {
                col_idx: agg.column_idx.unwrap(),
                count: 0,
            },
            AggregateFunc::Sum => AggAccumulator::Sum {
                col_idx: agg.column_idx.unwrap(),
                sum: None,
            },
            AggregateFunc::Avg => AggAccumulator::Avg {
                col_idx: agg.column_idx.unwrap(),
                sum: 0,
                count: 0,
            },
            AggregateFunc::SumF => AggAccumulator::SumF {
                col_idx: agg.column_idx.unwrap(),
                sum: None,
            },
            AggregateFunc::AvgF => AggAccumulator::AvgF {
                col_idx: agg.column_idx.unwrap(),
                sum: 0.0,
                count: 0,
            },
            AggregateFunc::Min => AggAccumulator::Min {
                col_idx: agg.column_idx.unwrap(),
                val: None,
            },
            AggregateFunc::Max => AggAccumulator::Max {
                col_idx: agg.column_idx.unwrap(),
                val: None,
            },
        }
    }

    fn update(&mut self, row: &[Value]) -> Result<()> {
        match self {
            AggAccumulator::CountStar(c) => {
                *c += 1;
            }
            AggAccumulator::Count { col_idx, count } => {
                if !matches!(row[*col_idx], Value::Null) {
                    *count += 1;
                }
            }
            AggAccumulator::Sum { col_idx, sum } => match &row[*col_idx] {
                Value::Null => {}
                Value::Int64(v) => {
                    *sum = Some(match *sum {
                        None => *v,
                        Some(acc) => acc.checked_add(*v).ok_or_else(|| {
                            Error::TransactionError(
                                "Integer overflow in SUM aggregation".to_string(),
                            )
                        })?,
                    });
                }
                other => {
                    return Err(Error::TransactionError(format!(
                        "Invalid non-integer value {:?} in SUM aggregation",
                        other
                    )));
                }
            },
            AggAccumulator::Avg {
                col_idx,
                sum,
                count,
            } => match &row[*col_idx] {
                Value::Null => {}
                Value::Int64(v) => {
                    *sum += i128::from(*v);
                    *count += 1;
                }
                other => {
                    return Err(Error::TransactionError(format!(
                        "Invalid non-integer value {:?} in AVG aggregation",
                        other
                    )));
                }
            },
            AggAccumulator::SumF { col_idx, sum } => match &row[*col_idx] {
                Value::Null => {}
                Value::Float(f) => *sum = Some(sum.unwrap_or(0.0) + f.0),
                other => {
                    return Err(Error::TransactionError(format!(
                        "Invalid non-float value {:?} in SUM aggregation",
                        other
                    )));
                }
            },
            AggAccumulator::AvgF {
                col_idx,
                sum,
                count,
            } => match &row[*col_idx] {
                Value::Null => {}
                Value::Float(f) => {
                    *sum += f.0;
                    *count += 1;
                }
                other => {
                    return Err(Error::TransactionError(format!(
                        "Invalid non-float value {:?} in AVG aggregation",
                        other
                    )));
                }
            },
            AggAccumulator::Min { col_idx, val } => {
                let v = &row[*col_idx];
                if !matches!(v, Value::Null) {
                    *val = Some(match val.take() {
                        None => v.clone(),
                        Some(cur) => {
                            if v < &cur {
                                v.clone()
                            } else {
                                cur
                            }
                        }
                    });
                }
            }
            AggAccumulator::Max { col_idx, val } => {
                let v = &row[*col_idx];
                if !matches!(v, Value::Null) {
                    *val = Some(match val.take() {
                        None => v.clone(),
                        Some(cur) => {
                            if v > &cur {
                                v.clone()
                            } else {
                                cur
                            }
                        }
                    });
                }
            }
        }
        Ok(())
    }

    fn finalize(self) -> Result<Value> {
        let v = match self {
            AggAccumulator::CountStar(c) => Value::Int64(c),
            AggAccumulator::Count { count, .. } => Value::Int64(count),
            AggAccumulator::Sum { sum, .. } => sum.map_or(Value::Null, Value::Int64),
            AggAccumulator::SumF { sum, .. } => match sum {
                None => Value::Null,
                Some(f) => agg_float(f)?,
            },
            AggAccumulator::AvgF { sum, count, .. } => {
                if count == 0 {
                    Value::Null
                } else {
                    agg_float(sum / count as f64)?
                }
            }
            AggAccumulator::Avg { sum, count, .. } => {
                if count == 0 {
                    Value::Null
                } else {
                    let avg_i128 = sum / count;
                    let avg_i64 = i64::try_from(avg_i128).map_err(|_| {
                        Error::TransactionError("Integer overflow in AVG aggregation".to_string())
                    })?;
                    Value::Int64(avg_i64)
                }
            }
            AggAccumulator::Min { val, .. } => val.unwrap_or(Value::Null),
            AggAccumulator::Max { val, .. } => val.unwrap_or(Value::Null),
        };
        Ok(v)
    }
}

pub struct Tuple;

impl Tuple {
    pub fn serialize(values: &[Value]) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(values.len() as u16).to_le_bytes());
        for v in values {
            match v {
                Value::Null => buf.push(0),
                Value::Int64(n) => {
                    buf.push(1);
                    buf.extend_from_slice(&n.to_le_bytes());
                }
                Value::Text(s) => {
                    buf.push(2);
                    let bytes = s.as_bytes();
                    buf.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
                    buf.extend_from_slice(bytes);
                }
                Value::Bool(b) => {
                    buf.push(3);
                    buf.push(u8::from(*b));
                }
                Value::Bytes(b) => {
                    buf.push(4);
                    buf.extend_from_slice(&(b.len() as u16).to_le_bytes());
                    buf.extend_from_slice(b);
                }
                Value::Float(f) => {
                    buf.push(5);
                    buf.extend_from_slice(&f.0.to_bits().to_le_bytes());
                }
                Value::Uuid(b) => {
                    buf.push(TUPLE_TAG_UUID);
                    buf.extend_from_slice(b);
                }
                Value::BlobRef(head, total, crc) => {
                    buf.push(TUPLE_TAG_OVERFLOW_BLOB);
                    buf.extend_from_slice(&head.to_le_bytes());
                    buf.extend_from_slice(&total.to_le_bytes());
                    buf.extend_from_slice(&crc.to_le_bytes());
                }
                Value::Param(_) => unreachable!("unbound parameter reached the row codec"),
            }
        }
        buf
    }

    pub fn deserialize(buf: &[u8]) -> Result<Vec<Value>> {
        if buf.len() < 2 {
            return Err(Error::PageCorrupted("Tuple buffer too short".to_string()));
        }
        let count = u16::from_le_bytes(buf[0..2].try_into().unwrap()) as usize;
        let mut pos = 2;
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            if pos >= buf.len() {
                return Err(Error::PageCorrupted("Truncated tuple tag".to_string()));
            }
            let tag = buf[pos];
            pos += 1;
            match tag {
                0 => values.push(Value::Null),
                1 => {
                    if pos + 8 > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Int64 in tuple".to_string()));
                    }
                    let n = i64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
                    pos += 8;
                    values.push(Value::Int64(n));
                }
                2 => {
                    if pos + 2 > buf.len() {
                        return Err(Error::PageCorrupted(
                            "Truncated Text length in tuple".to_string(),
                        ));
                    }
                    let len = u16::from_le_bytes(buf[pos..pos + 2].try_into().unwrap()) as usize;
                    pos += 2;
                    if pos + len > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Text in tuple".to_string()));
                    }
                    let s = String::from_utf8(buf[pos..pos + len].to_vec())
                        .map_err(|e| Error::PageCorrupted(e.to_string()))?;
                    pos += len;
                    values.push(Value::Text(s));
                }
                3 => {
                    if pos >= buf.len() {
                        return Err(Error::PageCorrupted("Truncated Bool in tuple".to_string()));
                    }
                    values.push(Value::Bool(buf[pos] != 0));
                    pos += 1;
                }
                4 => {
                    if pos + 2 > buf.len() {
                        return Err(Error::PageCorrupted(
                            "Truncated Bytes length in tuple".to_string(),
                        ));
                    }
                    let len = u16::from_le_bytes(buf[pos..pos + 2].try_into().unwrap()) as usize;
                    pos += 2;
                    if pos + len > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Bytes in tuple".to_string()));
                    }
                    values.push(Value::Bytes(buf[pos..pos + len].to_vec()));
                    pos += len;
                }
                5 => {
                    if pos + 8 > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Float in tuple".to_string()));
                    }
                    let bits = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
                    pos += 8;
                    values.push(Value::Float(mitrdb_query::F64(f64::from_bits(bits))));
                }
                TUPLE_TAG_UUID => {
                    if pos + 16 > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Uuid in tuple".to_string()));
                    }
                    let mut b = [0u8; 16];
                    b.copy_from_slice(&buf[pos..pos + 16]);
                    pos += 16;
                    values.push(Value::Uuid(b));
                }
                TUPLE_TAG_OVERFLOW_BLOB => {
                    if pos + OVERFLOW_DESCRIPTOR_V2_LEN > buf.len() {
                        return Err(Error::PageCorrupted(
                            "Truncated overflow Blob descriptor".to_string(),
                        ));
                    }
                    let head = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
                    let total = u64::from_le_bytes(buf[pos + 8..pos + 16].try_into().unwrap());
                    let crc = u32::from_le_bytes(buf[pos + 16..pos + 20].try_into().unwrap());
                    pos += OVERFLOW_DESCRIPTOR_V2_LEN;
                    values.push(Value::BlobRef(head, total, crc));
                }
                other => {
                    return Err(Error::PageCorrupted(format!(
                        "Unknown tuple value tag: {}",
                        other
                    )));
                }
            }
        }
        Ok(values)
    }

    pub fn deserialize_for_table(buf: &[u8], expected_cols: usize) -> Result<Vec<Value>> {
        let mut values = Self::deserialize(buf)?;
        if values.len() < expected_cols {
            values.resize(expected_cols, Value::Null);
        }
        Ok(values)
    }

    pub fn serialize_txn(values: &[Value], txn_mgr: &TxnManager, txn_id: TxnId) -> Result<Vec<u8>> {
        let logical_size: usize = 2 + values
            .iter()
            .map(|v| match v {
                Value::Null => 1,
                Value::Bool(_) => 2,
                Value::Int64(_) | Value::Float(_) => 9,
                Value::Text(s) => 3 + s.len(),
                Value::Bytes(b) => 3 + b.len(),
                Value::Uuid(_) => 17,
                Value::BlobRef(_, _, _) => 21,
                Value::Param(_) => 0,
            })
            .sum::<usize>();
        if logical_size > MAX_OVERFLOW_PAYLOAD_BYTES + 256 {
            return Err(Error::OutOfSpace);
        }

        let mut buf = Vec::with_capacity(logical_size);
        buf.extend_from_slice(&(values.len() as u16).to_le_bytes());
        for v in values {
            match v {
                Value::Null => buf.push(TUPLE_TAG_NULL),
                Value::Int64(n) => {
                    buf.push(TUPLE_TAG_INT64);
                    buf.extend_from_slice(&n.to_le_bytes());
                }
                Value::Text(s) => {
                    let bytes = s.as_bytes();
                    if bytes.len() <= INLINE_BLOB_MAX_BYTES {
                        buf.push(TUPLE_TAG_TEXT);
                        buf.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
                        buf.extend_from_slice(bytes);
                    } else {
                        let desc = txn_mgr.alloc_overflow_chain(txn_id, bytes)?;
                        buf.push(TUPLE_TAG_OVERFLOW_TEXT);
                        buf.extend_from_slice(&desc.to_bytes());
                    }
                }
                Value::Bool(b) => {
                    buf.push(TUPLE_TAG_BOOL);
                    buf.push(u8::from(*b));
                }
                Value::Bytes(b) => {
                    if b.len() <= INLINE_BLOB_MAX_BYTES {
                        buf.push(TUPLE_TAG_BYTES);
                        buf.extend_from_slice(&(b.len() as u16).to_le_bytes());
                        buf.extend_from_slice(b);
                    } else {
                        let desc = txn_mgr.alloc_overflow_chain(txn_id, b)?;
                        buf.push(TUPLE_TAG_OVERFLOW_BYTES);
                        buf.extend_from_slice(&desc.to_bytes());
                    }
                }
                Value::Float(f) => {
                    buf.push(TUPLE_TAG_FLOAT);
                    buf.extend_from_slice(&f.0.to_bits().to_le_bytes());
                }
                Value::Uuid(b) => {
                    buf.push(TUPLE_TAG_UUID);
                    buf.extend_from_slice(b);
                }
                Value::BlobRef(head, total, crc) => {
                    buf.push(TUPLE_TAG_OVERFLOW_BLOB);
                    buf.extend_from_slice(&head.to_le_bytes());
                    buf.extend_from_slice(&total.to_le_bytes());
                    buf.extend_from_slice(&crc.to_le_bytes());
                }
                Value::Param(_) => unreachable!("unbound parameter reached the row codec"),
            }
        }

        if buf.len() > MAX_INLINE_TUPLE_BYTES {
            let desc = txn_mgr.alloc_overflow_chain(txn_id, &buf)?;
            let mut wrapped = Vec::with_capacity(3 + OVERFLOW_DESCRIPTOR_LEN);
            wrapped.extend_from_slice(&(values.len() as u16).to_le_bytes());
            wrapped.push(TUPLE_TAG_OVERFLOW_TUPLE);
            wrapped.extend_from_slice(&desc.to_bytes());
            return Ok(wrapped);
        }

        Ok(buf)
    }

    pub fn deserialize_txn(buf: &[u8], txn_mgr: &TxnManager) -> Result<Vec<Value>> {
        if buf.len() < 2 {
            return Err(Error::PageCorrupted("Tuple buffer too short".to_string()));
        }
        let count = u16::from_le_bytes(buf[0..2].try_into().unwrap()) as usize;
        let mut pos = 2;
        let mut values = Vec::with_capacity(count);
        for _ in 0..count {
            if pos >= buf.len() {
                return Err(Error::PageCorrupted("Truncated tuple tag".to_string()));
            }
            let tag = buf[pos];
            pos += 1;
            match tag {
                TUPLE_TAG_NULL => values.push(Value::Null),
                TUPLE_TAG_INT64 => {
                    if pos + 8 > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Int64 in tuple".to_string()));
                    }
                    let n = i64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
                    pos += 8;
                    values.push(Value::Int64(n));
                }
                TUPLE_TAG_TEXT => {
                    if pos + 2 > buf.len() {
                        return Err(Error::PageCorrupted(
                            "Truncated Text length in tuple".to_string(),
                        ));
                    }
                    let len = u16::from_le_bytes(buf[pos..pos + 2].try_into().unwrap()) as usize;
                    pos += 2;
                    if pos + len > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Text in tuple".to_string()));
                    }
                    let s = String::from_utf8(buf[pos..pos + len].to_vec())
                        .map_err(|e| Error::PageCorrupted(e.to_string()))?;
                    pos += len;
                    values.push(Value::Text(s));
                }
                TUPLE_TAG_BOOL => {
                    if pos >= buf.len() {
                        return Err(Error::PageCorrupted("Truncated Bool in tuple".to_string()));
                    }
                    values.push(Value::Bool(buf[pos] != 0));
                    pos += 1;
                }
                TUPLE_TAG_BYTES => {
                    if pos + 2 > buf.len() {
                        return Err(Error::PageCorrupted(
                            "Truncated Bytes length in tuple".to_string(),
                        ));
                    }
                    let len = u16::from_le_bytes(buf[pos..pos + 2].try_into().unwrap()) as usize;
                    pos += 2;
                    if pos + len > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Bytes in tuple".to_string()));
                    }
                    values.push(Value::Bytes(buf[pos..pos + len].to_vec()));
                    pos += len;
                }
                TUPLE_TAG_FLOAT => {
                    if pos + 8 > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Float in tuple".to_string()));
                    }
                    let bits = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
                    pos += 8;
                    values.push(Value::Float(mitrdb_query::F64(f64::from_bits(bits))));
                }
                TUPLE_TAG_UUID => {
                    if pos + 16 > buf.len() {
                        return Err(Error::PageCorrupted("Truncated Uuid in tuple".to_string()));
                    }
                    let mut b = [0u8; 16];
                    b.copy_from_slice(&buf[pos..pos + 16]);
                    pos += 16;
                    values.push(Value::Uuid(b));
                }
                TUPLE_TAG_OVERFLOW_TEXT => {
                    if pos + OVERFLOW_DESCRIPTOR_LEN > buf.len() {
                        return Err(Error::PageCorrupted(
                            "Truncated overflow Text descriptor".to_string(),
                        ));
                    }
                    let desc =
                        OverflowDescriptor::from_bytes(&buf[pos..pos + OVERFLOW_DESCRIPTOR_LEN])?;
                    pos += OVERFLOW_DESCRIPTOR_LEN;
                    let raw = txn_mgr.read_overflow_chain(&desc)?;
                    let s =
                        String::from_utf8(raw).map_err(|e| Error::PageCorrupted(e.to_string()))?;
                    values.push(Value::Text(s));
                }
                TUPLE_TAG_OVERFLOW_BYTES => {
                    if pos + OVERFLOW_DESCRIPTOR_LEN > buf.len() {
                        return Err(Error::PageCorrupted(
                            "Truncated overflow Bytes descriptor".to_string(),
                        ));
                    }
                    let desc =
                        OverflowDescriptor::from_bytes(&buf[pos..pos + OVERFLOW_DESCRIPTOR_LEN])?;
                    pos += OVERFLOW_DESCRIPTOR_LEN;
                    let raw = txn_mgr.read_overflow_chain(&desc)?;
                    values.push(Value::Bytes(raw));
                }
                TUPLE_TAG_OVERFLOW_TUPLE => {
                    if pos + OVERFLOW_DESCRIPTOR_LEN > buf.len() {
                        return Err(Error::PageCorrupted(
                            "Truncated overflow Tuple descriptor".to_string(),
                        ));
                    }
                    let desc =
                        OverflowDescriptor::from_bytes(&buf[pos..pos + OVERFLOW_DESCRIPTOR_LEN])?;
                    let inner = txn_mgr.read_overflow_chain(&desc)?;
                    return Self::deserialize(&inner);
                }
                TUPLE_TAG_OVERFLOW_BLOB => {
                    if pos + OVERFLOW_DESCRIPTOR_V2_LEN > buf.len() {
                        return Err(Error::PageCorrupted(
                            "Truncated overflow Blob descriptor".to_string(),
                        ));
                    }
                    let head = u64::from_le_bytes(buf[pos..pos + 8].try_into().unwrap());
                    let total = u64::from_le_bytes(buf[pos + 8..pos + 16].try_into().unwrap());
                    let crc = u32::from_le_bytes(buf[pos + 16..pos + 20].try_into().unwrap());
                    pos += OVERFLOW_DESCRIPTOR_V2_LEN;
                    values.push(Value::BlobRef(head, total, crc));
                }
                other => {
                    return Err(Error::PageCorrupted(format!(
                        "Unknown tuple value tag: {}",
                        other
                    )));
                }
            }
        }
        Ok(values)
    }

    pub fn deserialize_for_table_txn(
        buf: &[u8],
        expected_cols: usize,
        txn_mgr: &TxnManager,
    ) -> Result<Vec<Value>> {
        let mut values = Self::deserialize_txn(buf, txn_mgr)?;
        if values.len() < expected_cols {
            values.resize(expected_cols, Value::Null);
        }
        Ok(values)
    }
}

pub struct Executor;

impl Executor {
    pub const fn new() -> Self {
        Executor
    }

    pub fn execute(&self) -> Result<()> {
        Ok(())
    }

    pub fn execute_plan(
        &self,
        plan: PhysicalPlan,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        active_txn: &mut Option<TxnId>,
    ) -> Result<ExecutionResult> {
        self.execute_plan_with_isolation(
            plan,
            catalog,
            txn_mgr,
            active_txn,
            IsolationLevel::SnapshotIsolation,
        )
    }

    fn format_explain_plan(plan: &PhysicalPlan) -> String {
        match plan {
            PhysicalPlan::IndexScan {
                schema,
                index,
                top_n,
                ..
            } => {
                if *top_n {
                    format!(
                        "IndexScan(table={}, index={}, column={}, top_n=true)",
                        schema.name, index.name, index.column_name
                    )
                } else {
                    format!(
                        "IndexScan(table={}, index={}, column={})",
                        schema.name, index.name, index.column_name
                    )
                }
            }
            PhysicalPlan::IndexRangeScan {
                schema,
                index,
                ranges,
                top_n,
                ..
            } => {
                if *top_n {
                    format!(
                        "IndexRangeScan(table={}, index={}, column={}, ranges={}, top_n=true)",
                        schema.name,
                        index.name,
                        index.column_name,
                        ranges.len()
                    )
                } else {
                    format!(
                        "IndexRangeScan(table={}, index={}, column={}, ranges={})",
                        schema.name,
                        index.name,
                        index.column_name,
                        ranges.len()
                    )
                }
            }
            PhysicalPlan::IndexOrderedScan {
                schema,
                index,
                ranges,
                descending,
                limit,
                offset,
                ..
            } => format!(
                "IndexOrderedScan(table={}, index={}, column={}, dir={}, ranges={}, limit={:?}, offset={})",
                schema.name,
                index.name,
                index.column_name,
                if *descending { "DESC" } else { "ASC" },
                ranges.len(),
                limit,
                offset
            ),
            PhysicalPlan::SeqScan { schema, top_n, .. } => {
                if *top_n {
                    format!("SeqScan(table={}, top_n=true)", schema.name)
                } else {
                    format!("SeqScan(table={})", schema.name)
                }
            }
            PhysicalPlan::Aggregate {
                input, aggregates, ..
            } => {
                let funcs: Vec<&str> = aggregates.iter().map(|a| a.output_name.as_str()).collect();
                format!(
                    "Aggregate(funcs=[{}], input={})",
                    funcs.join(", "),
                    Self::format_explain_plan(input)
                )
            }
            PhysicalPlan::GroupAggregate {
                input,
                group_by,
                aggregates,
                having,
                order_by,
                limit,
                ..
            } => {
                let funcs: Vec<&str> = aggregates.iter().map(|a| a.output_name.as_str()).collect();
                format!(
                    "GroupAggregate(group_cols={:?}, funcs=[{}], having={}, top_n={}, input={})",
                    group_by,
                    funcs.join(", "),
                    having.is_some(),
                    !order_by.is_empty() && limit.is_some(),
                    Self::format_explain_plan(input)
                )
            }
            PhysicalPlan::Distinct {
                input,
                limit,
                offset,
            } => {
                format!(
                    "Distinct(limit={:?}, offset={}, input={})",
                    limit,
                    offset,
                    Self::format_explain_plan(input)
                )
            }
            PhysicalPlan::Union {
                left,
                right,
                all,
                limit,
                offset,
                ..
            } => {
                format!(
                    "Union(all={}, limit={:?}, offset={}, left={}, right={})",
                    all,
                    limit,
                    offset,
                    Self::format_explain_plan(left),
                    Self::format_explain_plan(right)
                )
            }
            PhysicalPlan::NestedLoopJoin {
                join_type,
                left_schema,
                right_schema,
                left,
                right,
                limit,
                offset,
                ..
            } => {
                format!(
                    "NestedLoopJoin(type={:?}, left={}, right={}, limit={:?}, offset={}, left_input={}, right_input={})",
                    join_type,
                    left_schema.name,
                    right_schema.name,
                    limit,
                    offset,
                    Self::format_explain_plan(left),
                    Self::format_explain_plan(right)
                )
            }
            PhysicalPlan::AlterTableAddColumn { table_name, column } => {
                format!(
                    "AlterTableAddColumn(table={}, column={})",
                    table_name, column.name
                )
            }
            PhysicalPlan::AlterTableRenameColumn {
                table_name,
                old_name,
                new_name,
            } => {
                format!(
                    "AlterTableRenameColumn(table={}, old={}, new={})",
                    table_name, old_name, new_name
                )
            }
            other => format!("{:?}", other),
        }
    }

    fn idx_overflow_key(head: &[u8], n: u16) -> Vec<u8> {
        let mut k = Vec::with_capacity(head.len() + 3);
        k.push(OVERFLOW_KEY_TAG);
        k.extend_from_slice(head);
        k.extend_from_slice(&n.to_be_bytes());
        k
    }

    fn idx_split_chunks(key_len: usize, pks: &[Vec<u8>]) -> Vec<(usize, usize)> {
        let budget = IDX_CHUNK_BUDGET.saturating_sub(key_len + 64).max(256);
        let mut out = Vec::new();
        let mut start = 0usize;
        let mut size = 3usize;
        for (i, pk) in pks.iter().enumerate() {
            let add = 2 + pk.len();
            if i > start && size + add > budget {
                out.push((start, i));
                start = i;
                size = 3;
            }
            size += add;
        }
        if start < pks.len() {
            out.push((start, pks.len()));
        }
        out
    }

    /// Entries (head first, then overflow chunks) for one index key.
    fn idx_encode_entries(key: &[u8], pks: &[Vec<u8>]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let plain = Self::encode_index_pks(pks);
        if plain.len() + 3 <= IDX_CHUNK_BUDGET.saturating_sub(key.len() + 64).max(256) {
            return Ok(vec![(key.to_vec(), plain)]);
        }
        let chunks = Self::idx_split_chunks(key.len(), pks);
        if chunks.len() <= 1 {
            return Ok(vec![(key.to_vec(), plain)]);
        }
        if chunks.len() - 1 > u16::MAX as usize {
            return Err(Error::OutOfSpace);
        }
        let mut out = Vec::with_capacity(chunks.len());
        let (s0, e0) = chunks[0];
        let mut head = vec![CHUNKED_PK_TAG];
        head.extend_from_slice(&((chunks.len() - 1) as u16).to_le_bytes());
        head.extend_from_slice(&Self::encode_index_pks(&pks[s0..e0]));
        out.push((key.to_vec(), head));
        for (i, &(s, e)) in chunks.iter().enumerate().skip(1) {
            out.push((
                Self::idx_overflow_key(key, i as u16),
                Self::encode_index_pks(&pks[s..e]),
            ));
        }
        Ok(out)
    }

    /// Decodes a head value (plain, multi, or chunked). `raw` collects the stored
    /// values (head first, then overflow chunks) when the caller wants to rewrite.
    fn idx_decode_entry(
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        tree: &Arc<mitrdb_txn::BPlusTree>,
        key: &[u8],
        head: &[u8],
        mut raw: Option<&mut Vec<Vec<u8>>>,
    ) -> Result<Vec<Vec<u8>>> {
        if head.first() != Some(&CHUNKED_PK_TAG) {
            return Self::decode_index_pks(head);
        }
        if head.len() < 3 {
            return Err(Error::PageCorrupted(
                "Truncated chunked index entry".to_string(),
            ));
        }
        let n = u16::from_le_bytes([head[1], head[2]]);
        let mut pks = Self::decode_index_pks(&head[3..])?;
        if let Some(r) = raw.as_deref_mut() {
            r.push(head.to_vec());
        }
        for i in 1..=n {
            let okey = Self::idx_overflow_key(key, i);
            let v = txn_mgr
                .get(txn_id, tree, &okey)?
                .ok_or_else(|| Error::PageCorrupted("Missing index overflow chunk".to_string()))?;
            pks.extend(Self::decode_index_pks(&v)?);
            if let Some(r) = raw.as_deref_mut() {
                r.push(v);
            }
        }
        Ok(pks)
    }

    /// (all PKs, stored raw values) for an index key; both empty if the key is absent.
    fn idx_read_all(
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        tree: &Arc<mitrdb_txn::BPlusTree>,
        key: &[u8],
    ) -> Result<(Vec<Vec<u8>>, Vec<Vec<u8>>)> {
        let mut raw = Vec::new();
        match txn_mgr.get(txn_id, tree, key)? {
            None => Ok((Vec::new(), raw)),
            Some(head) => {
                let pks =
                    Self::idx_decode_entry(txn_mgr, txn_id, tree, key, &head, Some(&mut raw))?;
                Ok((pks, raw))
            }
        }
    }

    /// Writes only the chunks that changed; removes leftover overflow chunks.
    /// Empty `pks` deletes the whole entry.
    fn idx_write_all(
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        tree: &Arc<mitrdb_txn::BPlusTree>,
        key: &[u8],
        pks: &[Vec<u8>],
        old_raw: &[Vec<u8>],
    ) -> Result<()> {
        let new_len = if pks.is_empty() {
            let _ = txn_mgr.delete(txn_id, tree, key)?;
            1
        } else {
            let entries = Self::idx_encode_entries(key, pks)?;
            for (i, (k, v)) in entries.iter().enumerate() {
                if old_raw.get(i) != Some(v) {
                    txn_mgr.put(txn_id, tree, k, v)?;
                }
            }
            entries.len()
        };
        for i in new_len..old_raw.len() {
            let _ = txn_mgr.delete(txn_id, tree, &Self::idx_overflow_key(key, i as u16))?;
        }
        Ok(())
    }

    fn encode_index_pks(pks: &[Vec<u8>]) -> Vec<u8> {
        if pks.len() == 1 {
            return pks[0].clone();
        }
        let mut out = vec![MULTI_PK_TAG];
        out.extend_from_slice(&(pks.len() as u16).to_le_bytes());
        for pk in pks {
            out.extend_from_slice(&(pk.len() as u16).to_le_bytes());
            out.extend_from_slice(pk);
        }
        out
    }

    fn decode_index_pks(buf: &[u8]) -> Result<Vec<Vec<u8>>> {
        if buf.is_empty() {
            return Ok(Vec::new());
        }
        if buf[0] != MULTI_PK_TAG {
            return Ok(vec![buf.to_vec()]);
        }
        if buf.len() < 3 {
            return Err(Error::PageCorrupted(
                "Truncated multi-PK index entry".to_string(),
            ));
        }
        let count = u16::from_le_bytes(buf[1..3].try_into().unwrap()) as usize;
        let mut pos = 3;
        let mut pks = Vec::with_capacity(count);
        for _ in 0..count {
            if pos + 2 > buf.len() {
                return Err(Error::PageCorrupted(
                    "Truncated PK length in index entry".to_string(),
                ));
            }
            let len = u16::from_le_bytes(buf[pos..pos + 2].try_into().unwrap()) as usize;
            pos += 2;
            if pos + len > buf.len() {
                return Err(Error::PageCorrupted(
                    "Truncated PK bytes in index entry".to_string(),
                ));
            }
            pks.push(buf[pos..pos + len].to_vec());
            pos += len;
        }
        Ok(pks)
    }

    pub fn execute_plan_with_isolation(
        &self,
        plan: PhysicalPlan,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        active_txn: &mut Option<TxnId>,
        default_isolation: IsolationLevel,
    ) -> Result<ExecutionResult> {
        if active_txn.is_some()
            && matches!(
                plan,
                PhysicalPlan::CreateTable { .. }
                    | PhysicalPlan::DropTable { .. }
                    | PhysicalPlan::CreateIndex { .. }
                    | PhysicalPlan::DropIndex { .. }
                    | PhysicalPlan::AlterTableAddColumn { .. }
                    | PhysicalPlan::AlterTableRenameColumn { .. }
                    | PhysicalPlan::AlterTableDropColumn { .. }
                    | PhysicalPlan::AlterTableSetNullable { .. }
                    | PhysicalPlan::AlterTableSetNotNull { .. }
                    | PhysicalPlan::AlterTableChangeType { .. }
            )
        {
            return Err(Error::TransactionError(
                "DDL (CREATE/DROP/ALTER) is not allowed inside a transaction; COMMIT or ROLLBACK first"
                    .to_string(),
            ));
        }
        match plan {
            PhysicalPlan::Begin => {
                if active_txn.is_some() {
                    return Err(Error::TransactionError(
                        "Transaction already active".to_string(),
                    ));
                }
                let tid = txn_mgr.begin_with_isolation(default_isolation)?;
                *active_txn = Some(tid);
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::Commit => {
                let tid = active_txn.take().ok_or_else(|| {
                    Error::TransactionError("No active transaction to commit".to_string())
                })?;
                Self::commit_or_abort(txn_mgr, tid)?;
                catalog.sync_roots()?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::Rollback => {
                let tid = active_txn.take().ok_or_else(|| {
                    Error::TransactionError("No active transaction to roll back".to_string())
                })?;
                txn_mgr.abort(tid)?;
                catalog.sync_roots()?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::Savepoint(name) => {
                let tid = (*active_txn).ok_or_else(|| {
                    Error::TransactionError("SAVEPOINT requires an active transaction".to_string())
                })?;
                txn_mgr.savepoint(tid, &name)?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::ReleaseSavepoint(name) => {
                let tid = (*active_txn).ok_or_else(|| {
                    Error::TransactionError("RELEASE requires an active transaction".to_string())
                })?;
                txn_mgr.release_savepoint(tid, &name)?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::RollbackTo(name) => {
                let tid = (*active_txn).ok_or_else(|| {
                    Error::TransactionError(
                        "ROLLBACK TO requires an active transaction".to_string(),
                    )
                })?;
                if let Err(e) = txn_mgr.rollback_to_savepoint(tid, &name) {
                    if !e.to_string().contains("no such savepoint") && txn_mgr.abort(tid).is_ok() {
                        *active_txn = None;
                    }
                    return Err(e);
                }
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::Checkpoint => {
                if active_txn.is_none() && txn_mgr.active_txn_count() == 0 {
                    catalog.sync_roots()?;
                }
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::Explain(inner) => {
                let desc = Self::format_explain_plan(&inner);
                Ok(ExecutionResult::Explained(desc))
            }
            PhysicalPlan::CreateTable {
                name,
                columns,
                if_not_exists,
            } => {
                if if_not_exists && catalog.get_table_schema(&name)?.is_some() {
                    return Ok(ExecutionResult::Affected(0));
                }
                catalog.create_table(&name, columns)?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::DropTable { name } => {
                let mut dropped_trees = Vec::new();
                let _guard = if let Some(schema) = catalog.get_table_schema(&name)? {
                    Some(DdlTableLockGuard::acquire(txn_mgr, schema.table_id)?)
                } else {
                    None
                };
                if let Some(schema) = catalog.get_table_schema(&name)? {
                    if let Some(t) = catalog.table_tree(schema.table_id) {
                        dropped_trees.push(t);
                    }
                    for idx_meta in catalog.get_table_indexes(schema.table_id) {
                        if let Some(it) = catalog.index_tree(idx_meta.index_id) {
                            dropped_trees.push(it);
                        }
                    }
                }
                txn_mgr.purge_trees_state(&dropped_trees).map_err(|_| {
                    Error::WriteConflict(format!(
                        "Cannot drop table '{}' while referenced by an active transaction",
                        name
                    ))
                })?;
                catalog.drop_table(&name)?;
                txn_mgr.purge_trees_state(&dropped_trees)?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::CreateIndex {
                index_name,
                table_name,
                column_name,
                unique,
                if_not_exists,
                predicate,
            } => {
                if if_not_exists && catalog.get_index_by_name(&index_name).is_some() {
                    return Ok(ExecutionResult::Affected(0));
                }
                let mut staged_entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                let schema_opt = catalog.get_table_schema(&table_name)?;
                let _guard = if let Some(ref schema) = schema_opt {
                    Some(DdlTableLockGuard::acquire(txn_mgr, schema.table_id)?)
                } else {
                    None
                };
                if let Some(schema) = schema_opt {
                    if let Some(pred) = &predicate
                        && !schema.columns.iter().any(|c| c.name == pred.column)
                    {
                        return Err(Error::TransactionError(format!(
                            "Predicate column '{}' does not exist on table '{}'",
                            pred.column, table_name
                        )));
                    }
                    let mut table_trees = Vec::new();
                    if let Some(table_tree) = catalog.table_tree(schema.table_id) {
                        table_trees.push(table_tree);
                    }
                    for idx_meta in catalog.get_table_indexes(schema.table_id) {
                        if let Some(it) = catalog.index_tree(idx_meta.index_id) {
                            table_trees.push(it);
                        }
                    }
                    if table_trees
                        .iter()
                        .any(|t| txn_mgr.has_active_tree_references(t))
                    {
                        return Err(Error::WriteConflict(format!(
                            "Cannot create index '{}' on table '{}' while referenced by an active transaction",
                            index_name, table_name
                        )));
                    }
                    if let Some(col_pos) = Self::idx_cols(&schema, &column_name)
                        && let Some(table_tree) = catalog.table_tree(schema.table_id)
                    {
                        let pk_idx = Self::primary_key_index(&schema);
                        let mut key_map: std::collections::BTreeMap<Vec<u8>, Vec<Vec<u8>>> =
                            std::collections::BTreeMap::new();
                        for (_pk, row_bytes) in table_tree.range_scan(None, None)? {
                            let tuple = Tuple::deserialize_for_table_txn(
                                &row_bytes,
                                schema.columns.len(),
                                txn_mgr,
                            )?;
                            if !Self::predicate_matches(&schema, &tuple, &predicate) {
                                continue;
                            }
                            let pk_bytes = tuple[pk_idx].to_key_bytes();
                            let idx_key = Self::ikey(&col_pos, &tuple);
                            let pks = key_map.entry(idx_key).or_default();
                            if unique
                                && !col_pos.iter().any(|&i| matches!(tuple[i], Value::Null))
                                && pks.iter().any(|existing_pk| existing_pk != &pk_bytes)
                            {
                                return Err(Error::WriteConflict(format!(
                                    "Duplicate key violates unique index '{}'",
                                    index_name
                                )));
                            }
                            if !pks.contains(&pk_bytes) {
                                pks.push(pk_bytes);
                                pks.sort();
                            }
                        }
                        for (k, pks) in key_map {
                            staged_entries.extend(Self::idx_encode_entries(&k, &pks)?);
                        }
                    }
                }
                let index_id = catalog.create_index(
                    &index_name,
                    &table_name,
                    &column_name,
                    unique,
                    predicate.clone(),
                )?;
                if !staged_entries.is_empty()
                    && let Err(e) = catalog.populate_index_entries(index_id, &staged_entries)
                {
                    let _ = catalog.drop_index(&index_name);
                    return Err(e);
                }
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::DropIndex { index_name } => {
                let meta = catalog.get_index_by_name(&index_name).ok_or_else(|| {
                    Error::TransactionError(format!("Index '{}' does not exist", index_name))
                })?;
                let _guard = DdlTableLockGuard::acquire(txn_mgr, meta.table_id)?;
                let idx_tree = catalog.index_tree(meta.index_id);
                if let Some(ref t) = idx_tree
                    && txn_mgr.has_active_tree_references(t)
                {
                    return Err(Error::WriteConflict(format!(
                        "Cannot drop index '{}' while referenced by an active transaction",
                        index_name
                    )));
                }
                catalog.drop_index(&index_name)?;
                if let Some(t) = idx_tree {
                    txn_mgr.purge_trees_state(&[t])?;
                }
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::AlterTableAddColumn { table_name, column } => {
                let _guard = if let Some(schema) = catalog.get_table_schema(&table_name)? {
                    Some(DdlTableLockGuard::acquire(txn_mgr, schema.table_id)?)
                } else {
                    None
                };
                if let Some(schema) = catalog.get_table_schema(&table_name)? {
                    let mut table_trees = Vec::new();
                    if let Some(table_tree) = catalog.table_tree(schema.table_id) {
                        table_trees.push(table_tree);
                    }
                    for idx_meta in catalog.get_table_indexes(schema.table_id) {
                        if let Some(it) = catalog.index_tree(idx_meta.index_id) {
                            table_trees.push(it);
                        }
                    }
                    if table_trees
                        .iter()
                        .any(|t| txn_mgr.has_active_tree_references(t))
                    {
                        return Err(Error::WriteConflict(format!(
                            "Cannot alter table '{}' while referenced by an active transaction",
                            table_name
                        )));
                    }
                }
                catalog.add_column(&table_name, column)?;
                catalog.sync_roots()?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::AlterTableRenameColumn {
                table_name,
                old_name,
                new_name,
            } => {
                let _guard = if let Some(schema) = catalog.get_table_schema(&table_name)? {
                    Some(DdlTableLockGuard::acquire(txn_mgr, schema.table_id)?)
                } else {
                    None
                };
                if let Some(schema) = catalog.get_table_schema(&table_name)? {
                    let mut table_trees = Vec::new();
                    if let Some(table_tree) = catalog.table_tree(schema.table_id) {
                        table_trees.push(table_tree);
                    }
                    for idx_meta in catalog.get_table_indexes(schema.table_id) {
                        if let Some(it) = catalog.index_tree(idx_meta.index_id) {
                            table_trees.push(it);
                        }
                    }
                    if table_trees
                        .iter()
                        .any(|t| txn_mgr.has_active_tree_references(t))
                    {
                        return Err(Error::WriteConflict(format!(
                            "Cannot alter table '{}' while referenced by an active transaction",
                            table_name
                        )));
                    }
                }
                catalog.rename_column(&table_name, &old_name, &new_name)?;
                catalog.sync_roots()?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::AlterTableDropColumn {
                table_name,
                column_name,
            } => {
                let _guard = if let Some(schema) = catalog.get_table_schema(&table_name)? {
                    Some(DdlTableLockGuard::acquire(txn_mgr, schema.table_id)?)
                } else {
                    None
                };
                if let Some(schema) = catalog.get_table_schema(&table_name)? {
                    let mut table_trees = Vec::new();
                    if let Some(table_tree) = catalog.table_tree(schema.table_id) {
                        table_trees.push(table_tree);
                    }
                    for idx_meta in catalog.get_table_indexes(schema.table_id) {
                        if let Some(it) = catalog.index_tree(idx_meta.index_id) {
                            table_trees.push(it);
                        }
                    }
                    if table_trees
                        .iter()
                        .any(|t| txn_mgr.has_active_tree_references(t))
                    {
                        return Err(Error::WriteConflict(format!(
                            "Cannot alter table '{}' while referenced by an active transaction",
                            table_name
                        )));
                    }
                }
                catalog.drop_column(&table_name, &column_name)?;
                catalog.sync_roots()?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::AlterTableSetNullable {
                table_name,
                column_name,
            } => {
                let _guard = if let Some(schema) = catalog.get_table_schema(&table_name)? {
                    Some(DdlTableLockGuard::acquire(txn_mgr, schema.table_id)?)
                } else {
                    None
                };
                if let Some(schema) = catalog.get_table_schema(&table_name)? {
                    let mut table_trees = Vec::new();
                    if let Some(table_tree) = catalog.table_tree(schema.table_id) {
                        table_trees.push(table_tree);
                    }
                    for idx_meta in catalog.get_table_indexes(schema.table_id) {
                        if let Some(it) = catalog.index_tree(idx_meta.index_id) {
                            table_trees.push(it);
                        }
                    }
                    if table_trees
                        .iter()
                        .any(|t| txn_mgr.has_active_tree_references(t))
                    {
                        return Err(Error::WriteConflict(format!(
                            "Cannot alter table '{}' while referenced by an active transaction",
                            table_name
                        )));
                    }
                }
                catalog.set_nullable(&table_name, &column_name)?;
                catalog.sync_roots()?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::AlterTableSetNotNull {
                table_name,
                column_name,
                default_value,
            } => {
                let schema = catalog.get_table_schema(&table_name)?.ok_or_else(|| {
                    Error::TransactionError(format!("Table '{}' not found", table_name))
                })?;
                let _guard = DdlTableLockGuard::acquire(txn_mgr, schema.table_id)?;
                let col_pos = schema
                    .columns
                    .iter()
                    .position(|c| !c.is_dropped() && c.name.eq_ignore_ascii_case(&column_name))
                    .ok_or_else(|| {
                        Error::TransactionError(format!(
                            "Column '{}' not found in table '{}'",
                            column_name, table_name
                        ))
                    })?;
                let tree = catalog.table_tree(schema.table_id).ok_or_else(|| {
                    Error::TransactionError("Table storage B+Tree not initialized".to_string())
                })?;
                let mut table_trees = vec![tree.clone()];
                for idx_meta in catalog.get_table_indexes(schema.table_id) {
                    if let Some(it) = catalog.index_tree(idx_meta.index_id) {
                        table_trees.push(it);
                    }
                }
                if table_trees
                    .iter()
                    .any(|t| txn_mgr.has_active_tree_references(t))
                {
                    return Err(Error::WriteConflict(format!(
                        "Cannot alter table '{}' while referenced by an active transaction",
                        table_name
                    )));
                }
                // Validate default type compatibility if provided
                if let Some(ref def_val) = default_value {
                    let col_def = &schema.columns[col_pos];
                    let type_matches = match (&col_def.data_type, def_val) {
                        (DataType::Int64, Value::Int64(_)) => true,
                        (DataType::Timestamp, Value::Int64(_)) => true,
                        (DataType::Text, Value::Text(_)) => true,
                        (DataType::Bool, Value::Bool(_)) => true,
                        (DataType::Bytes, Value::Bytes(_)) => true,
                        (DataType::Float, Value::Float(f)) => !f.0.is_nan(),
                        _ => false,
                    };
                    if !type_matches {
                        return Err(Error::TransactionError(format!(
                            "Default value type {:?} does not match column '{}' type {:?}",
                            def_val, column_name, col_def.data_type
                        )));
                    }
                }

                // Atomic: backfill default value if provided, or validate no NULLs exist.
                let pk_idx = Self::primary_key_index(&schema);
                let tid = txn_mgr.begin_with_isolation(default_isolation)?;
                let res: Result<()> = (|| {
                    let mut updates = Vec::new();
                    for (pk, row_bytes) in txn_mgr.scan_unlocked(tid, &tree)? {
                        let mut tuple = Tuple::deserialize_for_table_txn(
                            &row_bytes,
                            schema.columns.len(),
                            txn_mgr,
                        )?;
                        if matches!(tuple.get(col_pos), Some(Value::Null)) {
                            if let Some(ref def_val) = default_value {
                                tuple[col_pos] = def_val.clone();
                                updates.push((pk, Tuple::serialize_txn(&tuple, txn_mgr, tid)?));
                            } else {
                                return Err(Error::TransactionError(format!(
                                    "Cannot set NOT NULL on '{}.{}': row with primary key {:?} has NULL",
                                    table_name,
                                    column_name,
                                    tuple.get(pk_idx)
                                )));
                            }
                        }
                    }
                    for (pk, new_bytes) in updates {
                        txn_mgr.put(tid, &tree, &pk, &new_bytes)?;
                    }
                    Ok(())
                })();
                if let Err(e) = res {
                    let _ = txn_mgr.abort(tid);
                    return Err(e);
                }
                Self::commit_or_abort(txn_mgr, tid)?;
                catalog.set_not_null(&table_name, &column_name)?;
                catalog.sync_roots()?;
                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::AlterTableChangeType {
                table_name,
                column_name,
                new_type,
            } => {
                let schema = catalog.get_table_schema(&table_name)?.ok_or_else(|| {
                    Error::TransactionError(format!("Table '{}' not found", table_name))
                })?;
                let _guard = DdlTableLockGuard::acquire(txn_mgr, schema.table_id)?;
                let tree = catalog.table_tree(schema.table_id).ok_or_else(|| {
                    Error::TransactionError("Table storage B+Tree not initialized".to_string())
                })?;
                let mut table_trees = vec![tree.clone()];
                for idx_meta in catalog.get_table_indexes(schema.table_id) {
                    if let Some(it) = catalog.index_tree(idx_meta.index_id) {
                        table_trees.push(it);
                    }
                }
                if table_trees
                    .iter()
                    .any(|t| txn_mgr.has_active_tree_references(t))
                {
                    return Err(Error::WriteConflict(format!(
                        "Cannot alter table '{}' while referenced by an active transaction",
                        table_name
                    )));
                }
                let (src_pos, shadow_pos) =
                    match catalog.prepare_type_shadow(&table_name, &column_name, new_type)? {
                        Some(p) => p,
                        None => return Ok(ExecutionResult::Ok),
                    };
                catalog.sync_roots()?;
                let schema = catalog.get_table_schema(&table_name)?.ok_or_else(|| {
                    Error::TransactionError(format!("Table '{}' not found", table_name))
                })?;
                let pk_idx = Self::primary_key_index(&schema);

                // Backfill the shadow column in one normal txn; any bad row aborts all of it.
                let tid = txn_mgr.begin_with_isolation(default_isolation)?;
                let fill: Result<()> = (|| {
                    for (pk, row_bytes) in txn_mgr.scan_unlocked(tid, &tree)? {
                        let mut tuple = Tuple::deserialize_for_table_txn(
                            &row_bytes,
                            schema.columns.len(),
                            txn_mgr,
                        )?;
                        match Self::cast_value(&tuple[src_pos], &new_type) {
                            Ok(v) => tuple[shadow_pos] = v,
                            Err(m) => {
                                return Err(Error::TransactionError(format!(
                                    "Cannot change type of '{}.{}': row with primary key {:?}: {}",
                                    table_name,
                                    column_name,
                                    tuple.get(pk_idx),
                                    m
                                )));
                            }
                        }
                        txn_mgr.put(
                            tid,
                            &tree,
                            &pk,
                            &Tuple::serialize_txn(&tuple, txn_mgr, tid)?,
                        )?;
                    }
                    Ok(())
                })();
                if let Err(e) = fill {
                    txn_mgr.abort(tid)?;
                    catalog.sync_roots()?;
                    return Err(e);
                }
                Self::commit_or_abort(txn_mgr, tid)?;
                catalog.sync_roots()?;

                // Verify: a row written meanwhile (source set, shadow still NULL) blocks the swap.
                let vtid = txn_mgr.begin_with_isolation(default_isolation)?;
                let verify: Result<()> = (|| {
                    for (_pk, row_bytes) in txn_mgr.scan_unlocked(vtid, &tree)? {
                        let tuple = Tuple::deserialize_for_table_txn(
                            &row_bytes,
                            schema.columns.len(),
                            txn_mgr,
                        )?;
                        if !matches!(tuple[src_pos], Value::Null)
                            && matches!(tuple[shadow_pos], Value::Null)
                        {
                            return Err(Error::TransactionError(format!(
                                "Table '{}' was written during type change of '{}'; retry",
                                table_name, column_name
                            )));
                        }
                    }
                    Ok(())
                })();
                let _ = txn_mgr.abort(vtid);
                verify?;
                let affected_indexes: Vec<(String, bool)> = catalog
                    .get_table_indexes(schema.table_id)
                    .into_iter()
                    .filter(|idx| idx.column_name.eq_ignore_ascii_case(&column_name))
                    .map(|idx| (idx.name, idx.unique))
                    .collect();

                for (idx_name, _) in &affected_indexes {
                    let idx_tree = catalog
                        .get_index_by_name(idx_name)
                        .and_then(|m| catalog.index_tree(m.index_id));
                    catalog.drop_index(idx_name)?;
                    if let Some(t) = idx_tree {
                        txn_mgr.purge_trees_state(&[t])?;
                    }
                }

                catalog.commit_type_swap(&table_name, &column_name, src_pos, shadow_pos)?;
                catalog.sync_roots()?;

                if !affected_indexes.is_empty() {
                    let refreshed_schema =
                        catalog.get_table_schema(&table_name)?.ok_or_else(|| {
                            Error::TransactionError(format!("Table '{}' not found", table_name))
                        })?;
                    let target_col_pos = refreshed_schema
                        .columns
                        .iter()
                        .position(|c| !c.is_dropped() && c.name.eq_ignore_ascii_case(&column_name))
                        .ok_or_else(|| {
                            Error::TransactionError(format!(
                                "Column '{}' not found after type swap",
                                column_name
                            ))
                        })?;
                    let pk_idx = Self::primary_key_index(&refreshed_schema);
                    let table_tree =
                        catalog
                            .table_tree(refreshed_schema.table_id)
                            .ok_or_else(|| {
                                Error::TransactionError("Table storage tree missing".to_string())
                            })?;

                    for (idx_name, unique) in affected_indexes {
                        let mut staged_entries = Vec::new();
                        let mut key_map: std::collections::BTreeMap<Vec<u8>, Vec<Vec<u8>>> =
                            std::collections::BTreeMap::new();

                        for (_pk, row_bytes) in table_tree.range_scan(None, None)? {
                            let tuple = Tuple::deserialize_for_table_txn(
                                &row_bytes,
                                refreshed_schema.columns.len(),
                                txn_mgr,
                            )?;
                            let pk_bytes = tuple[pk_idx].to_key_bytes();
                            let idx_key = tuple[target_col_pos].to_key_bytes();
                            let pks = key_map.entry(idx_key).or_default();
                            if unique
                                && !matches!(tuple[target_col_pos], Value::Null)
                                && pks.iter().any(|existing_pk| existing_pk != &pk_bytes)
                            {
                                return Err(Error::WriteConflict(format!(
                                    "Duplicate key violates unique index '{}'",
                                    idx_name
                                )));
                            }
                            if !pks.contains(&pk_bytes) {
                                pks.push(pk_bytes);
                                pks.sort();
                            }
                        }

                        for (k, pks) in key_map {
                            staged_entries.extend(Self::idx_encode_entries(&k, &pks)?);
                        }

                        let index_id = catalog.create_index(
                            &idx_name,
                            &table_name,
                            &column_name,
                            unique,
                            None,
                        )?;
                        if !staged_entries.is_empty() {
                            if let Err(e) =
                                catalog.populate_index_entries(index_id, &staged_entries)
                            {
                                let _ = catalog.drop_index(&idx_name);
                                return Err(e);
                            }
                        }
                    }
                    catalog.sync_roots()?;
                }

                Ok(ExecutionResult::Ok)
            }
            PhysicalPlan::Upsert {
                schema,
                values,
                conflict_cols,
                assignments,
                do_nothing,
            } => {
                let (tid, auto_commit) = Self::ensure_txn(txn_mgr, *active_txn, default_isolation)?;
                let mark = Self::stmt_mark(txn_mgr, tid, auto_commit);
                let res = self.exec_upsert(
                    catalog,
                    txn_mgr,
                    tid,
                    &schema,
                    &values,
                    &conflict_cols,
                    &assignments,
                    do_nothing,
                );
                let res = Self::stmt_rollback_on_err(txn_mgr, tid, mark, active_txn, res);
                if auto_commit {
                    match res {
                        Ok(_) => {
                            Self::commit_or_abort(txn_mgr, tid)?;
                            catalog.sync_roots()?;
                        }
                        Err(e) => {
                            txn_mgr.abort(tid)?;
                            catalog.sync_roots()?;
                            return Err(e);
                        }
                    }
                }
                res
            }
            PhysicalPlan::Insert { schema, values } => {
                let (tid, auto_commit) = Self::ensure_txn(txn_mgr, *active_txn, default_isolation)?;
                let mark = Self::stmt_mark(txn_mgr, tid, auto_commit);
                let res = self.exec_insert(catalog, txn_mgr, tid, &schema, &values);
                let res = Self::stmt_rollback_on_err(txn_mgr, tid, mark, active_txn, res);
                if auto_commit {
                    match res {
                        Ok(_) => {
                            Self::commit_or_abort(txn_mgr, tid)?;
                            catalog.sync_roots()?;
                        }
                        Err(e) => {
                            txn_mgr.abort(tid)?;
                            catalog.sync_roots()?;
                            return Err(e);
                        }
                    }
                }
                res
            }
            PhysicalPlan::InsertMany { schema, rows } => {
                let (tid, auto_commit) = Self::ensure_txn(txn_mgr, *active_txn, default_isolation)?;
                let mark = Self::stmt_mark(txn_mgr, tid, auto_commit);
                let res: Result<ExecutionResult> = if catalog
                    .get_table_indexes(schema.table_id)
                    .is_empty()
                {
                    self.exec_insert_many_no_index(catalog, txn_mgr, tid, &schema, &rows)
                } else {
                    let mut r: Result<ExecutionResult> = Ok(ExecutionResult::Affected(rows.len()));
                    for (inserted, values) in rows.iter().enumerate() {
                        if inserted % 64 == 63 {
                            if let Err(e) = txn_mgr.relieve_wal_pressure(WAL_PRESSURE_LIMIT_BYTES) {
                                r = Err(e);
                                break;
                            }
                        }
                        if let Err(e) = self.exec_insert(catalog, txn_mgr, tid, &schema, values) {
                            r = Err(e);
                            break;
                        }
                    }
                    r
                };
                let res = Self::stmt_rollback_on_err(txn_mgr, tid, mark, active_txn, res);
                if auto_commit {
                    match res {
                        Ok(_) => {
                            Self::commit_or_abort(txn_mgr, tid)?;
                            catalog.sync_roots()?;
                        }
                        Err(e) => {
                            txn_mgr.abort(tid)?;
                            catalog.sync_roots()?;
                            return Err(e);
                        }
                    }
                }
                res
            }
            PhysicalPlan::Update {
                schema,
                assignments,
                increments,
                filter,
            } => {
                let (tid, auto_commit) = Self::ensure_txn(txn_mgr, *active_txn, default_isolation)?;
                let mark = Self::stmt_mark(txn_mgr, tid, auto_commit);
                let res = self.exec_update(
                    catalog,
                    txn_mgr,
                    tid,
                    &schema,
                    &assignments,
                    &increments,
                    filter.as_ref(),
                );
                let res = Self::stmt_rollback_on_err(txn_mgr, tid, mark, active_txn, res);
                if auto_commit {
                    match res {
                        Ok(_) => {
                            Self::commit_or_abort(txn_mgr, tid)?;
                            catalog.sync_roots()?;
                        }
                        Err(e) => {
                            txn_mgr.abort(tid)?;
                            catalog.sync_roots()?;
                            return Err(e);
                        }
                    }
                }
                res
            }
            PhysicalPlan::SeqScan { .. }
            | PhysicalPlan::IndexScan { .. }
            | PhysicalPlan::IndexRangeScan { .. }
            | PhysicalPlan::IndexOrderedScan { .. }
            | PhysicalPlan::Aggregate { .. }
            | PhysicalPlan::GroupAggregate { .. }
            | PhysicalPlan::Distinct { .. }
            | PhysicalPlan::Union { .. }
            | PhysicalPlan::NestedLoopJoin { .. } => {
                let (tid, auto_commit) = Self::ensure_txn(txn_mgr, *active_txn, default_isolation)?;
                let res = self.exec_read_plan(plan, catalog, txn_mgr, tid);
                if auto_commit {
                    match res {
                        Ok(_) => {
                            Self::commit_or_abort(txn_mgr, tid)?;
                        }
                        Err(e) => {
                            txn_mgr.abort(tid)?;
                            return Err(e);
                        }
                    }
                }
                res
            }
            PhysicalPlan::Delete { schema, filter } => {
                let (tid, auto_commit) = Self::ensure_txn(txn_mgr, *active_txn, default_isolation)?;
                let mark = Self::stmt_mark(txn_mgr, tid, auto_commit);
                let res = self.exec_delete(catalog, txn_mgr, tid, &schema, filter.as_ref());
                let res = Self::stmt_rollback_on_err(txn_mgr, tid, mark, active_txn, res);
                if auto_commit {
                    match res {
                        Ok(_) => {
                            Self::commit_or_abort(txn_mgr, tid)?;
                            catalog.sync_roots()?;
                        }
                        Err(e) => {
                            txn_mgr.abort(tid)?;
                            catalog.sync_roots()?;
                            return Err(e);
                        }
                    }
                }
                res
            }
        }
    }

    fn exec_read_plan(
        &self,
        plan: PhysicalPlan,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        tid: TxnId,
    ) -> Result<ExecutionResult> {
        match plan {
            PhysicalPlan::SeqScan {
                schema,
                projection,
                filter,
                order_by,
                sort_keys,
                limit,
                offset,
                top_n,
            } => {
                Self::acquire_table_shared(txn_mgr, tid, schema.table_id)?;
                let effective_sort = if !sort_keys.is_empty() {
                    sort_keys
                } else {
                    order_by.into_iter().collect()
                };
                self.exec_seq_scan(
                    catalog,
                    txn_mgr,
                    tid,
                    &schema,
                    &projection,
                    filter.as_ref(),
                    &effective_sort,
                    limit,
                    offset,
                    top_n,
                )
            }
            PhysicalPlan::IndexScan {
                schema,
                index,
                lookup_value,
                projection,
                order_by,
                sort_keys,
                limit,
                offset,
                top_n,
            } => {
                Self::acquire_table_shared(txn_mgr, tid, schema.table_id)?;
                let effective_sort = if !sort_keys.is_empty() {
                    sort_keys
                } else {
                    order_by.into_iter().collect()
                };
                self.exec_index_scan(
                    catalog,
                    txn_mgr,
                    tid,
                    &schema,
                    index.index_id,
                    &lookup_value,
                    &projection,
                    &effective_sort,
                    limit,
                    offset,
                    top_n,
                )
            }
            PhysicalPlan::IndexRangeScan {
                schema,
                index,
                ranges,
                filter,
                projection,
                order_by,
                sort_keys,
                limit,
                offset,
                top_n,
            } => {
                Self::acquire_table_shared(txn_mgr, tid, schema.table_id)?;
                let effective_sort = if !sort_keys.is_empty() {
                    sort_keys
                } else {
                    order_by.into_iter().collect()
                };
                self.exec_index_range_scan(
                    catalog,
                    txn_mgr,
                    tid,
                    &schema,
                    index.index_id,
                    &ranges,
                    filter.as_ref(),
                    &projection,
                    &effective_sort,
                    limit,
                    offset,
                    top_n,
                )
            }
            PhysicalPlan::IndexOrderedScan {
                schema,
                index,
                ranges,
                descending,
                pk_descending,
                filter,
                projection,
                limit,
                offset,
            } => self.exec_index_ordered_scan(
                catalog,
                txn_mgr,
                tid,
                &schema,
                index.index_id,
                &ranges,
                descending,
                pk_descending,
                filter.as_ref(),
                &projection,
                limit,
                offset,
            ),
            PhysicalPlan::Aggregate {
                input,
                aggregates,
                having,
                order_by: _,
                limit,
                offset,
            } => {
                let scan_res = self.exec_read_plan(*input, catalog, txn_mgr, tid)?;
                match scan_res {
                    ExecutionResult::Rows { rows, .. } => {
                        Self::compute_aggregates(&rows, &aggregates, having.as_ref(), limit, offset)
                    }
                    other => Ok(other),
                }
            }
            PhysicalPlan::GroupAggregate {
                input,
                group_by,
                select_items,
                aggregates,
                having,
                order_by,
                limit,
                offset,
            } => {
                let scan_res = self.exec_read_plan(*input, catalog, txn_mgr, tid)?;
                match scan_res {
                    ExecutionResult::Rows { rows, .. } => Self::compute_group_aggregates(
                        &rows,
                        &group_by,
                        &select_items,
                        &aggregates,
                        having.as_ref(),
                        &order_by,
                        limit,
                        offset,
                    ),
                    other => Ok(other),
                }
            }
            PhysicalPlan::Distinct {
                input,
                limit,
                offset,
            } => {
                let scan_res = self.exec_read_plan(*input, catalog, txn_mgr, tid)?;
                match scan_res {
                    ExecutionResult::Rows { columns, rows } => {
                        let mut seen = HashSet::new();
                        let mut distinct_rows = Vec::new();
                        for row in rows {
                            if seen.insert(row.clone()) {
                                distinct_rows.push(row);
                            }
                        }
                        let total = distinct_rows.len();
                        let final_rows = if offset >= total {
                            Vec::new()
                        } else {
                            let sliced = distinct_rows.into_iter().skip(offset);
                            match limit {
                                Some(lim) => sliced.take(lim).collect(),
                                None => sliced.collect(),
                            }
                        };
                        Ok(ExecutionResult::Rows {
                            columns,
                            rows: final_rows,
                        })
                    }
                    other => Ok(other),
                }
            }
            PhysicalPlan::Union {
                left,
                right,
                all,
                order_by_list,
                limit,
                offset,
            } => {
                let left_res = self.exec_read_plan(*left, catalog, txn_mgr, tid)?;
                let right_res = self.exec_read_plan(*right, catalog, txn_mgr, tid)?;
                let (left_cols, left_rows) = match left_res {
                    ExecutionResult::Rows { columns, rows } => (columns, rows),
                    _ => (Vec::new(), Vec::new()),
                };
                let (right_cols, right_rows) = match right_res {
                    ExecutionResult::Rows { columns, rows } => (columns, rows),
                    _ => (Vec::new(), Vec::new()),
                };
                if left_cols.len() != right_cols.len() {
                    return Err(Error::TransactionError(format!(
                        "UNION queries have different number of columns: {} vs {}",
                        left_cols.len(),
                        right_cols.len()
                    )));
                }

                let mut combined_rows = if all {
                    let mut rows = left_rows;
                    rows.extend(right_rows);
                    rows
                } else {
                    let mut seen = HashSet::new();
                    let mut rows = Vec::new();
                    for row in left_rows.into_iter().chain(right_rows) {
                        if seen.insert(row.clone()) {
                            rows.push(row);
                        }
                    }
                    rows
                };

                if !order_by_list.is_empty() {
                    combined_rows.sort_by(|a, b| {
                        for &(col_idx, desc) in &order_by_list {
                            if col_idx < a.len() && col_idx < b.len() {
                                let c = a[col_idx].cmp(&b[col_idx]);
                                let directed = if desc { c.reverse() } else { c };
                                if directed != Ordering::Equal {
                                    return directed;
                                }
                            }
                        }
                        Ordering::Equal
                    });
                }

                let total = combined_rows.len();
                let final_rows = if offset >= total {
                    Vec::new()
                } else {
                    let sliced = combined_rows.into_iter().skip(offset);
                    match limit {
                        Some(lim) => sliced.take(lim).collect(),
                        None => sliced.collect(),
                    }
                };
                Ok(ExecutionResult::Rows {
                    columns: left_cols,
                    rows: final_rows,
                })
            }
            PhysicalPlan::NestedLoopJoin {
                left,
                right,
                join_type,
                left_schema: _,
                right_schema,
                join_conditions,
                projection,
                filter,
                sort_keys,
                limit,
                offset,
            } => {
                let left_res = self.exec_read_plan(*left, catalog, txn_mgr, tid)?;
                let left_rows = match left_res {
                    ExecutionResult::Rows { rows, .. } => rows,
                    _ => Vec::new(),
                };

                let columns: Vec<String> =
                    projection.iter().map(|p| p.output_name.clone()).collect();

                if left_rows.is_empty() && join_type == JoinType::Inner {
                    return Ok(ExecutionResult::Rows {
                        columns,
                        rows: Vec::new(),
                    });
                }

                let eq_pairs: Vec<(usize, usize)> = join_conditions
                    .iter()
                    .filter(|(_, _, op)| *op == mitrdb_query::CompareOp::Eq)
                    .map(|&(l, r, _)| (l, r))
                    .collect();
                let non_eq_conditions: Vec<(usize, usize, mitrdb_query::CompareOp)> =
                    join_conditions
                        .iter()
                        .filter(|(_, _, op)| *op != mitrdb_query::CompareOp::Eq)
                        .copied()
                        .collect();

                let right_rows = if eq_pairs.len() == 1 {
                    let (l_col, r_col) = eq_pairs[0];
                    if let Some(indexed_rows) = self.try_index_lookup_join_right(
                        catalog,
                        txn_mgr,
                        tid,
                        &right_schema,
                        &right,
                        &left_rows,
                        l_col,
                        r_col,
                    )? {
                        indexed_rows
                    } else {
                        match self.exec_read_plan(*right, catalog, txn_mgr, tid)? {
                            ExecutionResult::Rows { rows, .. } => rows,
                            _ => Vec::new(),
                        }
                    }
                } else {
                    match self.exec_read_plan(*right, catalog, txn_mgr, tid)? {
                        ExecutionResult::Rows { rows, .. } => rows,
                        _ => Vec::new(),
                    }
                };

                let mut result_tuples = Vec::new();

                let all_idx: Vec<usize> = (0..right_rows.len()).collect();
                let no_match: [usize; 0] = [];
                let null_right: Vec<Value> = vec![Value::Null; right_schema.columns.len()];

                if eq_pairs.len() == 1 {
                    let (l_col, r_col) = eq_pairs[0];
                    let mut single_hash: std::collections::HashMap<&Value, Vec<usize>> =
                        std::collections::HashMap::with_capacity(right_rows.len());

                    for (ri, rrow) in right_rows.iter().enumerate() {
                        let val = &rrow[r_col];
                        if !matches!(val, Value::Null) {
                            single_hash.entry(val).or_default().push(ri);
                        }
                    }

                    for left_row in &left_rows {
                        let mut matched = false;
                        let l_val = &left_row[l_col];
                        let cands: &[usize] = if matches!(l_val, Value::Null) {
                            &no_match
                        } else {
                            single_hash
                                .get(l_val)
                                .map(|v| v.as_slice())
                                .unwrap_or(&no_match)
                        };

                        for &ri in cands {
                            let right_row = &right_rows[ri];
                            let mut conds_met = true;
                            for &(l_idx, r_idx, op) in &non_eq_conditions {
                                if !op.evaluate(&left_row[l_idx], &right_row[r_idx]) {
                                    conds_met = false;
                                    break;
                                }
                            }
                            if conds_met
                                && filter
                                    .as_ref()
                                    .is_none_or(|f| f.evaluate(left_row, right_row))
                            {
                                matched = true;
                                let mut tuple = Vec::with_capacity(projection.len());
                                for item in &projection {
                                    match item.source {
                                        JoinProjSource::Left(i) => tuple.push(left_row[i].clone()),
                                        JoinProjSource::Right(j) => {
                                            tuple.push(right_row[j].clone())
                                        }
                                    }
                                }
                                result_tuples.push(tuple);
                            }
                        }

                        if !matched && join_type == JoinType::LeftOuter {
                            if filter
                                .as_ref()
                                .is_none_or(|f| f.evaluate(left_row, &null_right))
                            {
                                let mut tuple = Vec::with_capacity(projection.len());
                                for item in &projection {
                                    match item.source {
                                        JoinProjSource::Left(i) => tuple.push(left_row[i].clone()),
                                        JoinProjSource::Right(_) => tuple.push(Value::Null),
                                    }
                                }
                                result_tuples.push(tuple);
                            }
                        }
                    }
                } else if !eq_pairs.is_empty() {
                    let mut multi_hash: std::collections::HashMap<Vec<Value>, Vec<usize>> =
                        std::collections::HashMap::with_capacity(right_rows.len());

                    for (ri, rrow) in right_rows.iter().enumerate() {
                        let key: Vec<Value> =
                            eq_pairs.iter().map(|&(_, r)| rrow[r].clone()).collect();
                        if !key.iter().any(|v| matches!(v, Value::Null)) {
                            multi_hash.entry(key).or_default().push(ri);
                        }
                    }

                    for left_row in &left_rows {
                        let mut matched = false;
                        let has_null = eq_pairs
                            .iter()
                            .any(|&(l, _)| matches!(&left_row[l], Value::Null));
                        let cands: &[usize] = if has_null {
                            &no_match
                        } else {
                            let key: Vec<Value> =
                                eq_pairs.iter().map(|&(l, _)| left_row[l].clone()).collect();
                            multi_hash
                                .get(&key)
                                .map(|v| v.as_slice())
                                .unwrap_or(&no_match)
                        };

                        for &ri in cands {
                            let right_row = &right_rows[ri];
                            let mut conds_met = true;
                            for &(l_idx, r_idx, op) in &non_eq_conditions {
                                if !op.evaluate(&left_row[l_idx], &right_row[r_idx]) {
                                    conds_met = false;
                                    break;
                                }
                            }
                            if conds_met
                                && filter
                                    .as_ref()
                                    .is_none_or(|f| f.evaluate(left_row, right_row))
                            {
                                matched = true;
                                let mut tuple = Vec::with_capacity(projection.len());
                                for item in &projection {
                                    match item.source {
                                        JoinProjSource::Left(i) => tuple.push(left_row[i].clone()),
                                        JoinProjSource::Right(j) => {
                                            tuple.push(right_row[j].clone())
                                        }
                                    }
                                }
                                result_tuples.push(tuple);
                            }
                        }

                        if !matched && join_type == JoinType::LeftOuter {
                            if filter
                                .as_ref()
                                .is_none_or(|f| f.evaluate(left_row, &null_right))
                            {
                                let mut tuple = Vec::with_capacity(projection.len());
                                for item in &projection {
                                    match item.source {
                                        JoinProjSource::Left(i) => tuple.push(left_row[i].clone()),
                                        JoinProjSource::Right(_) => tuple.push(Value::Null),
                                    }
                                }
                                result_tuples.push(tuple);
                            }
                        }
                    }
                } else {
                    for left_row in &left_rows {
                        let mut matched = false;
                        for &ri in &all_idx {
                            let right_row = &right_rows[ri];
                            let mut conds_met = true;
                            for &(l_idx, r_idx, op) in &join_conditions {
                                if !op.evaluate(&left_row[l_idx], &right_row[r_idx]) {
                                    conds_met = false;
                                    break;
                                }
                            }
                            if conds_met
                                && filter
                                    .as_ref()
                                    .is_none_or(|f| f.evaluate(left_row, right_row))
                            {
                                matched = true;
                                let mut tuple = Vec::with_capacity(projection.len());
                                for item in &projection {
                                    match item.source {
                                        JoinProjSource::Left(i) => tuple.push(left_row[i].clone()),
                                        JoinProjSource::Right(j) => {
                                            tuple.push(right_row[j].clone())
                                        }
                                    }
                                }
                                result_tuples.push(tuple);
                            }
                        }

                        if !matched && join_type == JoinType::LeftOuter {
                            if filter
                                .as_ref()
                                .is_none_or(|f| f.evaluate(left_row, &null_right))
                            {
                                let mut tuple = Vec::with_capacity(projection.len());
                                for item in &projection {
                                    match item.source {
                                        JoinProjSource::Left(i) => tuple.push(left_row[i].clone()),
                                        JoinProjSource::Right(_) => tuple.push(Value::Null),
                                    }
                                }
                                result_tuples.push(tuple);
                            }
                        }
                    }
                }

                if !sort_keys.is_empty() {
                    result_tuples.sort_by(|a, b| {
                        for &(col_idx, desc) in &sort_keys {
                            if col_idx < a.len() && col_idx < b.len() {
                                let c = a[col_idx].cmp(&b[col_idx]);
                                let directed = if desc { c.reverse() } else { c };
                                if directed != Ordering::Equal {
                                    return directed;
                                }
                            }
                        }
                        Ordering::Equal
                    });
                }

                let total = result_tuples.len();
                let final_rows = if offset >= total {
                    Vec::new()
                } else {
                    let sliced = result_tuples.into_iter().skip(offset);
                    match limit {
                        Some(lim) => sliced.take(lim).collect(),
                        None => sliced.collect(),
                    }
                };

                Ok(ExecutionResult::Rows {
                    columns,
                    rows: final_rows,
                })
            }
            _ => unreachable!("Non-read plan passed to exec_read_plan"),
        }
    }

    fn eval_single_aggregate(rows: &[Vec<Value>], agg: &BoundAggregate) -> Result<Value> {
        let val = match agg.func {
            AggregateFunc::CountStar => Value::Int64(rows.len() as i64),
            AggregateFunc::Count => {
                let col_idx = agg.column_idx.unwrap();
                let count = rows
                    .iter()
                    .filter(|r| !matches!(r[col_idx], Value::Null))
                    .count();
                Value::Int64(count as i64)
            }
            AggregateFunc::Sum => {
                let col_idx = agg.column_idx.unwrap();
                let mut sum: Option<i64> = None;
                for r in rows {
                    match &r[col_idx] {
                        Value::Null => {}
                        Value::Int64(v) => {
                            sum = Some(match sum {
                                None => *v,
                                Some(acc) => acc.checked_add(*v).ok_or_else(|| {
                                    Error::TransactionError(
                                        "Integer overflow in SUM aggregation".to_string(),
                                    )
                                })?,
                            });
                        }
                        other => {
                            return Err(Error::TransactionError(format!(
                                "Invalid non-integer value {:?} in SUM aggregation",
                                other
                            )));
                        }
                    }
                }
                sum.map_or(Value::Null, Value::Int64)
            }
            AggregateFunc::Avg => {
                let col_idx = agg.column_idx.unwrap();
                let mut sum: i128 = 0;
                let mut count: i128 = 0;
                for r in rows {
                    match &r[col_idx] {
                        Value::Null => {}
                        Value::Int64(v) => {
                            sum += i128::from(*v);
                            count += 1;
                        }
                        other => {
                            return Err(Error::TransactionError(format!(
                                "Invalid non-integer value {:?} in AVG aggregation",
                                other
                            )));
                        }
                    }
                }
                if count == 0 {
                    Value::Null
                } else {
                    let avg_i128 = sum / count;
                    let avg_i64 = i64::try_from(avg_i128).map_err(|_| {
                        Error::TransactionError("Integer overflow in AVG aggregation".to_string())
                    })?;
                    Value::Int64(avg_i64)
                }
            }
            AggregateFunc::SumF | AggregateFunc::AvgF => {
                let col_idx = agg.column_idx.unwrap();
                let (mut sum, mut count) = (0.0f64, 0i64);
                for r in rows {
                    match &r[col_idx] {
                        Value::Null => {}
                        Value::Float(f) => {
                            sum += f.0;
                            count += 1;
                        }
                        other => {
                            return Err(Error::TransactionError(format!(
                                "Invalid non-float value {:?} in aggregation",
                                other
                            )));
                        }
                    }
                }
                if count == 0 {
                    Value::Null
                } else if agg.func == AggregateFunc::SumF {
                    agg_float(sum)?
                } else {
                    agg_float(sum / count as f64)?
                }
            }
            AggregateFunc::Min => {
                let col_idx = agg.column_idx.unwrap();
                let mut min_val: Option<Value> = None;
                for r in rows {
                    let v = &r[col_idx];
                    if matches!(v, Value::Null) {
                        continue;
                    }
                    min_val = Some(match min_val {
                        None => v.clone(),
                        Some(cur) => {
                            if v < &cur {
                                v.clone()
                            } else {
                                cur
                            }
                        }
                    });
                }
                min_val.unwrap_or(Value::Null)
            }
            AggregateFunc::Max => {
                let col_idx = agg.column_idx.unwrap();
                let mut max_val: Option<Value> = None;
                for r in rows {
                    let v = &r[col_idx];
                    if matches!(v, Value::Null) {
                        continue;
                    }
                    max_val = Some(match max_val {
                        None => v.clone(),
                        Some(cur) => {
                            if v > &cur {
                                v.clone()
                            } else {
                                cur
                            }
                        }
                    });
                }
                max_val.unwrap_or(Value::Null)
            }
        };
        Ok(val)
    }

    fn compute_aggregates(
        rows: &[Vec<Value>],
        aggregates: &[BoundAggregate],
        having: Option<&BoundHavingPredicate>,
        limit: Option<usize>,
        offset: usize,
    ) -> Result<ExecutionResult> {
        let columns: Vec<String> = aggregates.iter().map(|a| a.output_name.clone()).collect();
        if limit == Some(0) || offset > 0 {
            return Ok(ExecutionResult::Rows {
                columns,
                rows: Vec::new(),
            });
        }

        let mut all_aggs = aggregates.to_vec();
        if let Some(hp) = having {
            hp.collect_aggregates(&mut all_aggs);
        }

        let mut all_vals = Vec::with_capacity(all_aggs.len());
        for agg in &all_aggs {
            all_vals.push(Self::eval_single_aggregate(rows, agg)?);
        }

        if let Some(hp) = having
            && !hp.evaluate(&[], &[], &all_aggs, &all_vals)
        {
            return Ok(ExecutionResult::Rows {
                columns,
                rows: Vec::new(),
            });
        }

        let agg_row = all_vals.into_iter().take(aggregates.len()).collect();
        Ok(ExecutionResult::Rows {
            columns,
            rows: vec![agg_row],
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn compute_group_aggregates(
        rows: &[Vec<Value>],
        group_by: &[usize],
        select_items: &[BoundSelectItem],
        aggregates: &[BoundAggregate],
        having: Option<&BoundHavingPredicate>,
        order_by: &[BoundGroupOrderBy],
        limit: Option<usize>,
        offset: usize,
    ) -> Result<ExecutionResult> {
        let columns: Vec<String> = select_items
            .iter()
            .map(|item| match item {
                BoundSelectItem::Column { output_name, .. } => output_name.clone(),
                BoundSelectItem::Aggregate(agg) => agg.output_name.clone(),
            })
            .collect();

        if limit == Some(0) {
            return Ok(ExecutionResult::Rows {
                columns,
                rows: Vec::new(),
            });
        }

        let mut all_aggs = aggregates.to_vec();
        if let Some(hp) = having {
            hp.collect_aggregates(&mut all_aggs);
        }

        let mut grouped_accs: BTreeMap<Vec<Value>, Vec<AggAccumulator>> = BTreeMap::new();
        for row in rows {
            let group_key: Vec<Value> = group_by.iter().map(|&idx| row[idx].clone()).collect();
            let accs = grouped_accs
                .entry(group_key)
                .or_insert_with(|| all_aggs.iter().map(AggAccumulator::new).collect());
            for acc in accs {
                acc.update(row)?;
            }
        }

        let mut surviving_groups: Vec<(Vec<Value>, Vec<Value>)> =
            Vec::with_capacity(grouped_accs.len());
        for (group_key, accs) in grouped_accs {
            let mut all_vals = Vec::with_capacity(accs.len());
            for acc in accs {
                all_vals.push(acc.finalize()?);
            }
            if let Some(hp) = having
                && !hp.evaluate(group_by, &group_key, &all_aggs, &all_vals)
            {
                continue;
            }
            surviving_groups.push((group_key, all_vals));
        }

        if !order_by.is_empty() {
            surviving_groups.sort_by(|(ka, aa), (kb, ab)| {
                for ob in order_by {
                    let va = ob.target.resolve_value(group_by, ka, &all_aggs, aa);
                    let vb = ob.target.resolve_value(group_by, kb, &all_aggs, ab);
                    let c = va.cmp(vb);
                    let directed = if ob.descending { c.reverse() } else { c };
                    if directed != Ordering::Equal {
                        return directed;
                    }
                }
                ka.cmp(kb)
            });
        }

        let iter = surviving_groups.into_iter().skip(offset);
        let final_groups: Vec<(Vec<Value>, Vec<Value>)> = match limit {
            Some(lim) => iter.take(lim).collect(),
            None => iter.collect(),
        };

        let mut out_rows = Vec::with_capacity(final_groups.len());
        for (group_key, agg_values) in final_groups {
            let mut row = Vec::with_capacity(select_items.len());
            for item in select_items {
                match item {
                    BoundSelectItem::Column { column_idx, .. } => {
                        let pos = group_by.iter().position(|c| c == column_idx).unwrap();
                        row.push(group_key[pos].clone());
                    }
                    BoundSelectItem::Aggregate(agg) => {
                        let pos = all_aggs.iter().position(|a| a.same_metric(agg)).unwrap();
                        row.push(agg_values[pos].clone());
                    }
                }
            }
            out_rows.push(row);
        }

        Ok(ExecutionResult::Rows {
            columns,
            rows: out_rows,
        })
    }

    fn ensure_txn(
        txn_mgr: &TxnManager,
        active_txn: Option<TxnId>,
        default_isolation: IsolationLevel,
    ) -> Result<(TxnId, bool)> {
        match active_txn {
            Some(tid) => Ok((tid, false)),
            None => Ok((txn_mgr.begin_with_isolation(default_isolation)?, true)),
        }
    }

    fn stmt_mark(txn_mgr: &TxnManager, tid: TxnId, auto_commit: bool) -> Option<usize> {
        if auto_commit {
            None
        } else {
            txn_mgr.write_mark(tid).ok()
        }
    }

    /// Explicit txn: a failed statement must not leave partial writes behind.
    fn stmt_rollback_on_err(
        txn_mgr: &TxnManager,
        tid: TxnId,
        mark: Option<usize>,
        active_txn: &mut Option<TxnId>,
        res: Result<ExecutionResult>,
    ) -> Result<ExecutionResult> {
        if res.is_err()
            && let Some(m) = mark
            && txn_mgr.rollback_to_mark(tid, m).is_err()
            && txn_mgr.abort(tid).is_ok()
        {
            *active_txn = None;
        }
        res
    }

    #[inline]
    fn acquire_table_shared(txn_mgr: &TxnManager, tid: TxnId, table_id: u32) -> Result<()> {
        txn_mgr
            .lock_manager()
            .acquire(tid, LockKey::Table(table_id), LockMode::Shared)
    }

    #[allow(dead_code)]
    fn acquire_table_exclusive<'a>(
        txn_mgr: &'a TxnManager,
        table_id: u32,
    ) -> Result<DdlTableLockGuard<'a>> {
        DdlTableLockGuard::acquire(txn_mgr, table_id)
    }

    /// A failed commit must not leak the txn (and its locks): roll it back, keep the original error.
    /// abort() refuses non-Active txns (poisoned / already committed); that Err is ignored on purpose.
    fn commit_or_abort(txn_mgr: &TxnManager, tid: TxnId) -> Result<u64> {
        if is_async_forced() {
            return Self::commit_or_abort_async(txn_mgr, tid);
        }
        match txn_mgr.commit(tid) {
            Ok(ts) => Ok(ts),
            Err(e) => {
                let _ = txn_mgr.abort(tid);
                Err(e)
            }
        }
    }

    fn commit_or_abort_async(txn_mgr: &TxnManager, tid: TxnId) -> Result<u64> {
        match txn_mgr.commit_async(tid) {
            Ok(ts) => Ok(ts),
            Err(e) => {
                let _ = txn_mgr.abort(tid);
                Err(e)
            }
        }
    }

    fn primary_key_index(schema: &TableSchema) -> usize {
        schema
            .columns
            .iter()
            .position(|c| c.is_primary_key)
            .unwrap_or(0)
    }

    fn filter_key_ranges(op: CompareOp, key_bytes: Vec<u8>) -> Vec<KeyRange> {
        match op {
            CompareOp::Eq => vec![KeyRange::point(key_bytes)],
            CompareOp::Gt => vec![KeyRange::from_exclusive(key_bytes)],
            CompareOp::Ge => vec![KeyRange::from_inclusive(key_bytes)],
            // LIKE: no narrowing, scan every non-null text key (tag 2+).
            CompareOp::Like => vec![KeyRange::from_inclusive(vec![2])],
            CompareOp::Lt => vec![KeyRange::to_exclusive(key_bytes)],
            CompareOp::Le => vec![KeyRange::to_inclusive(key_bytes)],
            CompareOp::Ne => vec![
                KeyRange::to_exclusive(key_bytes.clone()),
                KeyRange::from_exclusive(key_bytes),
            ],
        }
    }

    fn collect_predicate_range_locks(
        catalog: &Catalog,
        schema: &TableSchema,
        table_tree: &Arc<mitrdb_txn::BPlusTree>,
        pred: &BoundPredicate,
    ) -> Option<Vec<(Arc<mitrdb_txn::BPlusTree>, KeyRange)>> {
        let pk_idx = Self::primary_key_index(schema);
        let indexes = catalog.get_table_indexes(schema.table_id);

        // First check if the predicate narrows the PK or one or more secondary indexes
        let mut constrained_locks = Vec::new();
        if let Some(pk_ranges) = QueryEngine::extract_column_ranges(pred, pk_idx) {
            for r in pk_ranges {
                constrained_locks.push((table_tree.clone(), r));
            }
        }
        for idx_meta in &indexes {
            if let Some(col_pos) = schema
                .columns
                .iter()
                .position(|c| c.name == idx_meta.column_name)
                && let Some(idx_tree) = catalog.index_tree(idx_meta.index_id)
                && let Some(idx_ranges) = QueryEngine::extract_column_ranges(pred, col_pos)
            {
                for r in idx_ranges {
                    constrained_locks.push((idx_tree.clone(), r));
                }
            }
        }
        if !constrained_locks.is_empty() {
            return Some(constrained_locks);
        }

        match pred {
            BoundPredicate::Comparison {
                column_idx,
                op,
                value,
            } => {
                if matches!(value, Value::Null) {
                    return Some(Vec::new());
                }
                let key_bytes = value.to_key_bytes();
                if *column_idx == pk_idx {
                    return Some(
                        Self::filter_key_ranges(*op, key_bytes)
                            .into_iter()
                            .map(|r| (table_tree.clone(), r))
                            .collect(),
                    );
                }
                let col_name = &schema.columns[*column_idx].name;
                if let Some(idx_meta) = indexes.iter().find(|i| &i.column_name == col_name)
                    && let Some(idx_tree) = catalog.index_tree(idx_meta.index_id)
                {
                    return Some(
                        Self::filter_key_ranges(*op, key_bytes)
                            .into_iter()
                            .map(|r| (idx_tree.clone(), r))
                            .collect(),
                    );
                }
                None
            }
            BoundPredicate::IsNull(column_idx) => {
                let key_bytes = Value::Null.to_key_bytes();
                if *column_idx == pk_idx {
                    return Some(vec![(table_tree.clone(), KeyRange::point(key_bytes))]);
                }
                let col_name = &schema.columns[*column_idx].name;
                if let Some(idx_meta) = indexes.iter().find(|i| &i.column_name == col_name)
                    && let Some(idx_tree) = catalog.index_tree(idx_meta.index_id)
                {
                    return Some(vec![(idx_tree, KeyRange::point(key_bytes))]);
                }
                None
            }
            BoundPredicate::IsNotNull(_) => None,
            BoundPredicate::And(left, right) => {
                let l_locks =
                    Self::collect_predicate_range_locks(catalog, schema, table_tree, left);
                let r_locks =
                    Self::collect_predicate_range_locks(catalog, schema, table_tree, right);
                match (l_locks, r_locks) {
                    (Some(mut l), Some(r)) => {
                        l.extend(r);
                        Some(l)
                    }
                    (Some(l), None) => Some(l),
                    (None, Some(r)) => Some(r),
                    (None, None) => None,
                }
            }
            BoundPredicate::Or(left, right) => {
                let mut l = Self::collect_predicate_range_locks(catalog, schema, table_tree, left)?;
                let r = Self::collect_predicate_range_locks(catalog, schema, table_tree, right)?;
                l.extend(r);
                Some(l)
            }
        }
    }

    fn acquire_pre_scan_range_locks(
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        table_tree: &Arc<mitrdb_txn::BPlusTree>,
        filter: Option<&BoundFilter>,
    ) -> Result<()> {
        if txn_mgr.isolation_level(txn_id) != Some(IsolationLevel::Serializable) {
            return Ok(());
        }
        let indexes = catalog.get_table_indexes(schema.table_id);
        match filter {
            None => {
                txn_mgr.lock_range(txn_id, table_tree, &KeyRange::full())?;
                for idx_meta in &indexes {
                    if let Some(idx_tree) = catalog.index_tree(idx_meta.index_id) {
                        txn_mgr.lock_range(txn_id, &idx_tree, &KeyRange::full())?;
                    }
                }
            }
            Some(bf) => {
                if let Some(locks) =
                    Self::collect_predicate_range_locks(catalog, schema, table_tree, &bf.predicate)
                {
                    for (tree_ref, range) in locks {
                        txn_mgr.lock_range(txn_id, &tree_ref, &range)?;
                    }
                } else {
                    txn_mgr.lock_range(txn_id, table_tree, &KeyRange::full())?;
                    for idx_meta in &indexes {
                        if let Some(idx_tree) = catalog.index_tree(idx_meta.index_id) {
                            txn_mgr.lock_range(txn_id, &idx_tree, &KeyRange::full())?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn lock_matched_row_keys(
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        table_tree: &Arc<mitrdb_txn::BPlusTree>,
        rows: &[(Vec<u8>, Vec<Value>)],
    ) -> Result<()> {
        if txn_mgr.isolation_level(txn_id) != Some(IsolationLevel::Serializable) || rows.is_empty()
        {
            return Ok(());
        }
        let indexes = catalog.get_table_indexes(schema.table_id);
        for (pk, _) in rows {
            let _ = txn_mgr.get(txn_id, table_tree, pk)?;
        }
        for idx_meta in &indexes {
            if let Some(col_pos) = Self::idx_cols(schema, &idx_meta.column_name)
                && let Some(idx_tree) = catalog.index_tree(idx_meta.index_id)
            {
                for (_pk, tuple) in rows {
                    let idx_key = Self::ikey(&col_pos, tuple);
                    let _ = txn_mgr.get(txn_id, &idx_tree, &idx_key)?;
                }
            }
        }
        Ok(())
    }

    fn acquire_filter_range_locks(
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        table_tree: &Arc<mitrdb_txn::BPlusTree>,
        filter: Option<&BoundFilter>,
        matched_rows: &[(Vec<u8>, Vec<Value>)],
    ) -> Result<()> {
        Self::acquire_pre_scan_range_locks(catalog, txn_mgr, txn_id, schema, table_tree, filter)?;
        Self::lock_matched_row_keys(catalog, txn_mgr, txn_id, schema, table_tree, matched_rows)
    }

    /// Strict value conversion for ALTER COLUMN TYPE (NULL stays NULL).
    fn cast_value(v: &Value, to: &DataType) -> std::result::Result<Value, String> {
        match (v, to) {
            (Value::Null, _) => Ok(Value::Null),
            (Value::Int64(n), DataType::Text) => Ok(Value::Text(n.to_string())),
            (Value::Text(s), DataType::Int64) => s
                .parse::<i64>()
                .map(Value::Int64)
                .map_err(|_| format!("{:?} is not a valid integer", s)),
            (Value::Int64(n), DataType::Bool) => match n {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                _ => Err(format!("{} is not 0 or 1", n)),
            },
            (Value::Bool(b), DataType::Int64) => Ok(Value::Int64(i64::from(*b))),
            (Value::Int64(n), DataType::Timestamp) => Ok(Value::Int64(*n)),
            (Value::Text(s), DataType::Bytes) => Ok(Value::Bytes(s.as_bytes().to_vec())),
            (Value::Text(s), DataType::Uuid) => Value::uuid_from_str(s)
                .map(Value::Uuid)
                .ok_or_else(|| format!("{:?} is not a valid UUID", s)),
            (Value::Uuid(b), DataType::Text) => Ok(Value::Text(Value::uuid_to_string(b))),
            (Value::Uuid(b), DataType::Uuid) => Ok(Value::Uuid(*b)),
            (Value::Bytes(b), DataType::Text) => String::from_utf8(b.clone())
                .map(Value::Text)
                .map_err(|_| "bytes are not valid UTF-8".to_string()),
            _ => Err("unsupported type conversion".to_string()),
        }
    }

    fn validate_column_value(table_name: &str, col: &ColumnDef, val: &Value) -> Result<()> {
        match val {
            Value::Null => {
                if !col.nullable || col.is_primary_key {
                    return Err(Error::TransactionError(format!(
                        "NOT NULL constraint failed: {}.{}",
                        table_name, col.name
                    )));
                }
                Ok(())
            }
            Value::Int64(_) if matches!(col.data_type, DataType::Int64 | DataType::Timestamp) => {
                Ok(())
            }
            Value::Text(_) if col.data_type == DataType::Text => Ok(()),
            Value::Bool(_) if col.data_type == DataType::Bool => Ok(()),
            Value::Bytes(_) if col.data_type == DataType::Bytes => Ok(()),
            Value::BlobRef(_, _, _) if col.data_type == DataType::Bytes => Ok(()),
            Value::Float(f) if col.data_type == DataType::Float && !f.0.is_nan() => Ok(()),
            Value::Uuid(_) if col.data_type == DataType::Uuid => Ok(()),
            _ => Err(Error::TransactionError(format!(
                "Type mismatch for column '{}.{}': expected {:?}",
                table_name, col.name, col.data_type
            ))),
        }
    }

    /// Column positions of an index (`"a"` or composite `"a,b"`); None if a column is missing.
    fn idx_cols(schema: &TableSchema, column_name: &str) -> Option<Vec<usize>> {
        column_name
            .split(',')
            .map(|n| schema.columns.iter().position(|c| c.name == n))
            .collect()
    }

    /// Index key: single column = plain key bytes (unchanged); composite = length-prefixed parts.
    fn ikey(cols: &[usize], t: &[Value]) -> Vec<u8> {
        if cols.len() == 1 {
            return t[cols[0]].to_key_bytes();
        }
        let mut o = Vec::new();
        for &i in cols {
            let k = t[i].to_key_bytes();
            o.extend_from_slice(&(k.len() as u32).to_be_bytes());
            o.extend_from_slice(&k);
        }
        o
    }

    /// Partial index: None = full index (always in), Some = only when WHERE col IS [NOT] NULL holds.
    fn predicate_matches(
        schema: &TableSchema,
        values: &[Value],
        pred: &Option<IndexPredicate>,
    ) -> bool {
        let Some(pred) = pred else { return true };
        let Some(pos) = schema.columns.iter().position(|c| c.name == pred.column) else {
            return false;
        };
        matches!(values[pos], Value::Null) == pred.is_null
    }

    fn exec_upsert(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        values: &[Value],
        conflict_cols: &[usize],
        assignments: &[(usize, UpsertValue)],
        do_nothing: bool,
    ) -> Result<ExecutionResult> {
        if values.len() != schema.columns.len() {
            return Err(Error::TransactionError(format!(
                "Column count mismatch on UPSERT into '{}'",
                schema.name
            )));
        }
        for (col, val) in schema.columns.iter().zip(values.iter()) {
            Self::validate_column_value(&schema.name, col, val)?;
        }
        if conflict_cols.is_empty() {
            return Err(Error::TransactionError(
                "ON CONFLICT needs at least one column".to_string(),
            ));
        }
        if conflict_cols.len() != 1 {
            return Err(Error::TransactionError(
                "D1: ON CONFLICT supports single PRIMARY KEY or unique column".to_string(),
            ));
        }
        let conflict_idx = conflict_cols[0];
        let pk_idx = Self::primary_key_index(schema);
        let tree = catalog.table_tree(schema.table_id).ok_or_else(|| {
            Error::TransactionError("Table storage B+Tree not initialized".to_string())
        })?;
        let pk_bytes = values[pk_idx].to_key_bytes();
        let indexes = catalog.get_table_indexes(schema.table_id);
        let mut idx_writes = Vec::new();
        for idx_meta in &indexes {
            if !Self::predicate_matches(schema, values, &idx_meta.predicate) {
                continue;
            }
            if let Some(col_pos) = Self::idx_cols(schema, &idx_meta.column_name) {
                if let Some(idx_tree) = catalog.index_tree(idx_meta.index_id) {
                    idx_writes.push((idx_meta.clone(), idx_tree, Self::ikey(&col_pos, values)));
                }
            }
        }
        let mut lock_targets = Vec::with_capacity(1 + idx_writes.len());
        lock_targets.push((&tree, pk_bytes.clone()));
        for (_, idx_tree, idx_key) in &idx_writes {
            lock_targets.push((idx_tree, idx_key.clone()));
        }
        txn_mgr.acquire_exclusive_keys(txn_id, &lock_targets)?;
        let mut existing_pk: Option<Vec<u8>> = None;
        if txn_mgr.get(txn_id, &tree, &pk_bytes)?.is_some() {
            existing_pk = Some(pk_bytes.clone());
        }
        if existing_pk.is_none() {
            for (idx_meta, idx_tree, idx_key) in &idx_writes {
                if !idx_meta.unique {
                    continue;
                }
                let cols = Self::idx_cols(schema, &idx_meta.column_name).unwrap_or_default();
                if !cols.iter().any(|&i| conflict_cols.contains(&i)) {
                    continue;
                }
                if matches!(values[conflict_idx], Value::Null) {
                    continue;
                }
                let (pks, _) = Self::idx_read_all(txn_mgr, txn_id, idx_tree, idx_key)?;
                if let Some(p) = pks.into_iter().find(|p| p != &pk_bytes) {
                    existing_pk = Some(p);
                    break;
                }
            }
        }
        let Some(existing_pk) = existing_pk else {
            return self.exec_insert(catalog, txn_mgr, txn_id, schema, values);
        };
        if do_nothing {
            return Ok(ExecutionResult::Affected(0));
        }
        let old_raw = txn_mgr
            .get(txn_id, &tree, &existing_pk)?
            .ok_or_else(|| Error::TransactionError("Conflicting row vanished".to_string()))?;
        let old_values = Tuple::deserialize(&old_raw)?;
        let mut new_values = old_values.clone();
        for (target, v) in assignments {
            if *target == conflict_idx || *target == pk_idx {
                return Err(Error::TransactionError(
                    "Cannot update ON CONFLICT / PRIMARY KEY column in DO UPDATE".to_string(),
                ));
            }
            let nv = match v {
                UpsertValue::Excluded(i) => values[*i].clone(),
                UpsertValue::Literal(v) => v.clone(),
            };
            Self::validate_column_value(&schema.name, &schema.columns[*target], &nv)?;
            new_values[*target] = nv;
        }
        let new_pk = new_values[pk_idx].to_key_bytes();
        if new_pk != existing_pk {
            return Err(Error::TransactionError(
                "DO UPDATE cannot change PRIMARY KEY in D1".to_string(),
            ));
        }
        for (idx_meta, idx_tree, _) in &idx_writes {
            let cols = Self::idx_cols(schema, &idx_meta.column_name).unwrap_or_default();
            if cols.is_empty() {
                continue;
            }
            let old_key = Self::ikey(&cols, &old_values);
            let new_key = Self::ikey(&cols, &new_values);
            if old_key == new_key {
                continue;
            }
            if idx_meta.unique && !cols.iter().any(|&i| matches!(new_values[i], Value::Null)) {
                let (pks, _) = Self::idx_read_all(txn_mgr, txn_id, idx_tree, &new_key)?;
                if pks.iter().any(|p| p != &existing_pk) {
                    return Err(Error::WriteConflict(format!(
                        "Duplicate key violates unique index '{}'",
                        idx_meta.name
                    )));
                }
            }
            let (mut old_pks, old_raw_idx) =
                Self::idx_read_all(txn_mgr, txn_id, idx_tree, &old_key)?;
            old_pks.retain(|p| p != &existing_pk);
            Self::idx_write_all(txn_mgr, txn_id, idx_tree, &old_key, &old_pks, &old_raw_idx)?;
            let (mut new_pks, new_raw_idx) =
                Self::idx_read_all(txn_mgr, txn_id, idx_tree, &new_key)?;
            if !new_pks.contains(&existing_pk) {
                new_pks.push(existing_pk.clone());
                new_pks.sort();
            }
            Self::idx_write_all(txn_mgr, txn_id, idx_tree, &new_key, &new_pks, &new_raw_idx)?;
        }
        let new_bytes = Tuple::serialize_txn(&new_values, txn_mgr, txn_id)?;
        txn_mgr.put(txn_id, &tree, &existing_pk, &new_bytes)?;
        Ok(ExecutionResult::Affected(1))
    }

    fn exec_insert_many_no_index(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        rows: &[Vec<Value>],
    ) -> Result<ExecutionResult> {
        if rows.is_empty() {
            return Ok(ExecutionResult::Affected(0));
        }
        Self::acquire_table_shared(txn_mgr, txn_id, schema.table_id)?;
        let tree: Arc<_> = catalog.table_tree(schema.table_id).ok_or_else(|| {
            Error::TransactionError("Table storage B+Tree not initialized".to_string())
        })?;
        let pk_idx = Self::primary_key_index(schema);
        let mut all_pks: Vec<Vec<u8>> = Vec::with_capacity(rows.len());
        for values in rows.iter() {
            if values.len() != schema.columns.len() {
                return Err(Error::TransactionError(format!(
                    "Column count mismatch on INSERT into '{}'",
                    schema.name
                )));
            }
            for (col, val) in schema.columns.iter().zip(values.iter()) {
                Self::validate_column_value(&schema.name, col, val)?;
            }
            all_pks.push(values[pk_idx].to_key_bytes());
        }
        let mut lock_targets = Vec::with_capacity(rows.len());
        for pk in all_pks.iter() {
            lock_targets.push((&tree, pk.clone()));
        }
        lock_targets.sort_by(|a, b| a.1.cmp(&b.1));
        lock_targets.dedup_by(|a, b| a.1 == b.1);
        txn_mgr.acquire_exclusive_keys(txn_id, &lock_targets)?;
        let batch_mark = txn_mgr.write_mark(txn_id)?;
        let mut kvs: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(rows.len());
        for (i, values) in rows.iter().enumerate() {
            let row_bytes = Tuple::serialize_txn(values, txn_mgr, txn_id)?;
            kvs.push((all_pks[i].clone(), row_bytes));
        }
        kvs.sort_by(|a, b| a.0.cmp(&b.0));
        for w in kvs.windows(2) {
            if w[0].0 == w[1].0 {
                txn_mgr.rollback_to_mark(txn_id, batch_mark)?;
                return Err(Error::WriteConflict(format!(
                    "Duplicate primary key violates PRIMARY KEY constraint on table '{}'",
                    schema.name
                )));
            }
        }
        for chunk in kvs.chunks(64) {
            match txn_mgr.put_batch_pre_locked(txn_id, &tree, chunk) {
                Ok(n) if n == chunk.len() => {}
                Ok(_) => {
                    txn_mgr.rollback_to_mark(txn_id, batch_mark)?;
                    return Err(Error::WriteConflict(format!(
                        "Duplicate primary key violates PRIMARY KEY constraint on table '{}'",
                        schema.name
                    )));
                }
                Err(Error::WriteConflict(_)) => {
                    txn_mgr.rollback_to_mark(txn_id, batch_mark)?;
                    return Err(Error::WriteConflict(format!(
                        "Duplicate primary key violates PRIMARY KEY constraint on table '{}'",
                        schema.name
                    )));
                }
                Err(e) => {
                    txn_mgr.rollback_to_mark(txn_id, batch_mark)?;
                    return Err(e);
                }
            }
        }
        Ok(ExecutionResult::Affected(rows.len()))
    }

    fn exec_insert(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        values: &[Value],
    ) -> Result<ExecutionResult> {
        Self::acquire_table_shared(txn_mgr, txn_id, schema.table_id)?;
        let profiling = mitrdb_observe::profiling_enabled();
        let insert_started = profiling.then(std::time::Instant::now);
        if values.len() != schema.columns.len() {
            return Err(Error::TransactionError(format!(
                "Column count mismatch on INSERT into '{}'",
                schema.name
            )));
        }
        for (col, val) in schema.columns.iter().zip(values.iter()) {
            Self::validate_column_value(&schema.name, col, val)?;
        }

        let tree: Arc<_> = catalog.table_tree(schema.table_id).ok_or_else(|| {
            Error::TransactionError("Table storage B+Tree not initialized".to_string())
        })?;
        let pk_idx = Self::primary_key_index(schema);
        let pk_bytes = values[pk_idx].to_key_bytes();
        let row_bytes = Tuple::serialize_txn(values, txn_mgr, txn_id)?;

        let indexes = catalog.get_table_indexes(schema.table_id);
        let mut idx_writes = Vec::new();
        for idx_meta in &indexes {
            if !Self::predicate_matches(schema, values, &idx_meta.predicate) {
                continue;
            }
            if let Some(col_pos) = Self::idx_cols(schema, &idx_meta.column_name)
                && let Some(idx_tree) = catalog.index_tree(idx_meta.index_id)
            {
                let idx_key = Self::ikey(&col_pos, values);
                idx_writes.push((idx_meta.clone(), idx_tree, idx_key));
            }
        }

        if idx_writes.is_empty() {
            txn_mgr.acquire_exclusive_key(txn_id, &tree, &pk_bytes)?;
        } else {
            let mut lock_targets: Vec<(&Arc<mitrdb_txn::BPlusTree>, Vec<u8>)> =
                Vec::with_capacity(1 + idx_writes.len());
            lock_targets.push((&tree, pk_bytes.clone()));
            for (_, idx_tree, idx_key) in &idx_writes {
                lock_targets.push((idx_tree, idx_key.clone()));
            }
            txn_mgr.acquire_exclusive_keys(txn_id, &lock_targets)?;
        }

        if idx_writes.is_empty() {
            let mark = txn_mgr.write_mark(txn_id)?;
            if txn_mgr
                .put_pre_locked(txn_id, &tree, &pk_bytes, &row_bytes)?
                .is_some()
            {
                txn_mgr.rollback_to_mark(txn_id, mark)?;
                return Err(Error::WriteConflict(format!(
                    "Duplicate primary key violates PRIMARY KEY constraint on table '{}'",
                    schema.name
                )));
            }
            if let Some(started) = insert_started {
                mitrdb_observe::record_profile_duration(
                    mitrdb_observe::ProfilePhase::InsertExecution,
                    started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
                );
            }
            return Ok(ExecutionResult::Affected(1));
        }

        if txn_mgr.get(txn_id, &tree, &pk_bytes)?.is_some() {
            return Err(Error::WriteConflict(format!(
                "Duplicate primary key violates PRIMARY KEY constraint on table '{}'",
                schema.name
            )));
        }

        let mut encoded_idx_writes = Vec::with_capacity(idx_writes.len());
        for (idx_meta, idx_tree, idx_key) in &idx_writes {
            let (mut pks, old_raw) = Self::idx_read_all(txn_mgr, txn_id, idx_tree, idx_key)?;
            if idx_meta.unique
                && pks.iter().any(|existing_pk| existing_pk != &pk_bytes)
                && !Self::idx_cols(schema, &idx_meta.column_name)
                    .is_some_and(|cp| cp.iter().any(|&i| matches!(values[i], Value::Null)))
            {
                return Err(Error::WriteConflict(format!(
                    "Duplicate key violates unique index '{}'",
                    idx_meta.name
                )));
            }
            if !pks.contains(&pk_bytes) {
                pks.push(pk_bytes.clone());
                pks.sort();
            }
            encoded_idx_writes.push((idx_tree, idx_key, pks, old_raw));
        }

        for (idx_tree, idx_key, pks, old_raw) in encoded_idx_writes {
            Self::idx_write_all(txn_mgr, txn_id, idx_tree, idx_key, &pks, &old_raw)?;
        }

        txn_mgr.put(txn_id, &tree, &pk_bytes, &row_bytes)?;
        if let Some(started) = insert_started {
            mitrdb_observe::record_profile_duration(
                mitrdb_observe::ProfilePhase::InsertExecution,
                started.elapsed().as_nanos().min(u64::MAX as u128) as u64,
            );
        }
        Ok(ExecutionResult::Affected(1))
    }

    /// Candidate rows for UPDATE/DELETE. PK ranges when the filter bounds the PK;
    /// else a secondary index, but only when every extracted range is a single
    /// point (`= k`, `IS NULL`, OR of points); else full scan. The caller's
    /// bf.evaluate still filters every row, so a superset is sound.
    fn narrow_dml_entries(
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        tree: &Arc<mitrdb_txn::BPlusTree>,
        filter: Option<&BoundFilter>,
        pk_idx: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if let Some(bf) = filter {
            if let Some(ranges) = QueryEngine::extract_column_ranges(&bf.predicate, pk_idx) {
                let mut seen_pks = HashSet::new();
                let mut out = Vec::new();
                for r in &ranges {
                    for (k, v) in txn_mgr.range_scan(txn_id, tree, r)? {
                        if seen_pks.insert(k.clone()) {
                            out.push((k, v));
                        }
                    }
                }
                return Ok(out);
            }
            let is_point = |r: &KeyRange| matches!((&r.start, &r.end), (KeyBound::Included(a), KeyBound::Included(b)) if a == b);
            let indexes = catalog.get_table_indexes(schema.table_id);
            for idx_meta in &indexes {
                let Some(col_pos) = schema
                    .columns
                    .iter()
                    .position(|c| c.name == idx_meta.column_name)
                else {
                    continue;
                };
                let Some(idx_tree) = catalog.index_tree(idx_meta.index_id) else {
                    continue;
                };
                let Some(ranges) = QueryEngine::extract_column_ranges(&bf.predicate, col_pos)
                else {
                    continue;
                };
                if ranges.is_empty() {
                    continue;
                }
                if !ranges.iter().all(is_point) {
                    // Range predicate (`g > 5`, `g >= 0`, ...): collect PKs from the index first
                    // (no table reads). Too many PKs means the full scan is cheaper: fall back.
                    // Tuning: threshold for secondary range scan vs full table scan.
                    // If candidate entries exceed cap, break early before expensive
                    // deserialization to prevent waste on wide range predicates.
                    const RANGE_DML_PK_CAP: usize = 1024;
                    let mut seen_pks = HashSet::new();
                    let mut pks: Vec<Vec<u8>> = Vec::new();
                    let mut raw_scanned = 0usize;
                    let mut over_cap = false;
                    'collect: for r in &ranges {
                        for (idx_key, encoded) in txn_mgr.range_scan(txn_id, &idx_tree, r)? {
                            if idx_key.first() == Some(&OVERFLOW_KEY_TAG) {
                                continue;
                            }
                            raw_scanned += 1;
                            if raw_scanned > RANGE_DML_PK_CAP {
                                over_cap = true;
                                break 'collect;
                            }
                            let ids = Self::idx_decode_entry(
                                txn_mgr, txn_id, &idx_tree, &idx_key, &encoded, None,
                            )?;
                            for pk in ids {
                                if seen_pks.insert(pk.clone()) {
                                    pks.push(pk);
                                    if pks.len() > RANGE_DML_PK_CAP {
                                        over_cap = true;
                                        break 'collect;
                                    }
                                }
                            }
                        }
                    }
                    if over_cap {
                        return txn_mgr.scan_unlocked(txn_id, tree);
                    }
                    pks.sort();
                    let mut out = Vec::with_capacity(pks.len());
                    for pk in pks {
                        if let Some(row) = txn_mgr.get(txn_id, tree, &pk)? {
                            out.push((pk, row));
                        }
                    }
                    return Ok(out);
                }
                let mut seen_pks = HashSet::new();
                let mut out = Vec::new();
                for r in &ranges {
                    for (idx_key, encoded) in txn_mgr.range_scan(txn_id, &idx_tree, r)? {
                        if idx_key.first() == Some(&OVERFLOW_KEY_TAG) {
                            continue;
                        }
                        let pks = Self::idx_decode_entry(
                            txn_mgr, txn_id, &idx_tree, &idx_key, &encoded, None,
                        )?;
                        for pk in pks {
                            if !seen_pks.insert(pk.clone()) {
                                continue;
                            }
                            if let Some(row) = txn_mgr.get(txn_id, tree, &pk)? {
                                out.push((pk, row));
                            }
                        }
                    }
                }
                // keep PK order, same as the full-scan / PK-range paths
                out.sort_by(|a, b| a.0.cmp(&b.0));
                return Ok(out);
            }
        }
        txn_mgr.scan_unlocked(txn_id, tree)
    }

    fn exec_update(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        assignments: &[(usize, Value)],
        increments: &[(usize, i64)],
        filter: Option<&BoundFilter>,
    ) -> Result<ExecutionResult> {
        Self::acquire_table_shared(txn_mgr, txn_id, schema.table_id)?;
        for (col_idx, new_val) in assignments {
            if *col_idx >= schema.columns.len() {
                return Err(Error::TransactionError(format!(
                    "Column index {} out of bounds for table '{}'",
                    col_idx, schema.name
                )));
            }
            Self::validate_column_value(&schema.name, &schema.columns[*col_idx], new_val)?;
        }
        let tree = catalog.table_tree(schema.table_id).ok_or_else(|| {
            Error::TransactionError("Table storage B+Tree not initialized".to_string())
        })?;
        let pk_idx = Self::primary_key_index(schema);
        // Narrow the scan (PK ranges, else point lookups on a secondary index);
        // bf.evaluate below still filters every row. Otherwise full scan as before.
        let entries =
            Self::narrow_dml_entries(catalog, txn_mgr, txn_id, schema, &tree, filter, pk_idx)?;
        let indexes = catalog.get_table_indexes(schema.table_id);

        let mut planned_updates = Vec::new();
        let mut updating_old_pks = HashSet::new();
        let mut matched_rows = Vec::new();

        for (old_pk_bytes, row_bytes) in entries {
            let mut tuple =
                Tuple::deserialize_for_table_txn(&row_bytes, schema.columns.len(), txn_mgr)?;
            if let Some(bf) = filter
                && !bf.evaluate(&tuple)
            {
                continue;
            }
            let old_tuple = tuple.clone();
            matched_rows.push((old_pk_bytes.clone(), old_tuple.clone()));
            for (col_idx, new_val) in assignments {
                tuple[*col_idx] = new_val.clone();
            }
            for (col_idx, delta) in increments {
                let next = match tuple.get(*col_idx) {
                    Some(Value::Int64(v)) => {
                        Value::Int64(v.checked_add(*delta).ok_or_else(|| {
                            Error::TransactionError("Integer overflow in UPDATE".to_string())
                        })?)
                    }
                    Some(Value::Null) => Value::Null,
                    _ => {
                        return Err(Error::TransactionError(
                            "UPDATE increment needs an INT column".to_string(),
                        ));
                    }
                };
                tuple[*col_idx] = next;
            }
            let new_pk_bytes = tuple[pk_idx].to_key_bytes();
            updating_old_pks.insert(old_pk_bytes.clone());
            planned_updates.push((old_pk_bytes, old_tuple, new_pk_bytes, tuple));
        }

        Self::acquire_filter_range_locks(
            catalog,
            txn_mgr,
            txn_id,
            schema,
            &tree,
            filter,
            &matched_rows,
        )?;

        let mut idx_trees = Vec::new();
        for idx_meta in &indexes {
            if let Some(col_pos) = Self::idx_cols(schema, &idx_meta.column_name)
                && let Some(idx_tree) = catalog.index_tree(idx_meta.index_id)
            {
                idx_trees.push((idx_meta.clone(), col_pos, idx_tree));
            }
        }

        let mut lock_targets: Vec<(&Arc<mitrdb_txn::BPlusTree>, Vec<u8>)> = Vec::new();
        for (old_pk_bytes, old_tuple, new_pk_bytes, new_tuple) in &planned_updates {
            lock_targets.push((&tree, old_pk_bytes.clone()));
            if new_pk_bytes != old_pk_bytes {
                lock_targets.push((&tree, new_pk_bytes.clone()));
            }
            for (idx_meta, col_pos, idx_tree) in &idx_trees {
                let old_idx_key = Self::ikey(col_pos, old_tuple);
                let new_idx_key = Self::ikey(col_pos, new_tuple);
                let old_in = Self::predicate_matches(schema, old_tuple, &idx_meta.predicate);
                let new_in = Self::predicate_matches(schema, new_tuple, &idx_meta.predicate);
                if !old_in && !new_in {
                    continue;
                }
                // Index entry is never written when membership + key + pk are unchanged: no lock needed.
                if old_in && new_in && new_idx_key == old_idx_key && new_pk_bytes == old_pk_bytes {
                    continue;
                }
                lock_targets.push((idx_tree, old_idx_key.clone()));
                if new_idx_key != old_idx_key {
                    lock_targets.push((idx_tree, new_idx_key));
                }
            }
        }
        txn_mgr.acquire_exclusive_keys(txn_id, &lock_targets)?;

        let mut batch_seen_pks = HashSet::new();
        for (old_pk_bytes, _, new_pk_bytes, _) in &planned_updates {
            if !batch_seen_pks.insert(new_pk_bytes.clone()) {
                return Err(Error::WriteConflict(format!(
                    "Duplicate primary key in UPDATE on table '{}'",
                    schema.name
                )));
            }
            if new_pk_bytes != old_pk_bytes
                && !updating_old_pks.contains(new_pk_bytes)
                && txn_mgr.get(txn_id, &tree, new_pk_bytes)?.is_some()
            {
                return Err(Error::WriteConflict(format!(
                    "Primary key conflict in UPDATE on table '{}'",
                    schema.name
                )));
            }
        }

        for (idx_meta, col_pos, idx_tree) in &idx_trees {
            if idx_meta.unique {
                let mut batch_seen_keys = HashSet::new();
                for (old_pk_bytes, _, _, new_tuple) in &planned_updates {
                    if !Self::predicate_matches(schema, new_tuple, &idx_meta.predicate) {
                        continue;
                    }
                    if col_pos.iter().any(|&i| matches!(new_tuple[i], Value::Null)) {
                        continue;
                    }
                    let new_idx_key = Self::ikey(col_pos, new_tuple);
                    if !batch_seen_keys.insert(new_idx_key.clone()) {
                        return Err(Error::WriteConflict(format!(
                            "Duplicate key violates unique index '{}'",
                            idx_meta.name
                        )));
                    }
                    {
                        let (existing_pks, _) =
                            Self::idx_read_all(txn_mgr, txn_id, idx_tree, &new_idx_key)?;
                        if existing_pks.iter().any(|existing_pk| {
                            existing_pk != old_pk_bytes && !updating_old_pks.contains(existing_pk)
                        }) {
                            return Err(Error::WriteConflict(format!(
                                "Duplicate key violates unique index '{}'",
                                idx_meta.name
                            )));
                        }
                    }
                }
            }
        }

        for (old_pk_bytes, old_tuple, new_pk_bytes, new_tuple) in &planned_updates {
            if new_pk_bytes != old_pk_bytes {
                let _ = txn_mgr.delete(txn_id, &tree, old_pk_bytes)?;
            }
            for (idx_meta, col_pos, idx_tree) in &idx_trees {
                let old_idx_key = Self::ikey(col_pos, old_tuple);
                let new_idx_key = Self::ikey(col_pos, new_tuple);
                let old_in = Self::predicate_matches(schema, old_tuple, &idx_meta.predicate);
                let new_in = Self::predicate_matches(schema, new_tuple, &idx_meta.predicate);
                if !old_in {
                    continue;
                }
                if old_in && new_in && old_idx_key == new_idx_key && old_pk_bytes == new_pk_bytes {
                    continue;
                }
                if true {
                    let (mut pks, old_raw) =
                        Self::idx_read_all(txn_mgr, txn_id, idx_tree, &old_idx_key)?;
                    if !pks.is_empty() {
                        pks.retain(|pk| pk != old_pk_bytes);
                        Self::idx_write_all(
                            txn_mgr,
                            txn_id,
                            idx_tree,
                            &old_idx_key,
                            &pks,
                            &old_raw,
                        )?;
                    }
                }
            }
        }

        let mut updated = 0;
        for (old_pk_bytes, old_tuple, new_pk_bytes, new_tuple) in &planned_updates {
            if updated % 64 == 63 {
                txn_mgr.relieve_wal_pressure(WAL_PRESSURE_LIMIT_BYTES)?;
            }
            let new_row_bytes = Tuple::serialize_txn(new_tuple, txn_mgr, txn_id)?;
            txn_mgr.put(txn_id, &tree, new_pk_bytes, &new_row_bytes)?;

            for (idx_meta, col_pos, idx_tree) in &idx_trees {
                let old_idx_key = Self::ikey(col_pos, old_tuple);
                let new_idx_key = Self::ikey(col_pos, new_tuple);
                let old_in = Self::predicate_matches(schema, old_tuple, &idx_meta.predicate);
                let new_in = Self::predicate_matches(schema, new_tuple, &idx_meta.predicate);
                if !new_in {
                    continue;
                }
                if old_in && new_in && old_idx_key == new_idx_key && old_pk_bytes == new_pk_bytes {
                    continue;
                }
                if true {
                    let (mut pks, old_raw) =
                        Self::idx_read_all(txn_mgr, txn_id, idx_tree, &new_idx_key)?;
                    if !pks.contains(new_pk_bytes) {
                        pks.push(new_pk_bytes.clone());
                        pks.sort();
                    }
                    Self::idx_write_all(txn_mgr, txn_id, idx_tree, &new_idx_key, &pks, &old_raw)?;
                }
            }

            updated += 1;
        }

        Ok(ExecutionResult::Affected(updated))
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_seq_scan(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        projection: &[usize],
        filter: Option<&BoundFilter>,
        sort_keys: &[(usize, bool)],
        limit: Option<usize>,
        offset: usize,
        top_n: bool,
    ) -> Result<ExecutionResult> {
        let tree = catalog.table_tree(schema.table_id).ok_or_else(|| {
            Error::TransactionError("Table storage B+Tree not initialized".to_string())
        })?;
        let pk_idx = Self::primary_key_index(schema);

        Self::acquire_pre_scan_range_locks(catalog, txn_mgr, txn_id, schema, &tree, filter)?;

        let mut matched_tuples = Vec::new();
        match filter {
            None => {
                let entries = txn_mgr.scan(txn_id, &tree)?;
                matched_tuples.reserve(entries.len());
                for (_pk_bytes, row_bytes) in entries {
                    matched_tuples.push(Tuple::deserialize_for_table_txn(
                        &row_bytes,
                        schema.columns.len(),
                        txn_mgr,
                    )?);
                }
            }
            Some(bf) => {
                if let Some(pk_ranges) = QueryEngine::extract_column_ranges(&bf.predicate, pk_idx) {
                    let mut matched_rows = Vec::new();
                    let mut seen_pks = HashSet::new();
                    for r in &pk_ranges {
                        let entries = txn_mgr.range_scan(txn_id, &tree, r)?;
                        matched_tuples.reserve(entries.len());
                        matched_rows.reserve(entries.len());
                        for (pk_bytes, row_bytes) in entries {
                            if !seen_pks.insert(pk_bytes.clone()) {
                                continue;
                            }
                            let tuple = Tuple::deserialize_for_table_txn(
                                &row_bytes,
                                schema.columns.len(),
                                txn_mgr,
                            )?;
                            if bf.evaluate(&tuple) {
                                matched_rows.push((pk_bytes, tuple.clone()));
                                matched_tuples.push(tuple);
                            }
                        }
                    }
                    Self::lock_matched_row_keys(
                        catalog,
                        txn_mgr,
                        txn_id,
                        schema,
                        &tree,
                        &matched_rows,
                    )?;
                } else {
                    let entries = txn_mgr.scan_unlocked(txn_id, &tree)?;
                    let mut matched_rows = Vec::with_capacity(entries.len());
                    matched_tuples.reserve(entries.len());
                    for (pk_bytes, row_bytes) in entries {
                        let tuple = Tuple::deserialize_for_table_txn(
                            &row_bytes,
                            schema.columns.len(),
                            txn_mgr,
                        )?;
                        if bf.evaluate(&tuple) {
                            matched_rows.push((pk_bytes, tuple.clone()));
                            matched_tuples.push(tuple);
                        }
                    }
                    Self::lock_matched_row_keys(
                        catalog,
                        txn_mgr,
                        txn_id,
                        schema,
                        &tree,
                        &matched_rows,
                    )?;
                }
            }
        }

        Self::finalize_rows(
            schema,
            matched_tuples,
            projection,
            sort_keys,
            limit,
            offset,
            top_n,
        )
    }

    #[allow(clippy::too_many_arguments)]
    #[allow(clippy::too_many_arguments)]
    fn try_index_lookup_join_right(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        right_schema: &TableSchema,
        right_plan: &PhysicalPlan,
        left_rows: &[Vec<Value>],
        l_col: usize,
        r_col: usize,
    ) -> Result<Option<Vec<Vec<Value>>>> {
        const INDEX_JOIN_MAX_KEYS: usize = 256;

        let right_filter = match right_plan {
            PhysicalPlan::SeqScan {
                schema,
                filter,
                sort_keys,
                limit: None,
                offset: 0,
                ..
            } if schema.table_id == right_schema.table_id && sort_keys.is_empty() => {
                filter.as_ref()
            }
            _ => return Ok(None),
        };

        let pk_idx = Self::primary_key_index(right_schema);
        let is_pk = r_col == pk_idx;
        let sec_index = if is_pk {
            None
        } else {
            let col_name = &right_schema.columns[r_col].name;
            let mut indexes = catalog.get_table_indexes(right_schema.table_id);
            indexes.sort_by_key(|i| i.index_id);
            indexes.into_iter().find(|idx| &idx.column_name == col_name)
        };

        if !is_pk && sec_index.is_none() {
            return Ok(None);
        }

        let mut unique_keys: Vec<Value> = Vec::new();
        let mut seen_keys: HashSet<Value> = HashSet::new();
        for lrow in left_rows {
            let val = &lrow[l_col];
            if matches!(val, Value::Null) {
                continue;
            }
            if seen_keys.insert(val.clone()) {
                if unique_keys.len() >= INDEX_JOIN_MAX_KEYS {
                    return Ok(None);
                }
                unique_keys.push(val.clone());
            }
        }

        Self::acquire_table_shared(txn_mgr, txn_id, right_schema.table_id)?;
        if unique_keys.is_empty() {
            return Ok(Some(Vec::new()));
        }

        let table_tree = catalog.table_tree(right_schema.table_id).ok_or_else(|| {
            Error::TransactionError("Table storage B+Tree not initialized".to_string())
        })?;
        let is_serializable = txn_mgr.isolation_level(txn_id) == Some(IsolationLevel::Serializable);

        let mut matched_rows: Vec<(Vec<u8>, Vec<Value>)> = Vec::new();
        let mut result_rows: Vec<Vec<Value>> = Vec::new();
        let mut seen_pks: HashSet<Vec<u8>> = HashSet::new();

        if is_pk {
            for key in &unique_keys {
                let range = KeyRange::point(key.to_key_bytes());
                if is_serializable {
                    txn_mgr.lock_range(txn_id, &table_tree, &range)?;
                }
                let entries = txn_mgr.range_scan(txn_id, &table_tree, &range)?;
                for (pk_bytes, row_bytes) in entries {
                    if !seen_pks.insert(pk_bytes.clone()) {
                        continue;
                    }
                    let tuple = Tuple::deserialize_for_table_txn(
                        &row_bytes,
                        right_schema.columns.len(),
                        txn_mgr,
                    )?;
                    if right_filter.is_none_or(|bf| bf.evaluate(&tuple)) {
                        if is_serializable {
                            matched_rows.push((pk_bytes, tuple.clone()));
                        }
                        result_rows.push(tuple);
                    }
                }
            }
        } else if let Some(idx_meta) = sec_index {
            let idx_tree = catalog.index_tree(idx_meta.index_id).ok_or_else(|| {
                Error::TransactionError("Secondary index B+Tree not initialized".to_string())
            })?;
            for key in &unique_keys {
                let range = KeyRange::point(key.to_key_bytes());
                if is_serializable {
                    txn_mgr.lock_range(txn_id, &idx_tree, &range)?;
                }
                let idx_entries = txn_mgr.range_scan(txn_id, &idx_tree, &range)?;
                for (idx_key, encoded_pks) in idx_entries {
                    if idx_key.first() == Some(&OVERFLOW_KEY_TAG) {
                        continue;
                    }
                    let pks = Self::idx_decode_entry(
                        txn_mgr,
                        txn_id,
                        &idx_tree,
                        &idx_key,
                        &encoded_pks,
                        None,
                    )?;
                    for pk_bytes in pks {
                        if !seen_pks.insert(pk_bytes.clone()) {
                            continue;
                        }
                        if let Some(row_bytes) = txn_mgr.get(txn_id, &table_tree, &pk_bytes)? {
                            let tuple = Tuple::deserialize_for_table_txn(
                                &row_bytes,
                                right_schema.columns.len(),
                                txn_mgr,
                            )?;
                            if right_filter.is_none_or(|bf| bf.evaluate(&tuple)) {
                                if is_serializable {
                                    matched_rows.push((pk_bytes, tuple.clone()));
                                }
                                result_rows.push(tuple);
                            }
                        }
                    }
                }
            }
            if is_serializable && !matched_rows.is_empty() {
                Self::lock_matched_row_keys(
                    catalog,
                    txn_mgr,
                    txn_id,
                    right_schema,
                    &table_tree,
                    &matched_rows,
                )?;
            }
        }

        Ok(Some(result_rows))
    }

    fn exec_index_scan(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        index_id: u32,
        lookup_value: &Value,
        projection: &[usize],
        sort_keys: &[(usize, bool)],
        limit: Option<usize>,
        offset: usize,
        top_n: bool,
    ) -> Result<ExecutionResult> {
        let range = KeyRange::point(lookup_value.to_key_bytes());
        self.exec_index_range_scan(
            catalog,
            txn_mgr,
            txn_id,
            schema,
            index_id,
            &[range],
            None,
            projection,
            sort_keys,
            limit,
            offset,
            top_n,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_index_range_scan(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        index_id: u32,
        ranges: &[KeyRange],
        filter: Option<&BoundFilter>,
        projection: &[usize],
        sort_keys: &[(usize, bool)],
        limit: Option<usize>,
        offset: usize,
        top_n: bool,
    ) -> Result<ExecutionResult> {
        let table_tree = catalog.table_tree(schema.table_id).ok_or_else(|| {
            Error::TransactionError("Table storage B+Tree not initialized".to_string())
        })?;
        let idx_tree = catalog.index_tree(index_id).ok_or_else(|| {
            Error::TransactionError("Secondary index B+Tree not initialized".to_string())
        })?;

        if txn_mgr.isolation_level(txn_id) == Some(IsolationLevel::Serializable) {
            for range in ranges {
                txn_mgr.lock_range(txn_id, &idx_tree, range)?;
            }
            if let Some(bf) = filter {
                Self::acquire_pre_scan_range_locks(
                    catalog,
                    txn_mgr,
                    txn_id,
                    schema,
                    &table_tree,
                    Some(bf),
                )?;
            }
        }

        let mut matched_tuples = Vec::new();
        let mut matched_rows = Vec::new();
        let mut seen_pks = HashSet::new();

        for range in ranges {
            let idx_entries = txn_mgr.range_scan(txn_id, &idx_tree, range)?;
            for (idx_key, encoded_pks) in idx_entries {
                if idx_key.first() == Some(&OVERFLOW_KEY_TAG) {
                    continue;
                }
                let pks = Self::idx_decode_entry(
                    txn_mgr,
                    txn_id,
                    &idx_tree,
                    &idx_key,
                    &encoded_pks,
                    None,
                )?;
                for pk_bytes in pks {
                    if !seen_pks.insert(pk_bytes.clone()) {
                        continue;
                    }
                    if let Some(row_bytes) = txn_mgr.get(txn_id, &table_tree, &pk_bytes)? {
                        let tuple = Tuple::deserialize_for_table_txn(
                            &row_bytes,
                            schema.columns.len(),
                            txn_mgr,
                        )?;
                        if filter.is_none_or(|bf| bf.evaluate(&tuple)) {
                            matched_rows.push((pk_bytes, tuple.clone()));
                            matched_tuples.push(tuple);
                        }
                    }
                }
            }
        }

        if txn_mgr.isolation_level(txn_id) == Some(IsolationLevel::Serializable) {
            Self::lock_matched_row_keys(
                catalog,
                txn_mgr,
                txn_id,
                schema,
                &table_tree,
                &matched_rows,
            )?;
        }

        Self::finalize_rows(
            schema,
            matched_tuples,
            projection,
            sort_keys,
            limit,
            offset,
            top_n,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn exec_index_ordered_scan(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        index_id: u32,
        ranges: &[KeyRange],
        descending: bool,
        pk_descending: bool,
        filter: Option<&BoundFilter>,
        projection: &[usize],
        limit: Option<usize>,
        offset: usize,
    ) -> Result<ExecutionResult> {
        let table_tree = catalog.table_tree(schema.table_id).ok_or_else(|| {
            Error::TransactionError("Table storage B+Tree not initialized".to_string())
        })?;
        let idx_tree = catalog.index_tree(index_id).ok_or_else(|| {
            Error::TransactionError("Secondary index B+Tree not initialized".to_string())
        })?;

        let columns: Vec<String> = projection
            .iter()
            .map(|&i| schema.columns[i].name.clone())
            .collect();

        if limit == Some(0) {
            for range in ranges {
                if txn_mgr.isolation_level(txn_id) == Some(IsolationLevel::Serializable) {
                    txn_mgr.lock_range(txn_id, &idx_tree, range)?;
                }
            }
            Self::acquire_filter_range_locks(
                catalog,
                txn_mgr,
                txn_id,
                schema,
                &table_tree,
                filter,
                &[],
            )?;
            return Ok(ExecutionResult::Rows {
                columns,
                rows: Vec::new(),
            });
        }

        if txn_mgr.isolation_level(txn_id) == Some(IsolationLevel::Serializable) {
            for range in ranges {
                txn_mgr.lock_range(txn_id, &idx_tree, range)?;
            }
            Self::acquire_pre_scan_range_locks(
                catalog,
                txn_mgr,
                txn_id,
                schema,
                &table_tree,
                filter,
            )?;
        }

        let mut ordered_ranges: Vec<&KeyRange> = ranges.iter().collect();
        if descending {
            ordered_ranges.reverse();
        }

        let mut result_tuples = Vec::new();
        let mut matched_rows = Vec::new();
        let mut seen_pks = HashSet::new();
        let mut skipped = 0usize;

        'range_loop: for range in ordered_ranges {
            let limit_for_scan = limit.map(|l| l.saturating_add(offset).saturating_add(512));
            let idx_entries = if let Some(l) = limit_for_scan {
                txn_mgr.range_scan_directed_limited(txn_id, &idx_tree, range, descending, l)?
            } else {
                txn_mgr.range_scan_directed(txn_id, &idx_tree, range, descending)?
            };
            for (idx_key, encoded_pks) in idx_entries {
                if idx_key.first() == Some(&OVERFLOW_KEY_TAG) {
                    continue;
                }
                let mut pks = Self::idx_decode_entry(
                    txn_mgr,
                    txn_id,
                    &idx_tree,
                    &idx_key,
                    &encoded_pks,
                    None,
                )?;
                if pk_descending {
                    pks.reverse();
                }
                for pk_bytes in pks {
                    if !seen_pks.insert(pk_bytes.clone()) {
                        continue;
                    }
                    if let Some(row_bytes) = txn_mgr.get(txn_id, &table_tree, &pk_bytes)? {
                        let tuple = Tuple::deserialize_for_table_txn(
                            &row_bytes,
                            schema.columns.len(),
                            txn_mgr,
                        )?;
                        if filter.is_none_or(|bf| bf.evaluate(&tuple)) {
                            matched_rows.push((pk_bytes, tuple.clone()));
                            if skipped < offset {
                                skipped += 1;
                            } else {
                                result_tuples.push(tuple);
                                if let Some(lim) = limit
                                    && result_tuples.len() >= lim
                                {
                                    break 'range_loop;
                                }
                            }
                        }
                    }
                }
            }
        }

        if txn_mgr.isolation_level(txn_id) == Some(IsolationLevel::Serializable) {
            Self::lock_matched_row_keys(
                catalog,
                txn_mgr,
                txn_id,
                schema,
                &table_tree,
                &matched_rows,
            )?;
        }

        let rows = result_tuples
            .into_iter()
            .map(|tuple| projection.iter().map(|&i| tuple[i].clone()).collect())
            .collect();
        Ok(ExecutionResult::Rows { columns, rows })
    }

    pub fn cmp_tuples(
        a: &[Value],
        b: &[Value],
        sort_keys: &[(usize, bool)],
        pk_idx: usize,
    ) -> Ordering {
        for &(col_idx, desc) in sort_keys {
            let c = a[col_idx].cmp(&b[col_idx]);
            let directed = if desc { c.reverse() } else { c };
            if directed != Ordering::Equal {
                return directed;
            }
        }
        a[pk_idx].cmp(&b[pk_idx])
    }

    fn finalize_rows(
        schema: &TableSchema,
        mut tuples: Vec<Vec<Value>>,
        projection: &[usize],
        sort_keys: &[(usize, bool)],
        limit: Option<usize>,
        offset: usize,
        top_n: bool,
    ) -> Result<ExecutionResult> {
        let columns: Vec<String> = projection
            .iter()
            .map(|&i| schema.columns[i].name.clone())
            .collect();
        if sort_keys.is_empty()
            && limit.is_none()
            && offset == 0
            && projection.len() == schema.columns.len()
            && projection.iter().enumerate().all(|(i, &p)| p == i)
        {
            return Ok(ExecutionResult::Rows {
                columns,
                rows: tuples,
            });
        }

        if limit == Some(0) || offset >= tuples.len() {
            return Ok(ExecutionResult::Rows {
                columns,
                rows: Vec::new(),
            });
        }

        let pk_idx = Self::primary_key_index(schema);
        let selected_tuples: Vec<Vec<Value>> = if !sort_keys.is_empty() {
            if let Some(lim) = limit {
                let k = offset.saturating_add(lim);
                if top_n && k < tuples.len() {
                    let mut heap: BinaryHeap<TopNCandidate<'_>> = BinaryHeap::with_capacity(k);
                    for tuple in tuples {
                        let cand = TopNCandidate {
                            tuple,
                            sort_keys,
                            pk_idx,
                        };
                        if heap.len() < k {
                            heap.push(cand);
                        } else if let Some(worst) = heap.peek()
                            && cand < *worst
                        {
                            let _ = heap.pop();
                            heap.push(cand);
                        }
                    }
                    let sorted_top = heap.into_sorted_vec();
                    sorted_top
                        .into_iter()
                        .skip(offset)
                        .take(lim)
                        .map(|c| c.tuple)
                        .collect()
                } else {
                    tuples.sort_by(|a, b| Self::cmp_tuples(a, b, sort_keys, pk_idx));
                    tuples.into_iter().skip(offset).take(lim).collect()
                }
            } else {
                tuples.sort_by(|a, b| Self::cmp_tuples(a, b, sort_keys, pk_idx));
                tuples.into_iter().skip(offset).collect()
            }
        } else {
            let iter = tuples.into_iter().skip(offset);
            match limit {
                Some(lim) => iter.take(lim).collect(),
                None => iter.collect(),
            }
        };

        let is_identity = projection.len() == schema.columns.len()
            && projection.iter().enumerate().all(|(i, &p)| p == i);
        let rows = if is_identity {
            selected_tuples
        } else {
            selected_tuples
                .into_iter()
                .map(|tuple| projection.iter().map(|&i| tuple[i].clone()).collect())
                .collect()
        };
        Ok(ExecutionResult::Rows { columns, rows })
    }

    fn exec_delete(
        &self,
        catalog: &Catalog,
        txn_mgr: &TxnManager,
        txn_id: TxnId,
        schema: &TableSchema,
        filter: Option<&BoundFilter>,
    ) -> Result<ExecutionResult> {
        Self::acquire_table_shared(txn_mgr, txn_id, schema.table_id)?;
        let tree = catalog.table_tree(schema.table_id).ok_or_else(|| {
            Error::TransactionError("Table storage B+Tree not initialized".to_string())
        })?;
        let indexes = catalog.get_table_indexes(schema.table_id);
        let pk_idx = Self::primary_key_index(schema);
        // Narrow the scan (PK ranges, else point lookups on a secondary index);
        // bf.evaluate below still filters every row. Otherwise full scan as before.
        let entries =
            Self::narrow_dml_entries(catalog, txn_mgr, txn_id, schema, &tree, filter, pk_idx)?;

        let mut to_delete = Vec::new();
        for (pk_bytes, row_bytes) in entries {
            let tuple =
                Tuple::deserialize_for_table_txn(&row_bytes, schema.columns.len(), txn_mgr)?;
            if let Some(bf) = filter
                && !bf.evaluate(&tuple)
            {
                continue;
            }
            to_delete.push((pk_bytes, tuple));
        }

        Self::acquire_filter_range_locks(
            catalog, txn_mgr, txn_id, schema, &tree, filter, &to_delete,
        )?;

        let mut idx_trees = Vec::new();
        for idx_meta in &indexes {
            if let Some(col_pos) = Self::idx_cols(schema, &idx_meta.column_name)
                && let Some(idx_tree) = catalog.index_tree(idx_meta.index_id)
            {
                idx_trees.push((col_pos, idx_tree));
            }
        }

        let mut lock_targets: Vec<(&Arc<mitrdb_txn::BPlusTree>, Vec<u8>)> = Vec::new();
        if to_delete.is_empty()
            && let Some(bf) = filter
            && matches!(
                bf.predicate,
                BoundPredicate::Comparison {
                    op: CompareOp::Eq,
                    ..
                }
            )
        {
            if bf.column_idx == pk_idx {
                lock_targets.push((&tree, bf.value.to_key_bytes()));
            } else {
                for (col_pos, idx_tree) in &idx_trees {
                    if col_pos.len() == 1 && col_pos[0] == bf.column_idx {
                        lock_targets.push((idx_tree, bf.value.to_key_bytes()));
                    }
                }
            }
        }
        let mut seen_lock_targets: HashSet<(usize, Vec<u8>)> = HashSet::new();
        for (t, k) in &lock_targets {
            seen_lock_targets.insert((Arc::as_ptr(t) as usize, k.clone()));
        }
        for (pk_bytes, tuple) in &to_delete {
            let tree_ptr = Arc::as_ptr(&tree) as usize;
            if seen_lock_targets.insert((tree_ptr, pk_bytes.clone())) {
                lock_targets.push((&tree, pk_bytes.clone()));
            }
            for (col_pos, idx_tree) in &idx_trees {
                let idx_k = Self::ikey(col_pos, tuple);
                let idx_ptr = Arc::as_ptr(idx_tree) as usize;
                if seen_lock_targets.insert((idx_ptr, idx_k.clone())) {
                    lock_targets.push((idx_tree, idx_k));
                }
            }
        }
        txn_mgr.acquire_exclusive_keys(txn_id, &lock_targets)?;

        let pk_slices: Vec<&[u8]> = to_delete.iter().map(|(pk, _)| pk.as_slice()).collect();
        let deleted = txn_mgr.delete_batch(txn_id, &tree, &pk_slices)?;

        // Group index removals per distinct (tree, idx_key) so duplicate index keys
        // undergo exactly one read-modify-write cycle instead of O(N) writes.
        let mut idx_removals: std::collections::HashMap<(usize, Vec<u8>), HashSet<Vec<u8>>> =
            std::collections::HashMap::new();
        for (pk_bytes, tuple) in &to_delete {
            for (idx_pos, (col_pos, _)) in idx_trees.iter().enumerate() {
                let idx_key = Self::ikey(col_pos, tuple);
                idx_removals
                    .entry((idx_pos, idx_key))
                    .or_default()
                    .insert(pk_bytes.clone());
            }
        }

        for ((idx_pos, idx_key), pks_to_remove) in idx_removals {
            let (_, idx_tree) = &idx_trees[idx_pos];
            let (mut pks, old_raw) = Self::idx_read_all(txn_mgr, txn_id, idx_tree, &idx_key)?;
            if !pks.is_empty() {
                pks.retain(|pk| !pks_to_remove.contains(pk));
                Self::idx_write_all(txn_mgr, txn_id, idx_tree, &idx_key, &pks, &old_raw)?;
            }
        }

        Ok(ExecutionResult::Affected(deleted))
    }
}

impl Default for Executor {
    fn default() -> Self {
        Self::new()
    }
}
