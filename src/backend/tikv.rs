use crate::backend::coprocessor::{Coprocessor, Projected};
use crate::error::TitoError;
use crate::exact::{self, ExactBatch};
use crate::fence::{
    exclusive_key_of, guard_keys, name_fence_keys, note_guard, note_name, note_write, Guards, Lost,
    SharedFences,
};
use crate::index::RememberedEntry;
use crate::line::{Lines, Turn};
use crate::queue::QueueNotification;
use crate::read::{FieldsRequest, Guarded, Noted, Request, Rows};
use crate::row::{document_field, row_document, row_key};
use crate::types::{
    validate_delete_range, DBUuid, Guard, Sealed, TitoEngine, TitoKvPair, TitoTransaction,
    TitoValue,
};
use crate::utils::key_after_bytes;
use async_trait::async_trait;
use futures::future::{try_join, try_join_all};
use futures::lock::Mutex;
use rand::Rng;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tikv_client::transaction::ResolveLocksOptions;
use tikv_client::{
    Backoff, ProtoLockInfo, Snapshot, Timestamp, TimestampExt, Transaction, TransactionClient,
    TransactionOptions,
};
use tokio::time::{sleep, timeout_at};

pub(crate) const MAX_TRANSACTION_RETRIES: u32 = 10;
const CONFLICT_PATIENCE: Duration = Duration::from_secs(15);
const MAX_READ_LOCK_RESOLUTION_ATTEMPTS: u32 = 8;
const READ_LOCK_RESOLUTION_BACKOFF: Duration = Duration::from_millis(25);
const TIMESTAMP_PATIENCE: Duration = Duration::from_secs(10);
const TIMESTAMP_CHANNEL_CLOSED: &str = "TimestampRequest channel is closed";
const SHORTEST_LOCK_LIFETIME_MS: i64 = 3_000;
const LOCK_SCAN_LIMIT: u32 = 1_024;
const TIKV_GRPC_MAX_DECODING_MESSAGE_BYTES: usize = 32 * 1024 * 1024;
pub const SCAN_RPC_BYTES: usize = 4 * 1024 * 1024;
pub const SCAN_RPC_FIRST_ROWS: u32 = 16;
pub const SCAN_RPC_MAX_ROWS: u32 = 4_096;
const GRPC_RESOURCE_EXHAUSTED: i32 = 8;
const GRPC_OUT_OF_RANGE: i32 = 11;

fn exceeds_message_limit(error: &tikv_client::Error) -> bool {
    match error {
        tikv_client::Error::GrpcAPI(status) => matches!(
            i32::from(status.code()),
            GRPC_RESOURCE_EXHAUSTED | GRPC_OUT_OF_RANGE
        ),
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => errors.iter().any(exceeds_message_limit),
        _ => false,
    }
}

fn scan_rows_for(largest_row_bytes: usize) -> u32 {
    (SCAN_RPC_BYTES / largest_row_bytes.max(1)).clamp(1, SCAN_RPC_MAX_ROWS as usize) as u32
}

fn contains_undetermined_error(error: &tikv_client::Error) -> bool {
    match error {
        tikv_client::Error::UndeterminedError(_) => true,
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => {
            errors.iter().any(contains_undetermined_error)
        }
        _ => false,
    }
}

fn contains_grpc_error(error: &tikv_client::Error) -> bool {
    match error {
        tikv_client::Error::Grpc(_) | tikv_client::Error::GrpcAPI(_) => true,
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => errors.iter().any(contains_grpc_error),
        _ => false,
    }
}

fn is_retryable_tikv_error(error: &tikv_client::Error) -> bool {
    match error {
        tikv_client::Error::RegionError(_)
        | tikv_client::Error::RegionForKeyNotFound { .. }
        | tikv_client::Error::RegionForRangeNotFound { .. }
        | tikv_client::Error::RegionNotFoundInResponse { .. }
        | tikv_client::Error::LeaderNotFound { .. }
        | tikv_client::Error::ResolveLockError(_)
        | tikv_client::Error::TxnNotFound(_)
        | tikv_client::Error::NoCurrentRegions
        | tikv_client::Error::EntryNotFoundInRegionCache
        | tikv_client::Error::PessimisticLockError { .. }
        | tikv_client::Error::Channel(_) => true,
        tikv_client::Error::InternalError { message } => message == TIMESTAMP_CHANNEL_CLOSED,
        tikv_client::Error::KeyError(key_error) => {
            key_error.locked.is_some()
                || key_error.conflict.is_some()
                || key_error.txn_not_found.is_some()
                || !key_error.retryable.is_empty()
        }
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => {
            !errors.is_empty() && errors.iter().all(is_retryable_tikv_error)
        }
        _ => false,
    }
}

fn write_conflicts(error: &tikv_client::Error) -> Vec<Option<(Vec<u8>, u64)>> {
    match error {
        tikv_client::Error::KeyError(key_error) => vec![key_error
            .conflict
            .as_ref()
            .map(|conflict| (conflict.key.clone(), conflict.conflict_commit_ts))],
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => {
            errors.iter().flat_map(write_conflicts).collect()
        }
        _ => vec![None],
    }
}

fn already_exist_key(error: &tikv_client::Error) -> Option<Vec<u8>> {
    match error {
        tikv_client::Error::KeyError(key_error) => key_error
            .already_exist
            .as_ref()
            .map(|exist| exist.key.clone()),
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => errors.iter().find_map(already_exist_key),
        _ => None,
    }
}

fn missing_lock_owners(error: &tikv_client::Error) -> Vec<u64> {
    match error {
        tikv_client::Error::TxnNotFound(missing) => vec![missing.start_ts],
        tikv_client::Error::KeyError(key_error) => key_error
            .txn_not_found
            .iter()
            .map(|missing| missing.start_ts)
            .collect(),
        tikv_client::Error::MultipleKeyErrors(errors)
        | tikv_client::Error::ExtractedErrors(errors) => {
            errors.iter().flat_map(missing_lock_owners).collect()
        }
        _ => Vec::new(),
    }
}

fn lock_expired(lock: &ProtoLockInfo, now: &Timestamp) -> bool {
    let lifetime = i64::try_from(lock.lock_ttl).unwrap_or(i64::MAX);
    Timestamp::from_version(lock.lock_version)
        .physical
        .saturating_add(lifetime)
        <= now.physical
}

fn timestamp_wait(attempt: u32) -> Duration {
    Duration::from_millis((50u64 << attempt.min(6)).min(2_000))
}

fn classify_tikv_error(
    e: tikv_client::Error,
    context: &str,
    retryable_flag: &AtomicBool,
) -> TitoError {
    let msg = format!("{}: {}", context, e);
    if contains_undetermined_error(&e) {
        return TitoError::CommitOutcomeUnknown(msg);
    }

    if is_retryable_tikv_error(&e) {
        retryable_flag.store(true, Ordering::Relaxed);
        TitoError::Retryable(msg)
    } else {
        TitoError::TransactionFailed(msg)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CommitFailureAction {
    Retry,
    Return,
}

fn commit_failure_action(error: &TitoError, retries: u32) -> CommitFailureAction {
    if error.is_retryable() && retries < MAX_TRANSACTION_RETRIES {
        CommitFailureAction::Retry
    } else {
        CommitFailureAction::Return
    }
}

fn gc_safepoint(mut current: Timestamp, retention: Duration) -> Timestamp {
    let retention_millis = i64::try_from(retention.as_millis()).unwrap_or(i64::MAX);
    current.physical = current.physical.saturating_sub(retention_millis).max(0);
    current.logical = 0;
    current
}

#[derive(Clone)]
pub struct TiKVBackend {
    pub client: Arc<TransactionClient>,
    pub active_transactions: Arc<Mutex<HashMap<String, TiKVTransaction>>>,
    coprocessor: Arc<Coprocessor>,
    notification: QueueNotification,
    shared_fences: Arc<SharedFences>,
    lines: Arc<Lines>,
}

impl TiKVBackend {
    pub fn with_notification(mut self, notification: QueueNotification) -> Self {
        self.notification = notification;
        self
    }

    pub fn notification(&self) -> &QueueNotification {
        &self.notification
    }
}

struct TransactionRegistration {
    backend: TiKVBackend,
    transaction: Option<TiKVTransaction>,
}

impl TransactionRegistration {
    async fn finish(&mut self) {
        if let Some(transaction) = &self.transaction {
            self.backend
                .active_transactions
                .lock()
                .await
                .remove(&transaction.id);
        }
        self.transaction = None;
    }
}

impl Drop for TransactionRegistration {
    fn drop(&mut self) {
        let Some(transaction) = self.transaction.take() else {
            return;
        };
        let backend = self.backend.clone();
        tokio::spawn(async move {
            backend
                .active_transactions
                .lock()
                .await
                .remove(&transaction.id);
            if !transaction.commit_started.load(Ordering::Acquire) {
                let _ = transaction.rollback().await;
            }
        });
    }
}

#[async_trait]
impl TitoEngine for TiKVBackend {
    type Transaction = TiKVTransaction;

    async fn begin_transaction(&self) -> Result<Self::Transaction, TitoError> {
        let first_try = Instant::now();
        let mut attempt = 0;
        let tx = loop {
            match self.client.begin_optimistic().await {
                Ok(tx) => break tx,
                Err(error) => {
                    attempt += 1;
                    let wait = timestamp_wait(attempt);
                    if first_try.elapsed() + wait > TIMESTAMP_PATIENCE {
                        let no_flag = AtomicBool::new(false);
                        return Err(classify_tikv_error(
                            error,
                            "Failed to begin transaction",
                            &no_flag,
                        ));
                    }
                    sleep(wait).await;
                }
            }
        };
        let start_version = tx.start_timestamp().version();
        let snapshot = self
            .client
            .snapshot(tx.start_timestamp(), TransactionOptions::new_optimistic());
        Ok(TiKVTransaction {
            id: DBUuid::new_v4().to_string(),
            inner: Arc::new(tokio::sync::Mutex::new(tx)),
            snapshot: Arc::new(tokio::sync::Mutex::new(snapshot)),
            client: self.client.clone(),
            coprocessor: self.coprocessor.clone(),
            had_retryable_error: Arc::new(AtomicBool::new(false)),
            commit_started: Arc::new(AtomicBool::new(false)),
            wrote: Arc::new(AtomicBool::new(false)),
            guards: Arc::new(tokio::sync::Mutex::new(Guards::default())),
            records: Arc::new(std::sync::Mutex::new(HashMap::new())),
            written: Arc::new(std::sync::Mutex::new(BTreeSet::new())),
            missing: Arc::new(std::sync::Mutex::new(HashSet::new())),
            inserts: Arc::new(std::sync::Mutex::new(HashMap::new())),
            refused: Arc::new(std::sync::Mutex::new(None)),
            queue_wakes: Arc::new(std::sync::Mutex::new(BTreeSet::new())),
            start_version,
            shared_fences: self.shared_fences.clone(),
            lines: self.lines.clone(),
            lost: Arc::new(std::sync::Mutex::new(None)),
        })
    }

    async fn transaction<F, Fut, T, E>(&self, f: F) -> Result<T, E>
    where
        F: FnOnce(Self::Transaction) -> Fut + Clone + Send,
        Fut: Future<Output = Result<T, E>> + Send,
        T: Send,
        E: From<TitoError> + Send + std::fmt::Debug,
    {
        let mut retries = 0;
        let mut base_delay_ms = 50u64;
        let mut contested = BTreeSet::new();
        let mut turn = None;
        let mut deadline = None;

        loop {
            let f_clone = f.clone();
            let tx = self
                .begin_transaction()
                .await
                .map_err(|e| {
                    TitoError::TransactionFailed(format!("Failed to begin transaction: {}", e))
                })
                .map_err(E::from)?;

            let mut registration = TransactionRegistration {
                backend: self.clone(),
                transaction: Some(tx.clone()),
            };

            {
                let mut active_transactions = self.active_transactions.lock().await;
                active_transactions.insert(tx.id.clone(), tx.clone());
            }

            let result = f_clone(tx.clone()).await;

            match result {
                Ok(value) => match tx.clone().commit().await {
                    Ok(_) => {
                        let wakes = {
                            let mut guard = tx
                                .queue_wakes
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner());
                            std::mem::take(&mut *guard)
                        };
                        registration.finish().await;
                        for (queue, partition) in wakes {
                            self.notification.notify(&queue, partition);
                        }
                        return Ok(value);
                    }
                    Err(e) => {
                        let lost = tx
                            .lost
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .take();
                        if !e.is_commit_outcome_unknown() {
                            let _ = tx.rollback().await;
                        }
                        registration.finish().await;

                        if let Some(lost) = lost.filter(|_| e.is_retryable()) {
                            let deadline =
                                *deadline.get_or_insert_with(|| Instant::now() + CONFLICT_PATIENCE);
                            if let Lost::Records(records) = lost {
                                contested.extend(records);
                                let keeps_its_turn = turn
                                    .as_mut()
                                    .is_some_and(|turn: &mut Turn| turn.also(&contested));
                                if !keeps_its_turn {
                                    drop(turn.take());
                                    let place = self.lines.wait(&contested);
                                    turn = timeout_at(deadline.into(), place).await.ok();
                                }
                            }
                            if Instant::now() < deadline {
                                continue;
                            }
                            return Err(E::from(e));
                        }
                        if commit_failure_action(&e, retries) == CommitFailureAction::Retry {
                            retries += 1;
                            let jitter = rand::thread_rng().gen_range(0..base_delay_ms / 2);
                            let delay = base_delay_ms + jitter;
                            sleep(Duration::from_millis(delay)).await;
                            base_delay_ms = (base_delay_ms * 2).min(2000);
                            continue;
                        }
                        return Err(E::from(e));
                    }
                },
                Err(e) => {
                    let is_retryable = tx.had_retryable_error.load(Ordering::Relaxed);
                    let _ = tx.rollback().await;
                    registration.finish().await;

                    if is_retryable && retries < MAX_TRANSACTION_RETRIES {
                        retries += 1;
                        let jitter = rand::thread_rng().gen_range(0..base_delay_ms / 2);
                        let delay = base_delay_ms + jitter;
                        sleep(Duration::from_millis(delay)).await;
                        base_delay_ms = (base_delay_ms * 2).min(2000);
                        continue;
                    }
                    return Err(e);
                }
            }
        }
    }

    async fn clear_active_transactions(&self) -> Result<(), TitoError> {
        let mut active_transactions = self.active_transactions.lock().await;
        let transactions: Vec<_> = active_transactions.drain().collect();
        drop(active_transactions);

        for (_tx_id, tx) in transactions {
            if !tx.commit_started.load(Ordering::Acquire) {
                let _ = tx.rollback().await;
            }
        }
        Ok(())
    }

    async fn delete_range(&self, start: &[u8], end: &[u8]) -> Result<(), TitoError> {
        validate_delete_range(start, end)?;
        let range: tikv_client::BoundRange = (start.to_vec()..end.to_vec()).into();

        self.client
            .unsafe_destroy_range(range)
            .await
            .map_err(|e| TitoError::DeleteFailed(format!("Delete range failed: {}", e)))?;

        Ok(())
    }

    async fn garbage_collect(&self, retention: Duration) -> Result<(), TitoError> {
        if retention.is_zero() {
            return Err(TitoError::InvalidInput(
                "Garbage collection retention must be greater than zero".to_string(),
            ));
        }

        let current = self.client.current_timestamp().await.map_err(|e| {
            TitoError::TransactionFailed(format!(
                "Failed to read timestamp for garbage collection: {}",
                e
            ))
        })?;
        let safepoint = gc_safepoint(current, retention);

        self.client
            .gc(safepoint)
            .await
            .map(|_| ())
            .map_err(|e| TitoError::TransactionFailed(format!("Garbage collection failed: {}", e)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue::{MAX_QUEUE_EVENT_BYTES, QUEUE_SCAN_RPC_LIMIT};

    #[test]
    fn a_timestamp_request_the_client_could_not_send_is_retried_even_at_commit() {
        let flag = AtomicBool::new(false);
        let error = classify_tikv_error(
            tikv_client::Error::InternalError {
                message: TIMESTAMP_CHANNEL_CLOSED.to_string(),
            },
            "Transaction commit failed",
            &flag,
        );
        assert!(matches!(error, TitoError::Retryable(_)));
        assert_eq!(commit_failure_action(&error, 0), CommitFailureAction::Retry);
        let other = classify_tikv_error(
            tikv_client::Error::InternalError {
                message: "PD gives more TsoResponse than expected".to_string(),
            },
            "Transaction commit failed",
            &flag,
        );
        assert!(matches!(other, TitoError::TransactionFailed(_)));
    }

    #[tokio::test]
    async fn a_timestamp_request_whose_answer_never_came_is_retried_even_at_commit() {
        let (answer, wait) = tokio::sync::oneshot::channel::<()>();
        drop(answer);
        let dropped = wait.await.expect_err("A dropped answer ends the wait");
        let error = classify_tikv_error(
            tikv_client::Error::Channel(dropped),
            "Transaction commit failed",
            &AtomicBool::new(false),
        );
        assert!(matches!(error, TitoError::Retryable(_)));
        assert_eq!(commit_failure_action(&error, 0), CommitFailureAction::Retry);
    }

    #[test]
    fn queue_scan_pages_have_two_x_tikv_decode_headroom() {
        let maximum_valid_invocation_bytes = MAX_QUEUE_EVENT_BYTES * QUEUE_SCAN_RPC_LIMIT as usize;

        assert_eq!(maximum_valid_invocation_bytes, 16 * 1024 * 1024);
        assert!(
            TIKV_GRPC_MAX_DECODING_MESSAGE_BYTES >= maximum_valid_invocation_bytes * 2,
            "TiKV decoding must leave headroom for terminal metadata, keys, and protobuf framing"
        );
    }

    #[test]
    fn scan_rpcs_are_sized_by_the_largest_row_of_the_previous_page() {
        assert_eq!(scan_rows_for(MAX_QUEUE_EVENT_BYTES), 4);
        assert_eq!(scan_rows_for(MAX_QUEUE_EVENT_BYTES + 1), 3);
        assert_eq!(scan_rows_for(SCAN_RPC_BYTES), 1);
        assert_eq!(scan_rows_for(8 * SCAN_RPC_BYTES), 1);
        assert_eq!(scan_rows_for(0), SCAN_RPC_MAX_ROWS);
        assert_eq!(scan_rows_for(200), SCAN_RPC_MAX_ROWS);
        assert_eq!(scan_rows_for(2_048), 2_048);
        assert!(
            SCAN_RPC_FIRST_ROWS as usize * MAX_QUEUE_EVENT_BYTES * 2
                <= TIKV_GRPC_MAX_DECODING_MESSAGE_BYTES
        );
        assert!(SCAN_RPC_BYTES * 2 <= TIKV_GRPC_MAX_DECODING_MESSAGE_BYTES);
    }

    #[test]
    fn undetermined_commit_is_classified_as_unknown_and_never_retried() {
        let retryable_flag = AtomicBool::new(false);
        let error = classify_tikv_error(
            tikv_client::Error::UndeterminedError(Box::new(tikv_client::Error::Unimplemented)),
            "Transaction commit failed",
            &retryable_flag,
        );

        assert!(matches!(error, TitoError::CommitOutcomeUnknown(_)));
        assert!(!error.is_retryable());
        assert!(!retryable_flag.load(Ordering::Relaxed));
        assert_eq!(
            commit_failure_action(&error, 0),
            CommitFailureAction::Return
        );
    }

    #[test]
    fn commit_retry_policy_only_retries_explicit_retryable_errors_within_budget() {
        let retryable = TitoError::Retryable("conflict".to_string());

        assert_eq!(
            commit_failure_action(&retryable, 0),
            CommitFailureAction::Retry
        );
        assert_eq!(
            commit_failure_action(&retryable, MAX_TRANSACTION_RETRIES),
            CommitFailureAction::Return
        );
        assert_eq!(
            commit_failure_action(
                &TitoError::TransactionFailed("determined failure".to_string()),
                0
            ),
            CommitFailureAction::Return
        );
    }

    #[test]
    fn gc_safepoint_subtracts_retention_in_milliseconds_and_saturates() {
        let current = Timestamp {
            physical: 1_800_000_000_000,
            logical: 42,
            ..Default::default()
        };

        let retained = gc_safepoint(current, Duration::from_secs(24 * 60 * 60));
        assert_eq!(retained.physical, 1_799_913_600_000);
        assert_eq!(retained.logical, 0);

        let saturated = gc_safepoint(
            Timestamp {
                physical: 1_000,
                logical: 42,
                ..Default::default()
            },
            Duration::from_millis(2_000),
        );
        assert_eq!(saturated.physical, 0);
        assert_eq!(saturated.logical, 0);
    }
}

#[derive(Clone)]
pub struct TiKVTransaction {
    pub id: String,
    pub inner: Arc<tokio::sync::Mutex<Transaction>>,
    snapshot: Arc<tokio::sync::Mutex<Snapshot>>,
    client: Arc<TransactionClient>,
    coprocessor: Arc<Coprocessor>,
    pub had_retryable_error: Arc<AtomicBool>,
    commit_started: Arc<AtomicBool>,
    wrote: Arc<AtomicBool>,
    guards: Arc<tokio::sync::Mutex<Guards>>,
    records: Arc<std::sync::Mutex<HashMap<String, Vec<RememberedEntry>>>>,
    written: Arc<std::sync::Mutex<BTreeSet<Vec<u8>>>>,
    missing: Arc<std::sync::Mutex<HashSet<Vec<u8>>>>,
    inserts: Arc<std::sync::Mutex<HashMap<Vec<u8>, TitoError>>>,
    refused: Arc<std::sync::Mutex<Option<TitoError>>>,
    queue_wakes: Arc<std::sync::Mutex<BTreeSet<(String, u32)>>>,
    start_version: u64,
    shared_fences: Arc<SharedFences>,
    lines: Arc<Lines>,
    lost: Arc<std::sync::Mutex<Option<Lost>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ScanType {
    Forward,
    Reverse,
    Keys,
}

impl ScanType {
    fn failure(self) -> &'static str {
        match self {
            Self::Forward | Self::Keys => "Scan operation failed",
            Self::Reverse => "Reverse scan operation failed",
        }
    }
}

impl TiKVTransaction {
    pub async fn share(&self, name: &str) {
        note_name(&mut *self.guards.lock().await, name);
    }

    pub async fn change(&self, name: &str) -> Result<(), TitoError> {
        for key in name_fence_keys(name) {
            self.delete(key).await?;
        }
        Ok(())
    }

    async fn scan_rpc(
        &self,
        start: &[u8],
        end: &[u8],
        limit: u32,
        r#type: ScanType,
    ) -> Result<Vec<TitoKvPair>, tikv_client::Error> {
        let range: tikv_client::BoundRange = (start.to_vec()..end.to_vec()).into();
        let written = self.written_between(start, end);
        if written.is_empty() {
            let mut transaction = self.inner.lock().await;
            return match r#type {
                ScanType::Keys => Ok(transaction
                    .scan_keys(range, limit)
                    .await?
                    .map(|key| (key.into(), Vec::new()))
                    .collect()),
                ScanType::Forward => Ok(transaction
                    .scan(range, limit)
                    .await?
                    .map(|kv| (kv.0.into(), kv.1))
                    .collect()),
                ScanType::Reverse => Ok(transaction
                    .scan_reverse(range, limit)
                    .await?
                    .map(|kv| (kv.0.into(), kv.1))
                    .collect()),
            };
        }
        let visible: BTreeMap<Vec<u8>, Vec<u8>> = self
            .inner
            .lock()
            .await
            .batch_get(written.iter().cloned().collect::<Vec<_>>())
            .await?
            .map(|kv| (kv.0.into(), kv.1))
            .collect();
        let hidden = u32::try_from(written.len() - visible.len()).unwrap_or(u32::MAX);
        let fetch = limit.saturating_add(hidden);
        let stored: Vec<TitoKvPair> = {
            let mut snapshot = self.snapshot.lock().await;
            match r#type {
                ScanType::Keys => snapshot
                    .scan_keys(range, fetch)
                    .await?
                    .map(|key| (key.into(), Vec::new()))
                    .collect(),
                ScanType::Forward => snapshot
                    .scan(range, fetch)
                    .await?
                    .map(|kv| (kv.0.into(), kv.1))
                    .collect(),
                ScanType::Reverse => snapshot
                    .scan_reverse(range, fetch)
                    .await?
                    .map(|kv| (kv.0.into(), kv.1))
                    .collect(),
            }
        };
        let mut rows: BTreeMap<Vec<u8>, Vec<u8>> = stored
            .into_iter()
            .filter(|(key, _)| !written.contains(key))
            .collect();
        for (key, value) in visible {
            let value = match r#type {
                ScanType::Keys => Vec::new(),
                ScanType::Forward | ScanType::Reverse => value,
            };
            rows.insert(key, value);
        }
        let limit = limit as usize;
        Ok(match r#type {
            ScanType::Reverse => rows.into_iter().rev().take(limit).collect(),
            ScanType::Forward | ScanType::Keys => rows.into_iter().take(limit).collect(),
        })
    }

    fn written_between(&self, start: &[u8], end: &[u8]) -> BTreeSet<Vec<u8>> {
        self.written
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .range(start.to_vec()..end.to_vec())
            .cloned()
            .collect()
    }

    fn note_key(&self, key: &[u8]) {
        self.written
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key.to_vec());
        self.missing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(key);
    }

    fn saves(&self, line: &[u8], guards: &[Vec<u8>]) -> bool {
        let exclusive = exclusive_key_of(line);
        let written = self
            .written
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        written.contains(line) || written.contains(&exclusive) || guards.contains(&exclusive)
    }

    fn written_span(&self, guards: &[Vec<u8>]) -> Option<(Vec<u8>, Vec<u8>)> {
        let written = self
            .written
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let first = written.first().into_iter().chain(guards).min()?.clone();
        let last = written.last().into_iter().chain(guards).max()?;
        Some((first, key_after_bytes(last)))
    }

    async fn clear_expired_locks(&self, owners: Vec<u64>, start: &[u8], end: &[u8]) {
        if owners.is_empty() {
            return;
        }
        let Ok(now) = self.client.current_timestamp().await else {
            return;
        };
        for owner in owners.into_iter().collect::<BTreeSet<_>>() {
            let began = Timestamp::from_version(owner);
            if now.physical < began.physical.saturating_add(SHORTEST_LOCK_LIFETIME_MS) {
                continue;
            }
            let Ok(locks) = self
                .client
                .scan_locks(&began, start.to_vec()..end.to_vec(), LOCK_SCAN_LIMIT)
                .await
            else {
                continue;
            };
            let Some(lock) = locks
                .into_iter()
                .find(|lock| lock.lock_version == owner && lock_expired(lock, &now))
            else {
                continue;
            };
            let after = key_after_bytes(&lock.key);
            let _ = self
                .client
                .cleanup_locks(lock.key..after, &began, ResolveLocksOptions::default())
                .await;
        }
    }

    async fn scan_pages(
        &self,
        mut start: Vec<u8>,
        mut end: Vec<u8>,
        limit: u32,
        r#type: ScanType,
        first_rpc_rows: u32,
    ) -> Result<Vec<TitoKvPair>, TitoError> {
        let mut rows: Vec<TitoKvPair> = Vec::new();
        let mut rpc_rows = first_rpc_rows;
        while start < end {
            let remaining = limit.saturating_sub(rows.len() as u32);
            if remaining == 0 {
                break;
            }
            let requested = remaining.min(rpc_rows);
            let page = match self.scan_rpc(&start, &end, requested, r#type).await {
                Ok(page) => page,
                Err(error) if requested > 1 && exceeds_message_limit(&error) => {
                    rpc_rows = requested / 2;
                    continue;
                }
                Err(error) => {
                    let owners = missing_lock_owners(&error);
                    self.clear_expired_locks(owners, &start, &end).await;
                    return Err(classify_tikv_error(
                        error,
                        r#type.failure(),
                        &self.had_retryable_error,
                    ));
                }
            };
            let full = page.len() >= requested as usize;
            let Some((last, _)) = page.last() else {
                break;
            };
            match r#type {
                ScanType::Forward | ScanType::Keys => start = key_after_bytes(last),
                ScanType::Reverse => end = last.clone(),
            }
            rpc_rows = scan_rows_for(
                page.iter()
                    .map(|(key, value)| key.len() + value.len())
                    .fold(0, usize::max),
            );
            rows.extend(page);
            if !full {
                break;
            }
        }
        Ok(rows)
    }

    pub(crate) async fn remember(&self, records: Vec<Noted>, guarded: Vec<Guarded>, guard: Guard) {
        if guard != Guard::None {
            let mut guards = self.guards.lock().await;
            for record in &records {
                note_guard(&mut guards, &record.table, &record.id, guard);
            }
            for owner in &guarded {
                note_guard(&mut guards, &owner.table, &owner.id, guard);
            }
        }
        let mut memory = self
            .records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for record in records {
            memory.insert(record.key, record.entries);
        }
    }

    pub(crate) fn remembered(&self, key: &str) -> Option<Vec<RememberedEntry>> {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .cloned()
    }

    pub(crate) fn note_written(&self, key: String, entries: Vec<RememberedEntry>) {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key, entries);
    }

    pub(crate) fn forget(&self, key: &str) {
        self.records
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(key);
    }

    pub(crate) async fn insert(
        &self,
        key: Vec<u8>,
        value: Vec<u8>,
        taken: TitoError,
    ) -> Result<(), TitoError> {
        let outcome = self.inner.lock().await.insert(key.clone(), value).await;
        match outcome {
            Ok(()) => {}
            Err(tikv_client::Error::DuplicateKeyInsertion) => {
                let mut refused = self
                    .refused
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if refused.is_none() {
                    *refused = Some(taken.clone());
                }
                return Err(taken);
            }
            Err(error) => {
                return Err(classify_tikv_error(
                    error,
                    "Insert operation failed",
                    &self.had_retryable_error,
                ))
            }
        }
        note_write(&mut *self.guards.lock().await, &key);
        self.note_key(&key);
        self.wrote.store(true, Ordering::Release);
        self.inserts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(key, taken);
        Ok(())
    }

    fn taken(&self, key: &[u8]) -> Option<TitoError> {
        self.inserts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(key)
            .cloned()
    }

    pub(crate) async fn fetch(&self, requests: Vec<Request>) -> Result<Vec<Rows>, TitoError> {
        let mut keys = Vec::new();
        let mut seen = HashSet::new();
        let mut scans = Vec::new();
        let mut projections = Vec::new();
        for request in &requests {
            match request {
                Request::Keys(wanted) => {
                    for key in wanted {
                        if seen.insert(key.clone()) {
                            keys.push(key.clone());
                        }
                    }
                }
                Request::Scan(scan) => {
                    if scan.start < scan.end {
                        scans.push(scan.clone());
                    }
                }
                Request::Fields(fields) => projections.push(fields),
            }
        }
        let mixed = if projections.is_empty()
            && !scans.is_empty()
            && !self.wrote.load(Ordering::Acquire)
            && self
                .missing
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
            && self
                .records
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_empty()
        {
            let _snapshot = self.inner.lock().await;
            if self.wrote.load(Ordering::Acquire) {
                None
            } else {
                self.coprocessor
                    .mixed(&keys, &scans, self.start_version)
                    .await
            }
        } else {
            None
        };
        let (found, projected, pages) = if let Some((found, pages)) = mixed {
            let present = found.iter().map(|(key, _)| key).collect::<HashSet<_>>();
            self.missing
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .extend(keys.into_iter().filter(|key| !present.contains(key)));
            (found, Vec::new(), pages)
        } else {
            let (found, projected) = try_join(
                self.read_keys(keys, None),
                try_join_all(projections.into_iter().map(|fields| self.project(fields))),
            )
            .await?;

            let mut pages = Vec::with_capacity(scans.len());
            for scan in scans {
                let r#type = if scan.reverse {
                    ScanType::Reverse
                } else {
                    ScanType::Forward
                };
                pages.push(
                    self.scan_pages(
                        scan.start,
                        scan.end,
                        scan.limit,
                        r#type,
                        SCAN_RPC_FIRST_ROWS,
                    )
                    .await?,
                );
            }
            (found, projected, pages)
        };
        let found: HashMap<Vec<u8>, Vec<u8>> = found.into_iter().collect();
        let mut projected = projected.into_iter();
        let mut pages = pages.into_iter();
        let mut rows = Vec::with_capacity(requests.len());
        for request in requests {
            rows.push(match request {
                Request::Keys(wanted) => {
                    Rows::Keys(wanted.iter().map(|key| found.get(key).cloned()).collect())
                }
                Request::Scan(scan) if scan.start < scan.end => {
                    Rows::Scan(pages.next().unwrap_or_default())
                }
                Request::Scan(_) => Rows::Scan(Vec::new()),
                Request::Fields(_) => Rows::Fields(projected.next().unwrap_or_default()),
            });
        }
        Ok(rows)
    }

    async fn project(
        &self,
        fields: &FieldsRequest,
    ) -> Result<Vec<Option<Vec<Option<Value>>>>, TitoError> {
        let keys = fields
            .ids
            .iter()
            .map(|id| row_key(fields.table_id, id))
            .collect::<Vec<_>>();
        let (written, missing) = {
            let written = self
                .written
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let missing = self
                .missing
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (
                keys.iter()
                    .filter(|key| written.contains(*key))
                    .cloned()
                    .collect::<HashSet<_>>(),
                keys.iter()
                    .filter(|key| missing.contains(*key))
                    .cloned()
                    .collect::<HashSet<_>>(),
            )
        };
        let local: HashMap<Vec<u8>, Vec<u8>> = match written.is_empty() {
            true => HashMap::new(),
            false => self
                .inner
                .lock()
                .await
                .batch_get(written.iter().cloned().collect::<Vec<_>>())
                .await
                .map_err(|error| {
                    classify_tikv_error(
                        error,
                        "Projected read of written records failed",
                        &self.had_retryable_error,
                    )
                })?
                .map(|kv| (kv.0.into(), kv.1))
                .collect(),
        };
        let mut asked = Vec::new();
        let mut asked_ids = HashSet::new();
        for (id, key) in fields.ids.iter().zip(&keys) {
            if !written.contains(key) && !missing.contains(key) && asked_ids.insert(id.clone()) {
                asked.push(key.clone());
            }
        }
        let remote = match asked.is_empty() {
            true => HashMap::new(),
            false => {
                self.project_remote(fields.table_id, asked, &fields.paths, &asked_ids)
                    .await?
            }
        };
        let mut absent = Vec::new();
        let mut answers = Vec::with_capacity(keys.len());
        for (id, key) in fields.ids.iter().zip(keys) {
            if written.contains(&key) {
                answers.push(match local.get(&key) {
                    Some(row) => {
                        let document = row_document(row)?;
                        Some(
                            fields
                                .paths
                                .iter()
                                .map(|path| document_field(&document, path))
                                .collect(),
                        )
                    }
                    None => None,
                });
                continue;
            }
            if missing.contains(&key) {
                answers.push(None);
                continue;
            }
            let answer = remote.get(id).cloned();
            if answer.is_none() {
                absent.push(key);
            }
            answers.push(answer);
        }
        self.missing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .extend(absent);
        Ok(answers)
    }

    async fn project_remote(
        &self,
        table_id: i64,
        keys: Vec<Vec<u8>>,
        paths: &[String],
        ids: &HashSet<String>,
    ) -> Result<HashMap<String, Vec<Option<Value>>>, TitoError> {
        let mut attempt = 0;
        loop {
            let lock = match self
                .coprocessor
                .read(
                    table_id,
                    keys.clone(),
                    paths,
                    self.start_version,
                    &self.had_retryable_error,
                )
                .await?
            {
                Projected::Rows(rows) => {
                    let mut found = HashMap::with_capacity(rows.len());
                    for row in rows {
                        if !ids.contains(&row.id) || found.insert(row.id, row.values).is_some() {
                            return Err(TitoError::Internal(
                                "TiKV answered a projected read with a record it was not asked for"
                                    .to_string(),
                            ));
                        }
                    }
                    return Ok(found);
                }
                Projected::Locked(lock) => lock,
            };
            attempt += 1;
            if attempt >= MAX_READ_LOCK_RESOLUTION_ATTEMPTS {
                self.had_retryable_error.store(true, Ordering::Relaxed);
                return Err(TitoError::Retryable(
                    "A projected read kept meeting a lock".to_string(),
                ));
            }
            let key = lock.key.clone();
            let resolved = self
                .client
                .resolve_locks(
                    vec![lock],
                    Timestamp::from_version(self.start_version),
                    Backoff::no_jitter_backoff(2, 500, 10),
                )
                .await;
            match resolved {
                Ok(live) if live.is_empty() => {}
                Ok(_) => sleep(READ_LOCK_RESOLUTION_BACKOFF * attempt).await,
                Err(error) => {
                    let owners = missing_lock_owners(&error);
                    self.clear_expired_locks(owners, &key, &key_after_bytes(&key))
                        .await;
                    let pending = AtomicBool::new(false);
                    let error = classify_tikv_error(
                        error,
                        "Projected read lock resolution failed",
                        &pending,
                    );
                    if !error.is_retryable() {
                        return Err(error);
                    }
                    sleep(READ_LOCK_RESOLUTION_BACKOFF * attempt).await;
                }
            }
        }
    }

    async fn read_keys(
        &self,
        keys: Vec<Vec<u8>>,
        mut budget: Option<usize>,
    ) -> Result<Vec<TitoKvPair>, TitoError> {
        let asked = {
            let missing = self
                .missing
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            keys.into_iter()
                .filter(|key| !missing.contains(key))
                .collect::<Vec<_>>()
        };
        if asked.is_empty() {
            return Ok(Vec::new());
        }
        let mut chunks = vec![asked.clone()];
        let mut found = Vec::new();
        let mut attempt = 0;
        while let Some(mut chunk) = chunks.pop() {
            let request: Vec<tikv_client::Key> = chunk.iter().cloned().map(Into::into).collect();
            let result = self
                .inner
                .lock()
                .await
                .batch_get(request)
                .await
                .map(|pairs| {
                    pairs
                        .map(|kv| (kv.0.into(), kv.1))
                        .collect::<Vec<TitoKvPair>>()
                });
            match result {
                Ok(pairs) => {
                    // Refuse oversized exact reads before accumulating split replies.
                    if let Some(remaining) = &mut budget {
                        for (_, value) in &pairs {
                            exact::charge(remaining, value.len())?;
                        }
                    }
                    found.extend(pairs);
                }
                Err(error) if chunk.len() > 1 && exceeds_message_limit(&error) => {
                    let second = chunk.split_off(chunk.len() / 2);
                    chunks.push(second);
                    chunks.push(chunk);
                }
                Err(error) => {
                    let owners = missing_lock_owners(&error);
                    if let (Some(first), Some(last)) = (chunk.iter().min(), chunk.iter().max()) {
                        let end = key_after_bytes(last);
                        self.clear_expired_locks(owners, first, &end).await;
                    }
                    let pending = AtomicBool::new(false);
                    let error = classify_tikv_error(error, "Batch get operation failed", &pending);
                    attempt += 1;
                    if !error.is_retryable() || attempt >= MAX_READ_LOCK_RESOLUTION_ATTEMPTS {
                        if pending.load(Ordering::Relaxed) {
                            self.had_retryable_error.store(true, Ordering::Relaxed);
                        }
                        return Err(error);
                    }
                    sleep(READ_LOCK_RESOLUTION_BACKOFF * attempt).await;
                    chunks.push(chunk);
                }
            }
        }
        {
            let present = found.iter().map(|(key, _)| key).collect::<HashSet<_>>();
            self.missing
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .extend(asked.into_iter().filter(|key| !present.contains(key)));
        }
        Ok(found)
    }
}

#[async_trait]
impl TitoTransaction for TiKVTransaction {
    fn start_version(&self) -> u64 {
        self.start_version
    }

    async fn get<K: AsRef<[u8]> + Send>(&self, key: K) -> Result<Option<TitoValue>, TitoError> {
        let known_missing = self
            .missing
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(key.as_ref());
        if known_missing {
            return Ok(None);
        }
        let tikv_key: tikv_client::Key = key.as_ref().to_vec().into();
        let mut attempt = 0;
        loop {
            let outcome = self.inner.lock().await.get(tikv_key.clone()).await;
            match outcome {
                Ok(value) => return Ok(value),
                Err(error) => {
                    let owners = missing_lock_owners(&error);
                    let start: Vec<u8> = tikv_key.clone().into();
                    let end = key_after_bytes(&start);
                    self.clear_expired_locks(owners, &start, &end).await;
                    let pending = AtomicBool::new(false);
                    let error = classify_tikv_error(error, "Get operation failed", &pending);
                    attempt += 1;
                    if !error.is_retryable() || attempt >= MAX_READ_LOCK_RESOLUTION_ATTEMPTS {
                        if pending.load(Ordering::Relaxed) {
                            self.had_retryable_error.store(true, Ordering::Relaxed);
                        }
                        return Err(error);
                    }
                    sleep(READ_LOCK_RESOLUTION_BACKOFF * attempt).await;
                }
            }
        }
    }

    async fn put<K: AsRef<[u8]> + Send, V: AsRef<[u8]> + Send>(
        &self,
        key: K,
        value: V,
    ) -> Result<(), TitoError> {
        let tikv_key: tikv_client::Key = key.as_ref().to_vec().into();
        let value_bytes = value.as_ref().to_vec();
        self.inner
            .lock()
            .await
            .put(tikv_key, value_bytes)
            .await
            .map_err(|e| {
                classify_tikv_error(e, "Put operation failed", &self.had_retryable_error)
            })?;
        note_write(&mut *self.guards.lock().await, key.as_ref());
        self.note_key(key.as_ref());
        self.wrote.store(true, Ordering::Release);
        Ok(())
    }

    async fn delete<K: AsRef<[u8]> + Send>(&self, key: K) -> Result<(), TitoError> {
        let tikv_key: tikv_client::Key = key.as_ref().to_vec().into();
        self.inner
            .lock()
            .await
            .delete(tikv_key)
            .await
            .map_err(|e| {
                classify_tikv_error(e, "Delete operation failed", &self.had_retryable_error)
            })?;
        note_write(&mut *self.guards.lock().await, key.as_ref());
        self.note_key(key.as_ref());
        self.wrote.store(true, Ordering::Release);
        Ok(())
    }

    async fn scan<K: AsRef<[u8]> + Send>(
        &self,
        range: Range<K>,
        limit: u32,
    ) -> Result<Vec<TitoKvPair>, TitoError> {
        self.scan_pages(
            range.start.as_ref().to_vec(),
            range.end.as_ref().to_vec(),
            limit,
            ScanType::Forward,
            SCAN_RPC_FIRST_ROWS,
        )
        .await
    }

    async fn scan_keys<K: AsRef<[u8]> + Send>(
        &self,
        range: Range<K>,
        limit: u32,
    ) -> Result<Vec<Vec<u8>>, TitoError> {
        Ok(self
            .scan_pages(
                range.start.as_ref().to_vec(),
                range.end.as_ref().to_vec(),
                limit,
                ScanType::Keys,
                SCAN_RPC_FIRST_ROWS,
            )
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .collect())
    }

    async fn scan_reverse<K: AsRef<[u8]> + Send>(
        &self,
        range: Range<K>,
        limit: u32,
    ) -> Result<Vec<TitoKvPair>, TitoError> {
        self.scan_pages(
            range.start.as_ref().to_vec(),
            range.end.as_ref().to_vec(),
            limit,
            ScanType::Reverse,
            SCAN_RPC_FIRST_ROWS,
        )
        .await
    }

    async fn get_exact_batch(
        &self,
        prefix: &[u8],
        keys: &[Vec<u8>],
    ) -> Result<Vec<Option<TitoValue>>, TitoError> {
        let batch = ExactBatch::new(prefix, keys)?;
        let rows = match keys {
            [] => return Ok(Vec::new()),
            [key] => self
                .get(key)
                .await?
                .map(|value| (key.clone(), value))
                .into_iter()
                .collect(),
            _ => self.read_keys(batch.keys(), Some(batch.remaining)).await?,
        };
        batch.answer(rows)
    }

    async fn get_keys<K: AsRef<[u8]> + Send>(
        &self,
        keys: Vec<K>,
        _sealed: Sealed,
    ) -> Result<Vec<TitoKvPair>, TitoError> {
        self.read_keys(keys.iter().map(|key| key.as_ref().to_vec()).collect(), None)
            .await
    }

    async fn commit(self) -> Result<(), TitoError> {
        let mut transaction = self.inner.lock().await;
        let refused = self
            .refused
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        if let Some(refused) = refused {
            let _ = transaction.rollback().await;
            return Err(refused);
        }
        let guards = guard_keys(
            &*self.guards.lock().await,
            self.wrote.load(Ordering::Acquire),
        );
        let Some(shared) = self.shared_fences.take(guards.shared, self.start_version) else {
            let _ = transaction.rollback().await;
            return Err(TitoError::Retryable(
                "Every shared fence key of a record was used since this transaction began".into(),
            ));
        };
        let keys: Vec<Vec<u8>> = guards
            .exclusive
            .into_iter()
            .chain(shared.keys())
            .map(String::into_bytes)
            .collect();
        for key in &keys {
            transaction.delete(key.clone()).await.map_err(|e| {
                classify_tikv_error(e, "Guard delete failed", &self.had_retryable_error)
            })?;
        }
        self.commit_started.store(true, Ordering::Release);
        match transaction.commit().await {
            Ok(version) => {
                if let Some(version) = version {
                    shared.saved(version.version());
                }
                Ok(())
            }
            Err(error) => {
                let mut lost = shared.refused(&write_conflicts(&error));
                if let Some(Lost::Records(records)) = &mut lost {
                    records.extend(self.lines.open_among(|line| self.saves(line, &keys)));
                }
                *self
                    .lost
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()) = lost;
                if let Some(taken) = already_exist_key(&error).and_then(|key| self.taken(&key)) {
                    return Err(taken);
                }
                if contains_grpc_error(&error) {
                    return Err(TitoError::CommitOutcomeUnknown(format!(
                        "Transaction commit failed: {}",
                        error
                    )));
                }
                let owners = missing_lock_owners(&error);
                if let Some((first, end)) = self.written_span(&keys) {
                    self.clear_expired_locks(owners, &first, &end).await;
                }
                Err(classify_tikv_error(
                    error,
                    "Transaction commit failed",
                    &self.had_retryable_error,
                ))
            }
        }
    }

    async fn rollback(self) -> Result<(), TitoError> {
        self.inner.lock().await.rollback().await.map_err(|e| {
            classify_tikv_error(e, "Transaction rollback failed", &self.had_retryable_error)
        })
    }

    fn note_queue_wake(&self, queue: &str, partition: u32) {
        self.queue_wakes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert((queue.to_string(), partition));
    }
}

pub struct TiKV;

impl TiKV {
    pub async fn connect<S: AsRef<str>>(endpoints: Vec<S>) -> Result<TiKVBackend, TitoError> {
        let endpoint_strings: Vec<String> =
            endpoints.iter().map(|s| s.as_ref().to_string()).collect();
        let client_config = tikv_client::Config::default()
            .with_grpc_max_decoding_message_size(TIKV_GRPC_MAX_DECODING_MESSAGE_BYTES);
        let client = TransactionClient::new_with_config(endpoint_strings.clone(), client_config)
            .await
            .map_err(|e| {
                TitoError::ConnectionFailed(format!("Failed to connect to TiKV: {}", e))
            })?;

        Ok(TiKVBackend {
            client: Arc::new(client),
            active_transactions: Arc::new(Mutex::new(HashMap::new())),
            coprocessor: Arc::new(Coprocessor::new(endpoint_strings)),
            notification: QueueNotification::default(),
            shared_fences: Arc::new(SharedFences::default()),
            lines: Arc::new(Lines::default()),
        })
    }
}
