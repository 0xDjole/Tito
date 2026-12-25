use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, Notify};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::backend::tikv::{TiKVBackend, TiKVTransaction};
use crate::queue::test_engine::{native_engine, unique_queue_name};
use crate::queue::{
    run_cluster_worker, ClusterPartitionAssignment, ClusterWorkerConfig, Queue, QueueConfig,
    QueueEvent, QueueHandlerResult, QueueNotification, QueueNotifier, QueuePullCursor,
};
use crate::types::{Sealed, TitoEngine, TitoKvPair, TitoTransaction, TitoValue};
use crate::{decode_index_integer, encode_index_integer, queue_partition_for_key, TitoError};

type PayloadRun = BoxFuture<'static, QueueHandlerResult>;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Payload {
    name: String,
}

fn payload(name: &str) -> Payload {
    Payload {
        name: name.to_string(),
    }
}

fn queue_event(id: &str, key: &str, timestamp: i64) -> QueueEvent<Payload> {
    QueueEvent {
        id: id.to_string(),
        key: key.to_string(),
        owner: None,
        payload: payload(id),
        timestamp,
        pending_key: None,
    }
}

type NotifyHook = Arc<dyn Fn(&str, u32) + Send + Sync>;

#[derive(Clone, Default)]
struct TestNotifier {
    partition_events: Arc<Mutex<Vec<(String, u32, Instant)>>>,
    cluster_events: Arc<Mutex<Vec<(String, Instant)>>>,
    partition_waiters: Arc<Mutex<BTreeMap<(String, u32), Vec<mpsc::Sender<()>>>>>,
    cluster_waiters: Arc<Mutex<BTreeMap<String, Vec<mpsc::Sender<()>>>>>,
    partition_listened: Arc<Notify>,
    cluster_listened: Arc<Notify>,
    on_notify: Arc<Mutex<Option<NotifyHook>>>,
}

impl TestNotifier {
    fn new() -> Self {
        Self::default()
    }

    fn set_on_notify<F>(&self, hook: F)
    where
        F: Fn(&str, u32) + Send + Sync + 'static,
    {
        *self.on_notify.lock().unwrap() = Some(Arc::new(hook));
    }

    fn take_partition_events(&self) -> Vec<(String, u32, Instant)> {
        std::mem::take(&mut *self.partition_events.lock().unwrap())
    }

    fn notification(self: &Arc<Self>, fallback_interval: Duration) -> QueueNotification {
        QueueNotification::Notifier {
            notifier: self.clone(),
            fallback_interval,
        }
    }
}

#[async_trait]
impl QueueNotifier for TestNotifier {
    fn notify(&self, queue: &str, partition: u32) {
        if let Some(hook) = self.on_notify.lock().unwrap().as_ref().cloned() {
            hook(queue, partition);
        }
        self.partition_events
            .lock()
            .unwrap()
            .push((queue.to_string(), partition, Instant::now()));
        let mut waiters = self.partition_waiters.lock().unwrap();
        if let Some(senders) = waiters.get_mut(&(queue.to_string(), partition)) {
            senders.retain(|tx| !tx.is_closed());
            for tx in senders.iter() {
                let _ = tx.try_send(());
            }
        }
    }

    async fn listen(&self, queue: &str, partition: u32) -> Option<mpsc::Receiver<()>> {
        let (tx, rx) = mpsc::channel(1);
        self.partition_waiters
            .lock()
            .unwrap()
            .entry((queue.to_string(), partition))
            .or_default()
            .push(tx);
        self.partition_listened.notify_waiters();
        Some(rx)
    }

    fn notify_cluster(&self, queue: &str) {
        self.cluster_events
            .lock()
            .unwrap()
            .push((queue.to_string(), Instant::now()));
        let mut waiters = self.cluster_waiters.lock().unwrap();
        if let Some(senders) = waiters.get_mut(queue) {
            senders.retain(|tx| !tx.is_closed());
            for tx in senders.iter() {
                let _ = tx.try_send(());
            }
        }
    }

    async fn listen_cluster(&self, queue: &str) -> Option<mpsc::Receiver<()>> {
        let (tx, rx) = mpsc::channel(1);
        self.cluster_waiters
            .lock()
            .unwrap()
            .entry(queue.to_string())
            .or_default()
            .push(tx);
        self.cluster_listened.notify_waiters();
        Some(rx)
    }
}

#[derive(Clone)]
struct PullSpyEngine {
    inner: TiKVBackend,
    pending_prefix: String,
    initial_pulls: Arc<AtomicUsize>,
    armed: Arc<AtomicBool>,
    first_wake_pull_at: Arc<Mutex<Option<Instant>>>,
}

impl PullSpyEngine {
    fn new(inner: TiKVBackend, queue_name: &str) -> Self {
        Self {
            inner,
            pending_prefix: format!("{queue_name}:pending:"),
            initial_pulls: Arc::new(AtomicUsize::new(0)),
            armed: Arc::new(AtomicBool::new(false)),
            first_wake_pull_at: Arc::new(Mutex::new(None)),
        }
    }
}

struct PullSpyTx {
    inner: TiKVTransaction,
    pending_prefix: String,
    initial_pulls: Arc<AtomicUsize>,
    armed: Arc<AtomicBool>,
    first_wake_pull_at: Arc<Mutex<Option<Instant>>>,
}

#[async_trait]
impl TitoTransaction for PullSpyTx {
    fn start_version(&self) -> u64 {
        self.inner.start_version()
    }

    async fn get<K: AsRef<[u8]> + Send>(&self, key: K) -> Result<Option<TitoValue>, TitoError> {
        self.inner.get(key).await
    }

    async fn get_exact_batch(
        &self,
        prefix: &[u8],
        keys: &[Vec<u8>],
    ) -> Result<Vec<Option<TitoValue>>, TitoError> {
        self.inner.get_exact_batch(prefix, keys).await
    }

    async fn get_keys<K: AsRef<[u8]> + Send>(
        &self,
        keys: Vec<K>,
        sealed: Sealed,
    ) -> Result<Vec<TitoKvPair>, TitoError> {
        self.inner.get_keys(keys, sealed).await
    }

    async fn put<K: AsRef<[u8]> + Send, V: AsRef<[u8]> + Send>(
        &self,
        key: K,
        value: V,
    ) -> Result<(), TitoError> {
        self.inner.put(key, value).await
    }

    async fn delete<K: AsRef<[u8]> + Send>(&self, key: K) -> Result<(), TitoError> {
        self.inner.delete(key).await
    }

    async fn scan<K: AsRef<[u8]> + Send>(
        &self,
        range: Range<K>,
        limit: u32,
    ) -> Result<Vec<TitoKvPair>, TitoError> {
        if range
            .start
            .as_ref()
            .starts_with(self.pending_prefix.as_bytes())
        {
            self.initial_pulls.fetch_add(1, Ordering::SeqCst);
            if self.armed.load(Ordering::Acquire) {
                let mut slot = self.first_wake_pull_at.lock().unwrap();
                if slot.is_none() {
                    *slot = Some(Instant::now());
                }
            }
        }
        self.inner.scan(range, limit).await
    }

    async fn scan_keys<K: AsRef<[u8]> + Send>(
        &self,
        range: Range<K>,
        limit: u32,
    ) -> Result<Vec<Vec<u8>>, TitoError> {
        self.inner.scan_keys(range, limit).await
    }

    async fn scan_reverse<K: AsRef<[u8]> + Send>(
        &self,
        range: Range<K>,
        limit: u32,
    ) -> Result<Vec<TitoKvPair>, TitoError> {
        self.inner.scan_reverse(range, limit).await
    }

    async fn commit(self) -> Result<(), TitoError> {
        self.inner.commit().await
    }

    async fn rollback(self) -> Result<(), TitoError> {
        self.inner.rollback().await
    }

    fn note_queue_wake(&self, queue: &str, partition: u32) {
        self.inner.note_queue_wake(queue, partition);
    }
}

#[async_trait]
impl TitoEngine for PullSpyEngine {
    type Transaction = PullSpyTx;

    async fn begin_transaction(&self) -> Result<Self::Transaction, TitoError> {
        let tx = self.inner.begin_transaction().await?;
        Ok(PullSpyTx {
            inner: tx,
            pending_prefix: self.pending_prefix.clone(),
            initial_pulls: self.initial_pulls.clone(),
            armed: self.armed.clone(),
            first_wake_pull_at: self.first_wake_pull_at.clone(),
        })
    }

    async fn transaction<F, Fut, T, E>(&self, f: F) -> Result<T, E>
    where
        F: FnOnce(Self::Transaction) -> Fut + Clone + Send,
        Fut: Future<Output = Result<T, E>> + Send,
        T: Send,
        E: From<TitoError> + Send + std::fmt::Debug,
    {
        let pending_prefix = self.pending_prefix.clone();
        let initial_pulls = self.initial_pulls.clone();
        let armed = self.armed.clone();
        let first_wake_pull_at = self.first_wake_pull_at.clone();
        self.inner
            .transaction(move |tx| {
                let f = f.clone();
                let spy_tx = PullSpyTx {
                    inner: tx,
                    pending_prefix: pending_prefix.clone(),
                    initial_pulls: initial_pulls.clone(),
                    armed: armed.clone(),
                    first_wake_pull_at: first_wake_pull_at.clone(),
                };
                async move { f(spy_tx).await }
            })
            .await
    }

    async fn clear_active_transactions(&self) -> Result<(), TitoError> {
        self.inner.clear_active_transactions().await
    }

    async fn delete_range(&self, start: &[u8], end: &[u8]) -> Result<(), TitoError> {
        self.inner.delete_range(start, end).await
    }
}

async fn stop_worker(shutdown: broadcast::Sender<()>, worker: JoinHandle<()>) {
    let _ = shutdown.send(());
    timeout(Duration::from_secs(30), worker)
        .await
        .expect("worker stops")
        .expect("worker exits cleanly");
}

async fn holder_of(
    engine: &TiKVBackend,
    queue: &Queue<TiKVBackend>,
    partition: u32,
) -> Option<String> {
    let key = queue.partition_key(partition);
    let bytes = engine
        .transaction(|tx| {
            let key = key.clone();
            async move { tx.get(key.as_bytes()).await }
        })
        .await
        .unwrap()?;
    serde_json::from_slice::<ClusterPartitionAssignment>(&bytes)
        .unwrap()
        .owner_node_id
}

async fn wait_for_holders(
    engine: &TiKVBackend,
    queue: &Queue<TiKVBackend>,
    partition_count: u32,
    expected_node: &str,
    expected_count: usize,
) -> Instant {
    timeout(Duration::from_secs(10), async {
        loop {
            let mut count = 0;
            for partition in 0..partition_count {
                if holder_of(engine, queue, partition).await.as_deref() == Some(expected_node) {
                    count += 1;
                }
            }
            if count == expected_count {
                return Instant::now();
            }
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("expected partition holder count reached")
}

#[tokio::test]
async fn post_commit_notifier_strictness_deduplication_and_failure_silence() {
    let notifier = Arc::new(TestNotifier::new());
    let engine = native_engine()
        .await
        .with_notification(notifier.notification(Duration::from_secs(60)));
    let queue_name = unique_queue_name("notify-strict");
    let queue = Queue::new(
        engine.clone(),
        QueueConfig::new(4).with_name(&queue_name).unwrap(),
    );

    let p0_key_a = "entry:alpha";
    let p0 = queue_partition_for_key(p0_key_a, 4);
    let mut p0_key_b = String::new();
    let mut p1_key = String::new();
    for idx in 0..100 {
        let candidate = format!("entry:cand-{idx}");
        let p = queue_partition_for_key(&candidate, 4);
        if p == p0 && p0_key_b.is_empty() {
            p0_key_b = candidate;
        } else if p != p0 && p1_key.is_empty() {
            p1_key = candidate;
        }
        if !p0_key_b.is_empty() && !p1_key.is_empty() {
            break;
        }
    }
    assert!(!p0_key_b.is_empty());
    assert!(!p1_key.is_empty());
    let p1 = queue_partition_for_key(&p1_key, 4);

    let rollback_result: Result<(), TitoError> = engine
        .transaction(|tx| {
            let queue = queue.clone();
            let p0_key_b = p0_key_b.clone();
            let notifier = notifier.clone();
            async move {
                queue
                    .publish_in_tx(queue_event("rb-1", p0_key_a, 0), &tx)
                    .await?;
                queue
                    .publish_in_tx(queue_event("rb-2", &p0_key_b, 0), &tx)
                    .await?;
                assert!(notifier.take_partition_events().is_empty());
                Err(TitoError::InvalidInput("forced rollback".into()))
            }
        })
        .await;
    assert!(matches!(rollback_result, Err(TitoError::InvalidInput(_))));
    assert!(notifier.take_partition_events().is_empty());
    assert!(queue
        .scan_by_status::<Payload>(None, 10)
        .await
        .unwrap()
        .events
        .is_empty());

    let commit_ready = Arc::new(AtomicBool::new(false));
    let commit_ready_hook = commit_ready.clone();
    notifier.set_on_notify(move |_, _| {
        assert!(commit_ready_hook.load(Ordering::Acquire));
    });

    engine
        .transaction(|tx| {
            let queue = queue.clone();
            let p0_key_b = p0_key_b.clone();
            let p1_key = p1_key.clone();
            let notifier = notifier.clone();
            let commit_ready = commit_ready.clone();
            async move {
                queue
                    .publish_in_tx(queue_event("dedup-1", p0_key_a, 0), &tx)
                    .await?;
                queue
                    .publish_in_tx(queue_event("dedup-2", &p0_key_b, 0), &tx)
                    .await?;
                queue
                    .publish_in_tx(queue_event("dedup-3", &p1_key, 0), &tx)
                    .await?;
                assert!(notifier.take_partition_events().is_empty());
                commit_ready.store(true, Ordering::Release);
                Ok::<_, TitoError>(())
            }
        })
        .await
        .unwrap();

    let events = notifier.take_partition_events();
    let got_partitions: BTreeSet<(String, u32)> =
        events.iter().map(|(q, p, _)| (q.clone(), *p)).collect();
    assert_eq!(events.len(), 2);
    assert_eq!(
        got_partitions,
        BTreeSet::from([(queue_name.clone(), p0), (queue_name.clone(), p1)])
    );

    let conflict_key = format!("test-conflict:{queue_name}");
    engine
        .transaction(|tx| {
            let conflict_key = conflict_key.clone();
            async move { tx.put(conflict_key.as_bytes(), b"initial").await }
        })
        .await
        .unwrap();

    let attempts = Arc::new(AtomicUsize::new(0));
    let notify_attempts = Arc::new(Mutex::new(Vec::new()));
    let attempts_hook = attempts.clone();
    let notify_attempts_hook = notify_attempts.clone();
    notifier.set_on_notify(move |_, _| {
        notify_attempts_hook
            .lock()
            .unwrap()
            .push(attempts_hook.load(Ordering::Acquire));
    });

    engine
        .transaction(|tx| {
            let queue = queue.clone();
            let engine = engine.clone();
            let conflict_key = conflict_key.clone();
            let attempts = attempts.clone();
            let notifier = notifier.clone();
            async move {
                let attempt = attempts.fetch_add(1, Ordering::AcqRel) + 1;
                let _ = tx.get(conflict_key.as_bytes()).await?;
                tx.put(
                    conflict_key.as_bytes(),
                    format!("attempt-{attempt}").as_bytes(),
                )
                .await?;
                queue
                    .publish_in_tx(queue_event("retry-1", p0_key_a, 0), &tx)
                    .await?;
                queue
                    .publish_in_tx(queue_event("retry-2", p0_key_a, 0), &tx)
                    .await?;
                if attempt == 1 {
                    engine
                        .transaction(|other| {
                            let conflict_key = conflict_key.clone();
                            async move {
                                let _ = other.get(conflict_key.as_bytes()).await?;
                                other.put(conflict_key.as_bytes(), b"raced").await
                            }
                        })
                        .await?;
                }
                assert!(notifier.take_partition_events().is_empty());
                Ok::<_, TitoError>(())
            }
        })
        .await
        .unwrap();

    assert_eq!(attempts.load(Ordering::Acquire), 2);
    assert_eq!(*notify_attempts.lock().unwrap(), vec![2]);
    let retry_events = notifier.take_partition_events();
    assert_eq!(retry_events.len(), 1);
    assert_eq!(retry_events[0].0, queue_name);
    assert_eq!(retry_events[0].1, p0);

    let now = Utc::now().timestamp_millis();
    let pending = queue
        .scan_by_status::<Payload>(None, 10)
        .await
        .unwrap()
        .events;
    let (target_key, target_event) = pending
        .into_iter()
        .find(|(_, e)| e.id == "retry-1")
        .unwrap();

    let _ = notifier.take_partition_events();
    let mut delivered = target_event.clone();
    delivered.pending_key = Some(target_key);
    let mut future_event = target_event.clone();
    future_event.timestamp = now + 60_000;
    future_event.pending_key = None;
    engine
        .transaction(|tx| {
            let queue = queue.clone();
            let delivered = delivered.clone();
            let future_event = future_event.clone();
            async move {
                assert!(queue.ack_in_tx(&delivered, &tx).await?);
                queue.publish_in_tx(future_event, &tx).await
            }
        })
        .await
        .unwrap();
    assert_eq!(notifier.take_partition_events().len(), 1);

    let pending = queue
        .scan_by_status::<Payload>(None, 10)
        .await
        .unwrap()
        .events;
    let (target_key, target_event) = pending
        .into_iter()
        .find(|(_, e)| e.id == "retry-1")
        .unwrap();
    let mut delivered = target_event.clone();
    delivered.pending_key = Some(target_key);
    let mut due_event = target_event.clone();
    due_event.timestamp = now - 1_000;
    due_event.pending_key = None;
    engine
        .transaction(|tx| {
            let queue = queue.clone();
            let delivered = delivered.clone();
            let due_event = due_event.clone();
            async move {
                assert!(queue.ack_in_tx(&delivered, &tx).await?);
                queue.publish_in_tx(due_event, &tx).await
            }
        })
        .await
        .unwrap();
    assert_eq!(notifier.take_partition_events().len(), 1);

    queue.clear().await.unwrap();
}

#[tokio::test]
async fn partition_worker_doorbell_wakes_and_processes_event_below_latency_budget() {
    let notifier = Arc::new(TestNotifier::new());
    let engine = native_engine()
        .await
        .with_notification(notifier.notification(Duration::from_secs(3600)));
    let queue_name = unique_queue_name("notify-wake");
    let spy_engine = PullSpyEngine::new(engine.clone(), &queue_name);
    let spy_queue = Arc::new(Queue::new(
        spy_engine.clone(),
        QueueConfig::new(1).with_name(&queue_name).unwrap(),
    ));
    let publish_queue = Queue::new(engine, QueueConfig::new(1).with_name(&queue_name).unwrap());

    let handled_at = Arc::new(Mutex::new(None::<Instant>));
    let handled_notify = Arc::new(Notify::new());
    let handler = {
        let handled_at = handled_at.clone();
        let handled_notify = handled_notify.clone();
        move |_event: QueueEvent<Payload>| -> PayloadRun {
            let handled_at = handled_at.clone();
            let handled_notify = handled_notify.clone();
            Box::pin(async move {
                *handled_at.lock().unwrap() = Some(Instant::now());
                handled_notify.notify_one();
                Ok(())
            })
        }
    };

    let mut config = ClusterWorkerConfig::new("doorbell-node");
    config.heartbeat_interval = Duration::from_secs(10);
    config.lease_ttl = Duration::from_secs(30);
    config.notification = notifier.notification(Duration::from_secs(3600));

    let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
    let worker = run_cluster_worker(spy_queue.clone(), config, handler, shutdown_rx).await;

    timeout(Duration::from_secs(5), async {
        while spy_engine.initial_pulls.load(Ordering::Acquire) == 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("initial partition pull happened");
    sleep(Duration::from_millis(30)).await;

    let _ = notifier.take_partition_events();
    spy_engine.armed.store(true, Ordering::Release);
    publish_queue
        .publish(queue_event(
            "wake-now",
            "entry:wake-now",
            Utc::now().timestamp_millis() - 100,
        ))
        .await
        .unwrap();

    timeout(Duration::from_secs(2), handled_notify.notified())
        .await
        .expect("doorbell woke worker without 3600s sleep");

    let notify_events = notifier.take_partition_events();
    assert_eq!(notify_events.len(), 1);
    let notify_at = notify_events[0].2;
    let wake_pull_at = spy_engine
        .first_wake_pull_at
        .lock()
        .unwrap()
        .expect("wake pull recorded");
    let finished_at = handled_at.lock().unwrap().expect("handler ran");

    let doorbell_to_pull = wake_pull_at.saturating_duration_since(notify_at);
    let notify_to_handled = finished_at.saturating_duration_since(notify_at);
    assert!(
        doorbell_to_pull < Duration::from_millis(10),
        "doorbell_to_pull={doorbell_to_pull:?}"
    );
    assert!(
        notify_to_handled < Duration::from_millis(50),
        "notify_to_handled={notify_to_handled:?}"
    );

    stop_worker(shutdown_tx, worker).await;
    assert!(publish_queue
        .scan_by_status::<Payload>(None, 10)
        .await
        .unwrap()
        .events
        .is_empty());
}

#[tokio::test]
async fn queue_pull_next_due_at_and_index_integer_roundtrip() {
    for value in [
        i64::MIN,
        i64::MIN + 1,
        -1_000_000_000_000,
        -1,
        0,
        1,
        1_000_000_000_000,
        i64::MAX - 1,
        i64::MAX,
    ] {
        let encoded = encode_index_integer(value);
        assert_eq!(decode_index_integer(&encoded), Some(value));
    }
    for invalid in [
        "",
        "0",
        "0000000000000000000",
        "000000000000000000000",
        "0000000000000000000a",
        "-0000000000000000001",
    ] {
        assert_eq!(decode_index_integer(invalid), None);
    }

    let engine = native_engine().await;
    let queue = Queue::new(
        engine,
        QueueConfig::new(1)
            .with_name(unique_queue_name("next-due"))
            .unwrap(),
    );

    let empty = queue.pull::<Payload>(0, None, 10).await.unwrap();
    assert!(empty.events.is_empty());
    assert!(empty.next_cursor.is_none());
    assert_eq!(empty.next_due_at, None);

    let now = Utc::now().timestamp_millis();
    let due_timestamps = [i64::MIN, -1, 0, now - 1_000];
    let future_early = now + 5_000;
    let future_mid = now + 60_000;
    let future_max = i64::MAX;

    for (idx, ts) in due_timestamps
        .into_iter()
        .chain([future_early, future_mid, future_max])
        .enumerate()
    {
        queue
            .publish(queue_event(&format!("ev-{idx}"), "entry:one", ts))
            .await
            .unwrap();
    }

    let page1 = queue.pull::<Payload>(0, None, 2).await.unwrap();
    assert_eq!(page1.events.len(), 2);
    assert!(page1.next_cursor.is_some());
    assert_eq!(page1.next_due_at, None);

    let page2 = queue
        .pull::<Payload>(0, page1.next_cursor, 10)
        .await
        .unwrap();
    assert_eq!(page2.events.len(), 2);
    assert!(page2.next_cursor.is_none());
    assert_eq!(page2.next_due_at, Some(future_early));

    let all_keys: Vec<(String, i64)> = queue
        .scan_by_status::<Payload>(None, 20)
        .await
        .unwrap()
        .events
        .into_iter()
        .map(|(k, e)| (k, e.timestamp))
        .collect();
    for (key, ts) in &all_keys {
        if *ts != future_max {
            queue.ack(key).await.unwrap();
        }
    }

    let only_max = queue.pull::<Payload>(0, None, 10).await.unwrap();
    assert!(only_max.events.is_empty());
    assert!(only_max.next_cursor.is_none());
    assert_eq!(only_max.next_due_at, Some(future_max));

    for (key, ts) in &all_keys {
        if *ts == future_max {
            queue.ack(key).await.unwrap();
        }
    }
    let drained = queue.pull::<Payload>(0, None, 10).await.unwrap();
    assert!(drained.events.is_empty());
    assert!(drained.next_cursor.is_none());
    assert_eq!(drained.next_due_at, None);
}

#[tokio::test]
async fn partition_worker_next_due_at_fires_future_job_on_time() {
    let notifier = Arc::new(TestNotifier::new());
    let engine = native_engine()
        .await
        .with_notification(notifier.notification(Duration::from_secs(3600)));
    let queue_name = unique_queue_name("future-timer");
    let spy_engine = PullSpyEngine::new(engine.clone(), &queue_name);
    let spy_queue = Arc::new(Queue::new(
        spy_engine.clone(),
        QueueConfig::new(1).with_name(&queue_name).unwrap(),
    ));
    let publish_queue = Queue::new(engine, QueueConfig::new(1).with_name(&queue_name).unwrap());

    let handled_at = Arc::new(Mutex::new(None::<Instant>));
    let handled_notify = Arc::new(Notify::new());
    let handler = {
        let handled_at = handled_at.clone();
        let handled_notify = handled_notify.clone();
        move |_event: QueueEvent<Payload>| -> PayloadRun {
            let handled_at = handled_at.clone();
            let handled_notify = handled_notify.clone();
            Box::pin(async move {
                *handled_at.lock().unwrap() = Some(Instant::now());
                handled_notify.notify_one();
                Ok(())
            })
        }
    };

    let mut config = ClusterWorkerConfig::new("future-timer-node");
    config.heartbeat_interval = Duration::from_secs(10);
    config.lease_ttl = Duration::from_secs(30);
    config.notification = notifier.notification(Duration::from_secs(3600));

    let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
    let worker = run_cluster_worker(spy_queue, config, handler, shutdown_rx).await;

    timeout(Duration::from_secs(5), async {
        while spy_engine.initial_pulls.load(Ordering::Acquire) == 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("initial partition pull happened");
    sleep(Duration::from_millis(30)).await;

    let _ = notifier.take_partition_events();
    let due_at = Utc::now().timestamp_millis() + 200;
    let scheduled_at = Instant::now();
    publish_queue
        .publish(queue_event("future-200ms", "entry:future-200ms", due_at))
        .await
        .unwrap();

    timeout(Duration::from_secs(2), handled_notify.notified())
        .await
        .expect("future job ran via next_due_at timer");

    let elapsed = handled_at
        .lock()
        .unwrap()
        .expect("handler ran")
        .duration_since(scheduled_at);
    assert!(
        elapsed >= Duration::from_millis(180) && elapsed < Duration::from_millis(1_000),
        "elapsed={elapsed:?}"
    );
    assert_eq!(notifier.take_partition_events().len(), 1);

    stop_worker(shutdown_tx, worker).await;
}

#[tokio::test]
async fn cluster_rebalance_handover_completes_under_250ms_on_boot_join_and_shutdown() {
    let notifier = Arc::new(TestNotifier::new());
    let engine = native_engine()
        .await
        .with_notification(notifier.notification(Duration::from_secs(10)));
    let queue_name = unique_queue_name("rebalance-poke");
    let queue = Arc::new(Queue::new(
        engine.clone(),
        QueueConfig::new(4).with_name(&queue_name).unwrap(),
    ));

    let handler = |_event: QueueEvent<Payload>| -> PayloadRun {
        Box::pin(async { Ok(()) })
    };

    let mut config_a = ClusterWorkerConfig::new("node-a");
    config_a.heartbeat_interval = Duration::from_secs(10);
    config_a.lease_ttl = Duration::from_secs(30);
    config_a.notification = notifier.notification(Duration::from_secs(10));

    let mut config_b = ClusterWorkerConfig::new("node-b");
    config_b.heartbeat_interval = Duration::from_secs(10);
    config_b.lease_ttl = Duration::from_secs(30);
    config_b.notification = notifier.notification(Duration::from_secs(10));

    let (stop_a, shutdown_a) = broadcast::channel(1);
    let worker_a = run_cluster_worker(queue.clone(), config_a, handler, shutdown_a).await;
    wait_for_holders(&engine, &queue, 4, "node-a", 4).await;
    sleep(Duration::from_millis(30)).await;

    let join_start = Instant::now();
    let (stop_b, shutdown_b) = broadcast::channel(1);
    let worker_b = run_cluster_worker(queue.clone(), config_b, handler, shutdown_b).await;
    let joined_at = wait_for_holders(&engine, &queue, 4, "node-b", 2).await;
    let join_elapsed = joined_at.duration_since(join_start);
    assert!(
        join_elapsed < Duration::from_millis(250),
        "boot join handover elapsed={join_elapsed:?}"
    );
    wait_for_holders(&engine, &queue, 4, "node-a", 2).await;
    sleep(Duration::from_millis(30)).await;

    let shutdown_start = Instant::now();
    stop_worker(stop_a, worker_a).await;
    let taken_at = wait_for_holders(&engine, &queue, 4, "node-b", 4).await;
    let shutdown_elapsed = taken_at.duration_since(shutdown_start);
    assert!(
        shutdown_elapsed < Duration::from_millis(250),
        "shutdown handover elapsed={shutdown_elapsed:?}"
    );

    stop_worker(stop_b, worker_b).await;
}

#[tokio::test]
async fn burst_coalescing_start_ge_cycle_end_and_concurrent_conflicts() {
    let notifier = Arc::new(TestNotifier::new());
    let engine = native_engine()
        .await
        .with_notification(notifier.notification(Duration::from_secs(3600)));
    let queue_name = unique_queue_name("burst-coalesce");
    let queue = Arc::new(Queue::new(
        engine.clone(),
        QueueConfig::new(1).with_name(&queue_name).unwrap(),
    ));

    let now = Utc::now().timestamp_millis();
    let future_ts = now + 5_000;
    queue
        .publish(queue_event("past-0", "entry:past", now - 1_000))
        .await
        .unwrap();
    queue
        .publish(queue_event("future-0", "entry:future", future_ts))
        .await
        .unwrap();
    let past_bucket_end = format!(
        "{queue_name}:pending:0000:{}:",
        encode_index_integer(now + 100)
    )
    .into_bytes();
    let mut cycle_end_cursor = past_bucket_end.clone();
    cycle_end_cursor.push(0xff);
    let page_at_end = queue
        .pull::<Payload>(
            0,
            Some(QueuePullCursor {
                next_start: cycle_end_cursor.clone(),
                cycle_end: cycle_end_cursor,
                enqueue_horizon: u64::MAX,
            }),
            10,
        )
        .await
        .unwrap();
    assert!(page_at_end.events.is_empty());
    assert!(page_at_end.next_cursor.is_none());
    assert_eq!(page_at_end.next_due_at, Some(future_ts));
    queue.clear().await.unwrap();

    let handled_ids = Arc::new(Mutex::new(BTreeSet::<String>::new()));
    let all_done = Arc::new(Notify::new());
    let target_count = Arc::new(AtomicUsize::new(100));
    let handler = {
        let handled_ids = handled_ids.clone();
        let all_done = all_done.clone();
        let target_count = target_count.clone();
        move |event: QueueEvent<Payload>| -> PayloadRun {
            let handled_ids = handled_ids.clone();
            let all_done = all_done.clone();
            let target_count = target_count.clone();
            Box::pin(async move {
                let mut guard = handled_ids.lock().unwrap();
                guard.insert(event.id);
                if guard.len() >= target_count.load(Ordering::Acquire) {
                    all_done.notify_waiters();
                }
                Ok(())
            })
        }
    };

    let mut config = ClusterWorkerConfig::new("burst-node");
    config.heartbeat_interval = Duration::from_secs(10);
    config.lease_ttl = Duration::from_secs(30);
    config.notification = notifier.notification(Duration::from_secs(3600));

    let (shutdown_tx, shutdown_rx) = broadcast::channel(1);
    let worker = run_cluster_worker(queue.clone(), config, handler, shutdown_rx).await;
    wait_for_holders(&engine, &queue, 1, "burst-node", 1).await;
    sleep(Duration::from_millis(40)).await;
    let _ = notifier.take_partition_events();

    engine
        .transaction(|tx| {
            let queue = queue.clone();
            async move {
                for idx in 0..100 {
                    queue
                        .publish_in_tx(
                            queue_event(&format!("single-tx-{idx}"), "entry:burst", now - 10),
                            &tx,
                        )
                        .await?;
                }
                Ok::<_, TitoError>(())
            }
        })
        .await
        .unwrap();

    assert_eq!(notifier.take_partition_events().len(), 1);
    timeout(Duration::from_secs(10), async {
        while handled_ids.lock().unwrap().len() < 100 {
            all_done.notified().await;
        }
    })
    .await
    .expect("all 100 single-tx burst events drained");

    target_count.store(200, Ordering::Release);
    let mut join_handles = Vec::with_capacity(20);
    for task_idx in 0..20 {
        let queue = queue.clone();
        let engine = engine.clone();
        join_handles.push(tokio::spawn(async move {
            engine
                .transaction(|tx| {
                    let queue = queue.clone();
                    async move {
                        for item_idx in 0..5 {
                            queue
                                .publish_in_tx(
                                    queue_event(
                                        &format!("conc-{task_idx}-{item_idx}"),
                                        "entry:conc",
                                        now - 10,
                                    ),
                                    &tx,
                                )
                                .await?;
                        }
                        Ok::<_, TitoError>(())
                    }
                })
                .await
                .unwrap();
        }));
    }
    for handle in join_handles {
        handle.await.unwrap();
    }

    timeout(Duration::from_secs(10), async {
        while handled_ids.lock().unwrap().len() < 200 {
            all_done.notified().await;
        }
    })
    .await
    .expect("all 100 concurrent burst events drained without missing final event");

    stop_worker(shutdown_tx, worker).await;

    let _ = notifier.take_partition_events();
    let race_key = format!("race-key:{queue_name}");
    engine
        .transaction(|tx| {
            let race_key = race_key.clone();
            async move { tx.put(race_key.as_bytes(), b"seed").await }
        })
        .await
        .unwrap();

    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let total_attempts = Arc::new(AtomicUsize::new(0));
    let mut racers = Vec::new();
    for racer_idx in 0..2 {
        let engine = engine.clone();
        let queue = queue.clone();
        let race_key = race_key.clone();
        let barrier = barrier.clone();
        let total_attempts = total_attempts.clone();
        racers.push(tokio::spawn(async move {
            let local_attempt = Arc::new(AtomicUsize::new(0));
            engine
                .transaction(|tx| {
                    let queue = queue.clone();
                    let race_key = race_key.clone();
                    let barrier = barrier.clone();
                    let total_attempts = total_attempts.clone();
                    let local_attempt = local_attempt.clone();
                    async move {
                        let attempt = local_attempt.fetch_add(1, Ordering::AcqRel) + 1;
                        total_attempts.fetch_add(1, Ordering::AcqRel);
                        let _ = tx.get(race_key.as_bytes()).await?;
                        if attempt == 1 {
                            barrier.wait().await;
                        }
                        tx.put(
                            race_key.as_bytes(),
                            format!("winner-{racer_idx}-{attempt}").as_bytes(),
                        )
                        .await?;
                        queue
                            .publish_in_tx(
                                queue_event(&format!("racer-{racer_idx}"), "entry:race", now),
                                &tx,
                            )
                            .await
                    }
                })
                .await
                .unwrap();
        }));
    }
    for racer in racers {
        racer.await.unwrap();
    }

    assert!(total_attempts.load(Ordering::Acquire) >= 3);
    assert_eq!(notifier.take_partition_events().len(), 2);
    let stored = queue.scan_by_status::<Payload>(None, 10).await.unwrap();
    let stored_ids: BTreeSet<String> = stored.events.into_iter().map(|(_, e)| e.id).collect();
    assert_eq!(
        stored_ids,
        BTreeSet::from(["racer-0".to_string(), "racer-1".to_string()])
    );
    queue.clear().await.unwrap();
}
