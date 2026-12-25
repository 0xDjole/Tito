use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use futures::future::BoxFuture;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::{AbortHandle, JoinSet};
use tokio::time::{sleep, timeout};

use super::worker::{execute_handler, handler_succeeded, DEFAULT_HANDLER_TIMEOUT};
use super::{
    duration_millis, Queue, QueueEvent, QueueHandlerResult, QueueNotification, QueuePullCursor,
};
use crate::key_encoder::encode_index_string;
use crate::types::{Sealed, TitoEngine, TitoTransaction, PARTITION_DIGITS};
use crate::utils::sanitize_json_error;
use crate::TitoError;

#[derive(Clone, Debug, Default)]
pub struct PartitionQueueMetrics(Arc<std::sync::Mutex<BTreeMap<u32, Option<i64>>>>);

impl PartitionQueueMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn oldest_due_snapshot(&self) -> BTreeMap<u32, Option<i64>> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(crate) fn record(&self, partition: u32, oldest_due_ms: Option<i64>) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(partition, oldest_due_ms);
    }

    pub(crate) fn clear(&self, partition: u32) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&partition);
    }
}

#[derive(Debug, Clone)]
pub struct ClusterWorkerConfig {
    pub node_id: String,
    pub heartbeat_interval: Duration,
    pub notification: QueueNotification,
    pub handler_timeout: Duration,
    pub lease_ttl: Duration,
    pub stale_node_ttl: Duration,
    pub metrics: Option<PartitionQueueMetrics>,
}

impl ClusterWorkerConfig {
    pub fn new(node_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            heartbeat_interval: Duration::from_secs(5),
            notification: QueueNotification::default(),
            handler_timeout: DEFAULT_HANDLER_TIMEOUT,
            lease_ttl: Duration::from_secs(30),
            stale_node_ttl: Duration::from_secs(300),
            metrics: None,
        }
    }

    pub fn from_env() -> Self {
        let boot_id = uuid::Uuid::new_v4().to_string();
        let base = match (std::env::var("POD_NAME"), std::env::var("POD_UID")) {
            (Ok(name), Ok(uid)) if !name.is_empty() && !uid.is_empty() => {
                format!("{name}:{uid}")
            }
            _ => {
                let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "local".to_string());
                format!("{}:{}", host, std::process::id())
            }
        };

        Self::new(format!("{base}:{boot_id}"))
    }

    fn stop_after_duration(&self) -> Option<Duration> {
        let two_heartbeats = self.heartbeat_interval.saturating_mul(2);
        (self.lease_ttl > two_heartbeats).then(|| self.lease_ttl - two_heartbeats)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterWorkerNode {
    pub node_id: String,
    pub heartbeat_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ClusterPartitionAssignment {
    pub partition: u32,
    pub owner_node_id: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClusterPartitions {
    pub share: Vec<u32>,
    pub held: Vec<u32>,
}

impl<E: TitoEngine> Queue<E> {
    fn cluster_prefix(&self) -> String {
        format!("tito:{}:cluster:", self.config.name())
    }

    fn nodes_prefix(&self) -> String {
        format!("{}nodes:", self.cluster_prefix())
    }

    pub(crate) fn node_key(&self, node_id: &str) -> String {
        format!("{}{}", self.nodes_prefix(), encode_index_string(node_id))
    }

    pub(crate) fn partition_key(&self, partition: u32) -> String {
        format!(
            "{}partitions:{:0pwidth$}",
            self.cluster_prefix(),
            partition,
            pwidth = PARTITION_DIGITS,
        )
    }

    fn decode_json<T: DeserializeOwned>(bytes: Option<Vec<u8>>) -> Result<Option<T>, TitoError> {
        let Some(bytes) = bytes else {
            return Ok(None);
        };

        serde_json::from_slice::<T>(&bytes)
            .map(Some)
            .map_err(|e| TitoError::DeserializationFailed(sanitize_json_error(&e)))
    }

    async fn put_json<T: Serialize>(
        tx: &E::Transaction,
        key: &str,
        value: &T,
    ) -> Result<(), TitoError> {
        let bytes = serde_json::to_vec(value)
            .map_err(|e| TitoError::SerializationFailed(sanitize_json_error(&e)))?;
        tx.put(key.as_bytes(), bytes)
            .await
            .map_err(|e| TitoError::UpdateFailed(format!("Put cluster queue key: {}", e)))
    }

    async fn read_cluster_nodes(
        &self,
        tx: &E::Transaction,
    ) -> Result<Vec<ClusterWorkerNode>, TitoError> {
        let prefix = self.nodes_prefix();
        let entries = tx
            .scan(
                prefix.as_bytes()..Self::prefix_end(&prefix).as_slice(),
                u32::MAX,
            )
            .await
            .map_err(|e| TitoError::QueryFailed(format!("Scan cluster queue nodes: {}", e)))?;

        let mut nodes = Vec::with_capacity(entries.len());
        for (key, value) in entries {
            let node = serde_json::from_slice::<ClusterWorkerNode>(&value)
                .map_err(|e| TitoError::DeserializationFailed(sanitize_json_error(&e)))?;
            if key != self.node_key(&node.node_id).into_bytes() {
                return Err(TitoError::DeserializationFailed(
                    "Cluster queue node row names another node".to_string(),
                ));
            }
            nodes.push(node);
        }
        Ok(nodes)
    }

    async fn read_cluster_partitions(
        &self,
        tx: &E::Transaction,
    ) -> Result<Vec<ClusterPartitionAssignment>, TitoError> {
        let partition_count = self.config.partition_count.max(1);
        let keys = (0..partition_count)
            .map(|partition| self.partition_key(partition))
            .collect::<Vec<_>>();
        let mut found: HashMap<_, _> = tx
            .get_keys(keys.iter().collect::<Vec<_>>(), Sealed)
            .await
            .map_err(|e| TitoError::QueryFailed(format!("Get cluster queue partitions: {}", e)))?
            .into_iter()
            .collect();

        let mut assignments = Vec::with_capacity(keys.len());
        for (partition, key) in (0..partition_count).zip(keys) {
            let assignment =
                Self::decode_json::<ClusterPartitionAssignment>(found.remove(key.as_bytes()))?
                    .unwrap_or(ClusterPartitionAssignment {
                        partition,
                        owner_node_id: None,
                    });
            if assignment.partition != partition {
                return Err(TitoError::DeserializationFailed(
                    "Cluster queue partition row names another partition".to_string(),
                ));
            }
            assignments.push(assignment);
        }
        Ok(assignments)
    }

    async fn fence_cluster_node(
        &self,
        tx: &E::Transaction,
        nodes: &[ClusterWorkerNode],
        node_id: &str,
    ) -> Result<(), TitoError> {
        let key = self.node_key(node_id);
        match nodes.iter().find(|node| node.node_id == node_id) {
            Some(node) => Self::put_json(tx, &key, node).await,
            None => tx
                .delete(key.as_bytes())
                .await
                .map_err(|e| TitoError::DeleteFailed(format!("Fence cluster queue node: {}", e))),
        }
    }

    pub async fn heartbeat_cluster_worker(
        &self,
        config: &ClusterWorkerConfig,
    ) -> Result<i64, TitoError> {
        let config = config.clone();
        self.engine
            .transaction(|tx| {
                let config = config.clone();
                async move {
                    let node = ClusterWorkerNode {
                        node_id: config.node_id.clone(),
                        heartbeat_at: tx.start_physical_ms(),
                    };
                    Self::put_json(&tx, &self.node_key(&config.node_id), &node).await?;
                    Ok::<_, TitoError>(node.heartbeat_at)
                }
            })
            .await
    }

    pub async fn step_cluster_worker(
        &self,
        config: &ClusterWorkerConfig,
        running_partitions: &BTreeSet<u32>,
    ) -> Result<ClusterPartitions, TitoError> {
        let config = config.clone();
        let running_partitions = running_partitions.clone();
        let (partitions, stale_nodes) = self
            .engine
            .transaction(|tx| {
                let config = config.clone();
                let running_partitions = running_partitions.clone();
                async move {
                    let now = tx.start_physical_ms();
                    let live_after = now.saturating_sub(duration_millis(config.lease_ttl));
                    let remove_before = now.saturating_sub(duration_millis(config.stale_node_ttl));
                    let nodes = self.read_cluster_nodes(&tx).await?;
                    let stale_nodes = nodes.iter().any(|node| node.heartbeat_at < remove_before);
                    let mut live_nodes = nodes
                        .iter()
                        .filter(|node| node.heartbeat_at > live_after)
                        .cloned()
                        .collect::<Vec<_>>();
                    live_nodes.sort_by(|a, b| a.node_id.cmp(&b.node_id));
                    let share =
                        desired_partition_owners(self.config.partition_count.max(1), &live_nodes)
                            .into_iter()
                            .filter(|(_, node_id)| *node_id == config.node_id)
                            .map(|(partition, _)| partition)
                            .collect::<BTreeSet<_>>();

                    let mut fenced = BTreeSet::new();
                    let mut held = Vec::new();
                    for mut assignment in self.read_cluster_partitions(&tx).await? {
                        let partition = assignment.partition;
                        if assignment.owner_node_id.as_deref() == Some(config.node_id.as_str()) {
                            if share.contains(&partition) || running_partitions.contains(&partition)
                            {
                                held.push(partition);
                            } else {
                                assignment.owner_node_id = None;
                                Self::put_json(&tx, &self.partition_key(partition), &assignment)
                                    .await?;
                            }
                            continue;
                        }
                        if !share.contains(&partition) {
                            continue;
                        }
                        if let Some(holder) = assignment.owner_node_id.clone() {
                            if live_nodes.iter().any(|node| node.node_id == holder) {
                                continue;
                            }
                            if fenced.insert(holder.clone()) {
                                self.fence_cluster_node(&tx, &nodes, &holder).await?;
                            }
                        }
                        assignment.owner_node_id = Some(config.node_id.clone());
                        Self::put_json(&tx, &self.partition_key(partition), &assignment).await?;
                        held.push(partition);
                    }

                    Ok::<_, TitoError>((
                        ClusterPartitions {
                            share: share.into_iter().collect(),
                            held,
                        },
                        stale_nodes,
                    ))
                }
            })
            .await?;

        if stale_nodes {
            if let Err(error) = self.delete_stale_cluster_nodes(&config).await {
                log::error!(
                    "Deleting stale queue cluster nodes failed for {}: {error}",
                    config.node_id
                );
            }
        }
        Ok(partitions)
    }

    async fn delete_stale_cluster_nodes(
        &self,
        config: &ClusterWorkerConfig,
    ) -> Result<(), TitoError> {
        let config = config.clone();
        self.engine
            .transaction(|tx| {
                let config = config.clone();
                async move {
                    let remove_before = tx
                        .start_physical_ms()
                        .saturating_sub(duration_millis(config.stale_node_ttl));
                    for node in self.read_cluster_nodes(&tx).await? {
                        if node.heartbeat_at < remove_before {
                            tx.delete(self.node_key(&node.node_id).as_bytes())
                                .await
                                .map_err(|e| {
                                    TitoError::DeleteFailed(format!(
                                        "Delete stale cluster queue node: {}",
                                        e
                                    ))
                                })?;
                        }
                    }
                    Ok::<_, TitoError>(())
                }
            })
            .await
    }

    pub async fn leave_cluster(&self, config: &ClusterWorkerConfig) -> Result<(), TitoError> {
        let config = config.clone();
        self.engine
            .transaction(|tx| {
                let config = config.clone();
                async move {
                    for mut assignment in self.read_cluster_partitions(&tx).await? {
                        if assignment.owner_node_id.as_deref() == Some(config.node_id.as_str()) {
                            assignment.owner_node_id = None;
                            Self::put_json(
                                &tx,
                                &self.partition_key(assignment.partition),
                                &assignment,
                            )
                            .await?;
                        }
                    }
                    tx.delete(self.node_key(&config.node_id).as_bytes())
                        .await
                        .map_err(|e| {
                            TitoError::DeleteFailed(format!("Delete cluster queue node: {}", e))
                        })?;
                    Ok::<_, TitoError>(())
                }
            })
            .await
    }
}

fn desired_partition_owners(
    partition_count: u32,
    nodes: &[ClusterWorkerNode],
) -> BTreeMap<u32, String> {
    let mut desired = BTreeMap::new();
    if nodes.is_empty() {
        return desired;
    }

    let node_count = nodes.len() as u64;

    for (index, node) in nodes.iter().enumerate() {
        let start = ((index as u64 * partition_count as u64) / node_count) as u32;
        let end = (((index as u64 + 1) * partition_count as u64) / node_count) as u32;
        for partition in start..end {
            desired.insert(partition, node.node_id.clone());
        }
    }

    desired
}

pub async fn run_cluster_worker<E, T, H>(
    queue: Arc<Queue<E>>,
    config: ClusterWorkerConfig,
    handler: H,
    shutdown: broadcast::Receiver<()>,
) -> tokio::task::JoinHandle<()>
where
    E: TitoEngine + 'static,
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    H: Fn(QueueEvent<T>) -> BoxFuture<'static, QueueHandlerResult>
        + Clone
        + Send
        + Sync
        + 'static,
{
    start_cluster_worker(queue, config, handler, shutdown, false)
}

/// For restartable handlers which checkpoint progress in the database. A
/// shutdown, rebalance or lease loss cancels the handler without acknowledging
/// its delivery. Ordinary handlers still drain normally on shutdown.
pub async fn run_resumable_cluster_worker<E, T, H>(
    queue: Arc<Queue<E>>,
    config: ClusterWorkerConfig,
    handler: H,
    shutdown: broadcast::Receiver<()>,
) -> tokio::task::JoinHandle<()>
where
    E: TitoEngine + 'static,
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    H: Fn(QueueEvent<T>) -> BoxFuture<'static, QueueHandlerResult>
        + Clone
        + Send
        + Sync
        + 'static,
{
    start_cluster_worker(queue, config, handler, shutdown, true)
}

fn start_cluster_worker<E, T, H>(
    queue: Arc<Queue<E>>,
    config: ClusterWorkerConfig,
    handler: H,
    shutdown: broadcast::Receiver<()>,
    resumable: bool,
) -> tokio::task::JoinHandle<()>
where
    E: TitoEngine + 'static,
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    H: Fn(QueueEvent<T>) -> BoxFuture<'static, QueueHandlerResult>
        + Clone
        + Send
        + Sync
        + 'static,
{
    tokio::spawn(async move {
        let Some(stop_after) = config.stop_after_duration() else {
            log::error!(
                "Queue cluster worker {} needs a lease_ttl longer than two heartbeat intervals",
                config.node_id
            );
            return;
        };
        let mut shutdown = shutdown;
        let mut cluster_rx = tokio::select! {
            biased;
            _ = shutdown.recv() => return,
            rx = config.notification.listen_cluster(queue.config.name()) => rx,
        };
        let heartbeat = Arc::new(std::sync::Mutex::new(None::<Instant>));
        let mut tasks = JoinSet::new();
        let mut workers = BTreeMap::<u32, PartitionWorker>::new();
        let mut announced_boot = false;
        let mut prev_held = BTreeSet::<u32>::new();

        loop {
            if shutdown_requested(&mut shutdown) {
                break;
            }
            while let Some(result) = tasks.try_join_next() {
                if let Err(error) = result {
                    log::error!(
                        "A queue partition worker of {} ended abnormally: {error}",
                        config.node_id
                    );
                }
            }
            workers.retain(|_, worker| !worker.task.is_finished());

            let attempt_started = Instant::now();
            let heartbeat_at = tokio::select! {
                biased;
                _ = shutdown.recv() => break,
                heartbeat_at = queue.heartbeat_cluster_worker(&config) => heartbeat_at,
            };
            match heartbeat_at {
                Ok(_heartbeat_at) => {
                    if !announced_boot {
                        announced_boot = true;
                        config.notification.notify_cluster(queue.config.name());
                    }
                    let expired = heartbeat
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .is_some_and(|previous| previous.elapsed() >= stop_after);
                    if expired {
                        for worker in workers.values() {
                            let _ = worker.stop.send(true);
                        }
                    }
                    *heartbeat
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(attempt_started);
                    let running = workers.keys().copied().collect::<BTreeSet<_>>();
                    let step = tokio::select! {
                        biased;
                        _ = shutdown.recv() => break,
                        step = queue.step_cluster_worker(&config, &running) => step,
                    };
                    match step {
                        Ok(partitions) => {
                            let held_set = partitions.held.iter().copied().collect::<BTreeSet<_>>();
                            if !prev_held.is_subset(&held_set) {
                                config.notification.notify_cluster(queue.config.name());
                            }
                            prev_held = held_set;
                            let run = partitions
                                .held
                                .iter()
                                .copied()
                                .filter(|partition| partitions.share.contains(partition))
                                .collect::<BTreeSet<_>>();
                            for (partition, worker) in &workers {
                                if !run.contains(partition) {
                                    let _ = worker.stop.send(true);
                                }
                            }
                            for partition in run {
                                if workers.contains_key(&partition) {
                                    continue;
                                }
                                let (stop, stop_rx) = watch::channel(false);
                                let task = tasks.spawn(run_partition_worker(
                                    queue.clone(),
                                    config.clone(),
                                    partition,
                                    handler.clone(),
                                    stop_rx,
                                    heartbeat.clone(),
                                    stop_after,
                                    resumable,
                                ));
                                workers.insert(partition, PartitionWorker { stop, task });
                            }
                        }
                        Err(error) => {
                            log::error!(
                                "Queue cluster step failed for {}: {error}",
                                config.node_id
                            );
                        }
                    }
                }
                Err(error) => {
                    log::error!("Queue heartbeat failed for {}: {error}", config.node_id);
                    let expired = heartbeat
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner())
                        .is_some_and(|previous| previous.elapsed() >= stop_after);
                    if expired {
                        for worker in workers.values() {
                            let _ = worker.stop.send(true);
                        }
                    }
                }
            }

            tokio::select! {
                biased;
                _ = shutdown.recv() => break,
                Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                    if let Err(error) = result {
                        log::error!(
                            "A queue partition worker of {} ended abnormally: {error}",
                            config.node_id
                        );
                    }
                }
                _ = next_wake(&mut cluster_rx) => {}
                _ = sleep(config.heartbeat_interval) => {}
            }
            if cluster_rx.is_none()
                && matches!(config.notification, QueueNotification::Notifier { .. })
            {
                cluster_rx = tokio::select! {
                    biased;
                    _ = shutdown.recv() => break,
                    rx = config.notification.listen_cluster(queue.config.name()) => rx,
                };
            }
        }

        for worker in workers.values() {
            let _ = worker.stop.send(true);
        }
        while tasks.join_next().await.is_some() {}
        match timeout(config.lease_ttl, queue.leave_cluster(&config)).await {
            Ok(Ok(())) => {
                config.notification.notify_cluster(queue.config.name());
                tokio::task::yield_now().await;
            }
            Ok(Err(error)) => {
                log::error!(
                    "Leaving the queue cluster failed for {}: {error}",
                    config.node_id
                );
            }
            Err(_) => {
                log::error!("Leaving the queue cluster timed out for {}", config.node_id);
            }
        }
    })
}

struct PartitionWorker {
    stop: watch::Sender<bool>,
    task: AbortHandle,
}

async fn next_wake(rx: &mut Option<mpsc::Receiver<()>>) {
    match rx.as_mut() {
        Some(receiver) => {
            if receiver.recv().await.is_none() {
                *rx = None;
                std::future::pending::<()>().await;
            }
        }
        None => std::future::pending::<()>().await,
    }
}

struct PartitionMetricsGuard {
    metrics: Option<PartitionQueueMetrics>,
    partition: u32,
}

impl Drop for PartitionMetricsGuard {
    fn drop(&mut self) {
        if let Some(metrics) = &self.metrics {
            metrics.clear(self.partition);
        }
    }
}

async fn run_partition_worker<E, T, H>(
    queue: Arc<Queue<E>>,
    config: ClusterWorkerConfig,
    partition: u32,
    handler: H,
    mut stop: watch::Receiver<bool>,
    heartbeat: Arc<std::sync::Mutex<Option<Instant>>>,
    stop_after: Duration,
    resumable: bool,
) where
    E: TitoEngine + 'static,
    T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static,
    H: Fn(QueueEvent<T>) -> BoxFuture<'static, QueueHandlerResult>
        + Clone
        + Send
        + Sync
        + 'static,
{
    let _metrics_guard = PartitionMetricsGuard {
        metrics: config.metrics.clone(),
        partition,
    };
    let mut rx = tokio::select! {
        biased;
        _ = stop.changed() => return,
        rx = config.notification.listen(queue.config.name(), partition) => rx,
    };
    let base_interval = config.notification.interval();
    let mut cursor: Option<QueuePullCursor> = None;
    let mut finished_in_pass = false;
    let mut pass_had_failure = false;

    loop {
        if !partition_still_held(&stop, &heartbeat, stop_after) {
            return;
        }

        let pull = tokio::select! {
            biased;
            _ = stop.changed() => return,
            pull = queue.pull::<T>(partition, cursor.clone(), 50) => pull,
        };

        let is_head = cursor.is_none();
        let wait = match pull {
            Ok(page) => {
                cursor = page.next_cursor;
                let next_due_at = page.next_due_at;
                if is_head {
                    pass_had_failure = false;
                    if let Some(metrics) = &config.metrics {
                        metrics.record(partition, page.oldest_due_at);
                    }
                }
                for (storage_key, event) in page.events {
                    if !partition_still_held(&stop, &heartbeat, stop_after) {
                        return;
                    }
                    let handler_run = execute_handler(
                        &handler,
                        &storage_key,
                        event.clone(),
                        config.handler_timeout,
                    );
                    let execution = if resumable {
                        tokio::select! {
                            biased;
                            _ = async {
                                while partition_still_held(&stop, &heartbeat, stop_after) {
                                    tokio::select! {
                                        _ = stop.changed() => break,
                                        _ = sleep(config.heartbeat_interval) => {}
                                    }
                                }
                            } => return,
                            result = handler_run => result,
                        }
                    } else {
                        handler_run.await
                    };
                    if handler_succeeded(execution, &event, config.handler_timeout) {
                        match queue.ack(&storage_key).await {
                            Ok(()) => finished_in_pass = true,
                            Err(error) => {
                                pass_had_failure = true;
                                log::error!(
                                    "Failed to acknowledge queue event {} at {}: {}",
                                    event.id,
                                    storage_key,
                                    error
                                );
                            }
                        }
                    } else {
                        pass_had_failure = true;
                    }
                }
                if cursor.is_none() && !pass_had_failure {
                    if let Some(metrics) = &config.metrics {
                        metrics.record(partition, None);
                    }
                }
                if cursor.is_some() || std::mem::take(&mut finished_in_pass) {
                    continue;
                }
                next_due_at.map_or(base_interval, |due| {
                    Duration::from_millis(
                        due.saturating_sub(Utc::now().timestamp_millis()).max(1) as u64
                    )
                    .min(base_interval)
                })
            }
            Err(_) => {
                pass_had_failure = true;
                if let Some(metrics) = &config.metrics {
                    metrics.clear(partition);
                }
                base_interval
            }
        };

        tokio::select! {
            biased;
            _ = stop.changed() => return,
            _ = next_wake(&mut rx) => {}
            _ = sleep(wait) => {}
        }
        if rx.is_none() && matches!(config.notification, QueueNotification::Notifier { .. }) {
            rx = tokio::select! {
                biased;
                _ = stop.changed() => return,
                rx = config.notification.listen(queue.config.name(), partition) => rx,
            };
        }
    }
}

fn partition_still_held(
    stop: &watch::Receiver<bool>,
    heartbeat: &std::sync::Mutex<Option<Instant>>,
    stop_after: Duration,
) -> bool {
    !*stop.borrow()
        && heartbeat
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_some_and(|started| started.elapsed() < stop_after)
}

fn shutdown_requested(rx: &mut broadcast::Receiver<()>) -> bool {
    matches!(
        rx.try_recv(),
        Ok(_) | Err(broadcast::error::TryRecvError::Closed)
    )
}
