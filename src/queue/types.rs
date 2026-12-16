use std::sync::Arc;
use std::time::Duration;

use serde::{de::DeserializeOwned, Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::TitoError;

pub const MAX_QUEUE_OWNER_COMPONENT_BYTES: usize = 512;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueueHandlerOutcome<T> {
    Acknowledge,
    Reschedule(QueueEvent<T>),
    Advance(QueueEvent<T>),
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QueueOwner {
    pub r#type: String,
    pub id: String,
}

impl QueueOwner {
    pub fn new(r#type: impl Into<String>, id: impl Into<String>) -> Result<Self, TitoError> {
        let owner = Self {
            r#type: r#type.into(),
            id: id.into(),
        };
        owner.validate()?;
        Ok(owner)
    }

    pub fn validate(&self) -> Result<(), TitoError> {
        if self.r#type.trim().is_empty() || self.id.trim().is_empty() {
            return Err(TitoError::InvalidInput(
                "Queue owner type and id must be non-empty".to_string(),
            ));
        }
        if self.r#type.len() > MAX_QUEUE_OWNER_COMPONENT_BYTES
            || self.id.len() > MAX_QUEUE_OWNER_COMPONENT_BYTES
        {
            return Err(TitoError::InvalidInput(format!(
                "Queue owner type and id must each be at most {MAX_QUEUE_OWNER_COMPONENT_BYTES} bytes"
            )));
        }
        Ok(())
    }
}

pub type QueueHandlerResult<T> = Result<QueueHandlerOutcome<T>, TitoError>;

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct QueueEvent<T> {
    pub id: String,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<QueueOwner>,
    pub payload: T,
    pub timestamp: i64,
    #[serde(skip)]
    pub pending_key: Option<String>,
}

#[derive(Debug, Clone)]
pub struct QueueScanPage<T> {
    pub events: Vec<(String, QueueEvent<T>)>,
    pub next_cursor: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueDeletePage {
    pub deleted_event_ids: Vec<String>,
    pub next_cursor: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuePullCursor {
    pub(crate) next_start: Vec<u8>,
    pub(crate) cycle_end: Vec<u8>,
    pub(crate) enqueue_horizon: u64,
}

#[async_trait::async_trait]
pub trait QueueNotifier: Send + Sync {
    fn notify(&self, queue: &str, partition: u32);
    async fn listen(&self, queue: &str, partition: u32) -> Option<mpsc::Receiver<()>>;
    fn notify_cluster(&self, queue: &str);
    async fn listen_cluster(&self, queue: &str) -> Option<mpsc::Receiver<()>>;
}

#[derive(Clone)]
pub enum QueueNotification {
    Polling {
        poll_interval: Duration,
    },
    Notifier {
        notifier: Arc<dyn QueueNotifier>,
        fallback_interval: Duration,
    },
}

impl Default for QueueNotification {
    fn default() -> Self {
        Self::Polling {
            poll_interval: Duration::from_millis(500),
        }
    }
}

impl std::fmt::Debug for QueueNotification {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Polling { poll_interval } => f
                .debug_struct("Polling")
                .field("poll_interval", poll_interval)
                .finish(),
            Self::Notifier {
                fallback_interval, ..
            } => f
                .debug_struct("Notifier")
                .field("fallback_interval", fallback_interval)
                .finish(),
        }
    }
}

impl QueueNotification {
    pub fn interval(&self) -> Duration {
        match self {
            Self::Polling { poll_interval } => *poll_interval,
            Self::Notifier {
                fallback_interval, ..
            } => *fallback_interval,
        }
    }

    pub fn notify(&self, queue: &str, partition: u32) {
        if let Self::Notifier { notifier, .. } = self {
            notifier.notify(queue, partition);
        }
    }

    pub async fn listen(&self, queue: &str, partition: u32) -> Option<mpsc::Receiver<()>> {
        match self {
            Self::Polling { .. } => None,
            Self::Notifier { notifier, .. } => notifier.listen(queue, partition).await,
        }
    }

    pub fn notify_cluster(&self, queue: &str) {
        if let Self::Notifier { notifier, .. } = self {
            notifier.notify_cluster(queue);
        }
    }

    pub async fn listen_cluster(&self, queue: &str) -> Option<mpsc::Receiver<()>> {
        match self {
            Self::Polling { .. } => None,
            Self::Notifier { notifier, .. } => notifier.listen_cluster(queue).await,
        }
    }
}

#[derive(Debug, Clone)]
pub struct QueuePullPage<T> {
    pub events: Vec<(String, QueueEvent<T>)>,
    pub next_cursor: Option<QueuePullCursor>,
    pub next_due_at: Option<i64>,
}

impl<T: Serialize + DeserializeOwned + Clone + Send + Sync + 'static> QueueEvent<T> {
    pub fn new(key: impl Into<String>, payload: T, timestamp: i64) -> Self {
        Self {
            id: queue_event_id(),
            key: key.into(),
            owner: None,
            payload,
            timestamp,
            pending_key: None,
        }
    }

    pub fn key_type(&self) -> &str {
        self.key.split(':').next().unwrap_or(&self.key)
    }

    pub fn with_owner(mut self, owner: QueueOwner) -> Self {
        self.owner = Some(owner);
        self
    }

    pub fn key_value(&self) -> &str {
        self.key.split(':').nth(1).unwrap_or(&self.key)
    }

    pub fn event(&self) -> &T {
        &self.payload
    }

    pub fn created_at_millis(&self) -> i64 {
        self.id
            .split_once('-')
            .and_then(|(micros, _)| micros.parse::<i64>().ok())
            .map(|micros| micros / 1_000)
            .unwrap_or(self.timestamp)
    }

    pub fn rescheduled(&self, timestamp: i64) -> Self {
        Self {
            id: self.id.clone(),
            key: self.key.clone(),
            owner: self.owner.clone(),
            payload: self.payload.clone(),
            timestamp,
            pending_key: None,
        }
    }
}

fn queue_event_id() -> String {
    let micros = chrono::Utc::now().timestamp_micros();
    format!("{micros:020}-{}", uuid::Uuid::new_v4())
}

#[derive(Debug, Clone)]
pub struct QueueConfig {
    name: String,
    pub partition_count: u32,
}

impl QueueConfig {
    pub fn new(partition_count: u32) -> Self {
        Self {
            name: "queue".to_string(),
            partition_count,
        }
    }

    pub fn with_name(mut self, name: impl Into<String>) -> Result<Self, TitoError> {
        let name = name.into();
        if name.is_empty()
            || name.len() > 128
            || !name
                .bytes()
                .all(|value| value.is_ascii_alphanumeric() || matches!(value, b'-' | b'_'))
        {
            return Err(TitoError::InvalidInput(
                "Queue name must contain 1–128 ASCII letters, digits, hyphens or underscores"
                    .into(),
            ));
        }
        self.name = name;
        Ok(self)
    }

    pub fn name(&self) -> &str {
        &self.name
    }
}
