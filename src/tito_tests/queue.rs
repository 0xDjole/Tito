use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::{broadcast, Notify};
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::backend::tikv::TiKVBackend;
use crate::key_encoder::encode_index_integer;
use crate::queue::test_engine::{
    get_raw, keys_with_prefix, native_engine, put_raw, unique_queue_name,
};
use crate::queue::{
    run_cluster_worker, ClusterWorkerConfig, Queue, QueueAck, QueueConfig, QueueEvent,
    QueueHandlerResult, QueueOwner,
};
use crate::types::{TitoEngine, TitoTransaction, PARTITION_DIGITS};
use crate::{queue_partition_for_key, TitoError};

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

fn queue_event(id: &str, key: &str, due_at: i64) -> QueueEvent<Payload> {
    QueueEvent {
        id: id.to_string(),
        key: key.to_string(),
        owner: None,
        payload: payload(id),
        due_at,
        first_due_at: due_at,
        pending_key: None,
    }
}

fn named_queue(engine: &TiKVBackend, partition_count: u32) -> Queue<TiKVBackend> {
    Queue::new(
        engine.clone(),
        QueueConfig::new(partition_count)
            .with_name(unique_queue_name("queue"))
            .unwrap(),
    )
}

fn queue_prefix(queue: &Queue<TiKVBackend>) -> String {
    format!("{}:", queue.config.name())
}

fn pending_key(
    queue: &Queue<TiKVBackend>,
    partition: u32,
    due_at: i64,
    enqueue_version: u64,
    id: &str,
) -> String {
    format!(
        "{}:pending:{partition:0width$}:{}:{enqueue_version:020}:{id}",
        queue.config.name(),
        encode_index_integer(due_at),
        width = PARTITION_DIGITS,
    )
}

async fn only_pending(queue: &Queue<TiKVBackend>) -> (String, QueueEvent<Payload>) {
    let mut pending = queue
        .scan_by_status::<Payload>(None, 10)
        .await
        .unwrap()
        .events;
    assert_eq!(pending.len(), 1);
    pending.remove(0)
}

fn worker_config(node_id: &str) -> ClusterWorkerConfig {
    ClusterWorkerConfig {
        node_id: node_id.to_string(),
        heartbeat_interval: Duration::from_millis(500),
        poll_interval: Duration::from_millis(50),
        handler_timeout: Duration::from_secs(60),
        lease_ttl: Duration::from_secs(10),
        stale_node_ttl: Duration::from_secs(60),
        metrics: None,
    }
}

async fn stop_worker(shutdown: broadcast::Sender<()>, worker: JoinHandle<()>) {
    let _ = shutdown.send(());
    timeout(Duration::from_secs(30), worker)
        .await
        .expect("the worker stops")
        .expect("the worker task ends without a panic");
}

async fn wait_until_gone(engine: &TiKVBackend, storage_key: &str) {
    timeout(Duration::from_secs(30), async {
        while get_raw(engine, storage_key).await.is_some() {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the worker acknowledges the row");
}

#[tokio::test]
async fn queue_rows_store_exactly_their_id_key_owner_payload_and_signed_due_times() {
    let engine = native_engine().await;
    let queue = named_queue(&engine, 1);
    let before = Utc::now().timestamp_millis();
    let fresh = QueueEvent::new("entry:entry-1", payload("fresh"), 123)
        .with_owner(QueueOwner::new("store", "store-1").unwrap());
    let after = Utc::now().timestamp_millis();
    let mut native = queue_event("native", "entry:native", 456);
    native.id = format!("{:020}-event", 1_700_000_000_123_456_i64);
    let mut published = vec![fresh.clone(), native.clone()];
    for (index, due_at) in [
        i64::MIN,
        -9_007_199_254_740_991,
        -1,
        0,
        1_700_000_000_123,
        i64::MAX,
    ]
    .into_iter()
    .enumerate()
    {
        published.push(queue_event(
            &format!("opaque-{index}"),
            "entry:clock",
            due_at,
        ));
    }
    for published_event in &published {
        queue.publish(published_event.clone()).await.unwrap();
    }

    let stored = queue
        .scan_by_status::<Payload>(None, 100)
        .await
        .unwrap()
        .events;
    assert_eq!(stored.len(), published.len());
    for published_event in &published {
        let (storage_key, read) = stored
            .iter()
            .find(|(_, read)| read.id == published_event.id)
            .unwrap();
        assert_eq!(read, published_event);
        let raw: Value =
            serde_json::from_slice(&get_raw(&engine, storage_key).await.unwrap()).unwrap();
        let mut fields = raw.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
        fields.sort();
        let mut expected = vec!["due_at", "first_due_at", "id", "key", "payload"];
        if published_event.owner.is_some() {
            expected.push("owner");
            assert_eq!(raw["owner"], json!({"type": "store", "id": "store-1"}));
        }
        expected.sort();
        assert_eq!(fields, expected);
        assert_eq!(raw["due_at"], json!(published_event.due_at));
        assert_eq!(raw["first_due_at"], json!(published_event.first_due_at));
        if published_event.id.starts_with("opaque-") {
            assert_eq!(read.created_at_millis(), published_event.first_due_at);
        }
    }

    let read_fresh = &stored
        .iter()
        .find(|(_, read)| read.id == fresh.id)
        .unwrap()
        .1;
    assert!((before..=after).contains(&read_fresh.created_at_millis()));
    let read_native = &stored
        .iter()
        .find(|(_, read)| read.id == native.id)
        .unwrap()
        .1;
    assert_eq!(read_native.created_at_millis(), 1_700_000_000_123);
}

#[tokio::test]
async fn queue_signed_millisecond_due_times_are_reachable_ordered_paged_and_never_rounded() {
    let engine = native_engine().await;
    let queue = named_queue(&engine, 1);
    let now = Utc::now().timestamp_millis();
    let past = now.div_euclid(1_000) * 1_000 - 60_000;
    let future = now.div_euclid(1_000) * 1_000 + 60_123;
    let due_times = [
        i64::MIN,
        i64::MIN + 1,
        -9_007_199_254_740_991,
        -1_000,
        -999,
        -123,
        -100,
        -10,
        -1,
        0,
        1,
        9,
        10,
        99,
        100,
        123,
        past + 122,
        past + 123,
        future,
        i64::MAX - 1,
        i64::MAX,
    ];
    engine
        .transaction(|tx| {
            let queue = &queue;
            async move {
                for due_at in due_times.into_iter().rev() {
                    queue
                        .publish_in_tx(
                            queue_event(&format!("at-{due_at}"), "entry:clock", due_at),
                            &tx,
                        )
                        .await?;
                }
                Ok::<_, TitoError>(())
            }
        })
        .await
        .unwrap();

    let mut cursor = None;
    let mut due = Vec::new();
    loop {
        let page = queue.pull::<Payload>(0, cursor, 3).await.unwrap();
        assert!(page.events.len() <= 3);
        due.extend(page.events.into_iter().map(|(_, event)| event.due_at));
        assert!(due.len() <= due_times.len());
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(due, due_times[..due_times.len() - 3]);

    let mut cursor = None;
    let mut stored = Vec::new();
    loop {
        let page = queue.scan_by_status::<Payload>(cursor, 4).await.unwrap();
        assert!(page.events.len() <= 4);
        stored.extend(page.events);
        assert!(stored.len() <= due_times.len());
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(stored.len(), due_times.len());
    for ((key, event), due_at) in stored.iter().zip(due_times) {
        assert_eq!(event.due_at, due_at);
        assert_eq!(event.first_due_at, due_at);
        assert_eq!(
            key.split(':').nth(3).unwrap(),
            encode_index_integer(due_at)
        );
    }
}

#[tokio::test]
async fn queue_rows_tolerate_unknown_fields_and_fail_closed_on_missing_or_wrong_typed_fields() {
    let engine = native_engine().await;
    let canonical = serde_json::to_value(
        queue_event("tolerant", "entry:tolerant", 123)
            .with_owner(QueueOwner::new("store", "store-1").unwrap()),
    )
    .unwrap();

    for mut variant in [
        canonical.clone(),
        {
            let mut v = canonical.clone();
            v["status"] = json!({"type": "pending"});
            v["extraField"] = json!("ignored-on-rolling-upgrade");
            v
        },
        {
            let mut v = canonical.clone();
            v["owner"] = json!({"type": "store", "id": "store-1", "extraOwnerField": 42});
            v
        },
    ] {
        let queue = named_queue(&engine, 1);
        let key = pending_key(&queue, 0, 123, 0, "tolerant");
        let bytes = serde_json::to_vec(&variant).unwrap();
        put_raw(&engine, &key, bytes).await;

        let decoded = serde_json::from_value::<QueueEvent<Payload>>(variant.take()).unwrap();
        assert_eq!(decoded.id, "tolerant");
        assert_eq!(decoded.key, "entry:tolerant");
        assert_eq!(decoded.due_at, 123);
        assert_eq!(decoded.first_due_at, 123);
        assert_eq!(
            decoded.owner,
            Some(QueueOwner::new("store", "store-1").unwrap())
        );

        let scanned = queue.scan_by_status::<Payload>(None, 10).await.unwrap();
        assert_eq!(scanned.events.len(), 1);
        assert_eq!(scanned.events[0].1, decoded);

        let pulled = queue.pull::<Payload>(0, None, 10).await.unwrap();
        assert_eq!(pulled.events.len(), 1);
        queue.ack(&key).await.unwrap();
        assert!(keys_with_prefix(&engine, &queue_prefix(&queue))
            .await
            .is_empty());
    }

    let mut invalid_variants = Vec::new();
    for missing_field in ["id", "key", "payload", "due_at", "first_due_at"] {
        let mut variant = canonical.clone();
        variant.as_object_mut().unwrap().remove(missing_field);
        invalid_variants.push(variant);
    }
    for (field, value) in [
        ("id", json!(123)),
        ("key", json!(false)),
        ("due_at", json!("123")),
        ("first_due_at", json!("123")),
        ("owner", json!({"kind": "store", "id": "store-1"})),
        ("owner", json!("store-1")),
    ] {
        let mut variant = canonical.clone();
        variant[field] = value;
        invalid_variants.push(variant);
    }

    for variant in invalid_variants {
        let queue = named_queue(&engine, 1);
        let key = pending_key(&queue, 0, 123, 0, "tolerant");
        let bytes = serde_json::to_vec(&variant).unwrap();
        put_raw(&engine, &key, bytes.clone()).await;

        assert!(serde_json::from_value::<QueueEvent<Payload>>(variant).is_err());
        assert!(matches!(
            queue.scan_by_status::<Payload>(None, 10).await,
            Err(TitoError::DeserializationFailed(_))
        ));
        assert!(queue
            .pull::<Payload>(0, None, 10)
            .await
            .unwrap()
            .events
            .is_empty());
        assert!(matches!(
            queue.ack(&key).await,
            Err(TitoError::DeserializationFailed(_))
        ));
        assert_eq!(get_raw(&engine, &key).await, Some(bytes));
        assert_eq!(
            keys_with_prefix(&engine, &queue_prefix(&queue)).await,
            vec![key]
        );
    }
}

#[tokio::test]
async fn queue_pending_key_orders_by_event_due_at_and_enqueue_generation() {
    let engine = native_engine().await;
    let queue = named_queue(&engine, 1);
    for (id, due_at) in [("event-1", 123), ("event-2", 123), ("event-0", 122)] {
        queue
            .publish(queue_event(id, &format!("entry:{id}"), due_at))
            .await
            .unwrap();
    }

    let pending = queue
        .scan_by_status::<Payload>(None, 10)
        .await
        .unwrap()
        .events;
    assert_eq!(
        pending
            .iter()
            .map(|(_, event)| event.id.as_str())
            .collect::<Vec<_>>(),
        ["event-0", "event-1", "event-2"]
    );
    let mut versions = Vec::new();
    for (storage_key, event) in &pending {
        let fields = storage_key.splitn(6, ':').collect::<Vec<_>>();
        assert_eq!(fields.len(), 6);
        assert_eq!(
            &fields[..4],
            [
                queue.config.name(),
                "pending",
                "0000",
                encode_index_integer(event.due_at).as_str(),
            ]
        );
        assert_eq!(fields[4].len(), 20);
        assert!(fields[4].bytes().all(|byte| byte.is_ascii_digit()));
        assert_eq!(fields[5], event.id);
        versions.push(fields[4].parse::<u64>().unwrap());
    }
    assert!(versions[1] > 0);
    assert!(versions[1] < versions[2]);
    assert!(versions[2] < versions[0]);
}

#[tokio::test]
async fn queue_ack_of_a_missing_row_writes_nothing_and_of_a_malformed_row_keeps_its_bytes() {
    let engine = native_engine().await;
    let queue = named_queue(&engine, 1);

    queue
        .ack(&pending_key(&queue, 0, 1, 0, "missing"))
        .await
        .unwrap();
    assert!(keys_with_prefix(&engine, &queue_prefix(&queue))
        .await
        .is_empty());

    let malformed = pending_key(&queue, 0, 1, 0, "malformed");
    put_raw(&engine, &malformed, b"not-json".to_vec()).await;
    assert!(matches!(
        queue.ack(&malformed).await,
        Err(TitoError::DeserializationFailed(_))
    ));
    assert_eq!(
        get_raw(&engine, &malformed).await,
        Some(b"not-json".to_vec())
    );
}

#[tokio::test]
async fn queue_pull_leaves_malformed_rows_in_place_and_passes_a_full_page_of_them() {
    let engine = native_engine().await;
    let queue = named_queue(&engine, 1);
    let malformed = (0..50)
        .map(|index| pending_key(&queue, 0, i64::MIN, 0, &format!("bad-{index:02}")))
        .collect::<Vec<_>>();
    engine
        .transaction(|tx| {
            let malformed = &malformed;
            async move {
                for key in malformed {
                    tx.put(key.as_bytes(), b"not-json".to_vec()).await?;
                }
                Ok::<_, TitoError>(())
            }
        })
        .await
        .unwrap();
    queue
        .publish(queue_event(
            "zz-valid",
            "entry:zz-valid",
            Utc::now().timestamp_millis() - 10_000,
        ))
        .await
        .unwrap();

    let first = queue.pull::<Payload>(0, None, 50).await.unwrap();
    assert!(first.events.is_empty());
    assert!(first.next_cursor.is_some());
    let second = queue
        .pull::<Payload>(0, first.next_cursor, 50)
        .await
        .unwrap();
    assert_eq!(second.events.len(), 1);
    assert_eq!(second.events[0].1.id, "zz-valid");
    assert!(second.next_cursor.is_none());

    assert_eq!(
        keys_with_prefix(&engine, &pending_key(&queue, 0, i64::MIN, 0, "bad-")).await,
        malformed
    );
    assert_eq!(
        get_raw(&engine, &malformed[0]).await,
        Some(b"not-json".to_vec())
    );
}

#[tokio::test]
async fn queue_ack_in_tx_and_publish_in_tx_replace_signed_rows_and_owner_indexes_atomically() {
    let engine = native_engine().await;
    let owner = QueueOwner::new("store", "signed-owner").unwrap();
    for (current_at, next_at) in [(i64::MIN, -1), (0, i64::MIN), (1, i64::MAX), (i64::MAX, 0)] {
        let queue = named_queue(&engine, 1);
        let original =
            queue_event("signed-event", "entry:signed", current_at).with_owner(owner.clone());
        queue.publish(original.clone()).await.unwrap();
        let (storage_key, mut delivered) = only_pending(&queue).await;
        delivered.pending_key = Some(storage_key.clone());
        let mut next = delivered.clone();
        next.due_at = next_at;
        next.pending_key = None;
        next.payload = payload("continued");

        engine
            .transaction(|tx| {
                let queue = queue.clone();
                let delivered = delivered.clone();
                let next = next.clone();
                async move {
                    assert!(queue.ack_in_tx(&delivered, &tx).await?);
                    queue.publish_in_tx(next, &tx).await
                }
            })
            .await
            .unwrap();

        let pending = queue
            .scan_by_status::<Payload>(None, 10)
            .await
            .unwrap()
            .events;
        assert_eq!(pending.len(), 1);
        let (next_key, stored) = &pending[0];
        assert_eq!(stored, &next);
        assert_eq!(
            next_key.split(':').nth(3).unwrap(),
            encode_index_integer(next_at)
        );
        let mut keys = vec![
            next_key.clone(),
            queue.owner_index_key(&owner, next_key.as_bytes()).unwrap(),
        ];
        keys.sort();
        assert_eq!(keys_with_prefix(&engine, &queue_prefix(&queue)).await, keys);

        let due = queue.pull::<Payload>(0, None, 10).await.unwrap().events;
        if next_at == i64::MAX {
            assert!(due.is_empty());
        } else {
            assert_eq!(due, pending);
        }
        queue.ack(next_key).await.unwrap();
        assert!(keys_with_prefix(&engine, &queue_prefix(&queue))
            .await
            .is_empty());
    }
}

#[tokio::test]
async fn queue_negative_due_bucket_preserves_the_frozen_enqueue_horizon() {
    let engine = native_engine().await;
    let queue = named_queue(&engine, 1);
    queue
        .publish(queue_event("early", "entry:early", -10))
        .await
        .unwrap();
    queue
        .publish(queue_event("later", "entry:later", -9))
        .await
        .unwrap();
    let first = queue.pull::<Payload>(0, None, 1).await.unwrap();
    assert_eq!(first.events.len(), 1);
    assert_eq!(first.events[0].1.id, "early");
    let mut delivered = first.events[0].1.clone();
    delivered.pending_key = Some(first.events[0].0.clone());
    let mut successor = delivered.clone();
    successor.pending_key = None;
    successor.due_at = -10;

    engine
        .transaction(|tx| {
            let queue = queue.clone();
            let delivered = delivered.clone();
            let successor = successor.clone();
            async move {
                assert!(queue.ack_in_tx(&delivered, &tx).await?);
                queue.publish_in_tx(successor, &tx).await
            }
        })
        .await
        .unwrap();

    let mut cursor = first.next_cursor;
    assert!(cursor.is_some());
    let mut remaining = Vec::new();
    for _ in 0..4 {
        let page = queue.pull::<Payload>(0, cursor, 1).await.unwrap();
        remaining.extend(page.events.into_iter().map(|(_, event)| event.id));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert!(cursor.is_none());
    assert_eq!(remaining, ["later"]);
    let wrapped = queue.pull::<Payload>(0, None, 1).await.unwrap();
    assert_eq!(wrapped.events[0].1, successor);
}

#[tokio::test]
async fn resumable_worker_shutdown_interrupts_the_handler_and_preserves_its_delivery() {
    let engine = native_engine().await;
    let queue = Arc::new(named_queue(&engine, 1));
    queue
        .publish(queue_event(
            "resumable",
            "entry:resume",
            Utc::now().timestamp_millis() - 1000,
        ))
        .await
        .unwrap();
    let before = only_pending(&queue).await;
    let called = Arc::new(Notify::new());
    let started = called.clone();
    let (shutdown, receiver) = broadcast::channel(1);
    let worker = crate::run_resumable_cluster_worker(
        queue.clone(),
        worker_config("resumable"),
        move |_: QueueEvent<Payload>| -> PayloadRun {
            started.notify_one();
            Box::pin(std::future::pending())
        },
        receiver,
    )
    .await;
    timeout(Duration::from_secs(30), called.notified())
        .await
        .unwrap();
    timeout(Duration::from_secs(5), stop_worker(shutdown, worker))
        .await
        .unwrap();
    assert_eq!(only_pending(&queue).await, before);
}

#[tokio::test]
async fn queue_worker_handler_error_leaves_the_exact_row_and_its_owner_index() {
    let engine = native_engine().await;
    let queue = Arc::new(named_queue(&engine, 1));
    let owner = QueueOwner::new("store", "worker-error").unwrap();
    queue
        .publish(
            queue_event(
                "worker-error",
                "entry:worker-error",
                Utc::now().timestamp_millis() - 10_000,
            )
            .with_owner(owner.clone()),
        )
        .await
        .unwrap();
    let (storage_key, stored) = only_pending(&queue).await;
    let bytes = get_raw(&engine, &storage_key).await.unwrap();
    let delivered = Arc::new(Mutex::new(Vec::new()));
    let called = Arc::new(Notify::new());
    let handler = {
        let delivered = delivered.clone();
        let called = called.clone();
        move |event: QueueEvent<Payload>| -> PayloadRun {
            delivered.lock().unwrap().push(event);
            called.notify_one();
            Box::pin(async { Err(TitoError::Internal("the test handler fails".to_string())) })
        }
    };
    let (shutdown, shutdown_rx) = broadcast::channel(1);
    let worker = run_cluster_worker(
        queue.clone(),
        worker_config("error-node"),
        handler,
        shutdown_rx,
    )
    .await;

    timeout(Duration::from_secs(30), called.notified())
        .await
        .expect("the worker delivers the row");
    stop_worker(shutdown, worker).await;

    let mut expected = stored;
    expected.pending_key = Some(storage_key.clone());
    assert_eq!(delivered.lock().unwrap()[0], expected);
    assert_eq!(get_raw(&engine, &storage_key).await, Some(bytes));
    let mut keys = vec![
        storage_key.clone(),
        queue
            .owner_index_key(&owner, storage_key.as_bytes())
            .unwrap(),
    ];
    keys.sort();
    assert_eq!(keys_with_prefix(&engine, &queue_prefix(&queue)).await, keys);
}

#[tokio::test]
async fn queue_worker_does_not_let_a_failing_first_page_starve_later_rows() {
    let engine = native_engine().await;
    let queue = Arc::new(named_queue(&engine, 1));
    let due = Utc::now().timestamp_millis() - 10_000;
    engine
        .transaction(|tx| {
            let queue = &queue;
            async move {
                for index in 0..50 {
                    let id = format!("blocked-{index:02}");
                    queue
                        .publish_in_tx(queue_event(&id, &format!("entry:{id}"), due), &tx)
                        .await?;
                }
                Ok::<_, TitoError>(())
            }
        })
        .await
        .unwrap();
    queue
        .publish(queue_event("zz-target", "entry:zz-target", due))
        .await
        .unwrap();
    let target_key = queue
        .scan_by_status::<Payload>(None, 100)
        .await
        .unwrap()
        .events
        .into_iter()
        .find(|(_, event)| event.id == "zz-target")
        .unwrap()
        .0;
    let handler = |event: QueueEvent<Payload>| -> PayloadRun {
        Box::pin(async move {
            if event.id == "zz-target" {
                Ok(QueueAck::Ack)
            } else {
                Err(TitoError::Internal(
                    "the test handler fails every row before the target".to_string(),
                ))
            }
        })
    };
    let (shutdown, shutdown_rx) = broadcast::channel(1);
    let worker = run_cluster_worker(
        queue.clone(),
        worker_config("starvation-node"),
        handler,
        shutdown_rx,
    )
    .await;

    wait_until_gone(&engine, &target_key).await;
    stop_worker(shutdown, worker).await;
    assert_eq!(
        keys_with_prefix(&engine, &queue.pending_prefix())
            .await
            .len(),
        50
    );
}

#[tokio::test]
async fn queue_worker_contains_a_synchronous_handler_panic_and_redelivers() {
    let engine = native_engine().await;
    let queue = Arc::new(named_queue(&engine, 1));
    queue
        .publish(queue_event(
            "worker-sync-panic",
            "entry:worker-sync-panic",
            Utc::now().timestamp_millis() - 10_000,
        ))
        .await
        .unwrap();
    let (storage_key, _) = only_pending(&queue).await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let handler = {
        let attempts = attempts.clone();
        move |_event: QueueEvent<Payload>| -> PayloadRun {
            if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                panic!("the test handler panics before it returns its future");
            }
            Box::pin(async { Ok(QueueAck::Ack) })
        }
    };
    let (shutdown, shutdown_rx) = broadcast::channel(1);
    let worker = run_cluster_worker(
        queue.clone(),
        worker_config("sync-panic-node"),
        handler,
        shutdown_rx,
    )
    .await;

    wait_until_gone(&engine, &storage_key).await;
    stop_worker(shutdown, worker).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn queue_worker_times_out_a_handler_and_redelivers_its_row() {
    let engine = native_engine().await;
    let queue = Arc::new(named_queue(&engine, 1));
    queue
        .publish(queue_event(
            "worker-timeout",
            "entry:worker-timeout",
            Utc::now().timestamp_millis() - 10_000,
        ))
        .await
        .unwrap();
    let (storage_key, _) = only_pending(&queue).await;
    let attempts = Arc::new(AtomicUsize::new(0));
    let handler = {
        let attempts = attempts.clone();
        move |_event: QueueEvent<Payload>| -> PayloadRun {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if attempt == 0 {
                    std::future::pending::<()>().await;
                }
                Ok(QueueAck::Ack)
            })
        }
    };
    let mut config = worker_config("timeout-node");
    config.handler_timeout = Duration::from_millis(20);
    let (shutdown, shutdown_rx) = broadcast::channel(1);
    let worker = run_cluster_worker(queue.clone(), config, handler, shutdown_rx).await;

    wait_until_gone(&engine, &storage_key).await;
    stop_worker(shutdown, worker).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn published_and_republished_rows_sit_in_the_partition_of_their_key_hash() {
    let engine = native_engine().await;
    let queue = named_queue(&engine, 10);
    let partition_prefix = |partition: u32| {
        format!(
            "{}:pending:{partition:0width$}:",
            queue.config.name(),
            width = PARTITION_DIGITS,
        )
    };
    let keys = [
        "store:4f6c1a52-7e0b-4f43-9d0c-2b4c1a9e8f10",
        "entry:due",
        "order:ž",
        "a",
        "foobar",
    ];
    for key in keys {
        queue
            .publish(QueueEvent::new(key, payload(key), 0))
            .await
            .unwrap();
    }

    let pending = queue
        .scan_by_status::<Payload>(None, 100)
        .await
        .unwrap()
        .events;
    assert_eq!(pending.len(), keys.len());
    for (storage_key, event) in &pending {
        assert!(storage_key.starts_with(&partition_prefix(queue_partition_for_key(&event.key, 10))));
    }
    for (key, partition) in [
        ("store:4f6c1a52-7e0b-4f43-9d0c-2b4c1a9e8f10", 3),
        ("entry:due", 9),
        ("order:ž", 8),
    ] {
        assert!(pending.iter().any(|(storage_key, event)| {
            event.key == key && storage_key.starts_with(&partition_prefix(partition))
        }));
    }

    let (storage_key, mut moved) = pending
        .iter()
        .find(|(_, event)| event.key == "order:ž")
        .cloned()
        .unwrap();
    moved.pending_key = Some(storage_key);
    queue
        .engine
        .transaction(|tx| {
            let queue = queue.clone();
            let moved = moved.clone();
            async move {
                assert!(queue.ack_in_tx(&moved, &tx).await?);
                let mut next = moved.clone();
                next.pending_key = None;
                next.due_at = 1;
                queue.publish_in_tx(next, &tx).await
            }
        })
        .await
        .unwrap();
    let pending = queue
        .scan_by_status::<Payload>(None, 100)
        .await
        .unwrap()
        .events;
    assert!(pending.iter().any(|(storage_key, event)| {
        event.key == "order:ž"
            && event.due_at == 1
            && event.first_due_at == 0
            && storage_key.starts_with(&partition_prefix(8))
    }));
}
