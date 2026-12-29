use std::collections::BTreeSet;

use super::test_engine::{get_raw, keys_with_prefix, native_engine, put_raw, unique_queue_name};
use super::*;
use crate::backend::tikv::TiKVBackend;

fn named(engine: &TiKVBackend, name: &str) -> Queue<TiKVBackend> {
    Queue::new(engine.clone(), QueueConfig::new(2).with_name(name).unwrap())
}

#[tokio::test]
async fn queue_names_are_explicit_and_unambiguous() {
    assert_eq!(QueueConfig::new(2).name(), "queue");
    for name in ["", "a:b", " a", "a/", "é", &"a".repeat(129)] {
        assert!(QueueConfig::new(2).with_name(name).is_err());
    }
    for name in ["queue", "test-123_A", &"a".repeat(128)] {
        assert_eq!(QueueConfig::new(2).with_name(name).unwrap().name(), name);
    }

    let engine = native_engine().await;
    let base = unique_queue_name("named");
    let short = named(&engine, &base);
    let long = named(&engine, &format!("{base}-x"));
    long.publish(QueueEvent::new("work:same", Value::Null, 0))
        .await
        .unwrap();
    assert!(short
        .scan_by_status::<Value>(None, 10)
        .await
        .unwrap()
        .events
        .is_empty());
    short.clear().await.unwrap();
    assert_eq!(
        long.scan_by_status::<Value>(None, 10)
            .await
            .unwrap()
            .events
            .len(),
        1
    );
}

#[tokio::test]
async fn named_queue_transitions_and_clear_are_isolated() {
    let engine = native_engine().await;
    let a = named(&engine, &unique_queue_name("a"));
    let b = named(&engine, &unique_queue_name("b"));
    let owner = QueueOwner::new("store", "same-store").unwrap();
    let original =
        QueueEvent::new("work:same", serde_json::json!({"page": 1}), 0).with_owner(owner.clone());
    a.publish(original.clone()).await.unwrap();
    b.publish(original.clone()).await.unwrap();
    let partition = a.partition_for_key(&original.key);
    let (a_key, mut a_event) = a.pull::<Value>(partition, None, 10).await.unwrap().events[0].clone();
    let b_key = b.pull::<Value>(partition, None, 10).await.unwrap().events[0]
        .0
        .clone();
    assert_ne!(a_key, b_key);
    assert!(a.ack(&b_key).await.is_err());
    a_event.pending_key = Some(b_key.clone());
    assert!(engine
        .transaction(|tx| {
            let a = a.clone();
            let a_event = a_event.clone();
            async move { a.ack_in_tx(&a_event, &tx).await }
        })
        .await
        .is_err());
    a_event.pending_key = Some(a_key.clone());
    let mut advanced = original.clone();
    advanced.due_at = 20;
    advanced.payload = serde_json::json!({"page": 2});
    engine
        .transaction(|tx| {
            let a = a.clone();
            let a_event = a_event.clone();
            let advanced = advanced.clone();
            async move {
                assert!(a.ack_in_tx(&a_event, &tx).await?);
                a.publish_in_tx(advanced, &tx).await
            }
        })
        .await
        .unwrap();
    let pending = a.scan_by_owner::<Value>(&owner, None, 10).await.unwrap();
    assert_eq!(pending.events[0].1, advanced);
    a.ack(&pending.events[0].0).await.unwrap();
    assert!(keys_with_prefix(&engine, &format!("{}:", a.config.name()))
        .await
        .is_empty());
    assert_eq!(
        b.scan_by_owner::<Value>(&owner, None, 10)
            .await
            .unwrap()
            .events[0]
            .0,
        b_key
    );
    a.publish(original.clone()).await.unwrap();
    a.clear().await.unwrap();
    assert!(keys_with_prefix(&engine, &format!("{}:", a.config.name()))
        .await
        .is_empty());
    assert_eq!(
        b.scan_by_owner::<Value>(&owner, None, 10)
            .await
            .unwrap()
            .events[0]
            .1,
        original
    );
}

#[tokio::test]
async fn named_queue_rejects_cross_queue_and_partition_cursors() {
    let engine = native_engine().await;
    let a = named(&engine, &unique_queue_name("a"));
    let b = named(&engine, &unique_queue_name("b"));
    let owner = QueueOwner::new("store", "same-store").unwrap();
    for i in 0..2 {
        a.publish(QueueEvent::new("work:same", Value::from(i), 0).with_owner(owner.clone()))
            .await
            .unwrap();
    }
    let partition = a.partition_for_key("work:same");
    let pull = a.pull::<Value>(partition, None, 1).await.unwrap();
    let cursor = pull.next_cursor.expect("first of two events has a cursor");
    assert!(b
        .pull::<Value>(partition, Some(cursor.clone()), 10)
        .await
        .is_err());
    assert!(a
        .pull::<Value>(1 - partition, Some(cursor.clone()), 10)
        .await
        .is_err());
    assert_eq!(
        a.pull::<Value>(partition, Some(cursor), 10)
            .await
            .unwrap()
            .events
            .len(),
        1
    );
    let scan = a.scan_by_status::<Value>(None, 1).await.unwrap();
    assert!(b
        .scan_by_status::<Value>(scan.next_cursor.clone(), 10)
        .await
        .is_err());
    let owned = a.scan_by_owner::<Value>(&owner, None, 1).await.unwrap();
    assert!(b
        .scan_by_owner::<Value>(&owner, owned.next_cursor, 10)
        .await
        .is_err());
    assert_eq!(
        a.scan_by_status::<Value>(None, 10)
            .await
            .unwrap()
            .events
            .len(),
        2
    );
}

#[tokio::test]
async fn named_owner_reads_cannot_follow_an_index_into_another_queue() {
    let engine = native_engine().await;
    let a = named(&engine, &unique_queue_name("a"));
    let b = named(&engine, &unique_queue_name("b"));
    let owner = QueueOwner::new("store", "same-store").unwrap();
    b.publish(QueueEvent::new("work:same", Value::Null, 0).with_owner(owner.clone()))
        .await
        .unwrap();
    let b_key = b.scan_by_status::<Value>(None, 10).await.unwrap().events[0]
        .0
        .clone();
    let corrupt_index = a.owner_index_key(&owner, b_key.as_bytes()).unwrap();
    put_raw(&engine, &corrupt_index, Vec::new()).await;
    assert!(a.scan_by_owner::<Value>(&owner, None, 10).await.is_err());
    assert!(get_raw(&engine, &b_key).await.is_some());
    assert!(get_raw(&engine, &corrupt_index).await.is_some());
}

#[tokio::test]
async fn named_queue_reads_see_only_their_own_rows() {
    let engine = native_engine().await;
    let a = named(&engine, &unique_queue_name("a"));
    let b = named(&engine, &unique_queue_name("b"));
    for i in 0..3 {
        a.publish(QueueEvent::new("work:same", Value::from(i), 0))
            .await
            .unwrap();
    }
    let before = a.scan_by_status::<Value>(None, 100).await.unwrap();
    for i in 0..50 {
        b.publish(QueueEvent::new("work:same", Value::from(i), 0))
            .await
            .unwrap();
    }
    let after = a.scan_by_status::<Value>(None, 100).await.unwrap();
    assert_eq!(before.events.len(), 3);
    assert_eq!(after.events, before.events);
}

#[tokio::test]
async fn named_queue_cluster_steps_are_independent() {
    let engine = native_engine().await;
    let a = named(&engine, &unique_queue_name("a"));
    let b = named(&engine, &unique_queue_name("b"));
    let first = ClusterWorkerConfig::new("first-node");
    let second = ClusterWorkerConfig::new("second-node");
    let none = BTreeSet::new();
    a.heartbeat_cluster_worker(&first).await.unwrap();
    b.heartbeat_cluster_worker(&second).await.unwrap();
    assert_eq!(
        a.step_cluster_worker(&first, &none).await.unwrap().held,
        vec![0, 1]
    );
    assert_eq!(
        b.step_cluster_worker(&second, &none).await.unwrap().held,
        vec![0, 1]
    );
    assert!(a
        .step_cluster_worker(&second, &none)
        .await
        .unwrap()
        .held
        .is_empty());
    assert!(b
        .step_cluster_worker(&first, &none)
        .await
        .unwrap()
        .held
        .is_empty());
}

#[tokio::test]
async fn guarded_pending_load_rebinds_only_the_exact_invocation_and_fences_replacement() {
    let engine = native_engine().await;
    let queue = named(&engine, &unique_queue_name("build"));
    let other = named(&engine, &unique_queue_name("other"));
    let owner = QueueOwner::new("space", "one").unwrap();
    let event = QueueEvent::new("slot:1", Value::from("stored"), 10).with_owner(owner.clone());
    queue.publish(event.clone()).await.unwrap();
    let (key, scanned) = queue
        .scan_by_owner::<Value>(&owner, None, 1)
        .await
        .unwrap()
        .events
        .pop()
        .unwrap();
    assert!(scanned.pending_key.is_none());
    let stored = get_raw(&engine, &key).await.unwrap();
    let corrupt = engine.begin_transaction().await.unwrap();
    let mut moved = event.clone();
    moved.due_at = 99;
    corrupt
        .put(&key, serde_json::to_vec(&moved).unwrap())
        .await
        .unwrap();
    assert!(matches!(
        queue
            .load_pending_in_tx::<Value>(&key, &event.id, &corrupt)
            .await,
        Err(TitoError::DeserializationFailed(_))
    ));
    corrupt.rollback().await.unwrap();
    let claim = engine.begin_transaction().await.unwrap();
    assert!(other
        .load_pending_in_tx::<Value>(&key, &event.id, &claim)
        .await
        .is_err());
    assert!(queue
        .load_pending_in_tx::<Value>(&key, "other", &claim)
        .await
        .is_err());
    let current = queue
        .load_pending_in_tx::<Value>(&key, &event.id, &claim)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(current.pending_key.as_ref(), Some(&key));
    assert_eq!(current.owner.as_ref(), Some(&owner));
    assert_eq!(current.payload, event.payload);
    claim.commit().await.unwrap();
    assert_eq!(get_raw(&engine, &key).await.unwrap(), stored);

    let stale = engine.begin_transaction().await.unwrap();
    queue
        .load_pending_in_tx::<Value>(&key, &event.id, &stale)
        .await
        .unwrap()
        .unwrap();
    let mut delivered = current.clone();
    delivered.pending_key = Some(key.clone());
    let mut next = event.clone();
    next.due_at = 30;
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
    assert!(matches!(
        stale.clone().commit().await,
        Err(TitoError::Retryable(_))
    ));
    stale.rollback().await.unwrap();
    let (replacement, _) = queue
        .scan_by_owner::<Value>(&owner, None, 1)
        .await
        .unwrap()
        .events
        .pop()
        .unwrap();
    let tx = engine.begin_transaction().await.unwrap();
    assert!(queue
        .load_pending_in_tx::<Value>(&key, &event.id, &tx)
        .await
        .unwrap()
        .is_none());
    let live = queue
        .load_pending_in_tx::<Value>(&replacement, &event.id, &tx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(live.due_at, 30);
    assert_eq!(live.first_due_at, 10);
    assert!(queue.ack_in_tx(&live, &tx).await.unwrap());
    tx.commit().await.unwrap();
    assert!(queue
        .scan_by_owner::<Value>(&owner, None, 1)
        .await
        .unwrap()
        .events
        .is_empty());
    assert!(get_raw(&engine, &replacement).await.is_none());
}

#[tokio::test]
async fn pending_partition_of_parses_only_matching_queue_pending_keys() {
    let engine = native_engine().await;
    let base = unique_queue_name("part");
    let queue = Queue::new(engine.clone(), QueueConfig::new(8).with_name(&base).unwrap());
    let sibling = named(&engine, &format!("{base}-x"));
    let owner = QueueOwner::new("space", "one").unwrap();

    let event = QueueEvent::new("work:item", Value::from(1), 100).with_owner(owner.clone());
    let expected_partition = queue.partition_for_key(&event.key);
    queue.publish(event.clone()).await.unwrap();

    let (real_key, _) = queue
        .scan_by_status::<Value>(None, 10)
        .await
        .unwrap()
        .events
        .pop()
        .unwrap();

    assert_eq!(queue.pending_partition_of(&real_key), Some(expected_partition));
    assert_eq!(sibling.pending_partition_of(&real_key), None);
    assert_eq!(
        queue.pending_partition_of(&queue.pending_key(0, -1, 0, "evt-0")),
        Some(0)
    );
    assert_eq!(
        queue.pending_partition_of(&queue.pending_key(42, 0, 7, "evt-42")),
        Some(42)
    );
    assert_eq!(
        queue.pending_partition_of(&queue.pending_key(9_999, i64::MAX, 1, "evt-max")),
        Some(9_999)
    );
    assert_eq!(
        queue.pending_partition_of(&sibling.pending_key(1, 0, 0, "evt-other")),
        None
    );
    assert_eq!(
        queue.pending_partition_of(
            &queue
                .owner_index_key(&owner, real_key.as_bytes())
                .unwrap()
        ),
        None
    );
    for invalid in [
        String::new(),
        format!("{}:pending:0001", queue.config.name()),
        format!("{}:pending:001:rest", queue.config.name()),
        format!("{}:pending:00001:rest", queue.config.name()),
        format!("{}:pending:00a1:rest", queue.config.name()),
        format!("{}:other:0001:rest", queue.config.name()),
    ] {
        assert_eq!(queue.pending_partition_of(&invalid), None, "{invalid}");
    }
}

#[tokio::test]
async fn first_pending_at_or_above_scans_from_addressable_partition_boundary() {
    let engine = native_engine().await;
    let queue = Queue::new(
        engine.clone(),
        QueueConfig::new(8)
            .with_name(unique_queue_name("above"))
            .unwrap(),
    );
    let other = Queue::new(
        engine.clone(),
        QueueConfig::new(8)
            .with_name(unique_queue_name("above-other"))
            .unwrap(),
    );

    let key_for_partition = |target: u32| -> String {
        (0_u32..)
            .map(|i| format!("key:{i}"))
            .find(|candidate| queue.partition_for_key(candidate) == target)
            .unwrap()
    };

    assert!(queue.first_pending_at_or_above(0).await.unwrap().is_none());
    assert!(queue.first_pending_at_or_above(10_000).await.unwrap().is_none());

    let p1_key = key_for_partition(1);
    let p3_key = key_for_partition(3);
    let p6_key = key_for_partition(6);

    other
        .publish(QueueEvent::new(&p6_key, Value::from("other"), 0))
        .await
        .unwrap();
    assert!(queue.first_pending_at_or_above(0).await.unwrap().is_none());

    let p1_event = QueueEvent::new(&p1_key, Value::from("p1"), -100);
    queue.publish(p1_event.clone()).await.unwrap();

    let (found_key, found_event) = queue.first_pending_at_or_above(0).await.unwrap().unwrap();
    assert_eq!(queue.pending_partition_of(&found_key), Some(1));
    assert_eq!(found_event.id, p1_event.id);
    assert_eq!(
        queue
            .first_pending_at_or_above(1)
            .await
            .unwrap()
            .unwrap()
            .1
            .id,
        p1_event.id
    );
    assert!(queue.first_pending_at_or_above(2).await.unwrap().is_none());

    let p6_event = QueueEvent::new(&p6_key, Value::from("p6-future"), i64::MAX);
    queue.publish(p6_event.clone()).await.unwrap();

    for boundary in [2, 6] {
        let (key, event) = queue
            .first_pending_at_or_above(boundary)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(queue.pending_partition_of(&key), Some(6));
        assert_eq!(event.id, p6_event.id);
        assert_eq!(event.payload, Value::from("p6-future"));
    }
    assert!(queue.first_pending_at_or_above(7).await.unwrap().is_none());
    assert!(queue.first_pending_at_or_above(10_000).await.unwrap().is_none());
    assert!(queue
        .first_pending_at_or_above(u32::MAX)
        .await
        .unwrap()
        .is_none());

    let p3_event = QueueEvent::new(&p3_key, Value::from("p3"), 50);
    queue.publish(p3_event.clone()).await.unwrap();

    let (key_from_2, event_from_2) = queue.first_pending_at_or_above(2).await.unwrap().unwrap();
    assert_eq!(queue.pending_partition_of(&key_from_2), Some(3));
    assert_eq!(event_from_2.id, p3_event.id);

    let (key_from_4, event_from_4) = queue.first_pending_at_or_above(4).await.unwrap().unwrap();
    assert_eq!(queue.pending_partition_of(&key_from_4), Some(6));
    assert_eq!(event_from_4.id, p6_event.id);

    let corrupt_p7 = queue.pending_key(7, 0, 0, "corrupt");
    put_raw(&engine, &corrupt_p7, b"not-json".to_vec()).await;
    assert!(matches!(
        queue.first_pending_at_or_above(7).await,
        Err(TitoError::DeserializationFailed(_))
    ));
    assert!(queue.first_pending_at_or_above(8).await.unwrap().is_none());
}
