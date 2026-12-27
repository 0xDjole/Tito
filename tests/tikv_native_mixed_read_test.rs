mod native;
mod wire;

use native::{create, native_endpoint, native_engine, read, remove};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tito::types::TitoTransaction;
use tito::{
    Guard, TitoEngine, TitoError, TitoIndex, TitoIndexField, TitoIndexValue, TitoModelTrait,
};
use uuid::Uuid;
use wire::{measured, middle};

const BY_ORDER: &str = "native-mixed-by-order";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Entry {
    id: String,
    scope: String,
    position: i64,
    label: String,
}

impl TitoModelTrait for Entry {
    fn indexes(&self) -> Vec<TitoIndex> {
        vec![TitoIndex {
            name: BY_ORDER,
            fields: vec![
                TitoIndexField::Text(self.scope.clone()),
                TitoIndexField::Number(self.position),
            ],
            value: TitoIndexValue::Full,
            unique: false,
        }]
    }
    fn table() -> String {
        "native-mixed-entries".into()
    }
    fn id(&self) -> String {
        self.id.clone()
    }
}

#[tokio::test]
async fn native_mixed_reads_share_a_request_and_preserve_guards_and_pending_writes() {
    let (endpoint, run_id) = native_endpoint();
    tokio::time::timeout(Duration::from_secs(90), async move {
        let engine = native_engine(endpoint).await;
        let model = engine.clone().model::<Entry>();
        let scope = format!("{run_id}-{}", Uuid::new_v4());
        let entry = |position| Entry {
            id: format!("{scope}-{position}"),
            scope: scope.clone(),
            position,
            label: String::new(),
        };
        let mut committed = [entry(1), entry(2), entry(3), entry(4)];
        for row in &committed {
            create(&engine, &model, row).await.unwrap();
        }
        let missing = entry(5);
        let mut forward = model.query_by_index(BY_ORDER);
        forward
            .value(TitoIndexField::Text(scope.clone()))
            .limit(Some(2));
        let mut backward = model.query_by_index(BY_ORDER);
        backward
            .value(TitoIndexField::Text(scope.clone()))
            .descending()
            .limit(Some(2));
        let mut mixed = Vec::new();
        let mut scans = Vec::new();
        for _ in 0..9 {
            let ((exact, head, absent), traffic, _) = measured(
                &engine,
                (
                    model.read(&committed[3].id, Guard::None),
                    forward.read(),
                    model.read_maybe(&missing.id, Guard::None),
                ),
            )
            .await;
            assert_eq!(exact, committed[3]);
            assert_eq!(head.items, committed[..2]);
            assert_eq!(absent, None);
            mixed.push(traffic);
            let mut more = model.query_by_index(BY_ORDER);
            more.value(TitoIndexField::Text(scope.clone()))
                .limit(Some(2))
                .cursor(Some(head.cursor.unwrap()));
            let ((tail, descending), traffic, _) =
                measured(&engine, (more.read(), backward.read())).await;
            assert_eq!(tail.items, committed[2..]);
            assert!(tail.cursor.is_none());
            assert_eq!(
                descending.items,
                vec![committed[3].clone(), committed[2].clone()]
            );
            scans.push(traffic);
            let mut earlier = model.query_by_index(BY_ORDER);
            earlier
                .value(TitoIndexField::Text(scope.clone()))
                .descending()
                .limit(Some(2))
                .cursor(Some(descending.cursor.unwrap()));
            let ((ids, earliest), traffic, _) =
                measured(&engine, (earlier.read_ids(), forward.read())).await;
            assert_eq!(
                ids.items,
                vec![committed[1].id.clone(), committed[0].id.clone()]
            );
            assert!(ids.cursor.is_none());
            assert_eq!(earliest.items, head.items);
            scans.push(traffic);
        }
        assert_eq!(
            middle(&mixed).requests,
            2,
            "A key, a miss and an index page run concurrently as one batch_get and one scan"
        );
        assert_eq!(
            middle(&scans).requests,
            2,
            "Two opposite index scans run concurrently as two scan requests"
        );

        let pending = engine.begin_transaction().await.unwrap();
        let before = pending
            .batch_get(model.read(&committed[0].id, Guard::None))
            .await
            .unwrap();
        model.remove(&before, &pending).await.unwrap();
        model.create(&missing, &pending).await.unwrap();
        let (gone, added, first, last) = pending
            .batch_get((
                model.read_maybe(&before.id, Guard::None),
                model.read(&missing.id, Guard::None),
                forward.read(),
                backward.read(),
            ))
            .await
            .unwrap();
        assert_eq!(gone, None);
        assert_eq!(added, missing);
        assert_eq!(first.items, committed[1..3]);
        assert_eq!(last.items, vec![missing.clone(), committed[3].clone()]);
        pending.rollback().await.unwrap();
        assert_eq!(
            read(&engine, &model, &before.id).await.unwrap(),
            Some(before)
        );
        assert_eq!(read(&engine, &model, &missing.id).await.unwrap(), None);

        let reader = engine.begin_transaction().await.unwrap();
        let (guarded, page) = reader
            .batch_get((model.read(&committed[3].id, Guard::Share), forward.read()))
            .await
            .unwrap();
        assert_eq!(guarded, committed[3]);
        assert_eq!(page.items, committed[..2]);
        model.create(&missing, &reader).await.unwrap();
        let writer = engine.begin_transaction().await.unwrap();
        let old = writer
            .batch_get(model.read(&guarded.id, Guard::None))
            .await
            .unwrap();
        committed[3].position = 6;
        model.update(&old, &committed[3], &writer).await.unwrap();
        writer.commit().await.unwrap();
        let cleanup = reader.clone();
        assert!(matches!(
            reader.commit().await,
            Err(TitoError::Retryable(_))
        ));
        let _ = cleanup.rollback().await;
        assert_eq!(read(&engine, &model, &missing.id).await.unwrap(), None);
        for (count, bytes) in [(0, 40), (4, 40), (16, 40), (200, 40), (4, 128 * 1024)] {
            let fields = format!("{scope}-{count}-{bytes}");
            let records: Vec<_> = (0..count)
                .map(|position| Entry {
                    id: format!("{fields}-{position}"),
                    scope: fields.clone(),
                    position,
                    label: "a".repeat(bytes),
                })
                .collect();
            let writer = engine.begin_transaction().await.unwrap();
            for row in &records {
                model.create(row, &writer).await.unwrap();
            }
            writer.commit().await.unwrap();
            let mut query = model.query_by_index(BY_ORDER);
            query.value(TitoIndexField::Text(fields)).limit(Some(200));
            let mut warm = Vec::new();
            for sample in 0..10 {
                let ((parent, page), traffic, _) = measured(
                    &engine,
                    (model.read(&committed[0].id, Guard::None), query.read()),
                )
                .await;
                assert_eq!(parent, committed[0]);
                assert_eq!(page.items, records);
                assert!(page.cursor.is_none());
                if sample == 0 {
                    println!(
                        "First read of {count} rows of {bytes} bytes each took {} requests",
                        traffic.requests
                    );
                } else {
                    warm.push(traffic);
                }
            }
            let expected_requests = if count < 16 { 2 } else { 3 };
            assert_eq!(
                middle(&warm).requests,
                expected_requests,
                "Reading {count} rows of {bytes} bytes each"
            );
            let cleanup = engine.begin_transaction().await.unwrap();
            if !records.is_empty() {
                let reads: Vec<_> = records
                    .iter()
                    .map(|row| model.read(&row.id, Guard::None))
                    .collect();
                let current = cleanup.batch_get(reads).await.unwrap();
                assert_eq!(current, records);
                for row in &current {
                    model.remove(row, &cleanup).await.unwrap();
                }
            }
            cleanup.commit().await.unwrap();
        }
        for row in committed {
            assert_eq!(
                read(&engine, &model, &row.id).await.unwrap().as_ref(),
                Some(&row)
            );
            remove(&engine, &model, &row.id).await.unwrap();
        }
    })
    .await
    .expect("The mixed native case must finish on its owned store");
}

#[tokio::test]
async fn native_clean_snapshot_read_cache_hits_and_invalidates_on_write() {
    let (endpoint, run_id) = native_endpoint();
    tokio::time::timeout(Duration::from_secs(60), async move {
        let engine = native_engine(endpoint).await;
        let model = engine.clone().model::<Entry>();
        let scope = format!("{run_id}-cache-{}", Uuid::new_v4());
        let first = Entry {
            id: format!("{scope}-1"),
            scope: scope.clone(),
            position: 1,
            label: "initial-a".into(),
        };
        let second = Entry {
            id: format!("{scope}-2"),
            scope: scope.clone(),
            position: 2,
            label: "initial-b".into(),
        };
        create(&engine, &model, &first).await.unwrap();
        create(&engine, &model, &second).await.unwrap();

        let mut by_order = model.query_by_index(BY_ORDER);
        by_order.value(TitoIndexField::Text(scope.clone())).limit(Some(10));

        let tx = engine.begin_transaction().await.unwrap();
        // First read populates snapshot cache alongside parallel snapshot scan via try_join!.
        let (a, b, page) = tx
            .batch_get((
                model.read(&first.id, Guard::None),
                model.read(&second.id, Guard::None),
                by_order.read(),
            ))
            .await
            .unwrap();
        assert_eq!(a, first);
        assert_eq!(b, second);
        assert_eq!(page.items, vec![first.clone(), second.clone()]);

        // Repeated clean key reads must hit the in-memory snapshot cache with 0 wire requests.
        let before = wire::traffic_snapshot().await;
        let (a2, b2) = tx
            .batch_get((
                model.read(&first.id, Guard::None),
                model.read(&second.id, Guard::None),
            ))
            .await
            .unwrap();
        let after = wire::traffic_snapshot().await;
        assert_eq!(a2, first);
        assert_eq!(b2, second);
        assert_eq!(
            after.requests - before.requests,
            0,
            "Clean snapshot read cache must serve repeated key reads without TiKV RPCs"
        );

        // External committed update must not be visible at this snapshot, and cache stays consistent.
        let updated_external = Entry {
            label: "external".into(),
            ..second.clone()
        };
        engine
            .transaction(|ext| {
                let model = model.clone();
                let updated_external = updated_external.clone();
                async move {
                    let old = ext.batch_get(model.read(&updated_external.id, Guard::None)).await?;
                    model.update(&old, &updated_external, &ext).await
                }
            })
            .await
            .unwrap();
        let b3 = tx.batch_get(model.read(&second.id, Guard::None)).await.unwrap();
        assert_eq!(b3, second);

        // Writing flips `wrote` true and invalidates the clean-snapshot cache.
        let updated_local = Entry {
            label: "updated-local".into(),
            ..first.clone()
        };
        model.update(&a, &updated_local, &tx).await.unwrap();
        let (a_after_write, b_after_write) = tx
            .batch_get((
                model.read(&first.id, Guard::None),
                model.read(&second.id, Guard::None),
            ))
            .await
            .unwrap();
        assert_eq!(a_after_write, updated_local);
        assert_eq!(b_after_write, second);

        // Deleting also sees None immediately rather than stale cached bytes.
        model.remove(&updated_local, &tx).await.unwrap();
        assert_eq!(
            tx.batch_get(model.read_maybe(&first.id, Guard::None))
                .await
                .unwrap(),
            None
        );

        tx.rollback().await.unwrap();
        remove(&engine, &model, &first.id).await.unwrap();
        remove(&engine, &model, &second.id).await.unwrap();
    })
    .await
    .expect("Clean snapshot read cache test must finish within deadline");
}
