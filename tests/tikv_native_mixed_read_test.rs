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
