mod native;

use native::{create, native_endpoint, native_engine, read, remove};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tito::backend::tikv::TiKVBackend;
use tito::types::{TitoModelConstraints, TitoTransaction};
use tito::{
    encode_index_string, Guard, TitoEngine, TitoError, TitoIndex, TitoIndexField, TitoIndexValue,
    TitoModel, TitoModelTrait,
};
use uuid::Uuid;

const BY_DOMAIN: &str = "unique-id-domained-by-domain";
const REBUILT_BY_DOMAIN: &str = "unique-id-rebuilt-by-domain";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Domained {
    id: String,
    scope: String,
    domain: String,
    name: String,
}

impl TitoModelTrait for Domained {
    fn indexes(&self) -> Vec<TitoIndex> {
        vec![TitoIndex {
            name: BY_DOMAIN,
            fields: domain_values(&self.scope, &self.domain),
            value: TitoIndexValue::KeysOnly,
            unique: true,
        }]
    }

    fn table() -> String {
        "unique-id-domained".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Rebuilt {
    id: String,
    scope: String,
    domain: String,
}

impl TitoModelTrait for Rebuilt {
    fn indexes(&self) -> Vec<TitoIndex> {
        vec![TitoIndex {
            name: REBUILT_BY_DOMAIN,
            fields: domain_values(&self.scope, &self.domain),
            value: TitoIndexValue::KeysOnly,
            unique: true,
        }]
    }

    fn table() -> String {
        "unique-id-rebuilt".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Unindexed {
    id: String,
    scope: String,
    domain: String,
}

impl TitoModelTrait for Unindexed {
    fn indexes(&self) -> Vec<TitoIndex> {
        Vec::new()
    }

    fn table() -> String {
        "unique-id-rebuilt".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }
}

fn domain_values(scope: &str, domain: &str) -> Vec<TitoIndexField> {
    vec![
        TitoIndexField::Text(scope.to_string()),
        TitoIndexField::Text(domain.to_string()),
    ]
}

fn domained(scope: &str, domain: &str) -> Domained {
    Domained {
        id: Uuid::new_v4().to_string(),
        scope: scope.to_string(),
        domain: domain.to_string(),
        name: format!("Klinika {domain}"),
    }
}

fn violation(model: &str, index: &str, scope: &str, domain: &str) -> TitoError {
    TitoError::UniqueViolation {
        model: model.to_string(),
        index: index.to_string(),
        values: domain_values(scope, domain),
    }
}

fn entry_key(index: &str, scope: &str, domain: &str) -> String {
    format!(
        "index:{index}:{}:{}:",
        encode_index_string(scope),
        encode_index_string(domain)
    )
}

fn id_entry(id: &str) -> Vec<u8> {
    serde_json::to_vec(id).expect("Encode a record id")
}

async fn id_by_domain<T: TitoModelConstraints>(
    engine: &TiKVBackend,
    model: &TitoModel<TiKVBackend, T>,
    index: &'static str,
    scope: &str,
    domain: &str,
) -> Option<String> {
    let note = model.read_unique_id_maybe(index, domain_values(scope, domain), Guard::None);
    engine
        .transaction(|tx| async move { tx.batch_get(note).await })
        .await
        .expect("Look up a record id by its unique value")
}

async fn raw_entry(engine: &TiKVBackend, key: &str) -> Option<Vec<u8>> {
    engine
        .transaction(|tx| {
            let key = key.to_string();
            async move { tx.get(key).await }
        })
        .await
        .expect("Read an index entry")
}

async fn change_domain(
    engine: &TiKVBackend,
    domains: &TitoModel<TiKVBackend, Domained>,
    id: &str,
    domain: &str,
) -> Result<(), TitoError> {
    engine
        .transaction(|tx| {
            let domains = domains.clone();
            let id = id.to_string();
            let domain = domain.to_string();
            async move {
                let old = tx.batch_get(domains.read(&id, Guard::None)).await?;
                let new = Domained {
                    domain: domain.clone(),
                    ..old.clone()
                };
                domains.update(&old, &new, &tx).await
            }
        })
        .await
}

#[tokio::test]
async fn native_an_id_only_unique_entry_holds_the_record_id_and_concurrent_claims_conflict() {
    let (endpoint, run_id) = native_endpoint();
    let engine = native_engine(endpoint).await;
    let domains = engine.clone().model::<Domained>();
    let scope = format!("{run_id}-{}", Uuid::new_v4());
    let taken = |domain: &str| violation("unique-id-domained", BY_DOMAIN, &scope, domain);

    let first = domained(&scope, "orto.example");
    create(&engine, &domains, &first)
        .await
        .expect("Create the first holder");
    assert_eq!(
        raw_entry(&engine, &entry_key(BY_DOMAIN, &scope, "orto.example")).await,
        Some(id_entry(&first.id)),
        "The entry of an id-only unique index holds the record id and nothing else"
    );
    assert_eq!(
        id_by_domain(&engine, &domains, BY_DOMAIN, &scope, "orto.example").await,
        Some(first.id.clone()),
        "The lookup answers the holder's id"
    );
    assert_eq!(
        id_by_domain(&engine, &domains, BY_DOMAIN, &scope, "dental.example").await,
        None,
        "A free value answers no id"
    );
    let whole = engine
        .transaction(|tx| {
            let note = domains.read_unique_maybe(
                BY_DOMAIN,
                domain_values(&scope, "orto.example"),
                Guard::None,
            );
            async move { tx.batch_get(note).await }
        })
        .await;
    assert_eq!(whole.unwrap(), Some(first.clone()));
    let page = domains
        .query_by_index(BY_DOMAIN)
        .value(TitoIndexField::Text(scope.clone()))
        .execute(None)
        .await
        .unwrap();
    assert_eq!(page.items, vec![first.clone()]);
    let ids = domains
        .query_by_index(BY_DOMAIN)
        .value(TitoIndexField::Text(scope.clone()))
        .execute_ids(None)
        .await
        .expect("Read the ids of the scope");
    assert_eq!(
        ids.items,
        vec![first.id.clone()],
        "An id page reads the entry"
    );

    let second = domained(&scope, "orto.example");
    assert_eq!(
        create(&engine, &domains, &second).await,
        Err(taken("orto.example")),
        "A second holder of a taken value is refused"
    );
    assert_eq!(
        read(&engine, &domains, &second.id).await.expect("Read"),
        None
    );

    let third = domained(&scope, "dental.example");
    let fourth = domained(&scope, "dental.example");
    let third_writer = engine.begin_transaction().await.expect("Begin");
    let fourth_writer = engine.begin_transaction().await.expect("Begin");
    domains
        .create(&third, &third_writer)
        .await
        .expect("Claim in the first writer");
    domains
        .create(&fourth, &fourth_writer)
        .await
        .expect("Claim in the second writer");
    third_writer
        .commit()
        .await
        .expect("The first claim commits");
    let kept = fourth_writer.clone();
    let outcome = fourth_writer.commit().await;
    assert!(
        matches!(outcome, Err(TitoError::Retryable(_))),
        "Two claims of one value conflict at commit: {outcome:?}"
    );
    let _ = kept.rollback().await;
    assert_eq!(
        create(&engine, &domains, &fourth).await,
        Err(taken("dental.example")),
        "The losing claim's retry is refused"
    );
    assert_eq!(
        id_by_domain(&engine, &domains, BY_DOMAIN, &scope, "dental.example").await,
        Some(third.id.clone())
    );

    let fifth = domained(&scope, "derma.example");
    let sixth = domained(&scope, "derma.example");
    let attempts = Arc::new(AtomicUsize::new(0));
    let refused = engine
        .transaction(|tx| {
            let engine = engine.clone();
            let domains = domains.clone();
            let fifth = fifth.clone();
            let sixth = sixth.clone();
            let attempts = attempts.clone();
            async move {
                domains.create(&sixth, &tx).await?;
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    create(&engine, &domains, &fifth).await?;
                }
                Ok::<_, TitoError>(())
            }
        })
        .await;
    assert_eq!(
        refused,
        Err(taken("derma.example")),
        "A transaction that lost its claim to a commit is refused on its retry"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        id_by_domain(&engine, &domains, BY_DOMAIN, &scope, "derma.example").await,
        Some(fifth.id.clone())
    );
    assert_eq!(
        read(&engine, &domains, &sixth.id).await.expect("Read"),
        None
    );

    for record in [&first, &third, &fifth] {
        remove(&engine, &domains, &record.id)
            .await
            .expect("Remove a holder");
    }
}

#[tokio::test]
async fn native_a_key_change_frees_the_old_value_of_an_id_only_unique_index() {
    let (endpoint, run_id) = native_endpoint();
    let engine = native_engine(endpoint).await;
    let domains = engine.clone().model::<Domained>();
    let scope = format!("{run_id}-{}", Uuid::new_v4());
    let first = domained(&scope, "orto.example");
    create(&engine, &domains, &first)
        .await
        .expect("Create the record");

    let refused = engine
        .transaction(|tx| {
            let domains = domains.clone();
            let first = first.clone();
            let scope = scope.clone();
            async move {
                let id = tx
                    .batch_get(
                        domains
                            .read_unique_id_maybe(
                                BY_DOMAIN,
                                domain_values(&scope, "orto.example"),
                                Guard::None,
                            )
                            .map(|found| {
                                found.ok_or_else(|| {
                                    TitoError::NotFound(format!(
                                        "No record found for unique index '{BY_DOMAIN}'"
                                    ))
                                })
                            }),
                    )
                    .await?;
                assert_eq!(id, first.id);
                let new = Domained {
                    domain: "never.example".to_string(),
                    ..first.clone()
                };
                domains.update(&first, &new, &tx).await
            }
        })
        .await;
    assert!(
        matches!(&refused, Err(TitoError::UpdateFailed(message)) if message.contains("was not read in this transaction")),
        "An id lookup supplies no index entries for an edit: {refused:?}"
    );

    let (old_seen, new_seen) = engine
        .transaction(|tx| {
            let domains = domains.clone();
            let id = first.id.clone();
            let scope = scope.clone();
            async move {
                let old = tx.batch_get(domains.read(&id, Guard::None)).await?;
                let new = Domained {
                    domain: "dental.example".to_string(),
                    ..old.clone()
                };
                domains.update(&old, &new, &tx).await?;
                tx.batch_get((
                    domains.read_unique_id_maybe(
                        BY_DOMAIN,
                        domain_values(&scope, "orto.example"),
                        Guard::None,
                    ),
                    domains.read_unique_id_maybe(
                        BY_DOMAIN,
                        domain_values(&scope, "dental.example"),
                        Guard::None,
                    ),
                ))
                .await
            }
        })
        .await
        .expect("Move the record to a second value");
    assert_eq!(
        old_seen, None,
        "The moving transaction no longer finds its old value"
    );
    assert_eq!(
        new_seen,
        Some(first.id.clone()),
        "The moving transaction finds its new value"
    );
    assert_eq!(
        raw_entry(&engine, &entry_key(BY_DOMAIN, &scope, "orto.example")).await,
        None,
        "The key change deletes the old entry"
    );
    assert_eq!(
        id_by_domain(&engine, &domains, BY_DOMAIN, &scope, "orto.example").await,
        None,
        "The old value stops resolving"
    );
    assert_eq!(
        id_by_domain(&engine, &domains, BY_DOMAIN, &scope, "dental.example").await,
        Some(first.id.clone()),
        "The new value resolves to the same record"
    );

    let second = domained(&scope, "orto.example");
    create(&engine, &domains, &second)
        .await
        .expect("A new record takes the freed value");
    assert_eq!(
        id_by_domain(&engine, &domains, BY_DOMAIN, &scope, "orto.example").await,
        Some(second.id.clone())
    );

    let guarded = engine.begin_transaction().await.expect("Begin");
    let found = guarded
        .batch_get(
            domains
                .read_unique_id_maybe(
                    BY_DOMAIN,
                    domain_values(&scope, "dental.example"),
                    Guard::Share,
                )
                .map(|found| {
                    found.ok_or_else(|| {
                        TitoError::NotFound(format!(
                            "No record found for unique index '{BY_DOMAIN}'"
                        ))
                    })
                }),
        )
        .await
        .expect("Look up the id for share");
    assert_eq!(found, first.id);
    let other = domained(&scope, "derma.example");
    domains
        .create(&other, &guarded)
        .await
        .expect("Write in the guarded transaction");
    change_domain(&engine, &domains, &first.id, "pedia.example")
        .await
        .expect("Move the guarded record");
    let outcome = guarded.commit().await;
    assert!(
        matches!(outcome, Err(TitoError::Retryable(_))),
        "An id lookup for share conflicts with a key change of the record it names: {outcome:?}"
    );
    assert_eq!(
        read(&engine, &domains, &other.id).await.expect("Read"),
        None
    );
    assert_eq!(
        id_by_domain(&engine, &domains, BY_DOMAIN, &scope, "dental.example").await,
        None
    );
    assert_eq!(
        id_by_domain(&engine, &domains, BY_DOMAIN, &scope, "pedia.example").await,
        Some(first.id.clone())
    );

    remove(&engine, &domains, &first.id)
        .await
        .expect("Remove the moved record");
    remove(&engine, &domains, &second.id)
        .await
        .expect("Remove the new holder");
    for domain in ["orto.example", "pedia.example"] {
        assert_eq!(
            id_by_domain(&engine, &domains, BY_DOMAIN, &scope, domain).await,
            None,
            "A removed record frees {domain}"
        );
    }
}

#[tokio::test]
async fn native_an_index_rebuild_writes_id_only_unique_entries_and_refuses_two_holders() {
    let (endpoint, run_id) = native_endpoint();
    let engine = native_engine(endpoint).await;
    let unindexed = engine.clone().model::<Unindexed>();
    let rebuilt = engine.clone().model::<Rebuilt>();
    let scope = format!("{run_id}-{}", Uuid::new_v4());
    let taken = |domain: &str| violation("unique-id-rebuilt", REBUILT_BY_DOMAIN, &scope, domain);
    let written = |domain: &str| Unindexed {
        id: Uuid::new_v4().to_string(),
        scope: scope.clone(),
        domain: domain.to_string(),
    };
    let first = written("orto.example");
    let second = written("dental.example");
    for record in [&first, &second] {
        create(&engine, &unindexed, record)
            .await
            .expect("Write a record before its index exists");
    }
    assert_eq!(
        id_by_domain(&engine, &rebuilt, REBUILT_BY_DOMAIN, &scope, "orto.example").await,
        None,
        "A record written before its index has no entry"
    );

    rebuilt
        .rebuild_index(REBUILT_BY_DOMAIN)
        .await
        .expect("Rebuild the index");
    assert_eq!(
        id_by_domain(&engine, &rebuilt, REBUILT_BY_DOMAIN, &scope, "orto.example").await,
        Some(first.id.clone()),
        "The rebuild writes the first record's entry"
    );
    assert_eq!(
        id_by_domain(
            &engine,
            &rebuilt,
            REBUILT_BY_DOMAIN,
            &scope,
            "dental.example"
        )
        .await,
        Some(second.id.clone()),
        "The rebuild writes the second record's entry"
    );
    assert_eq!(
        raw_entry(
            &engine,
            &entry_key(REBUILT_BY_DOMAIN, &scope, "orto.example")
        )
        .await,
        Some(id_entry(&first.id)),
        "A rebuilt entry holds only the record id"
    );
    let third = Rebuilt {
        id: Uuid::new_v4().to_string(),
        scope: scope.clone(),
        domain: "orto.example".to_string(),
    };
    assert_eq!(
        create(&engine, &rebuilt, &third).await,
        Err(taken("orto.example")),
        "A rebuilt entry refuses a second holder"
    );

    let duplicate = written("dental.example");
    create(&engine, &unindexed, &duplicate)
        .await
        .expect("Write a second record with a taken value before the rebuild");
    assert_eq!(
        rebuilt.rebuild_index(REBUILT_BY_DOMAIN).await,
        Err(taken("dental.example")),
        "A rebuild that meets two holders of one value is refused"
    );
    remove(&engine, &unindexed, &duplicate.id)
        .await
        .expect("Remove the second holder");
    rebuilt
        .rebuild_index(REBUILT_BY_DOMAIN)
        .await
        .expect("Rebuild once one holder is left");
    assert_eq!(
        id_by_domain(
            &engine,
            &rebuilt,
            REBUILT_BY_DOMAIN,
            &scope,
            "dental.example"
        )
        .await,
        Some(second.id.clone())
    );
    assert_eq!(
        id_by_domain(&engine, &rebuilt, REBUILT_BY_DOMAIN, &scope, "orto.example").await,
        Some(first.id.clone())
    );

    for record in [&first, &second] {
        remove(&engine, &rebuilt, &record.id)
            .await
            .expect("Remove a rebuilt record");
    }
    for domain in ["orto.example", "dental.example"] {
        assert_eq!(
            raw_entry(&engine, &entry_key(REBUILT_BY_DOMAIN, &scope, domain)).await,
            None,
            "Removing a record deletes its rebuilt entry for {domain}"
        );
    }
}
