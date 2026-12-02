mod native;

use native::{create, native_endpoint, native_engine, read, remove};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tikv_client::{ProtoLockInfo, Timestamp, TimestampExt};
use tito::backend::tikv::TiKVBackend;
use tito::types::TitoTransaction;
use tito::{
    Guard, TitoEngine, TitoError, TitoIndex, TitoIndexField, TitoIndexValue, TitoModel,
    TitoModelTrait, TitoStorage,
};
use uuid::Uuid;

const CLINIC_TABLE: i64 = 9_001;
const DRAFT_TABLE: i64 = 9_003;
const ORPHAN_TABLE: i64 = 9_004;
const LISTED_TABLE: i64 = 9_005;
const BASICS: &[&str] = &["id", "name", "status"];
const NUMBERS: &[&str] = &[
    "rating",
    "visits",
    "capacity",
    "open",
    "parent",
    "contact.email",
];

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum ClinicStatus {
    Active,
    Suspended { reason: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Contact {
    email: String,
    phone: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Clinic {
    id: String,
    name: String,
    status: ClinicStatus,
    domain: String,
    reserved_keys: Vec<String>,
    contact: Contact,
    rating: f64,
    visits: i64,
    capacity: u64,
    open: bool,
    parent: Option<String>,
}

impl TitoModelTrait for Clinic {
    fn indexes(&self) -> Vec<TitoIndex> {
        vec![TitoIndex {
            name: "projected-clinic-by-domain",
            fields: vec![TitoIndexField::Text(self.domain.clone())],
            value: TitoIndexValue::Full,
            unique: true,
        }]
    }

    fn table() -> String {
        "projected-clinic".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }

    fn storage() -> TitoStorage {
        TitoStorage::Row {
            table_id: CLINIC_TABLE,
        }
    }
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClinicBasics {
    id: String,
    name: String,
    status: ClinicStatus,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct ContactEmail {
    email: String,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClinicNumbers {
    rating: f64,
    visits: i64,
    capacity: u64,
    open: bool,
    parent: Option<String>,
    contact: ContactEmail,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct WrongName {
    id: String,
    name: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Draft {
    id: String,
    name: String,
}

impl TitoModelTrait for Draft {
    fn indexes(&self) -> Vec<TitoIndex> {
        Vec::new()
    }

    fn table() -> String {
        "projected-draft".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }

    fn storage() -> TitoStorage {
        TitoStorage::Row {
            table_id: DRAFT_TABLE,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Finished {
    id: String,
    name: String,
    status: ClinicStatus,
}

impl TitoModelTrait for Finished {
    fn indexes(&self) -> Vec<TitoIndex> {
        Vec::new()
    }

    fn table() -> String {
        "projected-draft".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }

    fn storage() -> TitoStorage {
        TitoStorage::Row {
            table_id: DRAFT_TABLE,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct JsonClinic {
    id: String,
    name: String,
}

impl TitoModelTrait for JsonClinic {
    fn indexes(&self) -> Vec<TitoIndex> {
        Vec::new()
    }

    fn table() -> String {
        "projected-json-clinic".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Orphan {
    id: String,
    name: String,
}

impl TitoModelTrait for Orphan {
    fn indexes(&self) -> Vec<TitoIndex> {
        Vec::new()
    }

    fn table() -> String {
        "projected-orphan".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }

    fn storage() -> TitoStorage {
        TitoStorage::Row {
            table_id: ORPHAN_TABLE,
        }
    }
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct OrphanName {
    name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Listed {
    id: String,
    group: String,
    name: String,
    created_at: i64,
}

impl TitoModelTrait for Listed {
    fn indexes(&self) -> Vec<TitoIndex> {
        vec![TitoIndex {
            name: "projected-listed-by-group",
            fields: vec![
                TitoIndexField::Text(self.group.clone()),
                TitoIndexField::Number(self.created_at),
            ],
            value: TitoIndexValue::Full,
            unique: false,
        }]
    }

    fn table() -> String {
        "projected-listed".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }

    fn storage() -> TitoStorage {
        TitoStorage::Row {
            table_id: LISTED_TABLE,
        }
    }
}

struct Setup {
    engine: TiKVBackend,
    clinics: TitoModel<TiKVBackend, Clinic>,
    scope: String,
}

async fn setup() -> Setup {
    let (endpoint, run_id) = native_endpoint();
    let engine = native_engine(endpoint).await;
    Setup {
        clinics: engine.clone().model::<Clinic>(),
        engine,
        scope: format!("{run_id}-{}", Uuid::new_v4()),
    }
}

fn clinic(scope: &str, number: i64) -> Clinic {
    Clinic {
        id: Uuid::new_v4().to_string(),
        name: format!("Klinika Ćiro {number} 🦷"),
        status: ClinicStatus::Suspended {
            reason: format!("review {number}"),
        },
        domain: format!("{scope}-{number}.example"),
        reserved_keys: (0..8).map(|key| format!("key-{key}")).collect(),
        contact: Contact {
            email: format!("desk-{number}@example.com"),
            phone: None,
        },
        rating: 4.75,
        visits: -12 - number,
        capacity: u64::MAX - number as u64,
        open: number % 2 == 0,
        parent: None,
    }
}

async fn read_basics(setup: &Setup, id: &str) -> Result<Option<ClinicBasics>, TitoError> {
    let note = setup
        .clinics
        .read_fields_maybe::<ClinicBasics>(id, BASICS, Guard::None);
    setup
        .engine
        .transaction(|tx| async move { tx.batch_get(note).await })
        .await
}

async fn remove_clinic(setup: &Setup, id: &str) {
    remove(&setup.engine, &setup.clinics, id)
        .await
        .expect("Remove this case's clinic");
}

async fn by_domain(setup: &Setup, domain: &str) -> Option<Clinic> {
    let note = setup.clinics.read_unique_maybe(
        "projected-clinic-by-domain",
        vec![TitoIndexField::Text(domain.to_string())],
        Guard::None,
    );
    setup
        .engine
        .transaction(|tx| async move { tx.batch_get(note).await })
        .await
        .expect("Read a clinic by its domain")
}

#[tokio::test]
async fn native_a_projected_read_answers_the_selected_fields_of_the_record_a_full_read_returns() {
    let setup = setup().await;
    let first = clinic(&setup.scope, 1);
    let second = clinic(&setup.scope, 2);
    create(&setup.engine, &setup.clinics, &first)
        .await
        .expect("Create the first clinic");
    create(&setup.engine, &setup.clinics, &second)
        .await
        .expect("Create the second clinic");
    let missing = Uuid::new_v4().to_string();
    let notes = (
        setup.clinics.read(&first.id, Guard::None),
        setup
            .clinics
            .read_fields::<ClinicBasics>(&first.id, BASICS, Guard::None),
        setup
            .clinics
            .read_fields::<ClinicNumbers>(&first.id, NUMBERS, Guard::None),
        setup
            .clinics
            .read_fields_maybe::<ClinicBasics>(&missing, BASICS, Guard::None),
        setup.clinics.read_many_fields::<ClinicBasics>(
            vec![second.id.clone(), missing.clone(), first.id.clone()],
            BASICS,
            Guard::None,
        ),
    );
    let (full, basics, numbers, absent, many) = setup
        .engine
        .transaction(|tx| {
            let notes = notes.clone();
            async move { tx.batch_get(notes).await }
        })
        .await
        .expect("Read the clinic whole and by its fields in one batch");
    assert_eq!(full, first, "The full read returns the whole record");
    assert_eq!(
        basics,
        ClinicBasics {
            id: full.id.clone(),
            name: full.name.clone(),
            status: full.status.clone(),
        },
        "The projected read answers the id, name and status the full read holds"
    );
    assert_eq!(
        numbers,
        ClinicNumbers {
            rating: first.rating,
            visits: first.visits,
            capacity: first.capacity,
            open: first.open,
            parent: None,
            contact: ContactEmail {
                email: first.contact.email.clone(),
            },
        },
        "Floats, negative and unsigned integers, booleans, nulls and nested fields come back exact"
    );
    assert_eq!(absent, None, "A missing record answers nothing");
    assert_eq!(
        many.iter()
            .map(|basics| basics.id.clone())
            .collect::<Vec<_>>(),
        vec![second.id.clone(), first.id.clone()],
        "A projected read of many records answers the found ones in the order asked"
    );
    let not_found = setup
        .engine
        .transaction(|tx| {
            let note = setup
                .clinics
                .read_fields::<ClinicBasics>(&missing, BASICS, Guard::None);
            async move { tx.batch_get(note).await }
        })
        .await;
    assert!(
        matches!(not_found, Err(TitoError::NotFound(_))),
        "A projected read of a missing record reports it the way a full read does: {not_found:?}"
    );
    remove_clinic(&setup, &first.id).await;
    remove_clinic(&setup, &second.id).await;
}

#[tokio::test]
async fn native_a_projected_read_sees_the_writes_of_its_own_transaction_and_the_snapshot_of_others()
{
    let setup = setup().await;
    let record = clinic(&setup.scope, 3);
    let created = setup
        .engine
        .transaction(|tx| {
            let clinics = setup.clinics.clone();
            let record = record.clone();
            async move {
                clinics.create(&record, &tx).await?;
                tx.batch_get(clinics.read_fields::<ClinicBasics>(&record.id, BASICS, Guard::None))
                    .await
            }
        })
        .await
        .expect("Create a clinic and read its fields before commit");
    assert_eq!(
        created.name, record.name,
        "A projected read answers a record its own transaction created"
    );
    let earlier = setup
        .engine
        .begin_transaction()
        .await
        .expect("Begin a transaction before the rename");
    setup
        .engine
        .transaction(|tx| {
            let clinics = setup.clinics.clone();
            let id = record.id.clone();
            async move {
                let old = tx.batch_get(clinics.read(&id, Guard::None)).await?;
                let new = Clinic {
                    name: "Renamed by another transaction".to_string(),
                    ..old.clone()
                };
                clinics.update(&old, &new, &tx).await
            }
        })
        .await
        .expect("Rename the clinic in another transaction");
    let seen = earlier
        .batch_get(
            setup
                .clinics
                .read_fields::<ClinicBasics>(&record.id, BASICS, Guard::None),
        )
        .await
        .expect("Read the fields at the earlier snapshot");
    earlier.commit().await.expect("Finish the earlier read");
    assert_eq!(
        seen.name, record.name,
        "A projected read answers the snapshot its transaction began with"
    );
    let (updated, removed) = setup
        .engine
        .transaction(|tx| {
            let clinics = setup.clinics.clone();
            let id = record.id.clone();
            async move {
                let old = tx.batch_get(clinics.read(&id, Guard::None)).await?;
                let new = Clinic {
                    name: "Renamed in this transaction".to_string(),
                    status: ClinicStatus::Active,
                    ..old.clone()
                };
                clinics.update(&old, &new, &tx).await?;
                let updated = tx
                    .batch_get(clinics.read_fields::<ClinicBasics>(&id, BASICS, Guard::None))
                    .await?;
                clinics.remove(&new, &tx).await?;
                let removed = tx
                    .batch_get(clinics.read_fields_maybe::<ClinicBasics>(&id, BASICS, Guard::None))
                    .await?;
                Ok::<_, TitoError>((updated, removed))
            }
        })
        .await
        .expect("Update, read, remove and read in one transaction");
    assert_eq!(
        updated,
        ClinicBasics {
            id: record.id.clone(),
            name: "Renamed in this transaction".to_string(),
            status: ClinicStatus::Active,
        },
        "A projected read answers its own transaction's update"
    );
    assert_eq!(
        removed, None,
        "A projected read answers nothing for a record its own transaction removed"
    );
    assert_eq!(
        read_basics(&setup, &record.id)
            .await
            .expect("Read after commit"),
        None
    );
}

#[tokio::test]
async fn native_an_edit_after_a_projected_read_needs_the_full_record_and_keeps_its_indexes() {
    let setup = setup().await;
    let record = clinic(&setup.scope, 4);
    create(&setup.engine, &setup.clinics, &record)
        .await
        .expect("Create the clinic");
    let refused = setup
        .engine
        .transaction(|tx| {
            let clinics = setup.clinics.clone();
            let record = record.clone();
            async move {
                tx.batch_get(clinics.read_fields::<ClinicBasics>(&record.id, BASICS, Guard::None))
                    .await?;
                let new = Clinic {
                    domain: format!("{}-never", record.domain),
                    ..record.clone()
                };
                clinics.update(&record, &new, &tx).await
            }
        })
        .await;
    assert!(
        matches!(&refused, Err(TitoError::UpdateFailed(message)) if message.contains("was not read in this transaction")),
        "A projected read supplies no index entries for an edit: {refused:?}"
    );
    let second_domain = format!("{}-second", record.domain);
    setup
        .engine
        .transaction(|tx| {
            let clinics = setup.clinics.clone();
            let id = record.id.clone();
            let domain = second_domain.clone();
            async move {
                let basics = tx
                    .batch_get(clinics.read_fields::<ClinicBasics>(&id, BASICS, Guard::None))
                    .await?;
                assert_eq!(basics.id, id);
                let old = tx.batch_get(clinics.read(&id, Guard::None)).await?;
                let new = Clinic {
                    domain: domain.clone(),
                    ..old.clone()
                };
                clinics.update(&old, &new, &tx).await
            }
        })
        .await
        .expect("Change the domain after a projected read and a full read");
    assert_eq!(
        by_domain(&setup, &record.domain).await,
        None,
        "The old domain stops resolving"
    );
    assert_eq!(
        by_domain(&setup, &second_domain)
            .await
            .map(|found| found.id),
        Some(record.id.clone()),
        "The new domain resolves to the same record"
    );
    let third_domain = format!("{}-third", record.domain);
    setup
        .engine
        .transaction(|tx| {
            let clinics = setup.clinics.clone();
            let id = record.id.clone();
            let domain = third_domain.clone();
            async move {
                let old = tx.batch_get(clinics.read(&id, Guard::None)).await?;
                tx.batch_get(clinics.read_fields::<ClinicBasics>(&id, BASICS, Guard::None))
                    .await?;
                let new = Clinic {
                    domain: domain.clone(),
                    ..old.clone()
                };
                clinics.update(&old, &new, &tx).await
            }
        })
        .await
        .expect("Change the domain after a full read and then a projected read");
    assert_eq!(
        by_domain(&setup, &second_domain).await,
        None,
        "A projected read after the full read keeps the index entries the edit replaces"
    );
    assert_eq!(
        by_domain(&setup, &third_domain)
            .await
            .map(|found| found.domain),
        Some(third_domain.clone()),
        "The third domain resolves"
    );
    remove_clinic(&setup, &record.id).await;
    assert_eq!(by_domain(&setup, &third_domain).await, None);
}

#[tokio::test]
async fn native_a_projected_read_for_share_conflicts_with_an_update_of_its_record() {
    let setup = setup().await;
    let record = clinic(&setup.scope, 5);
    let other = clinic(&setup.scope, 6);
    create(&setup.engine, &setup.clinics, &record)
        .await
        .expect("Create the guarded clinic");
    let guarded = setup
        .engine
        .begin_transaction()
        .await
        .expect("Begin the guarded transaction");
    guarded
        .batch_get(
            setup
                .clinics
                .read_fields::<ClinicBasics>(&record.id, BASICS, Guard::Share),
        )
        .await
        .expect("Read the clinic's fields for share");
    setup
        .clinics
        .create(&other, &guarded)
        .await
        .expect("Write in the guarded transaction");
    setup
        .engine
        .transaction(|tx| {
            let clinics = setup.clinics.clone();
            let id = record.id.clone();
            async move {
                let old = tx.batch_get(clinics.read(&id, Guard::None)).await?;
                let new = Clinic {
                    name: "Changed under the guard".to_string(),
                    ..old.clone()
                };
                clinics.update(&old, &new, &tx).await
            }
        })
        .await
        .expect("Update the guarded clinic");
    let outcome = guarded.commit().await;
    assert!(
        matches!(outcome, Err(TitoError::Retryable(_))),
        "A projected read for share conflicts with an update of its record: {outcome:?}"
    );
    assert_eq!(
        read(&setup.engine, &setup.clinics, &other.id)
            .await
            .expect("Read"),
        None
    );
    remove_clinic(&setup, &record.id).await;
}

#[tokio::test]
async fn native_row_records_page_through_scans_and_index_pages_across_cursors() {
    let (endpoint, run_id) = native_endpoint();
    let engine = native_engine(endpoint).await;
    let listed_model = engine.clone().model::<Listed>();
    let group = format!("{run_id}-{}", Uuid::new_v4());
    let mut records = (0..5)
        .map(|number| Listed {
            id: Uuid::new_v4().to_string(),
            group: group.clone(),
            name: format!("Listed {number}"),
            created_at: 1_000 + number,
        })
        .collect::<Vec<_>>();
    for record in &records {
        create(&engine, &listed_model, record)
            .await
            .expect("Create a listed record");
    }
    let mut listed = Vec::new();
    let mut cursor: Option<String> = None;
    let mut pages = 0;
    loop {
        let page = listed_model
            .query_by_index("projected-listed-by-group")
            .value(TitoIndexField::Text(group.clone()))
            .limit(Some(2))
            .cursor(cursor.clone())
            .execute(None)
            .await
            .expect("Read a page of the group index");
        pages += 1;
        listed.extend(page.items);
        cursor = page.cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(pages, 3, "Five records arrive in pages of two");
    assert_eq!(
        listed, records,
        "The index pages hold the whole records in order, once each"
    );
    listed_model
        .rebuild_index("projected-listed-by-group")
        .await
        .expect("Rebuild the group index from the rows");
    let rebuilt = listed_model
        .query_by_index("projected-listed-by-group")
        .value(TitoIndexField::Text(group.clone()))
        .limit(Some(10))
        .execute(None)
        .await
        .expect("Read the rebuilt group index");
    assert_eq!(
        rebuilt.items, records,
        "An index rebuilt from the rows holds the same records in order"
    );
    let index_cursor = listed_model
        .query_by_index("projected-listed-by-group")
        .value(TitoIndexField::Text(group.clone()))
        .limit(Some(2))
        .execute_ids(None)
        .await
        .expect("Read the first page of ids")
        .cursor
        .expect("More ids follow");
    let mut scanned = Vec::new();
    let mut cursor: Option<String> = None;
    let mut scan_pages = 0;
    loop {
        let page = engine
            .transaction(|tx| {
                let listed_model = listed_model.clone();
                let cursor = cursor.clone();
                async move { listed_model.scan_records(2, cursor, &tx).await }
            })
            .await
            .expect("Scan a page of the rows");
        scan_pages += 1;
        scanned.extend(page.items.into_iter().filter(|found| found.group == group));
        cursor = page.cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert!(scan_pages >= 3, "The scan crossed at least three pages");
    records.sort_by(|left, right| left.id.cmp(&right.id));
    assert_eq!(
        scanned, records,
        "The scan returns every row of the group once, in id order, across cursors"
    );
    let foreign = engine
        .transaction(|tx| {
            let listed_model = listed_model.clone();
            let cursor = index_cursor.clone();
            async move { listed_model.scan_records(2, Some(cursor), &tx).await }
        })
        .await;
    assert!(
        matches!(foreign, Err(TitoError::InvalidInput(_))),
        "A cursor of an index page is outside the row scan: {foreign:?}"
    );
    for record in &records {
        remove(&engine, &listed_model, &record.id)
            .await
            .expect("Remove a listed record");
    }
}

#[tokio::test]
async fn native_a_projected_read_of_a_record_without_a_selected_field_fails() {
    let (endpoint, run_id) = native_endpoint();
    let engine = native_engine(endpoint).await;
    let drafts = engine.clone().model::<Draft>();
    let finished = engine.clone().model::<Finished>();
    let draft = Draft {
        id: format!("{run_id}-{}", Uuid::new_v4()),
        name: "No status yet".to_string(),
    };
    create(&engine, &drafts, &draft)
        .await
        .expect("Create a draft");
    let missing = engine
        .transaction(|tx| {
            let note = finished.read_fields::<ClinicBasics>(&draft.id, BASICS, Guard::None);
            async move { tx.batch_get(note).await }
        })
        .await;
    assert!(
        matches!(&missing, Err(TitoError::DeserializationFailed(message)) if message.contains("holds no field 'status'")),
        "A selected field the record lacks fails the read: {missing:?}"
    );
    let wrong = engine
        .transaction(|tx| {
            let note = drafts.read_fields::<WrongName>(&draft.id, &["id", "name"], Guard::None);
            async move { tx.batch_get(note).await }
        })
        .await;
    assert!(
        matches!(wrong, Err(TitoError::DeserializationFailed(_))),
        "A selected field of the wrong type fails the read: {wrong:?}"
    );
    for (fields, reason) in [
        (&["status-type"][..], "a name with a dash"),
        (&["status..type"][..], "an empty step"),
        (&["contact", "contact.email"][..], "overlapping fields"),
        (&["name", "name"][..], "a repeated field"),
        (&[][..], "no field"),
    ] {
        let refused = engine
            .transaction(|tx| {
                let note = drafts.read_fields::<Draft>(&draft.id, fields, Guard::None);
                async move { tx.batch_get(note).await }
            })
            .await;
        assert!(
            matches!(refused, Err(TitoError::InvalidInput(_))),
            "A projected read naming {reason} is refused: {refused:?}"
        );
    }
    let json = engine.clone().model::<JsonClinic>();
    let refused = engine
        .transaction(|tx| {
            let note = json.read_fields::<Draft>("any", &["id"], Guard::None);
            async move { tx.batch_get(note).await }
        })
        .await;
    assert!(
        matches!(refused, Err(TitoError::InvalidInput(_))),
        "A model kept as JSON refuses a projected read: {refused:?}"
    );
    remove(&engine, &drafts, &draft.id)
        .await
        .expect("Remove the draft");
}

#[tokio::test]
async fn native_a_projected_read_that_meets_a_lock_whose_primary_was_never_written_passes_it_once_its_lifetime_ends(
) {
    tokio::time::timeout(Duration::from_secs(90), async move {
        let (endpoint, run_id) = native_endpoint();
        let engine = native_engine(endpoint).await;
        let orphans = engine.clone().model::<Orphan>();
        let scope = format!("{run_id}-{}", Uuid::new_v4());
        let record = Orphan {
            id: format!("{scope}-1"),
            name: "committed before the lock".to_string(),
        };
        create(&engine, &orphans, &record)
            .await
            .expect("Create the record the lock will cover");
        let primary = orphans.storage_key(&format!("{scope}-0"));
        let row = orphans.storage_key(&record.id);
        assert!(primary < row, "The primary sorts right before the row");
        let orphan = engine
            .begin_transaction()
            .await
            .expect("Begin the save that leaves its lock");
        orphan
            .put(&primary, vec![b'p'; 17 * 1024])
            .await
            .expect("Buffer the primary in a prewrite batch of its own");
        orphan
            .put(&row, b"abandoned row")
            .await
            .expect("Buffer the row in another prewrite batch");
        let winner = engine
            .begin_transaction()
            .await
            .expect("Begin the later writer of the primary");
        winner
            .put(&primary, b"native winner")
            .await
            .expect("Write only the primary");
        winner.commit().await.expect("Commit the primary first");
        assert!(
            matches!(orphan.commit().await, Err(TitoError::Retryable(_))),
            "The older prewrite of the primary must conflict"
        );
        let mut end = row.clone();
        end.push(0);
        let now = engine.client.current_timestamp().await.expect("PD time");
        let locks: Vec<ProtoLockInfo> = engine
            .client
            .scan_locks(&now, primary.clone()..end.clone(), 16)
            .await
            .expect("Inspect this case's locks");
        assert_eq!(locks.len(), 1, "Exactly the row's lock is left");
        let expiry = Timestamp::from_version(locks[0].lock_version).physical
            + i64::try_from(locks[0].lock_ttl).expect("TTL fits");
        let note = orphans.read_fields::<OrphanName>(&record.id, &["name"], Guard::None);
        let found = engine
            .transaction(|tx| {
                let note = note.clone();
                async move { tx.batch_get(note).await }
            })
            .await
            .expect("The projected read waits for the lock and then clears it");
        let after = engine.client.current_timestamp().await.expect("PD time");
        assert!(
            after.physical >= expiry,
            "The read passed only after the lock's lifetime"
        );
        assert_eq!(
            found.name, record.name,
            "The projected read answers the committed record, not the abandoned row"
        );
        let left = engine
            .client
            .scan_locks(&after, primary.clone()..end, 16)
            .await
            .expect("Inspect this case's locks");
        assert!(left.is_empty(), "No lock of the abandoned save is left");
        remove(&engine, &orphans, &record.id)
            .await
            .expect("Remove the record");
        let cleanup = engine.begin_transaction().await.expect("Begin the cleanup");
        cleanup.delete(&primary).await.expect("Delete the primary");
        cleanup.commit().await.expect("Commit the cleanup");
    })
    .await
    .expect("The native case must finish within its deadline");
}

#[derive(Clone, PartialEq, prost::Message)]
struct PdRequestHeader {
    #[prost(uint64, tag = "1")]
    cluster_id: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PdError {
    #[prost(int32, tag = "1")]
    r#type: i32,
    #[prost(string, tag = "2")]
    message: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PdResponseHeader {
    #[prost(uint64, tag = "1")]
    cluster_id: u64,
    #[prost(message, optional, tag = "2")]
    error: Option<PdError>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PdGetMembersRequest {
    #[prost(message, optional, tag = "1")]
    header: Option<PdRequestHeader>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PdGetMembersResponse {
    #[prost(message, optional, tag = "1")]
    header: Option<PdResponseHeader>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct RegionEpoch {
    #[prost(uint64, tag = "1")]
    conf_ver: u64,
    #[prost(uint64, tag = "2")]
    version: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Peer {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(uint64, tag = "2")]
    store_id: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Region {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(bytes = "vec", tag = "2")]
    start_key: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    end_key: Vec<u8>,
    #[prost(message, optional, tag = "4")]
    region_epoch: Option<RegionEpoch>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PdGetRegionRequest {
    #[prost(message, optional, tag = "1")]
    header: Option<PdRequestHeader>,
    #[prost(bytes = "vec", tag = "2")]
    region_key: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PdGetRegionResponse {
    #[prost(message, optional, tag = "1")]
    header: Option<PdResponseHeader>,
    #[prost(message, optional, tag = "2")]
    region: Option<Region>,
    #[prost(message, optional, tag = "3")]
    leader: Option<Peer>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Store {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(string, tag = "2")]
    address: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PdGetStoreRequest {
    #[prost(message, optional, tag = "1")]
    header: Option<PdRequestHeader>,
    #[prost(uint64, tag = "2")]
    store_id: u64,
}

#[derive(Clone, PartialEq, prost::Message)]
struct PdGetStoreResponse {
    #[prost(message, optional, tag = "1")]
    header: Option<PdResponseHeader>,
    #[prost(message, optional, tag = "2")]
    store: Option<Store>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct KvContext {
    #[prost(uint64, tag = "1")]
    region_id: u64,
    #[prost(message, optional, tag = "2")]
    region_epoch: Option<RegionEpoch>,
    #[prost(message, optional, tag = "3")]
    peer: Option<Peer>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct KvSplitRegionRequest {
    #[prost(message, optional, tag = "1")]
    context: Option<KvContext>,
    #[prost(bytes = "vec", repeated, tag = "3")]
    split_keys: Vec<Vec<u8>>,
    #[prost(bool, tag = "4")]
    is_raw_kv: bool,
}

#[derive(Clone, PartialEq, prost::Message)]
struct KvSplitRegionResponse {
    #[prost(message, optional, tag = "1")]
    region_error: Option<tikv_client::ProtoRegionError>,
    #[prost(message, repeated, tag = "4")]
    regions: Vec<Region>,
}

async fn grpc_channel(address: &str) -> tonic::transport::Channel {
    tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .expect("The address is a URL")
        .connect()
        .await
        .expect("Connect to the native cluster")
}

async fn grpc_call<Q, R>(channel: &tonic::transport::Channel, path: &'static str, request: Q) -> R
where
    Q: prost::Message + Send + 'static,
    R: prost::Message + Default + Send + 'static,
{
    let mut grpc = tonic::client::Grpc::new(channel.clone());
    grpc.ready().await.expect("The native cluster answers");
    let answer: R = grpc
        .unary(
            tonic::Request::new(request),
            tonic::codegen::http::uri::PathAndQuery::from_static(path),
            tonic::codec::ProstCodec::<Q, R>::default(),
        )
        .await
        .expect("The native cluster takes the request")
        .into_inner();
    answer
}

fn clinic_row_key(id: &str) -> Vec<u8> {
    let mut key = vec![b't'];
    key.extend_from_slice(&((CLINIC_TABLE as u64) ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_r");
    key.push(0x01);
    let handle: Vec<u8> = tikv_client::Key::from(id.as_bytes().to_vec())
        .to_encoded()
        .into();
    key.extend(handle);
    key
}

async fn region_of(
    pd: &tonic::transport::Channel,
    cluster_id: u64,
    encoded: &[u8],
) -> PdGetRegionResponse {
    let answer: PdGetRegionResponse = grpc_call(
        pd,
        "/pdpb.PD/GetRegion",
        PdGetRegionRequest {
            header: Some(PdRequestHeader { cluster_id }),
            region_key: encoded.to_vec(),
        },
    )
    .await;
    assert_eq!(
        answer
            .header
            .as_ref()
            .and_then(|header| header.error.clone()),
        None,
        "PD finds the region of the key"
    );
    answer
}

async fn split_region_at(endpoint: &str, row_key: Vec<u8>) {
    let pd = grpc_channel(endpoint).await;
    let members: PdGetMembersResponse =
        grpc_call(&pd, "/pdpb.PD/GetMembers", PdGetMembersRequest::default()).await;
    let cluster_id = members
        .header
        .map(|header| header.cluster_id)
        .expect("PD names its cluster");
    let encoded: Vec<u8> = tikv_client::Key::from(row_key.clone()).to_encoded().into();
    let found = region_of(&pd, cluster_id, &encoded).await;
    let region = found.region.expect("PD knows the region of the key");
    let leader = found.leader.expect("The region has a leader");
    let store: PdGetStoreResponse = grpc_call(
        &pd,
        "/pdpb.PD/GetStore",
        PdGetStoreRequest {
            header: Some(PdRequestHeader { cluster_id }),
            store_id: leader.store_id,
        },
    )
    .await;
    let address = store.store.expect("PD knows the leader's store").address;
    let tikv = grpc_channel(&address).await;
    let split: KvSplitRegionResponse = grpc_call(
        &tikv,
        "/tikvpb.Tikv/SplitRegion",
        KvSplitRegionRequest {
            context: Some(KvContext {
                region_id: region.id,
                region_epoch: region.region_epoch.clone(),
                peer: Some(leader),
            }),
            split_keys: vec![row_key],
            is_raw_kv: false,
        },
    )
    .await;
    assert_eq!(split.region_error, None, "TiKV splits the region");
    assert_eq!(split.regions.len(), 2, "The split leaves two regions");
    for _ in 0..200 {
        let known = region_of(&pd, cluster_id, &encoded).await;
        if known
            .region
            .is_some_and(|region| region.start_key == encoded)
            && known.leader.is_some()
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("PD learns the split within ten seconds");
}

#[tokio::test]
async fn native_a_projected_read_finds_its_records_on_both_sides_of_a_region_split() {
    let setup = setup().await;
    let (endpoint, _) = native_endpoint();
    let records: Vec<Clinic> = (1..=4)
        .map(|number| Clinic {
            id: format!("{}-{number}", setup.scope),
            ..clinic(&setup.scope, number)
        })
        .collect();
    for record in &records {
        create(&setup.engine, &setup.clinics, record)
            .await
            .expect("Create a clinic on either side of the split");
    }
    let ids: Vec<String> = records.iter().map(|record| record.id.clone()).collect();
    let read_all = || {
        let note = setup
            .clinics
            .read_many_fields::<ClinicBasics>(ids.clone(), BASICS, Guard::None);
        setup
            .engine
            .transaction(|tx| async move { tx.batch_get(note).await })
    };
    let before = read_all()
        .await
        .expect("Read the clinics while one region holds them");
    assert_eq!(
        before
            .iter()
            .map(|basics| basics.id.clone())
            .collect::<Vec<_>>(),
        ids,
        "Every clinic answers before the split"
    );
    split_region_at(&endpoint, clinic_row_key(&records[2].id)).await;
    let after = read_all()
        .await
        .expect("A projected read finds the region that holds each key after a split");
    assert_eq!(
        after
            .iter()
            .map(|basics| (
                basics.id.clone(),
                basics.name.clone(),
                basics.status.clone()
            ))
            .collect::<Vec<_>>(),
        records
            .iter()
            .map(|record| (
                record.id.clone(),
                record.name.clone(),
                record.status.clone()
            ))
            .collect::<Vec<_>>(),
        "Clinics on both sides of the split answer their selected fields"
    );
    for record in &records {
        remove_clinic(&setup, &record.id).await;
    }
}
