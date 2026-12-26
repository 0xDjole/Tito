mod native;
mod wire;

use native::{create, native_endpoint, native_engine, read, remove};
use serde::{Deserialize, Serialize};
use tito::backend::tikv::TiKVBackend;
use tito::{
    Guard, TitoEngine, TitoError, TitoIndex, TitoIndexField, TitoIndexValue, TitoModel,
    TitoModelTrait,
};
use uuid::Uuid;
use wire::{measured, middle, Traffic};

const ID_BY_DOMAIN: &str = "unique-id-wire-by-domain";
const COPY_BY_DOMAIN: &str = "unique-id-wire-copy-by-domain";
const ROUNDS: usize = 9;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireDomain {
    id: String,
    domain: String,
    name: String,
    reserved_keys: Vec<String>,
}

impl TitoModelTrait for WireDomain {
    fn indexes(&self) -> Vec<TitoIndex> {
        vec![
            TitoIndex {
                name: ID_BY_DOMAIN,
                fields: vec![TitoIndexField::Text(self.domain.clone())],
                value: TitoIndexValue::KeysOnly,
                unique: true,
            },
            TitoIndex {
                name: COPY_BY_DOMAIN,
                fields: vec![TitoIndexField::Text(self.domain.clone())],
                value: TitoIndexValue::Full,
                unique: true,
            },
        ]
    }

    fn table() -> String {
        "unique-id-wire-domain".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }
}

struct Sample {
    id: Traffic,
    copy: Traffic,
}

async fn sample(
    engine: &TiKVBackend,
    domains: &TitoModel<TiKVBackend, WireDomain>,
    record: &WireDomain,
) -> Sample {
    let mut id = Vec::new();
    let mut copy = Vec::new();
    for _ in 0..ROUNDS {
        let (found, traffic, _) = measured(
            engine,
            domains
                .read_unique_id_maybe(
                    ID_BY_DOMAIN,
                    vec![TitoIndexField::Text(record.domain.clone())],
                    Guard::None,
                )
                .map(|found| {
                    found.ok_or_else(|| {
                        TitoError::NotFound(format!(
                            "No record found for unique index '{ID_BY_DOMAIN}'"
                        ))
                    })
                }),
        )
        .await;
        assert_eq!(found, record.id, "The id lookup names the record");
        id.push(traffic);
        let (found, traffic, _) = measured(
            engine,
            domains.read_unique(
                COPY_BY_DOMAIN,
                vec![TitoIndexField::Text(record.domain.clone())],
                Guard::None,
            ),
        )
        .await;
        assert_eq!(
            &found, record,
            "The full-copy lookup returns the whole record"
        );
        copy.push(traffic);
    }
    Sample {
        id: middle(&id),
        copy: middle(&copy),
    }
}

#[tokio::test]
async fn native_the_bytes_of_an_id_lookup_stay_flat_while_the_record_grows() {
    let (endpoint, run_id) = native_endpoint();
    let engine = native_engine(endpoint).await;
    let domains = engine.clone().model::<WireDomain>();
    let small = WireDomain {
        id: Uuid::new_v4().to_string(),
        domain: format!("{run_id}-{}.example", Uuid::new_v4()),
        name: "Sinapsa".to_string(),
        reserved_keys: ["admin", "klinika", "api", "www", "app", "widget"]
            .iter()
            .map(|key| key.to_string())
            .collect(),
    };
    create(&engine, &domains, &small)
        .await
        .expect("Create the record");
    for _ in 0..3 {
        sample(&engine, &domains, &small).await;
    }
    let before = sample(&engine, &domains, &small).await;
    let large = WireDomain {
        reserved_keys: (0..20_000)
            .map(|key| format!("reserved-clinic-key-{key:06}"))
            .collect(),
        ..small.clone()
    };
    engine
        .transaction(|tx| {
            let domains = domains.clone();
            let large = large.clone();
            async move {
                let old = tx.batch_get(domains.read(&large.id, Guard::None)).await?;
                domains.update(&old, &large, &tx).await
            }
        })
        .await
        .expect("Enlarge the reserved keys");
    let after = sample(&engine, &domains, &large).await;
    println!(
        "unique id wire small: id lookup {} bytes from TiKV in {} request(s), full-copy lookup {} bytes in {} request(s)",
        before.id.from_tikv, before.id.requests, before.copy.from_tikv, before.copy.requests
    );
    println!(
        "unique id wire large: id lookup {} bytes from TiKV in {} request(s), full-copy lookup {} bytes in {} request(s)",
        after.id.from_tikv, after.id.requests, after.copy.from_tikv, after.copy.requests
    );
    println!(
        "unique id wire requests to TiKV: small id {} bytes, small copy {} bytes, large id {} bytes, large copy {} bytes",
        before.id.to_tikv, before.copy.to_tikv, after.id.to_tikv, after.copy.to_tikv
    );
    for (traffic, what) in [
        (before.id, "small id lookup"),
        (before.copy, "small full-copy lookup"),
        (after.id, "large id lookup"),
        (after.copy, "large full-copy lookup"),
    ] {
        assert_eq!(traffic.requests, 1, "A {what} sends one request to TiKV");
    }
    assert!(
        after.copy.from_tikv >= before.copy.from_tikv + 400_000,
        "The full-copy lookup carries the enlarged reserved keys: {} then {} bytes",
        before.copy.from_tikv,
        after.copy.from_tikv
    );
    assert!(
        after.id.from_tikv <= before.id.from_tikv + 16
            && before.id.from_tikv <= after.id.from_tikv + 16,
        "The id lookup stays the same size: {} then {} bytes",
        before.id.from_tikv,
        after.id.from_tikv
    );
    assert!(
        after.id.from_tikv * 100 < after.copy.from_tikv,
        "The id lookup carries a small part of the large record: {} of {} bytes",
        after.id.from_tikv,
        after.copy.from_tikv
    );
    remove(&engine, &domains, &large.id)
        .await
        .expect("Remove the record");
    assert_eq!(
        read(&engine, &domains, &large.id)
            .await
            .expect("Read the removed record"),
        None
    );
}
