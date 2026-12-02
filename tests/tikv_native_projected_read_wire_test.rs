mod native;
mod wire;

use native::{create, native_endpoint, native_engine, read, remove};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tito::backend::tikv::TiKVBackend;
use tito::{Guard, TitoEngine, TitoIndex, TitoModel, TitoModelTrait, TitoStorage};
use uuid::Uuid;
use wire::{measured, middle, Traffic};

const WIRE_TABLE: i64 = 9_002;
const BASICS: &[&str] = &["id", "name", "status"];
const ROUNDS: usize = 9;
const TIMED_ROUNDS: usize = 200;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum WireStatus {
    Active,
    Deleting,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum WireSubdomains {
    None,
    Domain {
        domain: String,
        reserved_keys: Vec<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireNetwork {
    id: String,
    name: String,
    status: WireStatus,
    subdomains: WireSubdomains,
    created_at: i64,
    updated_at: i64,
}

impl TitoModelTrait for WireNetwork {
    fn indexes(&self) -> Vec<TitoIndex> {
        Vec::new()
    }

    fn table() -> String {
        "projected-wire-network".into()
    }

    fn id(&self) -> String {
        self.id.clone()
    }

    fn storage() -> TitoStorage {
        TitoStorage::Row {
            table_id: WIRE_TABLE,
        }
    }
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct WireBasics {
    id: String,
    name: String,
    status: WireStatus,
}

fn percentile(values: &mut [Duration], share: f64) -> Duration {
    values.sort_unstable();
    let index = ((values.len() as f64 * share).ceil() as usize).clamp(1, values.len()) - 1;
    values[index]
}

struct Sample {
    full: Traffic,
    basics: Traffic,
}

async fn sample(
    engine: &TiKVBackend,
    networks: &TitoModel<TiKVBackend, WireNetwork>,
    network: &WireNetwork,
) -> Sample {
    let mut full = Vec::new();
    let mut basics = Vec::new();
    for _ in 0..ROUNDS {
        let (whole, traffic, _) = measured(engine, networks.read(&network.id, Guard::None)).await;
        assert_eq!(&whole, network, "The full read returns the whole network");
        full.push(traffic);
        let (fields, traffic, _) = measured(
            engine,
            networks.read_fields::<WireBasics>(&network.id, BASICS, Guard::None),
        )
        .await;
        assert_eq!(
            fields,
            WireBasics {
                id: network.id.clone(),
                name: network.name.clone(),
                status: network.status.clone(),
            },
            "The basics read agrees with the full read"
        );
        basics.push(traffic);
    }
    Sample {
        full: middle(&full),
        basics: middle(&basics),
    }
}

async fn timed(
    engine: &TiKVBackend,
    networks: &TitoModel<TiKVBackend, WireNetwork>,
    id: &str,
) -> (Duration, Duration, Duration, Duration) {
    let mut full = Vec::with_capacity(TIMED_ROUNDS);
    let mut basics = Vec::with_capacity(TIMED_ROUNDS);
    for _ in 0..TIMED_ROUNDS {
        full.push(measured(engine, networks.read(id, Guard::None)).await.2);
        basics.push(
            measured(
                engine,
                networks.read_fields::<WireBasics>(id, BASICS, Guard::None),
            )
            .await
            .2,
        );
    }
    (
        percentile(&mut full, 0.5),
        percentile(&mut full, 0.95),
        percentile(&mut basics, 0.5),
        percentile(&mut basics, 0.95),
    )
}

#[tokio::test]
async fn native_the_bytes_of_a_projected_read_stay_flat_while_the_full_read_grows() {
    let (endpoint, run_id) = native_endpoint();
    let engine = native_engine(endpoint).await;
    let networks = engine.clone().model::<WireNetwork>();
    let small = WireNetwork {
        id: Uuid::new_v4().to_string(),
        name: format!("Sinapsa {run_id}"),
        status: WireStatus::Active,
        subdomains: WireSubdomains::Domain {
            domain: "sinapsa.ba".to_string(),
            reserved_keys: ["admin", "klinika", "api", "www", "app", "widget"]
                .iter()
                .map(|key| key.to_string())
                .collect(),
        },
        created_at: 1,
        updated_at: 1,
    };
    create(&engine, &networks, &small)
        .await
        .expect("Create the network");
    for _ in 0..3 {
        sample(&engine, &networks, &small).await;
    }
    let before = sample(&engine, &networks, &small).await;
    let (small_full_p50, small_full_p95, small_basics_p50, small_basics_p95) =
        timed(&engine, &networks, &small.id).await;
    let large = WireNetwork {
        subdomains: WireSubdomains::Domain {
            domain: "sinapsa.ba".to_string(),
            reserved_keys: (0..20_000)
                .map(|key| format!("reserved-clinic-key-{key:06}"))
                .collect(),
        },
        updated_at: 2,
        ..small.clone()
    };
    engine
        .transaction(|tx| {
            let networks = networks.clone();
            let large = large.clone();
            async move {
                let old = tx.batch_get(networks.read(&large.id, Guard::None)).await?;
                networks.update(&old, &large, &tx).await
            }
        })
        .await
        .expect("Enlarge the reserved keys");
    let after = sample(&engine, &networks, &large).await;
    let (large_full_p50, large_full_p95, large_basics_p50, large_basics_p95) =
        timed(&engine, &networks, &large.id).await;
    println!(
        "wire small: full {} bytes from TiKV in {} request(s), basics {} bytes in {} request(s)",
        before.full.from_tikv,
        before.full.requests,
        before.basics.from_tikv,
        before.basics.requests
    );
    println!(
        "wire large: full {} bytes from TiKV in {} request(s), basics {} bytes in {} request(s)",
        after.full.from_tikv, after.full.requests, after.basics.from_tikv, after.basics.requests
    );
    println!(
        "wire requests to TiKV: small full {} bytes, small basics {} bytes, large full {} bytes, large basics {} bytes",
        before.full.to_tikv, before.basics.to_tikv, after.full.to_tikv, after.basics.to_tikv
    );
    println!(
        "latency over {TIMED_ROUNDS} reads each: small full p50 {:?} p95 {:?}, small basics p50 {:?} p95 {:?}; large full p50 {:?} p95 {:?}, large basics p50 {:?} p95 {:?}",
        small_full_p50,
        small_full_p95,
        small_basics_p50,
        small_basics_p95,
        large_full_p50,
        large_full_p95,
        large_basics_p50,
        large_basics_p95
    );
    for (traffic, what) in [
        (before.full, "small full read"),
        (before.basics, "small basics read"),
        (after.full, "large full read"),
        (after.basics, "large basics read"),
    ] {
        assert_eq!(traffic.requests, 1, "A {what} sends one request to TiKV");
    }
    assert!(
        after.full.from_tikv >= before.full.from_tikv + 400_000,
        "The full read carries the enlarged reserved keys: {} then {} bytes",
        before.full.from_tikv,
        after.full.from_tikv
    );
    assert!(
        after.basics.from_tikv <= before.basics.from_tikv + 16
            && before.basics.from_tikv <= after.basics.from_tikv + 16,
        "The basics read stays the same size: {} then {} bytes",
        before.basics.from_tikv,
        after.basics.from_tikv
    );
    assert!(
        after.basics.from_tikv * 100 < after.full.from_tikv,
        "The basics read carries a small part of the large network: {} of {} bytes",
        after.basics.from_tikv,
        after.full.from_tikv
    );
    remove(&engine, &networks, &large.id)
        .await
        .expect("Remove the network");
    assert_eq!(
        read(&engine, &networks, &large.id)
            .await
            .expect("Read the removed network"),
        None
    );
}
