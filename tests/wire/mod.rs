use std::time::{Duration, Instant};
use tito::backend::tikv::TiKVBackend;
use tito::{Batch, TitoEngine, TitoError};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Traffic {
    pub from_tikv: u64,
    pub to_tikv: u64,
    pub requests: u64,
}

async fn traffic() -> Traffic {
    let address = std::env::var("TITO_NATIVE_WIRE_URI")
        .expect("TITO_NATIVE_WIRE_URI must name the byte counter in front of the run's TiKV");
    let mut stream = TcpStream::connect(&address)
        .await
        .expect("Reach the byte counter");
    let mut line = String::new();
    stream
        .read_to_string(&mut line)
        .await
        .expect("Read the byte counter");
    let numbers = line
        .split_whitespace()
        .map(|number| number.parse::<u64>().expect("A counter is a number"))
        .collect::<Vec<_>>();
    Traffic {
        from_tikv: numbers[0],
        to_tikv: numbers[1],
        requests: numbers[2],
    }
}

#[allow(dead_code)]
pub async fn traffic_snapshot() -> Traffic {
    traffic().await
}

pub async fn measured<B>(engine: &TiKVBackend, note: B) -> (B::Output, Traffic, Duration)
where
    B: Batch<Error = TitoError> + Clone,
{
    let before = traffic().await;
    let started = Instant::now();
    let answer = engine
        .transaction(move |tx| async move { tx.batch_get(note).await })
        .await
        .expect("Read through the counted wire");
    let took = started.elapsed();
    let after = traffic().await;
    (
        answer,
        Traffic {
            from_tikv: after.from_tikv - before.from_tikv,
            to_tikv: after.to_tikv - before.to_tikv,
            requests: after.requests - before.requests,
        },
        took,
    )
}

fn median(mut values: Vec<u64>) -> u64 {
    values.sort_unstable();
    values[values.len() / 2]
}

pub fn middle(traffic: &[Traffic]) -> Traffic {
    Traffic {
        from_tikv: median(traffic.iter().map(|one| one.from_tikv).collect()),
        to_tikv: median(traffic.iter().map(|one| one.to_tikv).collect()),
        requests: median(traffic.iter().map(|one| one.requests).collect()),
    }
}
