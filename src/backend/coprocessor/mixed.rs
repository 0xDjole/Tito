use super::{CachedRegion, Context, Coprocessor, MAX_RESPONSE_BYTES, REQUEST_TIMEOUT};
use crate::read::ScanRequest;
use crate::types::TitoKvPair;
use futures::{stream, StreamExt};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use tonic::codegen::http::uri::PathAndQuery;

const BATCH_COMMANDS: &str = "/tikvpb.Tikv/BatchCommands";
const MAX_COMMANDS: usize = 256;
const MAX_KEYS: usize = 1024;
const MAX_PAGE: u32 = 201;

#[derive(Clone, PartialEq, Message)]
struct Outbound {
    #[prost(message, repeated, tag = "1")]
    commands: Vec<Command>,
    #[prost(uint64, repeated, tag = "2")]
    ids: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct Command {
    #[prost(message, optional, tag = "2")]
    scan: Option<Scan>,
    #[prost(message, optional, tag = "7")]
    get: Option<Get>,
}

#[derive(Clone, PartialEq, Message)]
struct Scan {
    #[prost(message, optional, tag = "1")]
    context: Option<Context>,
    #[prost(bytes = "vec", tag = "2")]
    start: Vec<u8>,
    #[prost(uint32, tag = "3")]
    limit: u32,
    #[prost(uint64, tag = "4")]
    version: u64,
    #[prost(bool, tag = "6")]
    reverse: bool,
    #[prost(bytes = "vec", tag = "7")]
    end: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct Get {
    #[prost(message, optional, tag = "1")]
    context: Option<Context>,
    #[prost(bytes = "vec", repeated, tag = "2")]
    keys: Vec<Vec<u8>>,
    #[prost(uint64, tag = "3")]
    version: u64,
}

#[derive(Clone, PartialEq, Message)]
struct Inbound {
    #[prost(message, repeated, tag = "1")]
    replies: Vec<Reply>,
    #[prost(uint64, repeated, tag = "2")]
    ids: Vec<u64>,
}

#[derive(Clone, PartialEq, Message)]
struct Reply {
    #[prost(message, optional, tag = "2")]
    scan: Option<Pairs>,
    #[prost(message, optional, tag = "7")]
    get: Option<Pairs>,
}

#[derive(Clone, PartialEq, Message)]
struct Pairs {
    #[prost(bytes = "vec", optional, tag = "1")]
    region_error: Option<Vec<u8>>,
    #[prost(message, repeated, tag = "2")]
    pairs: Vec<Pair>,
    #[prost(bytes = "vec", optional, tag = "3")]
    scan_error: Option<Vec<u8>>,
    #[prost(bytes = "vec", optional, tag = "5")]
    get_error: Option<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct Pair {
    #[prost(bytes = "vec", optional, tag = "1")]
    error: Option<Vec<u8>>,
    #[prost(bytes = "vec", tag = "2")]
    key: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    value: Vec<u8>,
}

fn boundary(encoded: &[u8]) -> Option<Vec<u8>> {
    let mut decoded = Vec::new();
    let mut chunks = encoded.chunks_exact(9);
    if !chunks.remainder().is_empty() {
        return None;
    }
    while let Some(group) = chunks.next() {
        let length = 8usize.checked_sub((255 - group[8]) as usize)?;
        decoded.extend_from_slice(&group[..length]);
        if length != 8 {
            return (chunks.len() == 0 && group[length..8].iter().all(|byte| *byte == 0))
                .then_some(decoded);
        }
    }
    None
}

fn context(region: &CachedRegion) -> Option<Context> {
    Some(Context {
        region_id: region.id,
        region_epoch: Some(region.epoch.clone()),
        peer: Some(region.leader.clone()),
    })
}

struct Piece {
    region: u64,
    page: Option<usize>,
    command: Command,
}

impl Piece {
    fn checked(&self, reply: Reply) -> Option<Vec<TitoKvPair>> {
        let values = match (&self.command.get, &self.command.scan, reply.get, reply.scan) {
            (Some(get), None, Some(values), None) => {
                if values.pairs.iter().any(|row| !get.keys.contains(&row.key)) {
                    return None;
                }
                values
            }
            (None, Some(scan), None, Some(values)) => {
                let (lower, upper) = if scan.reverse {
                    (&scan.end, &scan.start)
                } else {
                    (&scan.start, &scan.end)
                };
                if values.pairs.len() > scan.limit as usize
                    || values
                        .pairs
                        .iter()
                        .any(|row| &row.key < lower || &row.key >= upper)
                {
                    return None;
                }
                values
            }
            _ => return None,
        };
        if values.region_error.is_some()
            || values.scan_error.is_some()
            || values.get_error.is_some()
        {
            return None;
        }
        values
            .pairs
            .into_iter()
            .map(|pair| pair.error.is_none().then_some((pair.key, pair.value)))
            .collect()
    }
}

fn accept(
    frame: Inbound,
    pending: &mut BTreeSet<u64>,
    pieces: &[Piece],
    output: &mut Vec<(Option<usize>, Vec<TitoKvPair>)>,
) -> Option<()> {
    if frame.ids.len() != frame.replies.len() {
        return None;
    }
    for (id, reply) in frame.ids.into_iter().zip(frame.replies) {
        if !pending.remove(&id) {
            return None;
        }
        let piece = pieces.get(usize::try_from(id).ok()?)?;
        output.push((piece.page, piece.checked(reply)?));
    }
    Some(())
}

impl Coprocessor {
    async fn mixed_store(
        &self,
        store_id: u64,
        ids: &[u64],
        pieces: &[Piece],
    ) -> Option<Vec<(Option<usize>, Vec<TitoKvPair>)>> {
        let batch = Outbound {
            ids: ids.to_vec(),
            commands: ids
                .iter()
                .map(|id| pieces[*id as usize].command.clone())
                .collect(),
        };
        if batch.encoded_len() > 4 * 1024 * 1024 {
            return None;
        }
        let channel = self.store(store_id).await.ok()?;
        let mut client =
            tonic::client::Grpc::new(channel).max_decoding_message_size(MAX_RESPONSE_BYTES);
        client.ready().await.ok()?;
        let stream = stream::iter([batch]).chain(stream::pending());
        let mut request = tonic::Request::new(stream);
        request.set_timeout(REQUEST_TIMEOUT);
        let codec = tonic::codec::ProstCodec::<Outbound, Inbound>::default();
        let mut replies = client
            .streaming(request, PathAndQuery::from_static(BATCH_COMMANDS), codec)
            .await
            .ok()?
            .into_inner();
        let mut pending = ids.iter().copied().collect();
        let mut output = Vec::with_capacity(ids.len());
        while output.len() < ids.len() {
            accept(
                replies.message().await.ok()??,
                &mut pending,
                pieces,
                &mut output,
            )?;
        }
        Some(output)
    }

    pub(crate) async fn mixed(
        &self,
        keys: &[Vec<u8>],
        scans: &[ScanRequest],
        version: u64,
    ) -> Option<(Vec<TitoKvPair>, Vec<Vec<TitoKvPair>>)> {
        if keys.len() > MAX_KEYS
            || scans.is_empty()
            || (keys.is_empty() && scans.len() < 2)
            || scans.len() > MAX_COMMANDS
            || scans
                .iter()
                .any(|scan| scan.limit == 0 || scan.limit > MAX_PAGE)
        {
            return None;
        }
        let mut groups = BTreeMap::new();
        for key in keys {
            let region = self.region(key).await.ok()?;
            groups
                .entry(region.id)
                .or_insert_with(|| (region, Vec::new()))
                .1
                .push(key.clone());
        }
        let mut plans: Vec<(u64, Piece)> = groups
            .into_values()
            .map(|(region, keys)| {
                (
                    region.leader.store_id,
                    Piece {
                        region: region.id,
                        page: None,
                        command: Command {
                            get: Some(Get {
                                context: context(&region),
                                keys,
                                version,
                            }),
                            scan: None,
                        },
                    },
                )
            })
            .collect();
        for (page, scan) in scans.iter().enumerate() {
            let mut lower = scan.start.clone();
            while lower < scan.end {
                if plans.len() >= MAX_COMMANDS {
                    return None;
                }
                let region = self.region(&lower).await.ok()?;
                let upper = if region.end_key.is_empty() {
                    scan.end.clone()
                } else {
                    boundary(&region.end_key)?.min(scan.end.clone())
                };
                if upper <= lower {
                    return None;
                }
                let (start, end) = if scan.reverse {
                    (upper.clone(), lower)
                } else {
                    (lower, upper.clone())
                };
                let request = Scan {
                    context: context(&region),
                    start,
                    end,
                    version,
                    limit: scan.limit,
                    reverse: scan.reverse,
                };
                plans.push((
                    region.leader.store_id,
                    Piece {
                        region: region.id,
                        page: Some(page),
                        command: Command {
                            get: None,
                            scan: Some(request),
                        },
                    },
                ));
                lower = upper;
            }
        }
        let mut stores = HashMap::<u64, Vec<u64>>::new();
        let mut pieces = Vec::new();
        for (store, piece) in plans {
            stores.entry(store).or_default().push(pieces.len() as u64);
            pieces.push(piece);
        }
        let pieces = pieces.as_slice();
        let results = futures::future::join_all(stores.iter().map(|(store, ids)| async move {
            let result =
                tokio::time::timeout(REQUEST_TIMEOUT, self.mixed_store(*store, ids, pieces))
                    .await
                    .ok()
                    .flatten();
            if result.is_none() {
                self.forget_store(*store);
                for id in ids {
                    self.forget_region(pieces[*id as usize].region);
                }
            }
            result
        }))
        .await;
        let mut found = BTreeMap::new();
        let mut pages = vec![BTreeMap::new(); scans.len()];
        for result in results {
            for (index, rows) in result? {
                let target = match index {
                    Some(i) => pages.get_mut(i)?,
                    None => &mut found,
                };
                for (key, value) in rows {
                    if target.insert(key, value).is_some() {
                        return None;
                    }
                }
            }
        }
        let pages = pages
            .into_iter()
            .zip(scans)
            .map(|(page, scan)| {
                let limit = scan.limit as usize;
                if scan.reverse {
                    page.into_iter().rev().take(limit).collect()
                } else {
                    page.into_iter().take(limit).collect()
                }
            })
            .collect();
        Some((found.into_iter().collect(), pages))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn region_ends_are_decoded_only_when_complete() {
        for n in 0..50 {
            let raw = vec![n; n as usize];
            let encoded: Vec<u8> = tikv_client::Key::from(raw.clone()).to_encoded().into();
            assert_eq!(boundary(&encoded), Some(raw));
            assert_eq!(boundary(&encoded[1..]), None);
        }
    }

    #[test]
    fn replies_are_bound_to_ids_and_locked_or_incomplete_reads_fail() {
        let pieces = (0..2)
            .map(|i| Piece {
                region: i,
                page: Some(i as usize),
                command: Command {
                    scan: Some(Scan {
                        start: vec![0],
                        end: vec![8],
                        limit: 1,
                        ..Default::default()
                    }),
                    get: None,
                },
            })
            .collect::<Vec<_>>();
        let frame = |id, err| Inbound {
            ids: vec![id],
            replies: vec![Reply {
                get: None,
                scan: Some(Pairs {
                    pairs: vec![Pair {
                        error: err,
                        key: vec![1],
                        value: vec![2],
                    }],
                    ..Default::default()
                }),
            }],
        };
        let mut pending = BTreeSet::from([0, 1]);
        let mut output = Vec::new();
        accept(frame(1, None), &mut pending, &pieces, &mut output).unwrap();
        assert_eq!(output[0].0, Some(1));
        assert_eq!(pending, BTreeSet::from([0]));
        assert!(accept(frame(1, None), &mut pending, &pieces, &mut output).is_none());
        assert!(accept(frame(0, Some(vec![1])), &mut pending, &pieces, &mut output).is_none());
        assert_eq!(output.len(), 1);
    }
}
