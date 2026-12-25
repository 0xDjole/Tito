use crate::error::TitoError;
use crate::read::ScanRequest;
use crate::types::TitoKvPair;
use futures::{stream, StreamExt};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Mutex;
use std::time::Duration;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint};

const GET_MEMBERS: &str = "/pdpb.PD/GetMembers";
const GET_REGION: &str = "/pdpb.PD/GetRegion";
const GET_STORE: &str = "/pdpb.PD/GetStore";
const BATCH_COMMANDS: &str = "/tikvpb.Tikv/BatchCommands";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const MAX_COMMANDS: usize = 256;
const MAX_KEYS: usize = 1024;
const MAX_PAGE: u32 = 201;

#[derive(Clone, PartialEq, Message)]
struct RegionEpoch {
    #[prost(uint64, tag = "1")]
    conf_ver: u64,
    #[prost(uint64, tag = "2")]
    version: u64,
}

#[derive(Clone, PartialEq, Message)]
struct Peer {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(uint64, tag = "2")]
    store_id: u64,
}

#[derive(Clone, PartialEq, Message)]
struct Region {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(bytes = "vec", tag = "2")]
    start_key: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    end_key: Vec<u8>,
    #[prost(message, optional, tag = "4")]
    region_epoch: Option<RegionEpoch>,
    #[prost(message, repeated, tag = "5")]
    peers: Vec<Peer>,
}

#[derive(Clone, PartialEq, Message)]
struct Context {
    #[prost(uint64, tag = "1")]
    region_id: u64,
    #[prost(message, optional, tag = "2")]
    region_epoch: Option<RegionEpoch>,
    #[prost(message, optional, tag = "3")]
    peer: Option<Peer>,
}

#[derive(Clone, PartialEq, Message)]
struct RequestHeader {
    #[prost(uint64, tag = "1")]
    cluster_id: u64,
}

#[derive(Clone, PartialEq, Message)]
struct PdError {
    #[prost(int32, tag = "1")]
    r#type: i32,
    #[prost(string, tag = "2")]
    message: String,
}

#[derive(Clone, PartialEq, Message)]
struct ResponseHeader {
    #[prost(uint64, tag = "1")]
    cluster_id: u64,
    #[prost(message, optional, tag = "2")]
    error: Option<PdError>,
}

#[derive(Clone, PartialEq, Message)]
struct Member {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(uint64, tag = "2")]
    member_id: u64,
    #[prost(string, repeated, tag = "4")]
    client_urls: Vec<String>,
}

#[derive(Clone, PartialEq, Message)]
struct GetMembersRequest {
    #[prost(message, optional, tag = "1")]
    header: Option<RequestHeader>,
}

#[derive(Clone, PartialEq, Message)]
struct GetMembersResponse {
    #[prost(message, optional, tag = "1")]
    header: Option<ResponseHeader>,
    #[prost(message, repeated, tag = "2")]
    members: Vec<Member>,
    #[prost(message, optional, tag = "3")]
    leader: Option<Member>,
}

#[derive(Clone, PartialEq, Message)]
struct GetRegionRequest {
    #[prost(message, optional, tag = "1")]
    header: Option<RequestHeader>,
    #[prost(bytes = "vec", tag = "2")]
    region_key: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct GetRegionResponse {
    #[prost(message, optional, tag = "1")]
    header: Option<ResponseHeader>,
    #[prost(message, optional, tag = "2")]
    region: Option<Region>,
    #[prost(message, optional, tag = "3")]
    leader: Option<Peer>,
}

#[derive(Clone, PartialEq, Message)]
struct Store {
    #[prost(uint64, tag = "1")]
    id: u64,
    #[prost(string, tag = "2")]
    address: String,
}

#[derive(Clone, PartialEq, Message)]
struct GetStoreRequest {
    #[prost(message, optional, tag = "1")]
    header: Option<RequestHeader>,
    #[prost(uint64, tag = "2")]
    store_id: u64,
}

#[derive(Clone, PartialEq, Message)]
struct GetStoreResponse {
    #[prost(message, optional, tag = "1")]
    header: Option<ResponseHeader>,
    #[prost(message, optional, tag = "2")]
    store: Option<Store>,
}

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

#[derive(Clone)]
struct CachedRegion {
    id: u64,
    start_key: Vec<u8>,
    end_key: Vec<u8>,
    epoch: RegionEpoch,
    leader: Peer,
}

impl CachedRegion {
    fn holds(&self, key: &[u8]) -> bool {
        self.start_key.as_slice() <= key
            && (self.end_key.is_empty() || key < self.end_key.as_slice())
    }
}

#[derive(Clone)]
struct Pd {
    cluster_id: u64,
    channel: Channel,
}

#[derive(Default)]
struct Routes {
    pd: Option<Pd>,
    regions: BTreeMap<Vec<u8>, CachedRegion>,
    stores: HashMap<u64, Channel>,
}

pub(crate) struct BatchClient {
    endpoints: Vec<String>,
    routes: Mutex<Routes>,
}

fn url(endpoint: &str) -> String {
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_string()
    } else {
        format!("http://{endpoint}")
    }
}

fn channel(endpoint: &str) -> Result<Channel, TitoError> {
    let endpoint = Endpoint::from_shared(url(endpoint)).map_err(|error| {
        TitoError::ConnectionFailed(format!("Invalid TiKV endpoint '{endpoint}': {error}"))
    })?;
    Ok(endpoint
        .tcp_keepalive(Some(Duration::from_secs(10)))
        .keep_alive_timeout(Duration::from_secs(3))
        .connect_lazy())
}

async fn unary<Q, R>(channel: &Channel, path: &'static str, request: Q) -> Result<R, tonic::Status>
where
    Q: Message + Send + 'static,
    R: Message + Default + Send + 'static,
{
    let mut grpc =
        tonic::client::Grpc::new(channel.clone()).max_decoding_message_size(MAX_RESPONSE_BYTES);
    grpc.ready()
        .await
        .map_err(|error| tonic::Status::unavailable(error.to_string()))?;
    let mut request = tonic::Request::new(request);
    request.set_timeout(REQUEST_TIMEOUT);
    let codec = tonic::codec::ProstCodec::<Q, R>::default();
    Ok(grpc
        .unary(request, PathAndQuery::from_static(path), codec)
        .await?
        .into_inner())
}

fn pd_failed(what: &str, error: impl std::fmt::Display) -> TitoError {
    TitoError::ConnectionFailed(format!("PD {what} failed: {error}"))
}

fn header_error(header: &Option<ResponseHeader>) -> Option<String> {
    header
        .as_ref()
        .and_then(|header| header.error.as_ref())
        .map(|error| error.message.clone())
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

impl BatchClient {
    pub(crate) fn new(endpoints: Vec<String>) -> Self {
        Self {
            endpoints,
            routes: Mutex::new(Routes::default()),
        }
    }

    fn routes(&self) -> std::sync::MutexGuard<'_, Routes> {
        self.routes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    async fn members(endpoint: &str) -> Result<(Channel, GetMembersResponse), TitoError> {
        let channel = channel(endpoint)?;
        let members: GetMembersResponse =
            unary(&channel, GET_MEMBERS, GetMembersRequest::default())
                .await
                .map_err(|error| pd_failed("member lookup", error))?;
        if let Some(error) = header_error(&members.header) {
            return Err(pd_failed("member lookup", error));
        }
        Ok((channel, members))
    }

    async fn pd(&self) -> Result<Pd, TitoError> {
        if let Some(pd) = self.routes().pd.clone() {
            return Ok(pd);
        }
        let mut last = pd_failed("connection", "no endpoint answered");
        for endpoint in &self.endpoints {
            let (channel, members) = match Self::members(endpoint).await {
                Ok(answer) => answer,
                Err(error) => {
                    last = error;
                    continue;
                }
            };
            let cluster_id = members
                .header
                .as_ref()
                .map(|header| header.cluster_id)
                .unwrap_or_default();
            let Some(leader) = members.leader else {
                last = pd_failed("member lookup", "no leader");
                continue;
            };
            let channel = match leader
                .client_urls
                .iter()
                .any(|leader| *leader == url(endpoint))
            {
                true => channel,
                false => match leader.client_urls.first() {
                    Some(leader) => Self::members(leader).await?.0,
                    None => {
                        last = pd_failed("member lookup", "a leader without a URL");
                        continue;
                    }
                },
            };
            let pd = Pd {
                cluster_id,
                channel,
            };
            self.routes().pd = Some(pd.clone());
            return Ok(pd);
        }
        Err(last)
    }

    async fn ask_pd<Q, R>(
        &self,
        path: &'static str,
        request: impl Fn(RequestHeader) -> Q,
    ) -> Result<R, TitoError>
    where
        Q: Message + Send + 'static,
        R: Message + Default + Send + 'static,
    {
        let mut failure = pd_failed("request", "not sent");
        for _ in 0..2 {
            let pd = self.pd().await?;
            let header = RequestHeader {
                cluster_id: pd.cluster_id,
            };
            match unary(&pd.channel, path, request(header)).await {
                Ok(answer) => return Ok(answer),
                Err(error) => {
                    self.routes().pd = None;
                    failure = pd_failed(path, error);
                }
            }
        }
        Err(failure)
    }

    async fn region(&self, key: &[u8]) -> Result<CachedRegion, TitoError> {
        let encoded: Vec<u8> = tikv_client::Key::from(key.to_vec()).to_encoded().into();
        {
            let routes = self.routes();
            if let Some((_, region)) = routes.regions.range(..=encoded.clone()).next_back() {
                if region.holds(&encoded) {
                    return Ok(region.clone());
                }
            }
        }
        let answer: GetRegionResponse = self
            .ask_pd(GET_REGION, |header| GetRegionRequest {
                header: Some(header),
                region_key: encoded.clone(),
            })
            .await?;
        if let Some(error) = header_error(&answer.header) {
            return Err(pd_failed("region lookup", error));
        }
        let (Some(region), Some(leader)) = (answer.region, answer.leader) else {
            return Err(TitoError::Retryable(
                "PD knows no region with a leader for a batch read".to_string(),
            ));
        };
        let cached = CachedRegion {
            id: region.id,
            start_key: region.start_key,
            end_key: region.end_key,
            epoch: region.region_epoch.unwrap_or_default(),
            leader,
        };
        let mut routes = self.routes();
        routes.regions.retain(|_, held| {
            let before = !held.end_key.is_empty() && held.end_key <= cached.start_key;
            let after = !cached.end_key.is_empty() && cached.end_key <= held.start_key;
            before || after
        });
        routes
            .regions
            .insert(cached.start_key.clone(), cached.clone());
        Ok(cached)
    }

    async fn store(&self, store_id: u64) -> Result<Channel, TitoError> {
        if let Some(channel) = self.routes().stores.get(&store_id) {
            return Ok(channel.clone());
        }
        let answer: GetStoreResponse = self
            .ask_pd(GET_STORE, |header| GetStoreRequest {
                header: Some(header),
                store_id,
            })
            .await?;
        if let Some(error) = header_error(&answer.header) {
            return Err(pd_failed("store lookup", error));
        }
        let store = answer
            .store
            .ok_or_else(|| pd_failed("store lookup", format!("no store {store_id}")))?;
        let channel = channel(&store.address)?;
        self.routes().stores.insert(store_id, channel.clone());
        Ok(channel)
    }

    fn forget_region(&self, id: u64) {
        self.routes().regions.retain(|_, region| region.id != id);
    }

    fn forget_store(&self, id: u64) {
        self.routes().stores.remove(&id);
    }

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
