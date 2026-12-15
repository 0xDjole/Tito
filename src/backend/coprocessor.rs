mod mixed;
use crate::error::TitoError;
use crate::row::{json_path, projected_rows, ProjectedRow, DOCUMENT_COLUMN, ID_COLUMN};
use crate::utils::key_after_bytes;
use prost::Message;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;
use std::time::Duration;
use tikv_client::{ProtoLockInfo, ProtoRegionError};
use tokio::time::sleep;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::transport::{Channel, Endpoint};

const GET_MEMBERS: &str = "/pdpb.PD/GetMembers";
const GET_REGION: &str = "/pdpb.PD/GetRegion";
const GET_STORE: &str = "/pdpb.PD/GetStore";
const COPROCESSOR: &str = "/tikvpb.Tikv/Coprocessor";

const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_RESPONSE_BYTES: usize = 32 * 1024 * 1024;
const ROUTE_ATTEMPTS: u32 = 10;
const ROUTE_BACKOFF_MS: u64 = 2;
const ROUTE_BACKOFF_MAX_MS: u64 = 500;

const REQUEST_DAG: i64 = 103;
const EXEC_TABLE_SCAN: i32 = 0;
const EXEC_PROJECTION: i32 = 11;
const EXPR_STRING: i32 = 5;
const EXPR_COLUMN: i32 = 201;
const EXPR_FUNCTION: i32 = 10000;
const JSON_EXTRACT: i32 = 5001;
const ENCODE_DEFAULT: i32 = 0;
const TYPE_VARCHAR: i32 = 15;
const TYPE_STRING: i32 = 253;
const TYPE_JSON: i32 = 245;
const FLAG_NOT_NULL: i32 = 1;
const FLAG_PRIMARY_KEY: i32 = 2;
const COLLATE_BINARY: i32 = 63;
const COLLATE_UTF8MB4_BIN: i32 = 46;

#[derive(Clone, PartialEq, Message)]
struct KeyRange {
    #[prost(bytes = "vec", tag = "1")]
    start: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    end: Vec<u8>,
}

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
struct CoprocessorRequest {
    #[prost(message, optional, tag = "1")]
    context: Option<Context>,
    #[prost(int64, tag = "2")]
    tp: i64,
    #[prost(bytes = "vec", tag = "3")]
    data: Vec<u8>,
    #[prost(message, repeated, tag = "4")]
    ranges: Vec<KeyRange>,
    #[prost(uint64, tag = "7")]
    start_ts: u64,
}

#[derive(Clone, PartialEq, Message)]
struct CoprocessorResponse {
    #[prost(bytes = "vec", tag = "1")]
    data: Vec<u8>,
    #[prost(message, optional, tag = "2")]
    region_error: Option<ProtoRegionError>,
    #[prost(message, optional, tag = "3")]
    locked: Option<ProtoLockInfo>,
    #[prost(string, tag = "4")]
    other_error: String,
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
struct FieldType {
    #[prost(int32, tag = "1")]
    tp: i32,
    #[prost(uint32, tag = "2")]
    flag: u32,
    #[prost(int32, tag = "3")]
    flen: i32,
    #[prost(int32, tag = "4")]
    decimal: i32,
    #[prost(int32, tag = "5")]
    collate: i32,
    #[prost(string, tag = "6")]
    charset: String,
}

#[derive(Clone, PartialEq, Message)]
struct Expr {
    #[prost(int32, tag = "1")]
    tp: i32,
    #[prost(bytes = "vec", tag = "2")]
    val: Vec<u8>,
    #[prost(message, repeated, tag = "3")]
    children: Vec<Expr>,
    #[prost(int32, tag = "4")]
    sig: i32,
    #[prost(message, optional, tag = "5")]
    field_type: Option<FieldType>,
}

#[derive(Clone, PartialEq, Message)]
struct ColumnInfo {
    #[prost(int64, tag = "1")]
    column_id: i64,
    #[prost(int32, tag = "2")]
    tp: i32,
    #[prost(int32, tag = "3")]
    collation: i32,
    #[prost(int32, tag = "4")]
    column_len: i32,
    #[prost(int32, tag = "5")]
    decimal: i32,
    #[prost(int32, tag = "6")]
    flag: i32,
    #[prost(bool, tag = "21")]
    pk_handle: bool,
}

#[derive(Clone, PartialEq, Message)]
struct TableScan {
    #[prost(int64, tag = "1")]
    table_id: i64,
    #[prost(message, repeated, tag = "2")]
    columns: Vec<ColumnInfo>,
    #[prost(bool, tag = "3")]
    desc: bool,
    #[prost(int64, repeated, packed = "false", tag = "4")]
    primary_column_ids: Vec<i64>,
}

#[derive(Clone, PartialEq, Message)]
struct Projection {
    #[prost(message, repeated, tag = "1")]
    exprs: Vec<Expr>,
}

#[derive(Clone, PartialEq, Message)]
struct Executor {
    #[prost(int32, tag = "1")]
    tp: i32,
    #[prost(message, optional, tag = "2")]
    tbl_scan: Option<TableScan>,
    #[prost(message, optional, tag = "13")]
    projection: Option<Projection>,
}

#[derive(Clone, PartialEq, Message)]
struct DagRequest {
    #[prost(message, repeated, tag = "2")]
    executors: Vec<Executor>,
    #[prost(int64, tag = "3")]
    time_zone_offset: i64,
    #[prost(uint64, tag = "4")]
    flags: u64,
    #[prost(uint32, repeated, packed = "false", tag = "5")]
    output_offsets: Vec<u32>,
    #[prost(int32, tag = "8")]
    encode_type: i32,
}

#[derive(Clone, PartialEq, Message)]
struct SelectError {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    msg: String,
}

#[derive(Clone, PartialEq, Message)]
struct Chunk {
    #[prost(bytes = "vec", tag = "3")]
    rows_data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
struct SelectResponse {
    #[prost(message, optional, tag = "1")]
    error: Option<SelectError>,
    #[prost(message, repeated, tag = "3")]
    chunks: Vec<Chunk>,
    #[prost(int32, tag = "9")]
    encode_type: i32,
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

pub(crate) enum Projected {
    Rows(Vec<ProjectedRow>),
    Locked(ProtoLockInfo),
}

enum Sent {
    Rows(Vec<ProjectedRow>),
    Locked(ProtoLockInfo),
    Again(Missed),
}

enum Missed {
    Region(ProtoRegionError),
    Store(String),
}

pub(crate) struct Coprocessor {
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

fn backoff(attempt: u32) -> Duration {
    Duration::from_millis((ROUTE_BACKOFF_MS << attempt.min(10)).min(ROUTE_BACKOFF_MAX_MS))
}

fn column_ref(offset: i64, field_type: FieldType) -> Expr {
    Expr {
        tp: EXPR_COLUMN,
        val: ((offset as u64) ^ (1 << 63)).to_be_bytes().to_vec(),
        field_type: Some(field_type),
        ..Default::default()
    }
}

fn text_type() -> FieldType {
    FieldType {
        tp: TYPE_VARCHAR,
        flag: (FLAG_NOT_NULL | FLAG_PRIMARY_KEY) as u32,
        collate: COLLATE_BINARY,
        ..Default::default()
    }
}

fn json_type() -> FieldType {
    FieldType {
        tp: TYPE_JSON,
        collate: COLLATE_BINARY,
        ..Default::default()
    }
}

fn dag(table_id: i64, paths: &[String]) -> Vec<u8> {
    let columns = vec![
        ColumnInfo {
            column_id: ID_COLUMN,
            tp: TYPE_VARCHAR,
            collation: COLLATE_BINARY,
            flag: FLAG_NOT_NULL | FLAG_PRIMARY_KEY,
            ..Default::default()
        },
        ColumnInfo {
            column_id: DOCUMENT_COLUMN,
            tp: TYPE_JSON,
            collation: COLLATE_BINARY,
            flag: FLAG_NOT_NULL,
            ..Default::default()
        },
    ];
    let mut exprs = vec![column_ref(0, text_type())];
    for path in paths {
        exprs.push(Expr {
            tp: EXPR_FUNCTION,
            sig: JSON_EXTRACT,
            field_type: Some(json_type()),
            children: vec![
                column_ref(1, json_type()),
                Expr {
                    tp: EXPR_STRING,
                    val: json_path(path).into_bytes(),
                    field_type: Some(FieldType {
                        tp: TYPE_STRING,
                        flag: FLAG_NOT_NULL as u32,
                        collate: COLLATE_UTF8MB4_BIN,
                        charset: "utf8mb4".to_string(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ],
            ..Default::default()
        });
    }
    DagRequest {
        executors: vec![
            Executor {
                tp: EXEC_TABLE_SCAN,
                tbl_scan: Some(TableScan {
                    table_id,
                    columns,
                    desc: false,
                    primary_column_ids: vec![ID_COLUMN],
                }),
                projection: None,
            },
            Executor {
                tp: EXEC_PROJECTION,
                tbl_scan: None,
                projection: Some(Projection { exprs }),
            },
        ],
        output_offsets: (0..=paths.len() as u32).collect(),
        encode_type: ENCODE_DEFAULT,
        ..Default::default()
    }
    .encode_to_vec()
}

impl Coprocessor {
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
                "PD knows no region with a leader for a projected read".to_string(),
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

    fn move_leader(&self, region_id: u64, leader: Peer) {
        for region in self.routes().regions.values_mut() {
            if region.id == region_id {
                region.leader = leader.clone();
            }
        }
    }

    async fn send(
        &self,
        region: &CachedRegion,
        keys: &[Vec<u8>],
        start_ts: u64,
        dag: &[u8],
        paths: usize,
    ) -> Result<Sent, TitoError> {
        let store = self.store(region.leader.store_id).await?;
        let request = CoprocessorRequest {
            context: Some(Context {
                region_id: region.id,
                region_epoch: Some(region.epoch.clone()),
                peer: Some(region.leader.clone()),
            }),
            tp: REQUEST_DAG,
            data: dag.to_vec(),
            ranges: keys
                .iter()
                .map(|key| KeyRange {
                    start: key.clone(),
                    end: key_after_bytes(key),
                })
                .collect(),
            start_ts,
        };
        let answer: CoprocessorResponse = match unary(&store, COPROCESSOR, request).await {
            Ok(answer) => answer,
            Err(status) => {
                self.forget_store(region.leader.store_id);
                self.forget_region(region.id);
                return Ok(Sent::Again(Missed::Store(status.to_string())));
            }
        };
        if let Some(error) = answer.region_error {
            match error
                .not_leader
                .as_ref()
                .and_then(|moved| moved.leader.as_ref())
            {
                Some(leader) => self.move_leader(
                    region.id,
                    Peer {
                        id: leader.id,
                        store_id: leader.store_id,
                    },
                ),
                None => self.forget_region(region.id),
            }
            if error.store_not_match.is_some() {
                self.forget_store(region.leader.store_id);
            }
            return Ok(Sent::Again(Missed::Region(error)));
        }
        if let Some(lock) = answer.locked {
            return Ok(Sent::Locked(lock));
        }
        if !answer.other_error.is_empty() {
            return Err(TitoError::QueryFailed(format!(
                "TiKV refused a projected read: {}",
                answer.other_error
            )));
        }
        let selected = SelectResponse::decode(answer.data.as_slice()).map_err(|error| {
            TitoError::DeserializationFailed(format!(
                "TiKV answered a projected read with an unreadable result: {error}"
            ))
        })?;
        if let Some(error) = selected.error {
            return Err(TitoError::QueryFailed(format!(
                "TiKV failed a projected read ({}): {}",
                error.code, error.msg
            )));
        }
        if selected.encode_type != ENCODE_DEFAULT {
            return Err(TitoError::DeserializationFailed(
                "TiKV answered a projected read in another encoding".to_string(),
            ));
        }
        let mut rows = Vec::new();
        for chunk in selected.chunks {
            rows.extend(projected_rows(&chunk.rows_data, paths)?);
        }
        Ok(Sent::Rows(rows))
    }

    pub(crate) async fn read(
        &self,
        table_id: i64,
        mut keys: Vec<Vec<u8>>,
        paths: &[String],
        start_ts: u64,
        retryable: &AtomicBool,
    ) -> Result<Projected, TitoError> {
        keys.sort();
        keys.dedup();
        let dag = dag(table_id, paths);
        let mut rows = Vec::new();
        let mut attempt = 0;
        let mut missed = None;
        while !keys.is_empty() {
            let mut groups: Vec<(CachedRegion, Vec<Vec<u8>>)> = Vec::new();
            for key in keys.drain(..) {
                let region = match self.region(&key).await {
                    Ok(region) => region,
                    Err(error) => {
                        if error.is_retryable() {
                            retryable.store(true, Ordering::Relaxed);
                        }
                        return Err(error);
                    }
                };
                match groups.last_mut() {
                    Some((last, held)) if last.id == region.id => held.push(key),
                    _ => groups.push((region, vec![key])),
                }
            }
            for (region, held) in groups {
                match self
                    .send(&region, &held, start_ts, &dag, paths.len())
                    .await?
                {
                    Sent::Rows(found) => rows.extend(found),
                    Sent::Locked(lock) => return Ok(Projected::Locked(lock)),
                    Sent::Again(reason) => {
                        missed = Some(reason);
                        keys.extend(held);
                    }
                }
            }
            if keys.is_empty() {
                break;
            }
            attempt += 1;
            if attempt >= ROUTE_ATTEMPTS {
                return Err(match missed {
                    Some(Missed::Store(status)) => TitoError::TransactionFailed(format!(
                        "Projected read could not reach TiKV: {status}"
                    )),
                    Some(Missed::Region(error)) => {
                        retryable.store(true, Ordering::Relaxed);
                        TitoError::Retryable(format!(
                            "Projected read could not reach its region: {}",
                            tikv_client::Error::RegionError(Box::new(error))
                        ))
                    }
                    None => TitoError::Internal("A projected read retried nothing".to_string()),
                });
            }
            keys.sort();
            sleep(backoff(attempt)).await;
        }
        Ok(Projected::Rows(rows))
    }
}
