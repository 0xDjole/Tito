use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const H2_PREFACE: &[u8; 24] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

const FRAME_DATA: u8 = 0x0;
const FRAME_HEADERS: u8 = 0x1;
const FRAME_RST_STREAM: u8 = 0x3;
const FRAME_SETTINGS: u8 = 0x4;
const FRAME_CONTINUATION: u8 = 0x9;

const FLAG_END_STREAM: u8 = 0x1;
const FLAG_ACK: u8 = 0x1;
const FLAG_END_HEADERS: u8 = 0x4;
const FLAG_PADDED: u8 = 0x8;
const FLAG_PRIORITY: u8 = 0x20;

const HUFFMAN_CODES: [u32; 256] = [
    0x1ff8, 0x7fffd8, 0xfffffe2, 0xfffffe3, 0xfffffe4, 0xfffffe5, 0xfffffe6, 0xfffffe7, 0xfffffe8,
    0xffffea, 0x3ffffffc, 0xfffffe9, 0xfffffea, 0x3ffffffd, 0xfffffeb, 0xfffffec, 0xfffffed,
    0xfffffee, 0xfffffef, 0xffffff0, 0xffffff1, 0xffffff2, 0x3ffffffe, 0xffffff3, 0xffffff4,
    0xffffff5, 0xffffff6, 0xffffff7, 0xffffff8, 0xffffff9, 0xffffffa, 0xffffffb, 0x14, 0x3f8,
    0x3f9, 0xffa, 0x1ff9, 0x15, 0xf8, 0x7fa, 0x3fa, 0x3fb, 0xf9, 0x7fb, 0xfa, 0x16, 0x17, 0x18,
    0x0, 0x1, 0x2, 0x19, 0x1a, 0x1b, 0x1c, 0x1d, 0x1e, 0x1f, 0x5c, 0xfb, 0x7ffc, 0x20, 0xffb,
    0x3fc, 0x1ffa, 0x21, 0x5d, 0x5e, 0x5f, 0x60, 0x61, 0x62, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68,
    0x69, 0x6a, 0x6b, 0x6c, 0x6d, 0x6e, 0x6f, 0x70, 0x71, 0x72, 0xfc, 0x73, 0xfd, 0x1ffb, 0x7fff0,
    0x1ffc, 0x3ffc, 0x22, 0x7ffd, 0x3, 0x23, 0x4, 0x24, 0x5, 0x25, 0x26, 0x27, 0x6, 0x74, 0x75,
    0x28, 0x29, 0x2a, 0x7, 0x2b, 0x76, 0x2c, 0x8, 0x9, 0x2d, 0x77, 0x78, 0x79, 0x7a, 0x7b, 0x7ffe,
    0x7fc, 0x3ffd, 0x1ffd, 0xffffffc, 0xfffe6, 0x3fffd2, 0xfffe7, 0xfffe8, 0x3fffd3, 0x3fffd4,
    0x3fffd5, 0x7fffd9, 0x3fffd6, 0x7fffda, 0x7fffdb, 0x7fffdc, 0x7fffdd, 0x7fffde, 0xffffeb,
    0x7fffdf, 0xffffec, 0xffffed, 0x3fffd7, 0x7fffe0, 0xffffee, 0x7fffe1, 0x7fffe2, 0x7fffe3,
    0x7fffe4, 0x1fffdc, 0x3fffd8, 0x7fffe5, 0x3fffd9, 0x7fffe6, 0x7fffe7, 0xffffef, 0x3fffda,
    0x1fffdd, 0xfffe9, 0x3fffdb, 0x3fffdc, 0x7fffe8, 0x7fffe9, 0x1fffde, 0x7fffea, 0x3fffdd,
    0x3fffde, 0xfffff0, 0x1fffdf, 0x3fffdf, 0x7fffeb, 0x7fffec, 0x1fffe0, 0x1fffe1, 0x3fffe0,
    0x1fffe2, 0x7fffed, 0x3fffe1, 0x7fffee, 0x7fffef, 0xfffea, 0x3fffe2, 0x3fffe3, 0x3fffe4,
    0x7ffff0, 0x3fffe5, 0x3fffe6, 0x7ffff1, 0x3ffffe0, 0x3ffffe1, 0xfffeb, 0x7fff1, 0x3fffe7,
    0x7ffff2, 0x3fffe8, 0x1ffffec, 0x3ffffe2, 0x3ffffe3, 0x3ffffe4, 0x7ffffde, 0x7ffffdf,
    0x3ffffe5, 0xfffff1, 0x1ffffed, 0x7fff2, 0x1fffe3, 0x3ffffe6, 0x7ffffe0, 0x7ffffe1, 0x3ffffe7,
    0x7ffffe2, 0xfffff2, 0x1fffe4, 0x1fffe5, 0x3ffffe8, 0x3ffffe9, 0xffffffd, 0x7ffffe3, 0x7ffffe4,
    0x7ffffe5, 0xfffec, 0xfffff3, 0xfffed, 0x1fffe6, 0x3fffe9, 0x1fffe7, 0x1fffe8, 0x7ffff3,
    0x3fffea, 0x3fffeb, 0x1ffffee, 0x1ffffef, 0xfffff4, 0xfffff5, 0x3ffffea, 0x7ffff4, 0x3ffffeb,
    0x7ffffe6, 0x3ffffec, 0x3ffffed, 0x7ffffe7, 0x7ffffe8, 0x7ffffe9, 0x7ffffea, 0x7ffffeb,
    0xffffffe, 0x7ffffec, 0x7ffffed, 0x7ffffee, 0x7ffffef, 0x7fffff0, 0x3ffffee,
];

const HUFFMAN_LENGTHS: [u8; 256] = [
    13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 30, 28,
    28, 28, 28, 28, 28, 28, 28, 28, 6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6, 5, 5,
    5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10, 13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
    7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6, 15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6,
    6, 5, 6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28, 20, 22, 20, 20, 22, 22, 22, 23, 22,
    23, 23, 23, 23, 23, 24, 23, 24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24, 22,
    21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23, 21, 21, 22, 21, 23, 22, 23, 23, 20,
    22, 22, 22, 23, 22, 22, 23, 26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25, 19,
    21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27, 20, 24, 20, 21, 22, 21, 21, 23, 22,
    22, 25, 25, 24, 24, 26, 23, 26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26,
];

const STATIC_HEADERS: [(&str, &str); 61] = [
    (":authority", ""),
    (":method", "GET"),
    (":method", "POST"),
    (":path", "/"),
    (":path", "/index.html"),
    (":scheme", "http"),
    (":scheme", "https"),
    (":status", "200"),
    (":status", "204"),
    (":status", "206"),
    (":status", "304"),
    (":status", "400"),
    (":status", "404"),
    (":status", "500"),
    ("accept-charset", ""),
    ("accept-encoding", "gzip, deflate"),
    ("accept-language", ""),
    ("accept-ranges", ""),
    ("accept", ""),
    ("access-control-allow-origin", ""),
    ("age", ""),
    ("allow", ""),
    ("authorization", ""),
    ("cache-control", ""),
    ("content-disposition", ""),
    ("content-encoding", ""),
    ("content-language", ""),
    ("content-length", ""),
    ("content-location", ""),
    ("content-range", ""),
    ("content-type", ""),
    ("cookie", ""),
    ("date", ""),
    ("etag", ""),
    ("expect", ""),
    ("expires", ""),
    ("from", ""),
    ("host", ""),
    ("if-match", ""),
    ("if-modified-since", ""),
    ("if-none-match", ""),
    ("if-range", ""),
    ("if-unmodified-since", ""),
    ("last-modified", ""),
    ("link", ""),
    ("location", ""),
    ("max-forwards", ""),
    ("proxy-authenticate", ""),
    ("proxy-authorization", ""),
    ("range", ""),
    ("referer", ""),
    ("refresh", ""),
    ("retry-after", ""),
    ("server", ""),
    ("set-cookie", ""),
    ("strict-transport-security", ""),
    ("transfer-encoding", ""),
    ("user-agent", ""),
    ("vary", ""),
    ("via", ""),
    ("www-authenticate", ""),
];

#[derive(Default, Clone)]
struct HuffmanNode {
    children: [Option<usize>; 2],
    symbol: Option<u8>,
}

struct HuffmanDecoder {
    nodes: Vec<HuffmanNode>,
}

impl HuffmanDecoder {
    fn new() -> Self {
        let mut nodes = vec![HuffmanNode::default()];
        for sym in 0..=255u8 {
            let code = HUFFMAN_CODES[sym as usize];
            let len = HUFFMAN_LENGTHS[sym as usize];
            let mut cur = 0usize;
            for shift in (0..len).rev() {
                let bit = ((code >> shift) & 1) as usize;
                if let Some(next) = nodes[cur].children[bit] {
                    cur = next;
                } else {
                    let next = nodes.len();
                    nodes.push(HuffmanNode::default());
                    nodes[cur].children[bit] = Some(next);
                    cur = next;
                }
            }
            nodes[cur].symbol = Some(sym);
        }
        Self { nodes }
    }

    fn decode(&self, input: &[u8]) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        let mut cur = 0usize;
        let mut depth = 0u8;
        for &byte in input {
            for shift in (0..8).rev() {
                let bit = ((byte >> shift) & 1) as usize;
                let next = self.nodes[cur].children[bit]?;
                cur = next;
                depth += 1;
                if let Some(sym) = self.nodes[cur].symbol {
                    out.push(sym);
                    cur = 0;
                    depth = 0;
                }
            }
        }
        if depth <= 7 {
            Some(out)
        } else {
            None
        }
    }
}

struct HpackDecoder {
    dynamic: VecDeque<(String, String)>,
    dynamic_size: usize,
    max_dynamic_size: usize,
    huffman: HuffmanDecoder,
}

impl HpackDecoder {
    fn new() -> Self {
        Self {
            dynamic: VecDeque::new(),
            dynamic_size: 0,
            max_dynamic_size: 4096,
            huffman: HuffmanDecoder::new(),
        }
    }

    fn lookup(&self, idx: usize) -> Option<(&str, &str)> {
        if idx == 0 {
            return None;
        }
        if idx <= STATIC_HEADERS.len() {
            return Some(STATIC_HEADERS[idx - 1]);
        }
        let dyn_idx = idx - STATIC_HEADERS.len() - 1;
        self.dynamic
            .get(dyn_idx)
            .map(|(k, v)| (k.as_str(), v.as_str()))
    }

    fn insert(&mut self, name: String, value: String) {
        let entry_size = name.len() + value.len() + 32;
        if entry_size > self.max_dynamic_size {
            self.dynamic.clear();
            self.dynamic_size = 0;
            return;
        }
        while self.dynamic_size + entry_size > self.max_dynamic_size {
            if let Some((k, v)) = self.dynamic.pop_back() {
                self.dynamic_size -= k.len() + v.len() + 32;
            } else {
                break;
            }
        }
        self.dynamic_size += entry_size;
        self.dynamic.push_front((name, value));
    }

    fn evict(&mut self) {
        while self.dynamic_size > self.max_dynamic_size {
            if let Some((k, v)) = self.dynamic.pop_back() {
                self.dynamic_size -= k.len() + v.len() + 32;
            } else {
                break;
            }
        }
    }

    fn decode_int(buf: &[u8], pos: &mut usize, prefix_bits: u8) -> Option<usize> {
        let first = *buf.get(*pos)?;
        *pos += 1;
        let mask = (1u8 << prefix_bits) - 1;
        let mut val = (first & mask) as usize;
        if val < mask as usize {
            return Some(val);
        }
        let mut shift = 0u32;
        loop {
            let b = *buf.get(*pos)?;
            *pos += 1;
            val = val.checked_add(((b & 0x7f) as usize) << shift)?;
            if b & 0x80 == 0 {
                return Some(val);
            }
            shift += 7;
        }
    }

    fn decode_str(&self, buf: &[u8], pos: &mut usize) -> Option<String> {
        let first = *buf.get(*pos)?;
        let huffman = (first & 0x80) != 0;
        let len = Self::decode_int(buf, pos, 7)?;
        let end = pos.checked_add(len)?;
        let slice = buf.get(*pos..end)?;
        *pos = end;
        let bytes = if huffman {
            self.huffman.decode(slice)?
        } else {
            slice.to_vec()
        };
        String::from_utf8(bytes).ok()
    }

    fn decode_path(&mut self, block: &[u8]) -> Option<String> {
        let mut pos = 0;
        let mut path = None;
        while pos < block.len() {
            let b = block[pos];
            if b & 0x80 != 0 {
                let idx = Self::decode_int(block, &mut pos, 7)?;
                let (name, value) = self.lookup(idx)?;
                if name == ":path" {
                    path = Some(value.to_string());
                }
            } else if b & 0xc0 == 0x40 {
                let idx = Self::decode_int(block, &mut pos, 6)?;
                let name = if idx == 0 {
                    self.decode_str(block, &mut pos)?
                } else {
                    self.lookup(idx)?.0.to_string()
                };
                let value = self.decode_str(block, &mut pos)?;
                if name == ":path" {
                    path = Some(value.clone());
                }
                self.insert(name, value);
            } else if b & 0xe0 == 0x20 {
                let new_size = Self::decode_int(block, &mut pos, 5)?;
                self.max_dynamic_size = new_size;
                self.evict();
            } else {
                let idx = Self::decode_int(block, &mut pos, 4)?;
                let name = if idx == 0 {
                    self.decode_str(block, &mut pos)?
                } else {
                    self.lookup(idx)?.0.to_string()
                };
                let value = self.decode_str(block, &mut pos)?;
                if name == ":path" {
                    path = Some(value);
                }
            }
        }
        path
    }
}

fn read_varint(buf: &[u8], pos: &mut usize) -> Option<u64> {
    let mut val = 0u64;
    let mut shift = 0u32;
    loop {
        let b = *buf.get(*pos)?;
        *pos += 1;
        val |= ((b & 0x7f) as u64) << shift;
        if b & 0x80 == 0 {
            return Some(val);
        }
        shift += 7;
        if shift >= 64 {
            return None;
        }
    }
}

fn write_varint(out: &mut Vec<u8>, mut val: u64) {
    loop {
        let byte = (val & 0x7f) as u8;
        val >>= 7;
        if val == 0 {
            out.push(byte);
            break;
        } else {
            out.push(byte | 0x80);
        }
    }
}

fn write_len_delimited(out: &mut Vec<u8>, field_num: u64, data: &[u8]) {
    write_varint(out, (field_num << 3) | 2);
    write_varint(out, data.len() as u64);
    out.extend_from_slice(data);
}

fn rewrite_proto_fields<F>(input: &[u8], mut f: F) -> Option<Vec<u8>>
where
    F: FnMut(u64, &[u8]) -> Option<Vec<u8>>,
{
    let mut pos = 0;
    let mut out = Vec::with_capacity(input.len());
    while pos < input.len() {
        let start = pos;
        let tag = read_varint(input, &mut pos)?;
        let field_num = tag >> 3;
        let wire_type = tag & 0x7;
        match wire_type {
            0 => {
                let _ = read_varint(input, &mut pos)?;
                out.extend_from_slice(&input[start..pos]);
            }
            1 => {
                let end = pos.checked_add(8)?;
                if end > input.len() {
                    return None;
                }
                pos = end;
                out.extend_from_slice(&input[start..pos]);
            }
            2 => {
                let len = read_varint(input, &mut pos)? as usize;
                let end = pos.checked_add(len)?;
                let slice = input.get(pos..end)?;
                pos = end;
                if let Some(replacement) = f(field_num, slice) {
                    write_len_delimited(&mut out, field_num, &replacement);
                } else {
                    out.extend_from_slice(&input[start..pos]);
                }
            }
            5 => {
                let end = pos.checked_add(4)?;
                if end > input.len() {
                    return None;
                }
                pos = end;
                out.extend_from_slice(&input[start..pos]);
            }
            _ => return None,
        }
    }
    Some(out)
}

fn rewrite_member_client_urls(member_bytes: &[u8], proxy_url: &str) -> Option<Vec<u8>> {
    rewrite_proto_fields(member_bytes, |field_num, slice| {
        if field_num == 4 && std::str::from_utf8(slice).is_ok() {
            Some(proxy_url.as_bytes().to_vec())
        } else {
            None
        }
    })
}

fn rewrite_get_members_response(msg: &[u8], proxy_url: &str) -> Option<Vec<u8>> {
    rewrite_proto_fields(msg, |field_num, slice| match field_num {
        2..=4 => rewrite_member_client_urls(slice, proxy_url),
        5 => rewrite_proto_fields(slice, |entry_field, entry_slice| {
            if entry_field == 2 {
                rewrite_member_client_urls(entry_slice, proxy_url)
            } else {
                None
            }
        }),
        _ => None,
    })
}

fn rewrite_store_address(store_bytes: &[u8], tikv_proxy_addr: &str) -> Option<Vec<u8>> {
    rewrite_proto_fields(store_bytes, |field_num, _slice| {
        if field_num == 2 {
            Some(tikv_proxy_addr.as_bytes().to_vec())
        } else {
            None
        }
    })
}

fn rewrite_get_store_response(msg: &[u8], tikv_proxy_addr: &str) -> Option<Vec<u8>> {
    rewrite_proto_fields(msg, |field_num, slice| {
        if field_num == 2 {
            rewrite_store_address(slice, tikv_proxy_addr)
        } else {
            None
        }
    })
}

fn rewrite_grpc_body<F>(frame_payload: &[u8], rewrite: F) -> Option<Vec<u8>>
where
    F: FnOnce(&[u8]) -> Option<Vec<u8>>,
{
    if frame_payload.len() < 5 || frame_payload[0] != 0 {
        return None;
    }
    let msg_len = u32::from_be_bytes(frame_payload[1..5].try_into().ok()?) as usize;
    if frame_payload.len() != 5 + msg_len {
        return None;
    }
    let rewritten = rewrite(&frame_payload[5..])?;
    let mut out = Vec::with_capacity(5 + rewritten.len());
    out.push(0);
    out.extend_from_slice(&(rewritten.len() as u32).to_be_bytes());
    out.extend_from_slice(&rewritten);
    Some(out)
}

fn encode_key_error_retryable(msg: &str) -> Vec<u8> {
    let mut key_error = Vec::new();
    write_len_delimited(&mut key_error, 2, msg.as_bytes());
    key_error
}

fn encode_key_error_abort(msg: &str) -> Vec<u8> {
    let mut key_error = Vec::new();
    write_len_delimited(&mut key_error, 3, msg.as_bytes());
    key_error
}

fn encode_response_with_key_error(path: &str, key_error: &[u8]) -> Vec<u8> {
    let mut resp = Vec::new();
    if path == "/tikvpb.Tikv/KvBatchGet" {
        let mut pair = Vec::new();
        write_len_delimited(&mut pair, 1, key_error);
        write_len_delimited(&mut resp, 2, &pair);
    } else {
        write_len_delimited(&mut resp, 2, key_error);
    }
    resp
}

#[derive(Clone, Debug)]
pub enum TiKVFaultAction {
    /// Forward the RPC to TiKV so it executes/commits, wait for TiKV's full
    /// response, then send `RST_STREAM(INTERNAL_ERROR)` to lose the response.
    LoseResponseAfterUpstream,
    /// Forward to TiKV (so HPACK & read-only RPCs stay valid) and replace the
    /// response with HTTP/2 trailers-only `grpc-status: 14` (`UNAVAILABLE`).
    ReturnGrpcUnavailable(String),
    /// Forward to TiKV and replace the response with `KeyError.retryable`.
    ReturnRetryableKeyError(String),
    /// Forward to TiKV and replace the response with `KeyError.abort`.
    ReturnAbortKeyError(String),
    /// Respond with `grpc-status: 14` (`UNAVAILABLE`) without forwarding the
    /// request to upstream TiKV (safe once HPACK dynamic table size is 0).
    FailBeforeUpstreamGrpcUnavailable(String),
}

#[derive(Clone, Debug)]
struct FaultRule {
    path: String,
    persistent: bool,
    action: TiKVFaultAction,
}

#[derive(Default)]
struct FaultState {
    rules: VecDeque<FaultRule>,
    observed_paths: Vec<String>,
}

#[derive(Clone, Default)]
pub struct TiKVFaultController {
    state: Arc<Mutex<FaultState>>,
}

impl TiKVFaultController {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push_once(&self, path: &str, action: TiKVFaultAction) {
        self.state.lock().unwrap().rules.push_back(FaultRule {
            path: path.to_string(),
            persistent: false,
            action,
        });
    }

    pub fn push_persistent(&self, path: &str, action: TiKVFaultAction) {
        self.state.lock().unwrap().rules.push_back(FaultRule {
            path: path.to_string(),
            persistent: true,
            action,
        });
    }

    pub fn clear_rules(&self) {
        self.state.lock().unwrap().rules.clear();
    }

    pub fn take_observed_paths(&self) -> Vec<String> {
        std::mem::take(&mut self.state.lock().unwrap().observed_paths)
    }

    fn on_request(&self, path: &str) -> Option<TiKVFaultAction> {
        let mut guard = self.state.lock().unwrap();
        guard.observed_paths.push(path.to_string());
        let pos = guard.rules.iter().position(|rule| rule.path == path)?;
        if guard.rules[pos].persistent {
            Some(guard.rules[pos].action.clone())
        } else {
            Some(guard.rules.remove(pos).unwrap().action)
        }
    }
}

#[derive(Clone)]
struct H2Frame {
    frame_type: u8,
    flags: u8,
    stream_id: u32,
    payload: Vec<u8>,
}

async fn read_h2_frame<R: AsyncReadExt + Unpin>(reader: &mut R) -> io::Result<Option<H2Frame>> {
    let mut header = [0u8; 9];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }
    let len = ((header[0] as usize) << 16) | ((header[1] as usize) << 8) | (header[2] as usize);
    let frame_type = header[3];
    let flags = header[4];
    let stream_id = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) & 0x7fff_ffff;
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;
    Ok(Some(H2Frame {
        frame_type,
        flags,
        stream_id,
        payload,
    }))
}

async fn write_h2_frame<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    frame: &H2Frame,
) -> io::Result<()> {
    let len = frame.payload.len();
    let header = [
        ((len >> 16) & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        (len & 0xff) as u8,
        frame.frame_type,
        frame.flags,
        ((frame.stream_id >> 24) & 0x7f) as u8,
        ((frame.stream_id >> 16) & 0xff) as u8,
        ((frame.stream_id >> 8) & 0xff) as u8,
        (frame.stream_id & 0xff) as u8,
    ];
    writer.write_all(&header).await?;
    writer.write_all(&frame.payload).await?;
    writer.flush().await?;
    Ok(())
}

fn extract_header_block(frame: &H2Frame) -> Option<&[u8]> {
    let mut start = 0usize;
    let mut end = frame.payload.len();
    if frame.flags & FLAG_PADDED != 0 {
        let pad_len = *frame.payload.first()? as usize;
        start += 1;
        end = end.checked_sub(pad_len)?;
    }
    if frame.frame_type == FRAME_HEADERS && (frame.flags & FLAG_PRIORITY != 0) {
        start += 5;
    }
    frame.payload.get(start..end)
}

fn append_disable_dynamic_table(settings_payload: &mut Vec<u8>) {
    settings_payload.extend_from_slice(&1u16.to_be_bytes());
    settings_payload.extend_from_slice(&0u32.to_be_bytes());
}

fn encode_literal_header(out: &mut Vec<u8>, name: &str, value: &str) {
    out.push(0x00);
    write_hpack_str(out, name.as_bytes());
    write_hpack_str(out, value.as_bytes());
}

fn write_hpack_str(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut len = bytes.len();
    if len < 127 {
        out.push(len as u8);
    } else {
        out.push(127);
        len -= 127;
        while len >= 128 {
            out.push(((len & 0x7f) as u8) | 0x80);
            len >>= 7;
        }
        out.push(len as u8);
    }
    out.extend_from_slice(bytes);
}

fn build_synthetic_grpc_frames(stream_id: u32, path: &str, action: &TiKVFaultAction) -> Vec<H2Frame> {
    match action {
        TiKVFaultAction::LoseResponseAfterUpstream => {
            vec![H2Frame {
                frame_type: FRAME_RST_STREAM,
                flags: 0,
                stream_id,
                payload: 2u32.to_be_bytes().to_vec(),
            }]
        }
        TiKVFaultAction::FailBeforeUpstreamGrpcUnavailable(msg)
        | TiKVFaultAction::ReturnGrpcUnavailable(msg) => {
            let mut hdr = vec![0x88]; // :status: 200
            encode_literal_header(&mut hdr, "content-type", "application/grpc");
            encode_literal_header(&mut hdr, "grpc-status", "14");
            encode_literal_header(&mut hdr, "grpc-message", msg);
            vec![H2Frame {
                frame_type: FRAME_HEADERS,
                flags: FLAG_END_STREAM | FLAG_END_HEADERS,
                stream_id,
                payload: hdr,
            }]
        }
        TiKVFaultAction::ReturnRetryableKeyError(_)
        | TiKVFaultAction::ReturnAbortKeyError(_) => {
            let proto = match action {
                TiKVFaultAction::ReturnRetryableKeyError(msg) => {
                    let ke = encode_key_error_retryable(msg);
                    encode_response_with_key_error(path, &ke)
                }
                TiKVFaultAction::ReturnAbortKeyError(msg) => {
                    let ke = encode_key_error_abort(msg);
                    encode_response_with_key_error(path, &ke)
                }
                _ => unreachable!(),
            };
            let mut initial_hdr = vec![0x88];
            encode_literal_header(&mut initial_hdr, "content-type", "application/grpc");
            let mut data = Vec::with_capacity(5 + proto.len());
            data.push(0);
            data.extend_from_slice(&(proto.len() as u32).to_be_bytes());
            data.extend_from_slice(&proto);
            let mut trailers = Vec::new();
            encode_literal_header(&mut trailers, "grpc-status", "0");
            vec![
                H2Frame {
                    frame_type: FRAME_HEADERS,
                    flags: FLAG_END_HEADERS,
                    stream_id,
                    payload: initial_hdr,
                },
                H2Frame {
                    frame_type: FRAME_DATA,
                    flags: 0,
                    stream_id,
                    payload: data,
                },
                H2Frame {
                    frame_type: FRAME_HEADERS,
                    flags: FLAG_END_STREAM | FLAG_END_HEADERS,
                    stream_id,
                    payload: trailers,
                },
            ]
        }
    }
}

#[derive(Clone)]
enum StreamAction {
    PdMembers,
    PdStore,
    PdAllStores,
    TiKVFault {
        path: String,
        action: TiKVFaultAction,
    },
}

enum ProxyMode {
    Pd {
        pd_proxy_url: String,
        tikv_proxy_addr: String,
    },
    TiKV {
        controller: TiKVFaultController,
    },
}

async fn handle_h2_connection(
    mut client: TcpStream,
    upstream_addr: SocketAddr,
    mode: Arc<ProxyMode>,
) {
    let _ = client.set_nodelay(true);
    let mut preface = [0u8; 24];
    if client.read_exact(&mut preface).await.is_err() || &preface != H2_PREFACE {
        return;
    }
    let Ok(mut upstream) = TcpStream::connect(upstream_addr).await else {
        return;
    };
    let _ = upstream.set_nodelay(true);
    if upstream.write_all(H2_PREFACE).await.is_err() {
        return;
    }

    let (mut client_read, client_write) = client.into_split();
    let client_write = Arc::new(tokio::sync::Mutex::new(client_write));
    let client_write_c2u = client_write.clone();
    let (mut upstream_read, mut upstream_write) = upstream.into_split();

    let streams: Arc<Mutex<HashMap<u32, StreamAction>>> = Arc::new(Mutex::new(HashMap::new()));
    let streams_c2u = streams.clone();
    let mode_c2u = mode.clone();

    let c2u = tokio::spawn(async move {
        let mut hpack = HpackDecoder::new();
        let mut pending_headers: Option<(u32, Vec<u8>)> = None;
        let mut first_settings = true;
        while let Ok(Some(mut frame)) = read_h2_frame(&mut client_read).await {
            if frame.frame_type == FRAME_SETTINGS
                && (frame.flags & FLAG_ACK) == 0
                && first_settings
            {
                first_settings = false;
                append_disable_dynamic_table(&mut frame.payload);
            } else if frame.frame_type == FRAME_HEADERS {
                let end_headers = (frame.flags & FLAG_END_HEADERS) != 0;
                if let Some(fragment) = extract_header_block(&frame) {
                    if end_headers {
                        if let Some(path) = hpack.decode_path(fragment) {
                            register_stream_action(
                                &mode_c2u,
                                &streams_c2u,
                                frame.stream_id,
                                path,
                            );
                        }
                    } else {
                        pending_headers = Some((frame.stream_id, fragment.to_vec()));
                    }
                }
            } else if frame.frame_type == FRAME_CONTINUATION {
                let end_headers = (frame.flags & FLAG_END_HEADERS) != 0;
                if let Some((sid, mut block)) = pending_headers.take() {
                    if sid == frame.stream_id {
                        block.extend_from_slice(&frame.payload);
                        if end_headers {
                            if let Some(path) = hpack.decode_path(&block) {
                                register_stream_action(&mode_c2u, &streams_c2u, sid, path);
                            }
                        } else {
                            pending_headers = Some((sid, block));
                        }
                    }
                }
            }

            let short_circuit = if frame.stream_id > 0 {
                let guard = streams_c2u.lock().unwrap();
                matches!(
                    guard.get(&frame.stream_id),
                    Some(StreamAction::TiKVFault {
                        action: TiKVFaultAction::FailBeforeUpstreamGrpcUnavailable(_),
                        ..
                    })
                )
            } else {
                false
            };

            if short_circuit {
                let end_stream = (frame.flags & FLAG_END_STREAM) != 0
                    || frame.frame_type == FRAME_RST_STREAM;
                if end_stream {
                    let removed = streams_c2u.lock().unwrap().remove(&frame.stream_id);
                    if let Some(StreamAction::TiKVFault { path, action }) = removed {
                        let mut writer = client_write_c2u.lock().await;
                        for syn in build_synthetic_grpc_frames(frame.stream_id, &path, &action) {
                            if write_h2_frame(&mut *writer, &syn).await.is_err() {
                                return;
                            }
                        }
                    }
                }
                continue;
            }

            if write_h2_frame(&mut upstream_write, &frame).await.is_err() {
                break;
            }
        }
    });

    let u2c = tokio::spawn(async move {
        let mut first_settings = true;
        while let Ok(Some(mut frame)) = read_h2_frame(&mut upstream_read).await {
            if frame.frame_type == FRAME_SETTINGS
                && (frame.flags & FLAG_ACK) == 0
                && first_settings
            {
                first_settings = false;
                append_disable_dynamic_table(&mut frame.payload);
            }

            let action = if frame.stream_id > 0 {
                streams.lock().unwrap().get(&frame.stream_id).cloned()
            } else {
                None
            };

            if let Some(action) = action {
                match action {
                    StreamAction::PdMembers | StreamAction::PdStore | StreamAction::PdAllStores => {
                        if frame.frame_type == FRAME_DATA {
                            if let ProxyMode::Pd {
                                pd_proxy_url,
                                tikv_proxy_addr,
                            } = mode.as_ref()
                            {
                                let rewritten = match action {
                                    StreamAction::PdMembers => {
                                        rewrite_grpc_body(&frame.payload, |msg| {
                                            rewrite_get_members_response(msg, pd_proxy_url)
                                        })
                                    }
                                    StreamAction::PdStore => {
                                        rewrite_grpc_body(&frame.payload, |msg| {
                                            rewrite_get_store_response(msg, tikv_proxy_addr)
                                        })
                                    }
                                    StreamAction::PdAllStores => {
                                        rewrite_grpc_body(&frame.payload, |msg| {
                                            rewrite_get_store_response(msg, tikv_proxy_addr)
                                        })
                                    }
                                    _ => None,
                                };
                                if let Some(payload) = rewritten {
                                    frame.payload = payload;
                                }
                            }
                        }
                        if matches!(frame.frame_type, FRAME_DATA | FRAME_HEADERS)
                            && (frame.flags & FLAG_END_STREAM) != 0
                        {
                            streams.lock().unwrap().remove(&frame.stream_id);
                        }
                        let mut writer = client_write.lock().await;
                        if write_h2_frame(&mut *writer, &frame).await.is_err() {
                            break;
                        }
                    }
                    StreamAction::TiKVFault { path, action } => {
                        let finished = frame.frame_type == FRAME_RST_STREAM
                            || (matches!(frame.frame_type, FRAME_DATA | FRAME_HEADERS)
                                && (frame.flags & FLAG_END_STREAM) != 0);
                        if finished {
                            streams.lock().unwrap().remove(&frame.stream_id);
                            let mut writer = client_write.lock().await;
                            for syn in
                                build_synthetic_grpc_frames(frame.stream_id, &path, &action)
                            {
                                if write_h2_frame(&mut *writer, &syn).await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                }
            } else {
                let mut writer = client_write.lock().await;
                if write_h2_frame(&mut *writer, &frame).await.is_err() {
                    break;
                }
            }
        }
    });

    let _ = tokio::join!(c2u, u2c);
}

fn register_stream_action(
    mode: &ProxyMode,
    streams: &Mutex<HashMap<u32, StreamAction>>,
    stream_id: u32,
    path: String,
) {
    match mode {
        ProxyMode::Pd { .. } => {
            let action = match path.as_str() {
                "/pdpb.PD/GetMembers" => Some(StreamAction::PdMembers),
                "/pdpb.PD/GetStore" => Some(StreamAction::PdStore),
                "/pdpb.PD/GetAllStores" => Some(StreamAction::PdAllStores),
                _ => None,
            };
            if let Some(action) = action {
                streams.lock().unwrap().insert(stream_id, action);
            }
        }
        ProxyMode::TiKV { controller } => {
            if let Some(action) = controller.on_request(&path) {
                streams
                    .lock()
                    .unwrap()
                    .insert(stream_id, StreamAction::TiKVFault { path, action });
            }
        }
    }
}

pub struct TiKVFaultProxyCluster {
    pub pd_endpoint: String,
    pub controller: TiKVFaultController,
    tasks: Vec<JoinHandle<()>>,
}

impl Drop for TiKVFaultProxyCluster {
    fn drop(&mut self) {
        for task in self.tasks.drain(..) {
            task.abort();
        }
    }
}

impl TiKVFaultProxyCluster {
    pub async fn start(real_pd_uri: &str) -> Self {
        let pd_http_addr = real_pd_uri.trim_start_matches("http://");
        let stores_json = pd_http_get(pd_http_addr, "/pd/api/v1/stores").await;
        let tikv_addr_str = stores_json["stores"]
            .as_array()
            .and_then(|arr| arr.first())
            .and_then(|entry| entry["store"]["address"].as_str())
            .expect("PD returned at least one TiKV store")
            .to_string();
        let real_pd_addr: SocketAddr = pd_http_addr.parse().expect("valid PD socket addr");
        let real_tikv_addr: SocketAddr = tikv_addr_str.parse().expect("valid TiKV socket addr");

        let pd_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let pd_proxy_addr = pd_listener.local_addr().unwrap();
        let tikv_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tikv_proxy_addr = tikv_listener.local_addr().unwrap();

        let controller = TiKVFaultController::new();
        let pd_mode = Arc::new(ProxyMode::Pd {
            pd_proxy_url: format!("http://{pd_proxy_addr}"),
            tikv_proxy_addr: tikv_proxy_addr.to_string(),
        });
        let tikv_mode = Arc::new(ProxyMode::TiKV {
            controller: controller.clone(),
        });

        let pd_task = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = pd_listener.accept().await else {
                    break;
                };
                let mode = pd_mode.clone();
                tokio::spawn(handle_h2_connection(client, real_pd_addr, mode));
            }
        });
        let tikv_task = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = tikv_listener.accept().await else {
                    break;
                };
                let mode = tikv_mode.clone();
                tokio::spawn(handle_h2_connection(client, real_tikv_addr, mode));
            }
        });

        Self {
            pd_endpoint: pd_proxy_addr.to_string(),
            controller,
            tasks: vec![pd_task, tikv_task],
        }
    }
}

pub async fn pd_http_get(pd_uri: &str, path: &str) -> Value {
    let addr = pd_uri.trim_start_matches("http://");
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8(buf).unwrap();
    let (_, body) = text.split_once("\r\n\r\n").expect("HTTP response body");
    serde_json::from_str(body).expect("valid PD JSON response")
}

pub async fn pd_http_post_json(pd_uri: &str, path: &str, body: &Value) -> (u16, String) {
    let addr = pd_uri.trim_start_matches("http://");
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let body_str = serde_json::to_string(body).unwrap();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_str}",
        body_str.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.unwrap();
    let text = String::from_utf8(buf).unwrap();
    let (head, resp_body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    let status = head
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    (status, resp_body.to_string())
}

fn encode_tikv_raw_to_memcomparable(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(raw.len() + 16);
    let mut i = 0;
    while i < raw.len() {
        let end = (i + 8).min(raw.len());
        let chunk = &raw[i..end];
        out.extend_from_slice(chunk);
        if chunk.len() < 8 {
            out.resize(out.len() + (8 - chunk.len()), 0);
            out.push(0xf7u8 + (chunk.len() as u8));
        } else {
            out.push(0xff);
        }
        i += 8;
    }
    if raw.len() % 8 == 0 {
        out.extend_from_slice(&[0u8; 8]);
        out.push(0xf7);
    }
    out
}

fn hex_upper(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02X}")).collect()
}

pub async fn region_id_for_key(pd_uri: &str, key: &[u8]) -> u64 {
    let tikv_encoded = encode_tikv_raw_to_memcomparable(key);
    let target = hex_upper(&tikv_encoded);
    let regions = pd_http_get(pd_uri, "/pd/api/v1/regions").await;
    for region in regions["regions"].as_array().unwrap() {
        let start = region["start_key"].as_str().unwrap_or("");
        let end = region["end_key"].as_str().unwrap_or("");
        if (start.is_empty() || start <= target.as_str())
            && (end.is_empty() || target.as_str() < end)
        {
            return region["id"].as_u64().unwrap();
        }
    }
    panic!("no PD region covers key {target}: {regions}");
}

pub async fn ensure_split_between(pd_uri: &str, left_key: &[u8], right_key: &[u8]) -> (u64, u64) {
    assert!(left_key < right_key, "left_key must precede right_key");
    let left_region = region_id_for_key(pd_uri, left_key).await;
    let right_region = region_id_for_key(pd_uri, right_key).await;
    if left_region != right_region {
        return (left_region, right_region);
    }
    let right_encoded = encode_tikv_raw_to_memcomparable(right_key);
    let body = serde_json::json!({
        "name": "split-region",
        "region_id": left_region,
        "policy": "usekey",
        "keys": [hex_upper(&right_encoded)],
    });
    let (status, resp) = pd_http_post_json(pd_uri, "/pd/api/v1/operators", &body).await;
    assert!(
        status == 200 || status == 201,
        "PD split-region operator failed ({status}): {resp}"
    );
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let l = region_id_for_key(pd_uri, left_key).await;
        let r = region_id_for_key(pd_uri, right_key).await;
        if l != r {
            return (l, r);
        }
        if tokio::time::Instant::now() >= deadline {
            let regions = pd_http_get(pd_uri, "/pd/api/v1/regions").await;
            panic!("timed out waiting for region split at {:?}: {regions}", String::from_utf8_lossy(right_key));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}
