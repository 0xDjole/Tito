use crate::error::TitoError;
use serde_json::{Map, Number, Value};

pub(crate) const ID_COLUMN: i64 = 1;
pub(crate) const DOCUMENT_COLUMN: i64 = 2;

const ROW_FORMAT: u8 = 128;
const ROW_BIG: u8 = 1;
const ROW_PREFIX: usize = 6;
const ROW_BIG_HEADER: usize = 14;

const HANDLE_BYTES: u8 = 0x01;
const GROUP: usize = 8;
const MARKER: u8 = 0xFF;

const JSON_OBJECT: u8 = 0x01;
const JSON_ARRAY: u8 = 0x03;
const JSON_LITERAL: u8 = 0x04;
const JSON_I64: u8 = 0x09;
const JSON_U64: u8 = 0x0a;
const JSON_DOUBLE: u8 = 0x0b;
const JSON_STRING: u8 = 0x0c;

const LITERAL_NULL: u8 = 0x00;
const LITERAL_TRUE: u8 = 0x01;
const LITERAL_FALSE: u8 = 0x02;

const HEADER: usize = 8;
const KEY_ENTRY: usize = 6;
const VALUE_ENTRY: usize = 5;
const MAX_DEPTH: usize = 512;

const DATUM_NULL: u8 = 0x00;
const DATUM_COMPACT_BYTES: u8 = 0x02;
const DATUM_JSON: u8 = 0x0a;

fn corrupt(what: &str) -> TitoError {
    TitoError::DeserializationFailed(format!("A stored row {what}"))
}

pub(crate) fn row_prefix(table_id: i64) -> Vec<u8> {
    let mut key = Vec::with_capacity(11);
    key.push(b't');
    key.extend_from_slice(&((table_id as u64) ^ (1 << 63)).to_be_bytes());
    key.extend_from_slice(b"_r");
    key
}

pub(crate) fn row_key(table_id: i64, id: &str) -> Vec<u8> {
    let mut key = row_prefix(table_id);
    let data = id.as_bytes();
    key.reserve(1 + (data.len() / GROUP + 1) * (GROUP + 1));
    key.push(HANDLE_BYTES);
    let mut start = 0;
    loop {
        let remain = data.len() - start;
        if remain >= GROUP {
            key.extend_from_slice(&data[start..start + GROUP]);
            key.push(MARKER);
            start += GROUP;
            continue;
        }
        let pad = GROUP - remain;
        key.extend_from_slice(&data[start..]);
        key.extend(std::iter::repeat(0).take(pad));
        key.push(MARKER - pad as u8);
        return key;
    }
}

fn handle_id(handle: &[u8]) -> Result<(String, usize), TitoError> {
    let Some((&HANDLE_BYTES, mut groups)) = handle.split_first() else {
        return Err(corrupt("key holds no text handle"));
    };
    let mut id = Vec::new();
    let mut used = 1;
    loop {
        if groups.len() < GROUP + 1 {
            return Err(corrupt("key ends inside its handle"));
        }
        let (group, rest) = groups.split_at(GROUP + 1);
        let pad = usize::from(MARKER - group[GROUP]);
        if pad > GROUP {
            return Err(corrupt("key holds a handle with a broken group"));
        }
        let (data, pads) = group[..GROUP].split_at(GROUP - pad);
        if pads.iter().any(|byte| *byte != 0) {
            return Err(corrupt("key holds a handle with a broken pad"));
        }
        id.extend_from_slice(data);
        used += GROUP + 1;
        groups = rest;
        if pad > 0 {
            break;
        }
    }
    let id = String::from_utf8(id).map_err(|_| corrupt("key holds a handle that is not text"))?;
    Ok((id, used))
}

pub(crate) fn row_id(prefix: &[u8], key: &[u8]) -> Result<String, TitoError> {
    let handle = key
        .strip_prefix(prefix)
        .ok_or_else(|| corrupt("key lies outside its table"))?;
    let (id, used) = handle_id(handle)?;
    if used != handle.len() {
        return Err(corrupt("key holds bytes after its handle"));
    }
    Ok(id)
}

pub(crate) fn encode_row(document: &Value) -> Result<Vec<u8>, TitoError> {
    let mut value = Vec::new();
    write_document(&mut value, document, 0)?;
    let length = u32::try_from(value.len())
        .map_err(|_| TitoError::SerializationFailed("A row document exceeds 4 GiB".to_string()))?;
    let big = value.len() > usize::from(u16::MAX);
    let mut row = Vec::with_capacity(value.len() + ROW_BIG_HEADER);
    row.push(ROW_FORMAT);
    row.push(if big { ROW_BIG } else { 0 });
    row.extend_from_slice(&1u16.to_le_bytes());
    row.extend_from_slice(&0u16.to_le_bytes());
    if big {
        row.extend_from_slice(&(DOCUMENT_COLUMN as u32).to_le_bytes());
        row.extend_from_slice(&length.to_le_bytes());
    } else {
        row.push(DOCUMENT_COLUMN as u8);
        row.extend_from_slice(&(length as u16).to_le_bytes());
    }
    row.extend_from_slice(&value);
    Ok(row)
}

fn read_le(bytes: &[u8], at: usize, width: usize) -> Result<usize, TitoError> {
    let slice = bytes
        .get(at..at + width)
        .ok_or_else(|| corrupt("ends inside its header"))?;
    Ok(slice
        .iter()
        .rev()
        .fold(0usize, |value, byte| (value << 8) | usize::from(*byte)))
}

pub(crate) fn row_document(row: &[u8]) -> Result<Value, TitoError> {
    if row.len() < ROW_PREFIX || row[0] != ROW_FORMAT {
        return Err(corrupt("is not a row"));
    }
    let big = row[1] & ROW_BIG != 0;
    let present = read_le(row, 2, 2)?;
    let absent = read_le(row, 4, 2)?;
    let (id_width, offset_width) = if big { (4, 4) } else { (1, 2) };
    let ids = ROW_PREFIX;
    let offsets = ids + (present + absent) * id_width;
    let values = offsets + present * offset_width;
    if row.len() < values {
        return Err(corrupt("ends inside its header"));
    }
    let values = &row[values..];
    for index in 0..present {
        if read_le(row, ids + index * id_width, id_width)? != DOCUMENT_COLUMN as usize {
            continue;
        }
        let end = read_le(row, offsets + index * offset_width, offset_width)?;
        let start = match index {
            0 => 0,
            _ => read_le(row, offsets + (index - 1) * offset_width, offset_width)?,
        };
        let document = values
            .get(start..end)
            .ok_or_else(|| corrupt("holds a column outside its values"))?;
        let (value, used) = read_document(document, 0)?;
        if used != document.len() {
            return Err(corrupt("holds bytes after its document"));
        }
        return Ok(value);
    }
    Err(corrupt("holds no document"))
}

fn json_type(value: &Value) -> u8 {
    match value {
        Value::Null | Value::Bool(_) => JSON_LITERAL,
        Value::Number(number) if number.is_i64() => JSON_I64,
        Value::Number(number) if number.is_u64() => JSON_U64,
        Value::Number(_) => JSON_DOUBLE,
        Value::String(_) => JSON_STRING,
        Value::Array(_) => JSON_ARRAY,
        Value::Object(_) => JSON_OBJECT,
    }
}

fn literal(value: &Value) -> u8 {
    match value {
        Value::Bool(true) => LITERAL_TRUE,
        Value::Bool(false) => LITERAL_FALSE,
        _ => LITERAL_NULL,
    }
}

fn too_large() -> TitoError {
    TitoError::SerializationFailed("A JSON document part exceeds 4 GiB".to_string())
}

fn offset(value: usize) -> Result<[u8; 4], TitoError> {
    Ok(u32::try_from(value).map_err(|_| too_large())?.to_le_bytes())
}

fn write_document(out: &mut Vec<u8>, value: &Value, depth: usize) -> Result<(), TitoError> {
    out.push(json_type(value));
    write_value(out, value, depth)
}

fn write_value(out: &mut Vec<u8>, value: &Value, depth: usize) -> Result<(), TitoError> {
    if depth > MAX_DEPTH {
        return Err(TitoError::SerializationFailed(
            "A JSON document nests too deep".to_string(),
        ));
    }
    match value {
        Value::Null | Value::Bool(_) => out.push(literal(value)),
        Value::Number(number) => {
            if let Some(number) = number.as_i64() {
                out.extend_from_slice(&number.to_le_bytes());
            } else if let Some(number) = number.as_u64() {
                out.extend_from_slice(&number.to_le_bytes());
            } else {
                let number = number.as_f64().ok_or_else(|| {
                    TitoError::SerializationFailed("A JSON number has no value".to_string())
                })?;
                out.extend_from_slice(&number.to_le_bytes());
            }
        }
        Value::String(text) => {
            write_length(out, text.len() as u64);
            out.extend_from_slice(text.as_bytes());
        }
        Value::Array(items) => write_array(out, items, depth)?,
        Value::Object(fields) => write_object(out, fields, depth)?,
    }
    Ok(())
}

fn write_length(out: &mut Vec<u8>, mut length: u64) {
    while length >= 0x80 {
        out.push((length as u8) | 0x80);
        length >>= 7;
    }
    out.push(length as u8);
}

fn write_entry(
    entries: &mut Vec<u8>,
    values: &mut Vec<u8>,
    first_value: usize,
    value: &Value,
    depth: usize,
) -> Result<(), TitoError> {
    let r#type = json_type(value);
    entries.push(r#type);
    if r#type == JSON_LITERAL {
        entries.extend_from_slice(&[literal(value), 0, 0, 0]);
        return Ok(());
    }
    entries.extend_from_slice(&offset(first_value + values.len())?);
    write_value(values, value, depth + 1)
}

fn write_object(
    out: &mut Vec<u8>,
    fields: &Map<String, Value>,
    depth: usize,
) -> Result<(), TitoError> {
    let mut fields = fields.iter().collect::<Vec<_>>();
    fields.sort_by(|left, right| left.0.as_bytes().cmp(right.0.as_bytes()));
    let entries_end = HEADER + fields.len() * (KEY_ENTRY + VALUE_ENTRY);
    let mut keys = Vec::new();
    let mut key_entries = Vec::with_capacity(fields.len() * KEY_ENTRY);
    for (key, _) in &fields {
        let length = u16::try_from(key.len()).map_err(|_| {
            TitoError::SerializationFailed(format!(
                "A JSON object key of {} bytes exceeds 65535 bytes",
                key.len()
            ))
        })?;
        key_entries.extend_from_slice(&offset(entries_end + keys.len())?);
        key_entries.extend_from_slice(&length.to_le_bytes());
        keys.extend_from_slice(key.as_bytes());
    }
    let first_value = entries_end + keys.len();
    let mut value_entries = Vec::with_capacity(fields.len() * VALUE_ENTRY);
    let mut values = Vec::new();
    for (_, value) in &fields {
        write_entry(&mut value_entries, &mut values, first_value, value, depth)?;
    }
    out.extend_from_slice(&offset(fields.len())?);
    out.extend_from_slice(&offset(first_value + values.len())?);
    out.extend_from_slice(&key_entries);
    out.extend_from_slice(&value_entries);
    out.extend_from_slice(&keys);
    out.extend_from_slice(&values);
    Ok(())
}

fn write_array(out: &mut Vec<u8>, items: &[Value], depth: usize) -> Result<(), TitoError> {
    let first_value = HEADER + items.len() * VALUE_ENTRY;
    let mut value_entries = Vec::with_capacity(items.len() * VALUE_ENTRY);
    let mut values = Vec::new();
    for item in items {
        write_entry(&mut value_entries, &mut values, first_value, item, depth)?;
    }
    out.extend_from_slice(&offset(items.len())?);
    out.extend_from_slice(&offset(first_value + values.len())?);
    out.extend_from_slice(&value_entries);
    out.extend_from_slice(&values);
    Ok(())
}

fn broken(what: &str) -> TitoError {
    TitoError::DeserializationFailed(format!("A stored JSON document {what}"))
}

fn take(bytes: &[u8], at: usize, length: usize) -> Result<&[u8], TitoError> {
    at.checked_add(length)
        .and_then(|end| bytes.get(at..end))
        .ok_or_else(|| broken("ends early"))
}

fn u32_at(bytes: &[u8], at: usize) -> Result<usize, TitoError> {
    let slice = take(bytes, at, 4)?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize)
}

fn read_length(bytes: &[u8]) -> Result<(usize, usize), TitoError> {
    let mut length = 0u64;
    for (index, byte) in bytes.iter().enumerate().take(10) {
        length |= u64::from(byte & 0x7f) << (7 * index);
        if byte & 0x80 == 0 {
            let length = usize::try_from(length).map_err(|_| broken("holds a huge string"))?;
            return Ok((length, index + 1));
        }
    }
    Err(broken("holds a broken string length"))
}

fn read_document(bytes: &[u8], depth: usize) -> Result<(Value, usize), TitoError> {
    let (&r#type, value) = bytes.split_first().ok_or_else(|| broken("is empty"))?;
    let (value, used) = read_value(r#type, value, depth)?;
    Ok((value, used + 1))
}

fn read_value(r#type: u8, bytes: &[u8], depth: usize) -> Result<(Value, usize), TitoError> {
    if depth > MAX_DEPTH {
        return Err(broken("nests too deep"));
    }
    match r#type {
        JSON_LITERAL => {
            let value = match take(bytes, 0, 1)?[0] {
                LITERAL_NULL => Value::Null,
                LITERAL_TRUE => Value::Bool(true),
                LITERAL_FALSE => Value::Bool(false),
                _ => return Err(broken("holds an unknown literal")),
            };
            Ok((value, 1))
        }
        JSON_I64 => {
            let slice = take(bytes, 0, 8)?;
            let number = i64::from_le_bytes(slice.try_into().map_err(|_| broken("ends early"))?);
            Ok((Value::from(number), 8))
        }
        JSON_U64 => {
            let slice = take(bytes, 0, 8)?;
            let number = u64::from_le_bytes(slice.try_into().map_err(|_| broken("ends early"))?);
            Ok((Value::from(number), 8))
        }
        JSON_DOUBLE => {
            let slice = take(bytes, 0, 8)?;
            let number = f64::from_le_bytes(slice.try_into().map_err(|_| broken("ends early"))?);
            let number =
                Number::from_f64(number).ok_or_else(|| broken("holds no finite number"))?;
            Ok((Value::Number(number), 8))
        }
        JSON_STRING => {
            let (length, used) = read_length(bytes)?;
            let text = take(bytes, used, length)?;
            let text =
                std::str::from_utf8(text).map_err(|_| broken("holds a string that is not text"))?;
            Ok((Value::String(text.to_string()), used + length))
        }
        JSON_OBJECT => {
            let count = u32_at(bytes, 0)?;
            let size = u32_at(bytes, 4)?;
            let body = take(bytes, 0, size)?;
            let mut fields = Map::new();
            for index in 0..count {
                let entry = HEADER + index * KEY_ENTRY;
                let key_at = u32_at(body, entry)?;
                let key_length = take(body, entry + 4, 2)?;
                let key_length = usize::from(u16::from_le_bytes([key_length[0], key_length[1]]));
                let key = std::str::from_utf8(take(body, key_at, key_length)?)
                    .map_err(|_| broken("holds a key that is not text"))?;
                let value = read_entry(
                    body,
                    HEADER + count * KEY_ENTRY + index * VALUE_ENTRY,
                    depth,
                )?;
                fields.insert(key.to_string(), value);
            }
            Ok((Value::Object(fields), size))
        }
        JSON_ARRAY => {
            let count = u32_at(bytes, 0)?;
            let size = u32_at(bytes, 4)?;
            let body = take(bytes, 0, size)?;
            let mut items = Vec::with_capacity(count.min(body.len() / VALUE_ENTRY));
            for index in 0..count {
                items.push(read_entry(body, HEADER + index * VALUE_ENTRY, depth)?);
            }
            Ok((Value::Array(items), size))
        }
        _ => Err(broken("holds a value of an unknown type")),
    }
}

fn read_entry(body: &[u8], entry: usize, depth: usize) -> Result<Value, TitoError> {
    let r#type = take(body, entry, 1)?[0];
    if r#type == JSON_LITERAL {
        return Ok(read_value(r#type, take(body, entry + 1, 1)?, depth + 1)?.0);
    }
    let at = u32_at(body, entry + 1)?;
    let value = body.get(at..).ok_or_else(|| broken("ends early"))?;
    Ok(read_value(r#type, value, depth + 1)?.0)
}

fn read_datum(bytes: &[u8]) -> Result<(Option<Value>, usize), TitoError> {
    let (&flag, rest) = bytes
        .split_first()
        .ok_or_else(|| broken("result row ends early"))?;
    match flag {
        DATUM_NULL => Ok((None, 1)),
        DATUM_JSON => {
            let (value, used) = read_document(rest, 0)?;
            Ok((Some(value), used + 1))
        }
        _ => Err(broken("result holds a value that is no JSON")),
    }
}

fn read_text_datum(bytes: &[u8]) -> Result<(String, usize), TitoError> {
    let (&flag, rest) = bytes
        .split_first()
        .ok_or_else(|| broken("result row ends early"))?;
    if flag != DATUM_COMPACT_BYTES {
        return Err(broken("result row starts with no id"));
    }
    let (zigzag, used) = read_length(rest)?;
    if zigzag & 1 == 1 {
        return Err(broken("result row holds a negative id length"));
    }
    let length = zigzag >> 1;
    let id = std::str::from_utf8(take(rest, used, length)?)
        .map_err(|_| broken("result row holds an id that is not text"))?;
    Ok((id.to_string(), 1 + used + length))
}

pub(crate) struct ProjectedRow {
    pub(crate) id: String,
    pub(crate) values: Vec<Option<Value>>,
}

pub(crate) fn projected_rows(data: &[u8], paths: usize) -> Result<Vec<ProjectedRow>, TitoError> {
    let mut rows = Vec::new();
    let mut rest = data;
    while !rest.is_empty() {
        let (id, used) = read_text_datum(rest)?;
        rest = &rest[used..];
        let mut values = Vec::with_capacity(paths);
        for _ in 0..paths {
            let (value, used) = read_datum(rest)?;
            rest = &rest[used..];
            values.push(value);
        }
        rows.push(ProjectedRow { id, values });
    }
    Ok(rows)
}

pub(crate) fn path_steps(path: &str) -> Option<Vec<&str>> {
    let steps = path.split('.').collect::<Vec<_>>();
    let plain = steps.iter().all(|step| {
        let mut characters = step.chars();
        characters
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
            && characters.all(|next| next.is_ascii_alphanumeric() || next == '_')
    });
    plain.then_some(steps)
}

pub(crate) fn json_path(path: &str) -> String {
    format!("$.{path}")
}

pub(crate) fn document_field(document: &Value, path: &str) -> Option<Value> {
    let mut current = document;
    for step in path.split('.') {
        current = current.as_object()?.get(step)?;
    }
    Some(current.clone())
}

pub(crate) fn place_field(target: &mut Map<String, Value>, path: &str, value: Value) {
    let steps = path.split('.').collect::<Vec<_>>();
    let Some((last, parents)) = steps.split_last() else {
        return;
    };
    let mut current = target;
    for step in parents {
        let slot = current
            .entry(step.to_string())
            .or_insert_with(|| Value::Object(Map::new()));
        if !slot.is_object() {
            *slot = Value::Object(Map::new());
        }
        let Value::Object(next) = slot else {
            return;
        };
        current = next;
    }
    current.insert(last.to_string(), value);
}
