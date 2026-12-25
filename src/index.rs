use crate::{
    error::TitoError,
    key_encoder::{encode_index_integer, encode_index_string},
    types::{
        TitoIndex, TitoIndexBound, TitoIndexField, TitoIndexFieldType, TitoIndexValue,
        TitoModelTrait,
    },
    utils::{prefix_end, sanitize_json_error},
};
use serde::de::{DeserializeOwned, IgnoredAny};
use serde_json::{Map, Value};
use std::collections::HashSet;

pub(crate) const INDEX_KEY_PREFIX: &str = "index:";

pub(crate) struct Entry {
    pub(crate) key: String,
    pub(crate) name: &'static str,
    pub(crate) fields: Vec<TitoIndexField>,
    pub(crate) value: TitoIndexValue,
    pub(crate) unique: bool,
}

#[derive(Clone)]
pub(crate) enum Holds {
    Full,
    KeysOnly,
    Part(Vec<u8>),
}

#[derive(Clone)]
pub(crate) struct RememberedEntry {
    pub(crate) key: String,
    pub(crate) holds: Holds,
}

enum Stored<'a> {
    KeysOnly,
    Id(&'a [u8]),
    Full(&'a [u8]),
    Part(&'a [u8]),
}

fn stored<'a>(key: &str, value: &'a [u8]) -> Result<Stored<'a>, TitoError> {
    match value.first() {
        None => Ok(Stored::KeysOnly),
        Some(b'"') => Ok(Stored::Id(value)),
        Some(b'{') => Ok(Stored::Full(value)),
        Some(b'[') => Ok(Stored::Part(value)),
        Some(_) => Err(TitoError::IndexError(format!(
            "Index key '{key}' holds a value that is no index entry"
        ))),
    }
}

fn encode_field(field: &TitoIndexField) -> String {
    match field {
        TitoIndexField::Text(value) => encode_index_string(value),
        TitoIndexField::Number(value) => encode_index_integer(*value),
    }
}

fn encode_fields(fields: &[TitoIndexField]) -> String {
    fields
        .iter()
        .map(encode_field)
        .collect::<Vec<_>>()
        .join(":")
}

pub(crate) fn validate_name(name: &str) -> Result<(), TitoError> {
    if name.is_empty() || name.contains(':') || name.contains('\\') {
        return Err(TitoError::IndexError(format!(
            "Index name '{name}' must be non-empty and hold no ':' or '\\'"
        )));
    }
    Ok(())
}

fn validate_values(name: &str, fields: &[TitoIndexField]) -> Result<(), TitoError> {
    for field in fields {
        if matches!(field, TitoIndexField::Text(value) if value.is_empty()) {
            return Err(TitoError::IndexError(format!(
                "Index '{name}' was handed an empty Text value"
            )));
        }
    }
    Ok(())
}

fn validate_index(index: &TitoIndex) -> Result<(), TitoError> {
    validate_name(index.name)?;
    if index.fields.is_empty() {
        return Err(TitoError::IndexError(format!(
            "Index '{}' has no field",
            index.name
        )));
    }
    validate_values(index.name, &index.fields)?;
    if index.unique && matches!(index.value, TitoIndexValue::Part(_)) {
        return Err(TitoError::IndexError(format!(
            "Unique index '{}' must hold Full copies or only the record id (KeysOnly)",
            index.name
        )));
    }
    if matches!(index.value, TitoIndexValue::Part(paths) if paths.is_empty()) {
        return Err(TitoError::IndexError(format!(
            "Part index '{}' names no field",
            index.name
        )));
    }
    Ok(())
}

pub(crate) fn unique_key(name: &str, values: &[TitoIndexField]) -> Result<String, TitoError> {
    validate_name(name)?;
    if values.is_empty() {
        return Err(TitoError::IndexError(format!(
            "A lookup by unique index '{name}' needs its values"
        )));
    }
    validate_values(name, values)?;
    Ok(format!(
        "{INDEX_KEY_PREFIX}{name}:{}:",
        encode_fields(values)
    ))
}

pub(crate) fn entries<T: TitoModelTrait>(record: &T) -> Result<Vec<Entry>, TitoError> {
    let id = record.id();
    let mut entries = Vec::new();
    let mut seen = HashSet::new();
    for index in record.indexes() {
        validate_index(&index)?;
        let values = encode_fields(&index.fields);
        let key = if index.unique {
            format!("{INDEX_KEY_PREFIX}{}:{values}:", index.name)
        } else {
            format!(
                "{INDEX_KEY_PREFIX}{}:{values}:{}:",
                index.name,
                encode_index_string(&id)
            )
        };
        if seen.insert(key.clone()) {
            entries.push(Entry {
                key,
                name: index.name,
                fields: index.fields,
                value: index.value,
                unique: index.unique,
            });
        }
    }
    Ok(entries)
}

pub(crate) fn entry_bytes(
    entry: &Entry,
    id: &str,
    json: &Value,
    record: &[u8],
) -> Result<Vec<u8>, TitoError> {
    match entry.value {
        TitoIndexValue::Full if json.is_object() => Ok(record.to_vec()),
        TitoIndexValue::Full => Err(TitoError::IndexError(format!(
            "Index '{}' keeps full copies, which needs a record stored as an object",
            entry.name
        ))),
        TitoIndexValue::KeysOnly if entry.unique => serde_json::to_vec(id)
            .map_err(|error| TitoError::SerializationFailed(sanitize_json_error(&error))),
        TitoIndexValue::KeysOnly => Ok(Vec::new()),
        TitoIndexValue::Part(paths) => part_bytes(paths, id, json),
    }
}

pub(crate) fn remembered_entry(entry: &Entry, value: &[u8]) -> RememberedEntry {
    let holds = match entry.value {
        TitoIndexValue::Full => Holds::Full,
        TitoIndexValue::KeysOnly => Holds::KeysOnly,
        TitoIndexValue::Part(_) => Holds::Part(value.to_vec()),
    };
    RememberedEntry {
        key: entry.key.clone(),
        holds,
    }
}

pub(crate) fn remembered_entries_from_bytes<T: TitoModelTrait + DeserializeOwned>(
    bytes: &[u8],
) -> Result<Vec<RememberedEntry>, TitoError> {
    let record: T = serde_json::from_slice(bytes).map_err(|error| {
        TitoError::DeserializationFailed(format!(
            "Failed to deserialize record: {}",
            sanitize_json_error(&error)
        ))
    })?;
    let id = record.id();
    let entries = entries(&record)?;
    let json = entries
        .iter()
        .any(|entry| matches!(entry.value, TitoIndexValue::Part(_)))
        .then(|| {
            serde_json::from_slice::<Value>(bytes).map_err(|error| {
                TitoError::DeserializationFailed(format!(
                    "Failed to deserialize record JSON: {}",
                    sanitize_json_error(&error)
                ))
            })
        })
        .transpose()?;
    let mut remembered = Vec::with_capacity(entries.len());
    for entry in entries {
        let holds = match entry.value {
            TitoIndexValue::Full => Holds::Full,
            TitoIndexValue::KeysOnly => Holds::KeysOnly,
            TitoIndexValue::Part(paths) => {
                let json = json.as_ref().ok_or_else(|| {
                    TitoError::Internal("Missing parsed JSON for Part index".to_string())
                })?;
                Holds::Part(part_bytes(paths, &id, json)?)
            }
        };
        remembered.push(RememberedEntry {
            key: entry.key,
            holds,
        });
    }
    Ok(remembered)
}

pub(crate) fn part_bytes(paths: &[&str], id: &str, json: &Value) -> Result<Vec<u8>, TitoError> {
    let mut part = Value::Object(Map::new());
    for path in paths {
        let steps = path.split('.').collect::<Vec<_>>();
        copy_path(json, &steps, &mut part);
    }
    serde_json::to_vec(&Value::Array(vec![Value::String(id.to_string()), part]))
        .map_err(|error| TitoError::SerializationFailed(sanitize_json_error(&error)))
}

fn copy_path(source: &Value, path: &[&str], target: &mut Value) {
    let Some((field, rest)) = path.split_first() else {
        return;
    };
    let Some(child) = source.get(*field) else {
        return;
    };
    let Value::Object(copied) = target else {
        return;
    };
    if rest.is_empty() {
        copied.insert(field.to_string(), child.clone());
        return;
    }
    match child {
        Value::Array(items) => {
            let slot = copied.entry(field.to_string()).or_insert_with(|| {
                Value::Array(items.iter().map(|_| Value::Object(Map::new())).collect())
            });
            if let Value::Array(copies) = slot {
                for (item, copy) in items.iter().zip(copies.iter_mut()) {
                    copy_path(item, rest, copy);
                }
            }
        }
        Value::Object(_) => {
            let slot = copied
                .entry(field.to_string())
                .or_insert_with(|| Value::Object(Map::new()));
            copy_path(child, rest, slot);
        }
        Value::Null => {
            copied.entry(field.to_string()).or_insert(Value::Null);
        }
        _ => {}
    }
}

fn key_segments(key: &str) -> Vec<String> {
    let mut segments = Vec::new();
    let mut current = String::new();
    let mut escaped = false;
    for character in key.chars() {
        if escaped {
            current.push(character);
            escaped = false;
        } else if character == '\\' {
            escaped = true;
        } else if character == ':' {
            segments.push(std::mem::take(&mut current));
        } else {
            current.push(character);
        }
    }
    segments.push(current);
    segments
}

fn key_id(key: &str) -> String {
    let mut segments = key_segments(key);
    segments.pop();
    segments.pop().unwrap_or_default()
}

pub(crate) fn matched_tuple(
    key: &str,
    name: &str,
    prefix: &[TitoIndexField],
    types: &[TitoIndexFieldType],
) -> Result<(Vec<TitoIndexField>, String), TitoError> {
    let malformed = || TitoError::IndexError(format!("Invalid nonunique tuple in index '{name}'"));
    let (start, _) = query_range(name, prefix, None, None)?;
    let suffix = key.strip_prefix(&start).ok_or_else(malformed)?;
    let mut segments = key_segments(suffix);
    if segments.pop().as_deref() != Some("") {
        return Err(malformed());
    }
    let id = segments.pop().ok_or_else(malformed)?;
    if segments.len() != types.len() || id.is_empty() || segments.iter().any(String::is_empty) {
        return Err(malformed());
    }
    let tuple = segments
        .into_iter()
        .zip(types)
        .map(|(segment, field)| match field {
            TitoIndexFieldType::Text => Ok(TitoIndexField::Text(segment)),
            TitoIndexFieldType::Number => {
                let ordered = segment.parse::<u64>().map_err(|_| malformed())?;
                Ok(TitoIndexField::Number((ordered ^ (1_u64 << 63)) as i64))
            }
        })
        .collect::<Result<Vec<_>, TitoError>>()?;
    // A malformed escape or noncanonical number must never become the next seek bound.
    let mut canonical = encode_fields(&tuple);
    if !tuple.is_empty() {
        canonical.push(':');
    }
    canonical.push_str(&encode_index_string(&id));
    canonical.push(':');
    if canonical != suffix {
        return Err(malformed());
    }
    Ok((tuple, id))
}

pub(crate) fn primary_id(
    key: &str,
    value: &[u8],
    unique: bool,
) -> Result<Option<String>, TitoError> {
    match stored(key, value)? {
        Stored::KeysOnly if !unique => Ok(Some(key_id(key))),
        Stored::Id(bytes) => stored_id(key, bytes).map(Some),
        _ => Ok(None),
    }
}

pub(crate) fn record<T: crate::types::TitoModelConstraints>(
    key: &str,
    value: &[u8],
    unique: bool,
    primaries: &crate::read::Primaries,
) -> Result<(T, Vec<u8>), TitoError> {
    let Some(id) = primary_id(key, value, unique)? else {
        return copied_record_with_bytes(key, value, unique);
    };
    let bytes = primaries
        .get(&crate::base::storage_key::<T>(&id))
        .ok_or_else(|| TitoError::IndexError(format!("Index key '{key}' has no primary record")))?;
    let record = crate::base::stored_record::<T>(key, &id, bytes)?;
    if !entries(&record)?.iter().any(|entry| {
        entry.key == key
            && entry.value == TitoIndexValue::KeysOnly
            && entry.unique != value.is_empty()
    }) {
        return Err(TitoError::IndexError(format!(
            "Primary record disagrees with index key '{key}'"
        )));
    }
    Ok((record, bytes.clone()))
}

pub(crate) fn full_copy<T: TitoModelTrait + DeserializeOwned>(
    key: &str,
    value: &[u8],
) -> Result<T, TitoError> {
    copied_record_with_bytes(key, value, false).map(|(record, _)| record)
}

pub(crate) fn unique_copy<T: TitoModelTrait + DeserializeOwned>(
    key: &str,
    value: &[u8],
) -> Result<T, TitoError> {
    copied_record_with_bytes(key, value, true).map(|(record, _)| record)
}

fn copied_record_with_bytes<T: TitoModelTrait + DeserializeOwned>(
    key: &str,
    value: &[u8],
    unique: bool,
) -> Result<(T, Vec<u8>), TitoError> {
    let bytes = match stored(key, value)? {
        Stored::Full(bytes) => bytes,
        Stored::KeysOnly => {
            return Err(TitoError::IndexError(format!(
                "Index key '{key}' is a KeysOnly entry and holds no record"
            )))
        }
        Stored::Id(_) => {
            return Err(TitoError::IndexError(format!(
            "Index key '{key}' holds only a record id; read it with read_unique_id or execute_ids"
        )))
        }
        Stored::Part(_) => {
            return Err(TitoError::IndexError(format!(
                "Index key '{key}' is a Part entry; read it with execute_part"
            )))
        }
    };
    let record: T = serde_json::from_slice(bytes).map_err(|error| {
        TitoError::DeserializationFailed(format!(
            "Failed to deserialize the copied record of index key '{key}': {}",
            sanitize_json_error(&error)
        ))
    })?;
    if !entries(&record)?.iter().any(|entry| {
        entry.key == key && entry.value == TitoIndexValue::Full && (entry.unique || !unique)
    }) {
        return Err(TitoError::IndexError(format!(
            "Copied record for index key '{key}' disagrees with its key"
        )));
    }
    Ok((record, bytes.to_vec()))
}

pub(crate) fn part_copy<P: DeserializeOwned>(key: &str, value: &[u8]) -> Result<P, TitoError> {
    let bytes = match stored(key, value)? {
        Stored::Part(bytes) => bytes,
        Stored::KeysOnly => {
            return Err(TitoError::IndexError(format!(
                "Index key '{key}' is a KeysOnly entry and holds no part"
            )))
        }
        Stored::Id(_) => {
            return Err(TitoError::IndexError(format!(
                "Index key '{key}' holds only a record id; read it with execute_ids"
            )))
        }
        Stored::Full(_) => {
            return Err(TitoError::IndexError(format!(
                "Index key '{key}' holds a full record; read it with execute"
            )))
        }
    };
    let (id, part): (String, P) = serde_json::from_slice(bytes).map_err(|error| {
        TitoError::DeserializationFailed(format!(
            "Failed to deserialize the part of index key '{key}': {}",
            sanitize_json_error(&error)
        ))
    })?;
    if key_id(key) != id {
        return Err(TitoError::IndexError(format!(
            "Part for index key '{key}' disagrees with its key"
        )));
    }
    Ok(part)
}

pub(crate) fn entry_id<T: TitoModelTrait + DeserializeOwned>(
    key: &str,
    value: &[u8],
) -> Result<String, TitoError> {
    match stored(key, value)? {
        Stored::KeysOnly => Ok(key_id(key)),
        Stored::Id(bytes) => stored_id(key, bytes),
        Stored::Part(bytes) => {
            let (id, _): (String, IgnoredAny) = serde_json::from_slice(bytes).map_err(|error| {
                TitoError::DeserializationFailed(format!(
                    "Failed to deserialize the part of index key '{key}': {}",
                    sanitize_json_error(&error)
                ))
            })?;
            if key_id(key) != id {
                return Err(TitoError::IndexError(format!(
                    "Part for index key '{key}' disagrees with its key"
                )));
            }
            Ok(id)
        }
        Stored::Full(_) => Ok(full_copy::<T>(key, value)?.id()),
    }
}

pub(crate) fn unique_id(key: &str, value: &[u8]) -> Result<String, TitoError> {
    match stored(key, value)? {
        Stored::Id(bytes) => stored_id(key, bytes),
        Stored::Full(_) => Err(TitoError::IndexError(format!(
            "Index key '{key}' holds a full record; read it with read_unique"
        ))),
        Stored::KeysOnly | Stored::Part(_) => Err(TitoError::IndexError(format!(
            "Index key '{key}' is no entry of a unique index"
        ))),
    }
}

pub(crate) fn unique_holder<T: TitoModelTrait + DeserializeOwned>(
    key: &str,
    value: &[u8],
) -> Result<String, TitoError> {
    match stored(key, value)? {
        Stored::Id(bytes) => stored_id(key, bytes),
        Stored::Full(_) => Ok(unique_copy::<T>(key, value)?.id()),
        Stored::KeysOnly | Stored::Part(_) => Err(TitoError::IndexError(format!(
            "Index key '{key}' is no entry of a unique index"
        ))),
    }
}

fn stored_id(key: &str, bytes: &[u8]) -> Result<String, TitoError> {
    let id: String = serde_json::from_slice(bytes).map_err(|error| {
        TitoError::DeserializationFailed(format!(
            "Failed to deserialize the record id of index key '{key}': {}",
            sanitize_json_error(&error)
        ))
    })?;
    if id.is_empty() {
        return Err(TitoError::IndexError(format!(
            "Index key '{key}' holds an empty record id"
        )));
    }
    Ok(id)
}

pub(crate) fn query_range(
    name: &str,
    values: &[TitoIndexField],
    lower: Option<&TitoIndexBound>,
    upper: Option<&TitoIndexBound>,
) -> Result<(String, String), TitoError> {
    validate_name(name)?;
    validate_values(name, values)?;
    let prefix = if values.is_empty() {
        format!("{INDEX_KEY_PREFIX}{name}:")
    } else {
        format!("{INDEX_KEY_PREFIX}{name}:{}:", encode_fields(values))
    };
    let start = match lower {
        None => prefix.clone(),
        Some(TitoIndexBound::Included(fields)) => {
            format!("{prefix}{}:", bound_fields(name, fields)?)
        }
        Some(TitoIndexBound::Excluded(fields)) => {
            prefix_end(format!("{prefix}{}:", bound_fields(name, fields)?))
        }
    };
    let end = match upper {
        None => prefix_end(prefix.clone()),
        Some(TitoIndexBound::Included(fields)) => {
            prefix_end(format!("{prefix}{}:", bound_fields(name, fields)?))
        }
        Some(TitoIndexBound::Excluded(fields)) => {
            format!("{prefix}{}:", bound_fields(name, fields)?)
        }
    };
    Ok((start, end))
}

fn bound_fields(name: &str, fields: &[TitoIndexField]) -> Result<String, TitoError> {
    if fields.is_empty() {
        return Err(TitoError::IndexError(format!(
            "A bound on index '{name}' needs at least one value"
        )));
    }
    validate_values(name, fields)?;
    Ok(encode_fields(fields))
}
