use crate::key_encoder::encode_index_string;
use crate::types::Guard;
use std::collections::{BTreeMap, HashSet};

pub(crate) const FENCE_KEY_PREFIX: &str = "fence:";

pub(crate) const DEFAULT_SHARED_FENCE_KEYS: u16 = 8;
pub(crate) const NAME_SHARED_FENCE_KEYS: u16 = 64;

const NAMES: &str = "";

struct GuardedRecord {
    guard: Guard,
    shared_fence_keys: u16,
}

#[derive(Default)]
pub(crate) struct Guards {
    records: BTreeMap<(String, String), GuardedRecord>,
    written_keys: HashSet<Vec<u8>>,
}

fn fence_key_base(table: &str, id: &str) -> String {
    format!(
        "{FENCE_KEY_PREFIX}{}:{}",
        encode_index_string(table),
        encode_index_string(id)
    )
}

pub(crate) fn shared_fence_key(table: &str, id: &str, number: u16) -> String {
    format!("{}:{number}", fence_key_base(table, id))
}

pub(crate) fn exclusive_fence_key(table: &str, id: &str) -> String {
    format!("{}:exclusive", fence_key_base(table, id))
}

pub(crate) fn record_fence_keys(table: &str, id: &str, shared_fence_keys: u16) -> Vec<String> {
    let shared_fence_keys = shared_fence_keys.max(1);
    let mut keys: Vec<String> = (0..shared_fence_keys)
        .map(|number| shared_fence_key(table, id, number))
        .collect();
    keys.push(exclusive_fence_key(table, id));
    keys
}

pub(crate) fn name_fence_keys(name: &str) -> Vec<String> {
    record_fence_keys(NAMES, name, NAME_SHARED_FENCE_KEYS)
}

pub(crate) fn note_guard(
    guards: &mut Guards,
    table: &str,
    id: &str,
    guard: Guard,
    shared_fence_keys: u16,
) {
    if guard == Guard::None {
        return;
    }
    let shared_fence_keys = shared_fence_keys.max(1);
    let held = guards
        .records
        .entry((table.to_string(), id.to_string()))
        .or_insert(GuardedRecord {
            guard,
            shared_fence_keys,
        });
    held.guard = held.guard.max(guard);
    held.shared_fence_keys = held.shared_fence_keys.max(shared_fence_keys);
}

pub(crate) fn note_name(guards: &mut Guards, name: &str) {
    note_guard(guards, NAMES, name, Guard::Share, NAME_SHARED_FENCE_KEYS);
}

pub(crate) fn note_write(guards: &mut Guards, key: &[u8]) {
    if key.starts_with(FENCE_KEY_PREFIX.as_bytes()) {
        guards.written_keys.insert(key.to_vec());
    }
}

pub(crate) fn guard_keys(guards: &Guards, wrote: bool, pick: u64) -> Vec<String> {
    let exclusive = guards
        .records
        .values()
        .any(|held| held.guard == Guard::Update);
    if !wrote && !exclusive {
        return Vec::new();
    }
    guards
        .records
        .iter()
        .filter_map(|((table, id), held)| {
            let key = match held.guard {
                Guard::None => return None,
                Guard::Share => {
                    let number = (pick % u64::from(held.shared_fence_keys.max(1))) as u16;
                    shared_fence_key(table, id, number)
                }
                Guard::Update => exclusive_fence_key(table, id),
            };
            (!guards.written_keys.contains(key.as_bytes())).then_some(key)
        })
        .collect()
}
