use crate::key_encoder::encode_index_string;
use crate::types::Guard;
use std::cmp::Reverse;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::hash::BuildHasher;
use std::sync::{Arc, Mutex, MutexGuard};

pub(crate) const FENCE_KEY_PREFIX: &str = "fence:";

const TABLE_KEY_PREFIX: &str = "table:";

pub(crate) const SHARED_FENCE_KEYS: usize = 16;

const NAMES: &str = "";

const REMEMBERED_FENCES: usize = 8_192;

#[derive(Default)]
pub(crate) struct Guards {
    records: BTreeMap<(String, String), Guard>,
    written_keys: HashSet<Vec<u8>>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Lost {
    SharedKeys,
    Records(BTreeSet<Vec<u8>>),
}

#[derive(Default)]
pub(crate) struct GuardKeys {
    pub(crate) exclusive: Vec<String>,
    pub(crate) shared: Vec<String>,
}

fn fence_key_base(table: &str, id: &str) -> String {
    format!(
        "{FENCE_KEY_PREFIX}{}:{}",
        encode_index_string(table),
        encode_index_string(id)
    )
}

fn shared_fence_key(base: &str, number: usize) -> String {
    format!("{base}:{number}")
}

fn exclusive_fence_key(base: &str) -> String {
    format!("{base}:exclusive")
}

pub(crate) fn exclusive_key_of(record: &[u8]) -> Vec<u8> {
    [record, b":exclusive"].concat()
}

pub(crate) fn record_fence_keys(table: &str, id: &str) -> Vec<String> {
    let base = fence_key_base(table, id);
    let mut keys: Vec<String> = (0..SHARED_FENCE_KEYS)
        .map(|number| shared_fence_key(&base, number))
        .collect();
    keys.push(exclusive_fence_key(&base));
    keys
}

pub(crate) fn name_fence_keys(name: &str) -> Vec<String> {
    record_fence_keys(NAMES, name)
}

pub(crate) fn note_guard(guards: &mut Guards, table: &str, id: &str, guard: Guard) {
    if guard == Guard::None {
        return;
    }
    let held = guards
        .records
        .entry((table.to_string(), id.to_string()))
        .or_insert(guard);
    *held = (*held).max(guard);
}

pub(crate) fn note_name(guards: &mut Guards, name: &str) {
    note_guard(guards, NAMES, name, Guard::Share);
}

pub(crate) fn note_write(guards: &mut Guards, key: &[u8]) {
    if key.starts_with(FENCE_KEY_PREFIX.as_bytes()) {
        guards.written_keys.insert(key.to_vec());
    }
}

fn contested(key: &[u8]) -> Vec<u8> {
    if key.starts_with(FENCE_KEY_PREFIX.as_bytes()) {
        let end = key.iter().rposition(|byte| *byte == b':');
        return key[..end.unwrap_or(key.len())].to_vec();
    }
    match key.strip_prefix(TABLE_KEY_PREFIX.as_bytes()) {
        Some(record) => [FENCE_KEY_PREFIX.as_bytes(), record].concat(),
        None => key.to_vec(),
    }
}

pub(crate) fn guard_keys(guards: &Guards, wrote: bool) -> GuardKeys {
    let mut keys = GuardKeys::default();
    let exclusive = guards.records.values().any(|guard| *guard == Guard::Update);
    if !wrote && !exclusive {
        return keys;
    }
    for ((table, id), guard) in &guards.records {
        let base = fence_key_base(table, id);
        let exclusive = exclusive_fence_key(&base);
        if guards.written_keys.contains(exclusive.as_bytes()) {
            continue;
        }
        match guard {
            Guard::None => {}
            Guard::Share => keys.shared.push(base),
            Guard::Update => keys.exclusive.push(exclusive),
        }
    }
    keys
}

#[derive(Clone, Copy, Default)]
struct SharedKey {
    last_save: u64,
    saving: bool,
    foreign: bool,
}

type SharedKeys = [SharedKey; SHARED_FENCE_KEYS];

fn free_key(keys: &SharedKeys, first: usize, start_version: u64) -> Option<usize> {
    (0..SHARED_FENCE_KEYS)
        .map(|step| (first + step) % SHARED_FENCE_KEYS)
        .filter(|&number| !keys[number].saving && keys[number].last_save < start_version)
        .min_by_key(|&number| (keys[number].foreign, Reverse(keys[number].last_save)))
}

fn note_foreign(keys: &mut SharedKeys, number: usize, version: u64) {
    keys[number].last_save = keys[number].last_save.max(version);
    keys[number].foreign = true;
    if keys.iter().all(|key| key.foreign) {
        for key in keys {
            key.foreign = false;
        }
    }
}

#[derive(Default)]
struct Remembered {
    recent: HashMap<String, SharedKeys>,
    older: HashMap<String, SharedKeys>,
}

impl Remembered {
    fn keys(&mut self, base: &str) -> &mut SharedKeys {
        if self.recent.len() >= REMEMBERED_FENCES && !self.recent.contains_key(base) {
            self.older = std::mem::take(&mut self.recent);
        }
        let older = &mut self.older;
        self.recent
            .entry(base.to_string())
            .or_insert_with(|| older.remove(base).unwrap_or_default())
    }
}

#[derive(Default)]
pub(crate) struct SharedFences {
    order: RandomState,
    remembered: Mutex<Remembered>,
}

impl SharedFences {
    fn remembered(&self) -> MutexGuard<'_, Remembered> {
        self.remembered
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn take(
        self: &Arc<Self>,
        bases: Vec<String>,
        start_version: u64,
    ) -> Option<TakenFences> {
        let mut taken = TakenFences {
            fences: self.clone(),
            keys: Vec::with_capacity(bases.len()),
        };
        let mut remembered = self.remembered();
        for base in bases {
            let first = self.order.hash_one(&base) as usize % SHARED_FENCE_KEYS;
            let keys = remembered.keys(&base);
            let Some(number) = free_key(keys, first, start_version) else {
                drop(remembered);
                return None;
            };
            keys[number].saving = true;
            taken.keys.push((base, number));
        }
        drop(remembered);
        Some(taken)
    }
}

pub(crate) struct TakenFences {
    fences: Arc<SharedFences>,
    keys: Vec<(String, usize)>,
}

impl TakenFences {
    pub(crate) fn keys(&self) -> Vec<String> {
        self.keys
            .iter()
            .map(|(base, number)| shared_fence_key(base, *number))
            .collect()
    }

    pub(crate) fn saved(self, version: u64) {
        let mut remembered = self.fences.remembered();
        for (base, number) in &self.keys {
            let key = &mut remembered.keys(base)[*number];
            key.last_save = key.last_save.max(version);
        }
    }

    pub(crate) fn refused(self, errors: &[Option<(Vec<u8>, u64)>]) -> Option<Lost> {
        let shared: HashMap<Vec<u8>, (&str, usize)> = self
            .keys
            .iter()
            .map(|(base, number)| {
                let key = shared_fence_key(base, *number).into_bytes();
                (key, (base.as_str(), *number))
            })
            .collect();
        let mut remembered = self.fences.remembered();
        let mut records = BTreeSet::new();
        for (key, version) in errors.iter().flatten() {
            match shared.get(key) {
                Some((base, number)) => note_foreign(remembered.keys(base), *number, *version),
                None => {
                    records.insert(contested(key));
                }
            }
        }
        if !records.is_empty() {
            return Some(Lost::Records(records));
        }
        (!errors.is_empty() && errors.iter().all(Option::is_some)).then_some(Lost::SharedKeys)
    }
}

impl Drop for TakenFences {
    fn drop(&mut self) {
        let mut remembered = self.fences.remembered();
        for (base, number) in &self.keys {
            remembered.keys(base)[*number].saving = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "fence:shops:one";

    fn book() -> Arc<SharedFences> {
        Arc::new(SharedFences::default())
    }

    fn take(book: &Arc<SharedFences>, start_version: u64) -> Option<TakenFences> {
        book.take(vec![BASE.to_string()], start_version)
    }

    fn key_of(taken: &TakenFences) -> Vec<u8> {
        taken.keys()[0].clone().into_bytes()
    }

    #[test]
    fn saves_that_overlap_take_different_keys_and_a_later_save_takes_the_last_one_again() {
        let book = &book();
        let long = take(book, 10).unwrap();
        let short = take(book, 20).unwrap();
        let long_key = key_of(&long);
        let short_key = key_of(&short);
        assert_ne!(long_key, short_key);
        short.saved(21);
        for start in [30, 40, 50] {
            let next = take(book, start).unwrap();
            assert_eq!(key_of(&next), short_key);
            next.saved(start + 1);
        }
        long.saved(60);
        let next = take(book, 55).unwrap();
        assert_eq!(key_of(&next), short_key);
        next.saved(61);
        assert_ne!(key_of(&take(book, 60).unwrap()), long_key);
    }

    #[test]
    fn a_save_is_turned_away_when_every_key_was_used_since_it_began() {
        let book = &book();
        for commit in 0..SHARED_FENCE_KEYS as u64 {
            take(book, 10).unwrap().saved(20 + commit);
        }
        assert!(take(book, 10).is_none());
        assert!(take(book, 100).is_some());
    }

    #[test]
    fn a_save_that_is_turned_away_or_cut_off_gives_its_keys_back() {
        let book = &book();
        for commit in 0..SHARED_FENCE_KEYS as u64 {
            take(book, 10).unwrap().saved(20 + commit);
        }
        let other = "fence:shops:two".to_string();
        assert!(book
            .take(vec![other.clone(), BASE.to_string()], 10)
            .is_none());
        let held = (0..SHARED_FENCE_KEYS)
            .map(|_| book.take(vec![other.clone()], 10).unwrap())
            .collect::<Vec<_>>();
        assert!(book.take(vec![other.clone()], 10).is_none());
        drop(held);
        assert!(book.take(vec![other], 10).is_some());
    }

    #[test]
    fn a_key_another_server_uses_is_avoided_until_every_key_is_foreign() {
        let book = &book();
        let mut foreign = Vec::new();
        for start in 1..SHARED_FENCE_KEYS as u64 {
            let taken = take(book, start * 10).unwrap();
            let key = key_of(&taken);
            assert!(!foreign.contains(&key));
            foreign.push(key.clone());
            assert_eq!(
                taken.refused(&[Some((key, start * 10 + 5))]),
                Some(Lost::SharedKeys)
            );
        }
        let last = take(book, 1_000).unwrap();
        let last_key = key_of(&last);
        assert!(!foreign.contains(&last_key));
        assert_eq!(
            last.refused(&[Some((last_key.clone(), 1_005))]),
            Some(Lost::SharedKeys)
        );
        assert_eq!(key_of(&take(book, 2_000).unwrap()), last_key);
    }

    #[test]
    fn a_refusal_names_the_records_that_somebody_else_saved() {
        let book = &book();
        let taken = take(book, 10).unwrap();
        let key = key_of(&taken);
        let saved = [
            b"table:shops:two".to_vec(),
            b"fence:shops:two:3".to_vec(),
            b"fence:shops:t\\:hree:exclusive".to_vec(),
            b"private:row".to_vec(),
        ];
        let errors = std::iter::once(key)
            .chain(saved)
            .map(|key| Some((key, 11)))
            .collect::<Vec<_>>();
        assert_eq!(
            taken.refused(&errors),
            Some(Lost::Records(BTreeSet::from([
                b"fence:shops:two".to_vec(),
                b"fence:shops:t\\:hree".to_vec(),
                b"private:row".to_vec(),
            ])))
        );
        let taken = take(book, 20).unwrap();
        let key = key_of(&taken);
        assert_eq!(taken.refused(&[Some((key, 21)), None]), None);
        assert_eq!(take(book, 30).unwrap().refused(&[]), None);
    }

    #[test]
    fn records_nobody_shares_any_more_are_forgotten() {
        let book = &book();
        for number in 0..REMEMBERED_FENCES * 3 {
            book.take(vec![format!("fence:shops:{number}")], 10)
                .unwrap()
                .saved(11);
        }
        let remembered = book.remembered();
        assert!(remembered.recent.len() + remembered.older.len() <= REMEMBERED_FENCES * 2);
    }
}
