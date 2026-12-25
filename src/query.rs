use crate::{
    backend::tikv::{TiKVBackend, TiKVTransaction},
    base::{check_cursor, decode_cursor, encode_cursor, noted_raw, utf8_key},
    error::TitoError,
    index,
    read::{scan_rows, Found, Noted, Read, Request, ScanRequest},
    types::{
        Guard, TitoEngine, TitoIndexBound, TitoIndexField, TitoIndexFieldType,
        TitoModelConstraints, TitoPaginated, TitoTransaction,
    },
    utils::key_after_bytes,
    TitoModel,
};
use serde::de::DeserializeOwned;

pub struct IndexQueryBuilder<E: TitoEngine, T> {
    model: TitoModel<E, T>,
    index: String,
    values: Vec<TitoIndexField>,
    lower: Option<TitoIndexBound>,
    upper: Option<TitoIndexBound>,
    descending: bool,
    limit: Option<u32>,
    cursor: Option<String>,
}

impl<E: TitoEngine, T: TitoModelConstraints> IndexQueryBuilder<E, T> {
    pub(crate) fn new(model: TitoModel<E, T>, index: String) -> Self {
        Self {
            model,
            index,
            values: Vec::new(),
            lower: None,
            upper: None,
            descending: false,
            limit: None,
            cursor: None,
        }
    }

    pub fn value(&mut self, value: TitoIndexField) -> &mut Self {
        self.values.push(value);
        self
    }

    pub fn lower(&mut self, bound: TitoIndexBound) -> &mut Self {
        self.lower = Some(bound);
        self
    }

    pub fn upper(&mut self, bound: TitoIndexBound) -> &mut Self {
        self.upper = Some(bound);
        self
    }

    pub fn descending(&mut self) -> &mut Self {
        self.descending = true;
        self
    }

    pub fn limit(&mut self, limit: Option<u32>) -> &mut Self {
        self.limit = limit;
        self
    }

    pub fn cursor(&mut self, cursor: Option<impl Into<String>>) -> &mut Self {
        self.cursor = cursor.map(Into::into);
        self
    }

    fn scan(&self) -> Result<(ScanRequest, u32), TitoError> {
        let limit = match self.limit {
            Some(0) => {
                return Err(TitoError::InvalidInput(
                    "Index query limit must be greater than zero".to_string(),
                ))
            }
            Some(limit) => limit,
            None => u32::MAX,
        };
        let (start, end) = index::query_range(
            &self.index,
            &self.values,
            self.lower.as_ref(),
            self.upper.as_ref(),
        )?;
        let mut start = start.into_bytes();
        let mut end = end.into_bytes();
        if let Some(cursor) = &self.cursor {
            let last = decode_cursor(cursor)?;
            check_cursor(&last, &start, &end)?;
            if self.descending {
                end = last;
            } else {
                start = key_after_bytes(&last);
            }
        }
        let request = ScanRequest {
            start,
            end,
            limit: limit.saturating_add(1),
            reverse: self.descending,
        };
        Ok((request, limit))
    }

    fn page<P: Send + 'static>(
        &self,
        records: bool,
        decode: impl Fn(&str, &[u8], &crate::read::Primaries) -> Result<(P, Option<Noted>), TitoError>
            + Send
            + Sync
            + 'static,
    ) -> Read<TitoPaginated<P>> {
        let (request, limit) = match self.scan() {
            Ok(scan) => scan,
            Err(error) => return Read::refused(error),
        };
        Read::indexed::<T>(
            Request::Scan(request),
            Guard::None,
            records.then_some(crate::read::Lookup::Page(limit as usize)),
            move |rows, primaries| {
                let mut rows = scan_rows(rows)?;
                let more = rows.len() > limit as usize;
                rows.truncate(limit as usize);
                let cursor = match rows.last() {
                    Some((key, _)) if more => Some(encode_cursor(key)),
                    _ => None,
                };
                let mut found = Found::records(
                    TitoPaginated::new(Vec::with_capacity(rows.len()), cursor),
                    Vec::new(),
                );
                for (key, value) in rows {
                    let key = utf8_key(key)?;
                    let (item, record) = decode(key.as_str(), value.as_slice(), primaries)?;
                    found.value.items.push(item);
                    found.records.extend(record);
                }
                Ok(found)
            },
        )
    }

    pub fn read(&self) -> Read<TitoPaginated<T>> {
        self.page(true, |key, value, primaries| {
            let (record, bytes) = index::record::<T>(key, value, false, primaries)?;
            let record_note = noted_raw::<T>(record.id(), bytes);
            Ok((record, Some(record_note)))
        })
    }

    pub fn read_part<P: DeserializeOwned + Send + 'static>(&self) -> Read<TitoPaginated<P>> {
        self.page(false, |key, value, _| {
            Ok((index::part_copy::<P>(key, value)?, None))
        })
    }

    pub fn read_ids(&self) -> Read<TitoPaginated<String>> {
        self.page(false, |key, value, _| {
            Ok((index::entry_id::<T>(key, value)?, None))
        })
    }

    /// Seek one nonunique index key without fetching its value. Declare every field
    /// after the equality prefix, excluding the record id. Use the returned tuple
    /// as an excluded lower bound to skip all other entries in the same group.
    pub async fn first_tuple(
        &self,
        types: &[TitoIndexFieldType],
        tx: &E::Transaction,
    ) -> Result<Option<Vec<TitoIndexField>>, TitoError> {
        if self.descending || types.is_empty() {
            return Err(TitoError::InvalidInput(
                "A tuple seek requires a forward query and at least one remaining field".into(),
            ));
        }
        let (range, _) = self.scan()?;
        if range.start >= range.end {
            return Ok(None);
        }
        let Some(key) = tx.scan_keys(range.start..range.end, 1).await?.pop() else {
            return Ok(None);
        };
        let (tuple, _) = index::matched_tuple(&utf8_key(key)?, &self.index, &self.values, types)?;
        Ok(Some(tuple))
    }

    /// Read a forward page of nonunique keys without fetching their values.
    /// Declare all fields after the equality prefix, excluding the trailing ID.
    /// A full equality prefix uses an empty type list. Each item contains the
    /// remaining fields and the ID. Cursors match ordinary forward index pages.
    pub async fn tuple_page(
        &self,
        types: &[TitoIndexFieldType],
        tx: &E::Transaction,
    ) -> Result<TitoPaginated<(Vec<TitoIndexField>, String)>, TitoError> {
        if self.descending || !matches!(self.limit, Some(1..=1024)) {
            return Err(TitoError::InvalidInput(
                "A tuple page requires a forward query and a limit from 1 to 1024".into(),
            ));
        }
        if self.values.is_empty() && types.is_empty() {
            return Err(TitoError::InvalidInput(
                "A tuple page requires at least one index field".into(),
            ));
        }
        for bound in [&self.lower, &self.upper].into_iter().flatten() {
            let (TitoIndexBound::Included(fields) | TitoIndexBound::Excluded(fields)) = bound;
            let shape = types.iter().copied().chain([TitoIndexFieldType::Text]);
            if fields.len() > types.len() + 1
                || !fields.iter().zip(shape).all(|(field, expected)| {
                    matches!(
                        (field, expected),
                        (TitoIndexField::Text(_), TitoIndexFieldType::Text)
                            | (TitoIndexField::Number(_), TitoIndexFieldType::Number)
                    )
                })
            {
                return Err(TitoError::InvalidInput(
                    "A tuple bound must match the declared fields and optional trailing ID".into(),
                ));
            }
        }
        let (range, limit) = self.scan()?;
        let decode = |key| index::matched_tuple(&utf8_key(key)?, &self.index, &self.values, types);
        if let Some(cursor) = &self.cursor {
            decode(decode_cursor(cursor)?)?;
        }
        if range.start >= range.end {
            return Ok(TitoPaginated::new(Vec::new(), None));
        }
        let keys = tx.scan_keys(range.start..range.end, range.limit).await?;
        let more = keys.len() > limit as usize;
        let cursor = more.then(|| encode_cursor(&keys[limit as usize - 1]));
        let mut items = Vec::with_capacity(keys.len());
        for key in keys {
            items.push(decode(key)?);
        }
        items.truncate(limit as usize);
        Ok(TitoPaginated::new(items, cursor))
    }
}

impl<T: TitoModelConstraints> IndexQueryBuilder<TiKVBackend, T> {
    pub async fn execute(
        &mut self,
        tx: Option<&TiKVTransaction>,
    ) -> Result<TitoPaginated<T>, TitoError> {
        self.run(self.read(), tx).await
    }

    pub async fn execute_part<P: DeserializeOwned + Send + 'static>(
        &mut self,
        tx: Option<&TiKVTransaction>,
    ) -> Result<TitoPaginated<P>, TitoError> {
        self.run(self.read_part::<P>(), tx).await
    }

    pub async fn execute_ids(
        &mut self,
        tx: Option<&TiKVTransaction>,
    ) -> Result<TitoPaginated<String>, TitoError> {
        self.run(self.read_ids(), tx).await
    }

    async fn run<P: Send + 'static>(
        &self,
        read: Read<P>,
        tx: Option<&TiKVTransaction>,
    ) -> Result<P, TitoError> {
        match tx {
            Some(tx) => tx.batch_get(read).await,
            None => {
                self.model
                    .engine
                    .transaction(|tx| async move { tx.batch_get(read).await })
                    .await
            }
        }
    }
}
