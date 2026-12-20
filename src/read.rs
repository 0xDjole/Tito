use crate::backend::tikv::TiKVTransaction;
use crate::error::TitoError;
use crate::index::RememberedEntry;
use crate::types::{Guard, TitoKvPair};
use async_trait::async_trait;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

#[derive(Clone)]
pub(crate) struct ScanRequest {
    pub(crate) start: Vec<u8>,
    pub(crate) end: Vec<u8>,
    pub(crate) limit: u32,
    pub(crate) reverse: bool,
}

#[derive(Clone)]
pub(crate) struct FieldsRequest {
    pub(crate) table_id: i64,
    pub(crate) ids: Vec<String>,
    pub(crate) paths: Vec<String>,
}

#[derive(Clone)]
pub(crate) enum Request {
    Keys(Vec<Vec<u8>>),
    Scan(ScanRequest),
    Fields(FieldsRequest),
}

pub(crate) enum Rows {
    Keys(Vec<Option<Vec<u8>>>),
    Scan(Vec<TitoKvPair>),
    Fields(Vec<Option<Vec<Option<Value>>>>),
}

pub(crate) struct Noted {
    pub(crate) table: String,
    pub(crate) id: String,
    pub(crate) key: String,
    pub(crate) entries: Vec<RememberedEntry>,
}

pub(crate) struct Guarded {
    pub(crate) table: String,
    pub(crate) id: String,
}

pub(crate) struct Found<T> {
    pub(crate) value: T,
    pub(crate) records: Vec<Noted>,
    pub(crate) guarded: Vec<Guarded>,
}

impl<T> Found<T> {
    pub(crate) fn records(value: T, records: Vec<Noted>) -> Self {
        Self {
            value,
            records,
            guarded: Vec::new(),
        }
    }
}

pub(crate) type Primaries = HashMap<Vec<u8>, Vec<u8>>;

#[derive(Clone)]
pub(crate) enum Lookup {
    Unique(String),
    Page(usize),
}

#[derive(Clone)]
struct IndexRead {
    lookup: Lookup,
    storage_key: fn(&str) -> Vec<u8>,
}

impl IndexRead {
    fn collect(&self, rows: &Rows, keys: &mut Vec<Vec<u8>>) -> Result<(), TitoError> {
        let mut add = |key: &str, value: &[u8], unique| -> Result<(), TitoError> {
            if let Some(id) = crate::index::primary_id(key, value, unique)? {
                keys.push((self.storage_key)(&id));
            }
            Ok(())
        };
        match (&self.lookup, rows) {
            (Lookup::Unique(key), Rows::Keys(values)) => {
                if let Some(Some(value)) = values.first() {
                    add(key, value, true)?;
                }
            }
            (Lookup::Page(limit), Rows::Scan(pairs)) => {
                for (key, value) in pairs.iter().take(*limit) {
                    let key = std::str::from_utf8(key)
                        .map_err(|_| TitoError::IndexError("Invalid index key".into()))?;
                    add(key, value, false)?;
                }
            }
            _ => return Err(TitoError::Internal("Mismatched index request".into())),
        }
        Ok(())
    }
}

type Answer<T> = Arc<dyn Fn(Rows, &Primaries) -> Result<Found<T>, TitoError> + Send + Sync>;

pub struct Read<T> {
    request: Request,
    guard: Guard,
    index: Option<IndexRead>,
    answer: Answer<T>,
}

impl<T> Clone for Read<T> {
    fn clone(&self) -> Self {
        Self {
            request: self.request.clone(),
            guard: self.guard,
            index: self.index.clone(),
            answer: self.answer.clone(),
        }
    }
}

impl<T: Send + 'static> Read<T> {
    pub(crate) fn new(
        request: Request,
        guard: Guard,
        answer: impl Fn(Rows) -> Result<Found<T>, TitoError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            request,
            guard,
            index: None,
            answer: Arc::new(move |rows, _| answer(rows)),
        }
    }

    pub(crate) fn indexed<M: crate::types::TitoModelConstraints>(
        request: Request,
        guard: Guard,
        lookup: Option<Lookup>,
        answer: impl Fn(Rows, &Primaries) -> Result<Found<T>, TitoError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            request,
            guard,
            index: lookup.map(|lookup| IndexRead {
                lookup,
                storage_key: crate::base::storage_key::<M>,
            }),
            answer: Arc::new(answer),
        }
    }

    pub(crate) fn refused(error: TitoError) -> Self {
        Self::new(Request::Keys(Vec::new()), Guard::None, move |_| {
            Err(error.clone())
        })
    }

    /// Append scoped application metadata to a point read in the same snapshot
    /// and round trip. Model guards still apply only to the model rows. Writers
    /// changing the metadata must write its key to establish a conflict.
    pub fn with_private(
        self,
        prefix: &[u8],
        keys: Vec<crate::types::TitoKey>,
    ) -> Read<(T, Vec<Option<crate::types::TitoValue>>)> {
        let Request::Keys(mut all) = self.request else {
            return Read::refused(TitoError::InvalidInput(
                "Private keys require a point read".into(),
            ));
        };
        let remaining = match crate::exact::ExactBatch::new(prefix, &keys) {
            Ok(batch) => batch.remaining,
            Err(error) => return Read::refused(error),
        };
        let count = keys.len();
        let start = all.len();
        all.extend(keys);
        let answer = self.answer;
        Read {
            request: Request::Keys(all),
            guard: self.guard,
            index: self.index,
            answer: Arc::new(move |rows, primaries| {
                let mut values = key_rows(rows)?;
                if values.len() != start + count {
                    return Err(TitoError::Internal("Incomplete private key batch".into()));
                }
                let extra = values.split_off(start);
                let mut budget = remaining;
                for value in extra.iter().flatten() {
                    crate::exact::charge(&mut budget, value.len())?;
                }
                let body = answer(Rows::Keys(values), primaries)?;
                Ok(Found {
                    value: (body.value, extra),
                    records: body.records,
                    guarded: body.guarded,
                })
            }),
        }
    }

    pub fn map<U: Send + 'static>(
        self,
        convert: impl Fn(T) -> Result<U, TitoError> + Send + Sync + 'static,
    ) -> Read<U> {
        let answer = self.answer;
        Read {
            request: self.request,
            guard: self.guard,
            index: self.index,
            answer: Arc::new(move |rows, primaries| {
                let found = answer(rows, primaries)?;
                Ok(Found {
                    value: convert(found.value)?,
                    records: found.records,
                    guarded: found.guarded,
                })
            }),
        }
    }
}

pub(crate) fn single_row(rows: Rows) -> Result<Option<Vec<u8>>, TitoError> {
    match rows {
        Rows::Keys(mut values) if values.len() == 1 => Ok(values.pop().flatten()),
        _ => Err(TitoError::Internal(
            "A read by key was answered with the rows of another request".to_string(),
        )),
    }
}

pub(crate) fn key_rows(rows: Rows) -> Result<Vec<Option<Vec<u8>>>, TitoError> {
    match rows {
        Rows::Keys(values) => Ok(values),
        Rows::Scan(_) | Rows::Fields(_) => Err(TitoError::Internal(
            "A read by key was answered with the rows of another request".to_string(),
        )),
    }
}

pub(crate) fn scan_rows(rows: Rows) -> Result<Vec<TitoKvPair>, TitoError> {
    match rows {
        Rows::Scan(pairs) => Ok(pairs),
        Rows::Keys(_) | Rows::Fields(_) => Err(TitoError::Internal(
            "A scan was answered with the rows of another request".to_string(),
        )),
    }
}

pub(crate) fn field_rows(rows: Rows) -> Result<Vec<Option<Vec<Option<Value>>>>, TitoError> {
    match rows {
        Rows::Fields(records) => Ok(records),
        Rows::Keys(_) | Rows::Scan(_) => Err(TitoError::Internal(
            "A projected read was answered with the rows of another request".to_string(),
        )),
    }
}

#[derive(Default)]
pub struct BatchRequests {
    requests: Vec<Request>,
    indexed: Vec<(usize, IndexRead)>,
}

impl BatchRequests {
    pub(crate) fn push(&mut self, request: Request) {
        self.requests.push(request);
    }
}

pub struct BatchAnswers {
    rows: VecDeque<Rows>,
    primaries: Primaries,
}

impl BatchAnswers {
    pub(crate) fn next(&mut self) -> Result<Rows, TitoError> {
        self.rows.pop_front().ok_or_else(|| {
            TitoError::Internal("A batch element found no answer of its own".to_string())
        })
    }
}

#[async_trait]
pub trait Batch: Send {
    type Output: Send;
    type Error: From<TitoError> + Send;

    fn requests(&self, requests: &mut BatchRequests);

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<Self::Output, Self::Error>;
}

impl TiKVTransaction {
    pub async fn batch_get<B: Batch>(&self, batch: B) -> Result<B::Output, B::Error> {
        let mut requests = BatchRequests::default();
        batch.requests(&mut requests);
        let rows = self.fetch(requests.requests).await?;
        let mut keys = Vec::new();
        for (position, index) in requests.indexed {
            index.collect(&rows[position], &mut keys)?;
        }
        let mut primaries = Primaries::new();
        if !keys.is_empty() {
            keys.sort_unstable();
            keys.dedup();
            let mut fetched = self.fetch(vec![Request::Keys(keys.clone())]).await?;
            let values = key_rows(
                fetched
                    .pop()
                    .ok_or_else(|| TitoError::Internal("Missing index batch".into()))?,
            )?;
            for (key, value) in keys.into_iter().zip(values) {
                if let Some(bytes) = value {
                    primaries.insert(key, bytes);
                }
            }
        }
        let mut answers = BatchAnswers {
            rows: rows.into(),
            primaries,
        };
        batch.answer(&mut answers, self).await
    }
}

#[async_trait]
impl<T: Send + 'static> Batch for Read<T> {
    type Output = T;
    type Error = TitoError;

    fn requests(&self, requests: &mut BatchRequests) {
        if let Some(index) = &self.index {
            requests
                .indexed
                .push((requests.requests.len(), index.clone()));
        }
        requests.push(self.request.clone());
    }

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<T, TitoError> {
        let rows = answers.next()?;
        let found = (self.answer)(rows, &answers.primaries)?;
        tx.remember(found.records, found.guarded, self.guard).await;
        Ok(found.value)
    }
}

#[async_trait]
impl<B: Batch> Batch for Vec<B> {
    type Output = Vec<B::Output>;
    type Error = B::Error;

    fn requests(&self, requests: &mut BatchRequests) {
        for batch in self {
            batch.requests(requests);
        }
    }

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<Self::Output, Self::Error> {
        let mut outputs = Vec::with_capacity(self.len());
        for batch in self {
            outputs.push(batch.answer(answers, tx).await?);
        }
        Ok(outputs)
    }
}

#[async_trait]
impl<A, B> Batch for (A, B)
where
    A: Batch,
    B: Batch,
    B::Error: Into<A::Error>,
{
    type Output = (A::Output, B::Output);
    type Error = A::Error;

    fn requests(&self, requests: &mut BatchRequests) {
        self.0.requests(requests);
        self.1.requests(requests);
    }

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<Self::Output, Self::Error> {
        let (a, b) = self;
        let a = a.answer(answers, tx).await?;
        let b = b
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        Ok((a, b))
    }
}

#[async_trait]
impl<A, B, C> Batch for (A, B, C)
where
    A: Batch,
    B: Batch,
    C: Batch,
    B::Error: Into<A::Error>,
    C::Error: Into<A::Error>,
{
    type Output = (A::Output, B::Output, C::Output);
    type Error = A::Error;

    fn requests(&self, requests: &mut BatchRequests) {
        self.0.requests(requests);
        self.1.requests(requests);
        self.2.requests(requests);
    }

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<Self::Output, Self::Error> {
        let (a, b, c) = self;
        let a = a.answer(answers, tx).await?;
        let b = b
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let c = c
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        Ok((a, b, c))
    }
}

#[async_trait]
impl<A, B, C, D> Batch for (A, B, C, D)
where
    A: Batch,
    B: Batch,
    C: Batch,
    D: Batch,
    B::Error: Into<A::Error>,
    C::Error: Into<A::Error>,
    D::Error: Into<A::Error>,
{
    type Output = (A::Output, B::Output, C::Output, D::Output);
    type Error = A::Error;

    fn requests(&self, requests: &mut BatchRequests) {
        self.0.requests(requests);
        self.1.requests(requests);
        self.2.requests(requests);
        self.3.requests(requests);
    }

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<Self::Output, Self::Error> {
        let (a, b, c, d) = self;
        let a = a.answer(answers, tx).await?;
        let b = b
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let c = c
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let d = d
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        Ok((a, b, c, d))
    }
}

#[async_trait]
impl<A, B, C, D, E> Batch for (A, B, C, D, E)
where
    A: Batch,
    B: Batch,
    C: Batch,
    D: Batch,
    E: Batch,
    B::Error: Into<A::Error>,
    C::Error: Into<A::Error>,
    D::Error: Into<A::Error>,
    E::Error: Into<A::Error>,
{
    type Output = (A::Output, B::Output, C::Output, D::Output, E::Output);
    type Error = A::Error;

    fn requests(&self, requests: &mut BatchRequests) {
        self.0.requests(requests);
        self.1.requests(requests);
        self.2.requests(requests);
        self.3.requests(requests);
        self.4.requests(requests);
    }

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<Self::Output, Self::Error> {
        let (a, b, c, d, e) = self;
        let a = a.answer(answers, tx).await?;
        let b = b
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let c = c
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let d = d
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let e = e
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        Ok((a, b, c, d, e))
    }
}

#[async_trait]
impl<A, B, C, D, E, F> Batch for (A, B, C, D, E, F)
where
    A: Batch,
    B: Batch,
    C: Batch,
    D: Batch,
    E: Batch,
    F: Batch,
    B::Error: Into<A::Error>,
    C::Error: Into<A::Error>,
    D::Error: Into<A::Error>,
    E::Error: Into<A::Error>,
    F::Error: Into<A::Error>,
{
    type Output = (
        A::Output,
        B::Output,
        C::Output,
        D::Output,
        E::Output,
        F::Output,
    );
    type Error = A::Error;

    fn requests(&self, requests: &mut BatchRequests) {
        self.0.requests(requests);
        self.1.requests(requests);
        self.2.requests(requests);
        self.3.requests(requests);
        self.4.requests(requests);
        self.5.requests(requests);
    }

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<Self::Output, Self::Error> {
        let (a, b, c, d, e, f) = self;
        let a = a.answer(answers, tx).await?;
        let b = b
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let c = c
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let d = d
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let e = e
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let f = f
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        Ok((a, b, c, d, e, f))
    }
}

#[async_trait]
impl<A, B, C, D, E, F, G> Batch for (A, B, C, D, E, F, G)
where
    A: Batch,
    B: Batch,
    C: Batch,
    D: Batch,
    E: Batch,
    F: Batch,
    G: Batch,
    B::Error: Into<A::Error>,
    C::Error: Into<A::Error>,
    D::Error: Into<A::Error>,
    E::Error: Into<A::Error>,
    F::Error: Into<A::Error>,
    G::Error: Into<A::Error>,
{
    type Output = (
        A::Output,
        B::Output,
        C::Output,
        D::Output,
        E::Output,
        F::Output,
        G::Output,
    );
    type Error = A::Error;

    fn requests(&self, requests: &mut BatchRequests) {
        self.0.requests(requests);
        self.1.requests(requests);
        self.2.requests(requests);
        self.3.requests(requests);
        self.4.requests(requests);
        self.5.requests(requests);
        self.6.requests(requests);
    }

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<Self::Output, Self::Error> {
        let (a, b, c, d, e, f, g) = self;
        let a = a.answer(answers, tx).await?;
        let b = b
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let c = c
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let d = d
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let e = e
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let f = f
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let g = g
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        Ok((a, b, c, d, e, f, g))
    }
}

#[async_trait]
impl<A, B, C, D, E, F, G, H> Batch for (A, B, C, D, E, F, G, H)
where
    A: Batch,
    B: Batch,
    C: Batch,
    D: Batch,
    E: Batch,
    F: Batch,
    G: Batch,
    H: Batch,
    B::Error: Into<A::Error>,
    C::Error: Into<A::Error>,
    D::Error: Into<A::Error>,
    E::Error: Into<A::Error>,
    F::Error: Into<A::Error>,
    G::Error: Into<A::Error>,
    H::Error: Into<A::Error>,
{
    type Output = (
        A::Output,
        B::Output,
        C::Output,
        D::Output,
        E::Output,
        F::Output,
        G::Output,
        H::Output,
    );
    type Error = A::Error;

    fn requests(&self, requests: &mut BatchRequests) {
        self.0.requests(requests);
        self.1.requests(requests);
        self.2.requests(requests);
        self.3.requests(requests);
        self.4.requests(requests);
        self.5.requests(requests);
        self.6.requests(requests);
        self.7.requests(requests);
    }

    async fn answer(
        self,
        answers: &mut BatchAnswers,
        tx: &TiKVTransaction,
    ) -> Result<Self::Output, Self::Error> {
        let (a, b, c, d, e, f, g, h) = self;
        let a = a.answer(answers, tx).await?;
        let b = b
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let c = c
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let d = d
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let e = e
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let f = f
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let g = g
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        let h = h
            .answer(answers, tx)
            .await
            .map_err(Into::<A::Error>::into)?;
        Ok((a, b, c, d, e, f, g, h))
    }
}

#[cfg(test)]
mod private_read_tests {
    use super::*;
    use crate::queue::test_engine::native_engine;
    use crate::types::{TitoEngine, TitoTransaction};

    #[tokio::test]
    async fn private_reads_share_the_snapshot_and_preserve_misses_and_duplicates() {
        let db = native_engine().await;
        let tx = db.begin_transaction().await.unwrap();
        let prefix = b"private:copy:";
        let a = b"private:copy:a".to_vec();
        let b = b"private:copy:b".to_vec();
        let key = b"private:copy:body".to_vec();
        tx.put(&key, b"article").await.unwrap();
        tx.put(&b, b"status").await.unwrap();
        let read = Read::new(Request::Keys(vec![key]), Guard::None, |rows| {
            Ok(Found::records(single_row(rows)?, Vec::new()))
        });
        let (body, extra) = tx
            .batch_get(read.clone().with_private(prefix, vec![b.clone(), a, b]))
            .await
            .unwrap();
        assert_eq!(body, Some(b"article".to_vec()));
        assert_eq!(
            extra,
            vec![Some(b"status".to_vec()), None, Some(b"status".to_vec())]
        );
        assert!(tx
            .batch_get(read.with_private(prefix, vec![b"private:other:x".to_vec()]))
            .await
            .is_err());
        tx.rollback().await.unwrap();
    }
}
