use crate::types::{TitoKey, TitoKvPair, TitoValue};
use crate::TitoError;
use std::collections::HashMap;

pub const MAX_EXACT_BATCH_KEYS: usize = 1024;
pub const MAX_EXACT_BATCH_BYTES: usize = 4 * 1024 * 1024;

pub(crate) fn charge(remaining: &mut usize, bytes: usize) -> Result<(), TitoError> {
    *remaining = remaining.checked_sub(bytes).ok_or_else(|| {
        TitoError::InvalidInput(format!(
            "An exact batch exceeds the {MAX_EXACT_BATCH_BYTES}-byte limit"
        ))
    })?;
    Ok(())
}

pub(crate) struct ExactBatch<'a> {
    positions: HashMap<&'a [u8], Vec<usize>>,
    count: usize,
    pub(crate) remaining: usize,
}

impl<'a> ExactBatch<'a> {
    pub(crate) fn new(prefix: &[u8], keys: &'a [TitoKey]) -> Result<Self, TitoError> {
        // A named queue can itself be called "private". Keep both queue namespaces out.
        if !prefix.starts_with(b"private:")
            || !prefix.ends_with(b":")
            || prefix.len() <= b"private:".len()
            || prefix.starts_with(b"private::")
            || prefix.starts_with(b"private:owner:")
            || prefix.starts_with(b"private:pending:")
        {
            return Err(TitoError::InvalidInput(
                "An exact batch needs a private application prefix".into(),
            ));
        }
        if keys.len() > MAX_EXACT_BATCH_KEYS {
            return Err(TitoError::InvalidInput(format!(
                "An exact batch accepts at most {MAX_EXACT_BATCH_KEYS} keys"
            )));
        }
        let mut batch = Self {
            positions: HashMap::with_capacity(keys.len()),
            count: keys.len(),
            remaining: MAX_EXACT_BATCH_BYTES,
        };
        for (position, key) in keys.iter().enumerate() {
            charge(&mut batch.remaining, key.len())?;
            if key.len() <= prefix.len() || !key.starts_with(prefix) {
                return Err(TitoError::InvalidInput(
                    "An exact batch key must belong to the requested private prefix".into(),
                ));
            }
            batch.positions.entry(key).or_default().push(position);
        }
        Ok(batch)
    }

    pub(crate) fn keys(&self) -> Vec<TitoKey> {
        self.positions.keys().map(|key| key.to_vec()).collect()
    }

    pub(crate) fn answer(
        mut self,
        rows: Vec<TitoKvPair>,
    ) -> Result<Vec<Option<TitoValue>>, TitoError> {
        let mut values = vec![None; self.count];
        for (key, value) in rows {
            let positions = self.positions.remove(key.as_slice()).ok_or_else(|| {
                TitoError::Internal("Unexpected or repeated key in an exact batch response".into())
            })?;
            // Charge repeated answers before copying a potentially large value.
            charge(
                &mut self.remaining,
                value.len().saturating_mul(positions.len()),
            )?;
            for &position in &positions[1..] {
                values[position] = Some(value.clone());
            }
            values[positions[0]] = Some(value);
        }
        Ok(values)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queue::test_engine::native_engine;
    use crate::types::{TitoEngine, TitoTransaction};

    const PREFIX: &[u8] = b"private:status:";

    #[test]
    fn exact_batch_orders_hits_duplicates_and_misses_and_rejects_bad_replies() {
        let a = b"private:status:a".to_vec();
        let b = b"private:status:b".to_vec();
        let c = b"private:status:c".to_vec();
        let keys = [a.clone(), b.clone(), c.clone(), a.clone()];
        let batch = ExactBatch::new(PREFIX, &keys).unwrap();
        assert_eq!(batch.keys().len(), 3);
        assert_eq!(
            batch
                .answer(vec![(c.clone(), vec![]), (a.clone(), vec![1])])
                .unwrap(),
            vec![Some(vec![1]), None, Some(vec![]), Some(vec![1])]
        );
        for rows in [
            vec![(a.clone(), vec![]), (a, vec![])],
            vec![(b"private:status:unexpected".to_vec(), vec![])],
        ] {
            assert!(ExactBatch::new(PREFIX, &keys)
                .unwrap()
                .answer(rows)
                .is_err());
        }
    }

    #[test]
    fn exact_batch_bounds_include_all_requested_keys_and_repeated_values() {
        for prefix in [
            "",
            "private:",
            "private::",
            "private:pending:",
            "private:owner:",
            "table:users:",
        ] {
            assert!(ExactBatch::new(prefix.as_bytes(), &[]).is_err());
        }
        for key in [PREFIX, b"private:due:a", b"private:status-other:a"] {
            assert!(ExactBatch::new(PREFIX, &[key.to_vec()]).is_err());
        }
        let key = b"private:status:a".to_vec();
        let mut keys = vec![key.clone(); MAX_EXACT_BATCH_KEYS];
        assert!(ExactBatch::new(PREFIX, &keys).is_ok());
        keys.push(key.clone());
        assert!(ExactBatch::new(PREFIX, &keys).is_err());
        let mut big = key.clone();
        big.resize(MAX_EXACT_BATCH_BYTES + 1, b'x');
        assert!(ExactBatch::new(PREFIX, &[big]).is_err());
        let keys = [key.clone(), key.clone()];
        let size = MAX_EXACT_BATCH_BYTES / 2 - key.len();
        for extra in [0, 1] {
            let batch = ExactBatch::new(PREFIX, &keys).unwrap();
            let answer = batch.answer(vec![(key.clone(), vec![1; size + extra])]);
            assert_eq!(answer.is_ok(), extra == 0);
        }
    }

    #[tokio::test]
    async fn exact_batch_sees_local_writes_and_competing_updates_conflict() {
        let engine = native_engine().await;
        let status = format!("private:status:{}", uuid::Uuid::new_v4()).into_bytes();
        let missing = format!("private:status:{}", uuid::Uuid::new_v4()).into_bytes();
        let keys = [missing.clone(), status.clone(), status.clone()];
        let seed = engine.begin_transaction().await.unwrap();
        seed.put(&status, b"pending").await.unwrap();
        seed.commit().await.unwrap();
        let stale = engine.begin_transaction().await.unwrap();
        let winner = engine.begin_transaction().await.unwrap();
        let pending = Some(b"pending".to_vec());
        for tx in [&stale, &winner] {
            assert_eq!(
                tx.get_exact_batch(PREFIX, &keys).await.unwrap(),
                vec![None, pending.clone(), pending.clone()]
            );
        }
        winner.put(&status, b"done").await.unwrap();
        winner.commit().await.unwrap();
        assert_eq!(
            stale.get_exact_batch(PREFIX, &keys).await.unwrap()[1],
            pending
        );
        stale.put(&status, b"retry").await.unwrap();
        stale.put(&missing, b"new").await.unwrap();
        assert_eq!(
            stale.get_exact_batch(PREFIX, &keys).await.unwrap(),
            vec![
                Some(b"new".to_vec()),
                Some(b"retry".to_vec()),
                Some(b"retry".to_vec())
            ]
        );
        assert!(matches!(
            stale.clone().commit().await,
            Err(TitoError::Retryable(_))
        ));
        stale.rollback().await.unwrap();
        let check = engine.begin_transaction().await.unwrap();
        assert!(check.get_exact_batch(PREFIX, &[]).await.unwrap().is_empty());
        assert_eq!(
            check
                .get_exact_batch(PREFIX, std::slice::from_ref(&status))
                .await
                .unwrap(),
            vec![Some(b"done".to_vec())]
        );
        assert_eq!(check.get(&status).await.unwrap(), Some(b"done".to_vec()));
        assert_eq!(check.get(&missing).await.unwrap(), None);
        check.delete(&status).await.unwrap();
        assert_eq!(
            check.get_exact_batch(PREFIX, &keys).await.unwrap(),
            vec![None; 3]
        );
        check
            .put(&status, vec![0; MAX_EXACT_BATCH_BYTES])
            .await
            .unwrap();
        assert!(matches!(
            check.get_exact_batch(PREFIX, &keys).await,
            Err(TitoError::InvalidInput(_))
        ));
        check.rollback().await.unwrap();
    }
}
