use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::OwnedMutexGuard;

type Place = Arc<tokio::sync::Mutex<()>>;

#[derive(Default)]
pub(crate) struct Lines {
    places: Mutex<HashMap<Vec<u8>, Place>>,
}

impl Lines {
    fn places(&self) -> MutexGuard<'_, HashMap<Vec<u8>, Place>> {
        self.places
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) async fn wait(self: &Arc<Self>, keys: &BTreeSet<Vec<u8>>) -> Turn {
        let mut turn = Turn {
            lines: self.clone(),
            held: Vec::with_capacity(keys.len()),
        };
        for key in keys {
            let place = self.places().entry(key.clone()).or_default().clone();
            turn.held.push((key.clone(), None));
            let guard = place.lock_owned().await;
            if let Some(last) = turn.held.last_mut() {
                last.1 = Some(guard);
            }
        }
        turn
    }

    pub(crate) fn open_among(&self, touched: impl Fn(&[u8]) -> bool) -> Vec<Vec<u8>> {
        self.places()
            .keys()
            .filter(|key| touched(key))
            .cloned()
            .collect()
    }
}

pub(crate) struct Turn {
    lines: Arc<Lines>,
    held: Vec<(Vec<u8>, Option<OwnedMutexGuard<()>>)>,
}

impl Turn {
    pub(crate) fn also(&mut self, keys: &BTreeSet<Vec<u8>>) -> bool {
        for key in keys {
            if self.held.iter().any(|(held, _)| held == key) {
                continue;
            }
            let place = self.lines.places().entry(key.clone()).or_default().clone();
            let Ok(guard) = place.try_lock_owned() else {
                return false;
            };
            self.held.push((key.clone(), Some(guard)));
        }
        true
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        let mut places = self.lines.places();
        for (key, guard) in self.held.drain(..) {
            drop(guard);
            if places
                .get(&key)
                .is_some_and(|place| Arc::strong_count(place) == 1)
            {
                places.remove(&key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::{sleep, timeout};

    fn keys(names: &[&str]) -> BTreeSet<Vec<u8>> {
        names.iter().map(|name| name.as_bytes().to_vec()).collect()
    }

    #[tokio::test]
    async fn turns_come_in_the_order_of_arrival_and_leave_nothing_behind() {
        let lines = Arc::new(Lines::default());
        let first = lines.wait(&keys(&["one"])).await;
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut waiting = Vec::new();
        for number in 0..5 {
            let (lines, order) = (lines.clone(), order.clone());
            waiting.push(tokio::spawn(async move {
                let _turn = lines.wait(&keys(&["one"])).await;
                order.lock().unwrap().push(number);
                sleep(Duration::from_millis(1)).await;
            }));
            sleep(Duration::from_millis(5)).await;
        }
        assert!(order.lock().unwrap().is_empty());
        let elsewhere = timeout(Duration::from_secs(1), lines.wait(&keys(&["two"]))).await;
        assert!(elsewhere.is_ok(), "another key has a line of its own");
        drop(elsewhere);
        drop(first);
        for task in waiting {
            task.await.unwrap();
        }
        assert_eq!(*order.lock().unwrap(), vec![0, 1, 2, 3, 4]);
        assert!(lines.places().is_empty());
    }

    #[tokio::test]
    async fn a_turn_takes_a_free_key_along_and_never_one_that_somebody_holds() {
        let lines = Arc::new(Lines::default());
        let mut turn = lines.wait(&keys(&["one"])).await;
        let other = lines.wait(&keys(&["three"])).await;
        assert!(turn.also(&keys(&["one", "two"])));
        assert!(!turn.also(&keys(&["one", "two", "three"])));
        assert_eq!(
            lines
                .open_among(|key| key.starts_with(b"t"))
                .into_iter()
                .collect::<BTreeSet<_>>(),
            keys(&["three", "two"])
        );
        for held in ["one", "two"] {
            let waited = timeout(Duration::from_millis(20), lines.wait(&keys(&[held]))).await;
            assert!(waited.is_err());
        }
        drop(turn);
        drop(other);
        assert!(lines.places().is_empty());
    }

    #[tokio::test]
    async fn turns_over_several_keys_never_wait_for_each_other() {
        let lines = Arc::new(Lines::default());
        let mut waiting = Vec::new();
        for number in 0..40 {
            let lines = lines.clone();
            let wanted = match number % 3 {
                0 => keys(&["one", "two"]),
                1 => keys(&["two", "three"]),
                _ => keys(&["three", "one"]),
            };
            waiting.push(tokio::spawn(async move {
                let _turn = lines.wait(&wanted).await;
                sleep(Duration::from_millis(1)).await;
            }));
        }
        for task in waiting {
            timeout(Duration::from_secs(10), task)
                .await
                .unwrap()
                .unwrap();
        }
        assert!(lines.places().is_empty());
    }

    #[tokio::test]
    async fn somebody_who_gives_up_waiting_holds_nobody_up() {
        let lines = Arc::new(Lines::default());
        let first = lines.wait(&keys(&["two"])).await;
        let gave_up = timeout(
            Duration::from_millis(20),
            lines.wait(&keys(&["one", "two"])),
        )
        .await;
        assert!(gave_up.is_err());
        assert!(timeout(Duration::from_secs(1), lines.wait(&keys(&["one"])))
            .await
            .is_ok());
        drop(first);
        assert!(
            timeout(Duration::from_secs(1), lines.wait(&keys(&["one", "two"])))
                .await
                .is_ok()
        );
        assert!(lines.places().is_empty());
    }
}
