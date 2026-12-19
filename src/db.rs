use std::{
    collections::{HashMap, VecDeque},
    fs::File,
    io::Write,
    sync::{Arc, atomic::AtomicBool},
    time::Instant,
};

use thiserror::Error;
use tokio::sync::oneshot;

#[derive(Debug, Error, PartialEq, Eq)]
pub(super) enum DatabaseError {
    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,

    #[error("ERR list length out of range")]
    ListLengthOutOfRange,

    #[error("ERR increment or decrement would overflow")]
    IntegerOverflow,

    #[error("ERR value is not an integer or out of range")]
    InvalidInteger,
}

enum Value {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}

pub(super) enum ListEnd {
    Front,
    Back,
}

struct Entry {
    value: Value,
    expires_at: Option<Instant>,
}

impl Entry {
    fn as_list_mut(&mut self) -> Option<&mut VecDeque<Vec<u8>>> {
        match &mut self.value {
            Value::List(list) => Some(list),
            _ => None,
        }
    }
}

type Waiters = HashMap<Vec<u8>, VecDeque<oneshot::Sender<Vec<u8>>>>;

#[derive(Default)]
pub(crate) struct Database {
    entries: HashMap<Vec<u8>, Entry>,
    waiters: Waiters,
    pending_waiter_keys: Vec<Vec<u8>>,
    watched_keys: HashMap<Vec<u8>, HashMap<u64, Arc<AtomicBool>>>,
    aof: Option<File>,
    aof_write_failed: bool,
}

impl Database {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn attach_aof(&mut self, file: File) {
        self.aof = Some(file);
    }

    pub(super) fn register_watcher(
        &mut self,
        key: Vec<u8>,
        client_id: u64,
        dirty: Arc<AtomicBool>,
    ) {
        self.watched_keys
            .entry(key)
            .or_default()
            .insert(client_id, dirty);
    }

    pub(crate) fn aof_write_failed(&self) -> bool {
        self.aof_write_failed
    }

    pub(crate) fn write_to_aof(&mut self, raw: &[u8]) -> std::io::Result<()> {
        if let Some(aof) = &mut self.aof
            && let Err(error) = aof.write_all(raw)
        {
            self.aof_write_failed = true;

            // Since no future writes can succeed clear all waiters from queue.
            self.waiters.clear();
            return Err(error);
        }

        Ok(())
    }

    // All keys that one client watches share that client's dirty flag.
    // A change to any one of those keys causes EXEC to abort.
    pub(super) fn mark_modified(&self, key: &[u8]) {
        let Some(client_dirty_by_id) = self.watched_keys.get(key) else {
            return;
        };

        for dirty in client_dirty_by_id.values() {
            dirty.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    pub(super) fn unregister_watcher(&mut self, key: &[u8], client_id: u64) {
        let Some(client_dirty_by_id) = self.watched_keys.get_mut(key) else {
            return;
        };

        client_dirty_by_id.remove(&client_id);

        if client_dirty_by_id.is_empty() {
            self.watched_keys.remove(key);
        }
    }

    pub(super) fn register_waiter(&mut self, key: Vec<u8>, sender: oneshot::Sender<Vec<u8>>) {
        self.waiters.entry(key).or_default().push_back(sender);
    }

    fn serve_waiters(&mut self, key: &[u8]) {
        let Some(list) = self.entries.get_mut(key).and_then(Entry::as_list_mut) else {
            return;
        };
        let Some(queue) = self.waiters.get_mut(key) else {
            return;
        };

        // Give the first item to the client that has waited the longest.
        while !list.is_empty() && !queue.is_empty() {
            // The loop checks both queues while we hold the database lock.
            let client = queue.pop_front().unwrap();
            let item = list.pop_front().unwrap();

            // If this client timed out, the send gives us the item back.
            // Put it first so the next client gets it. If nobody else is
            // waiting, the item stays in the list.
            if let Err(item) = client.send(item) {
                list.push_front(item);
            }
        }

        if list.is_empty() {
            self.entries.remove(key);
        }

        if queue.is_empty() {
            self.waiters.remove(key);
        }
    }

    pub(crate) fn flush_pending_waiters(&mut self) {
        // Take the list of keys and leave an empty list in its place.
        // This lets serve_waiters borrow the database for each key.
        let pending_keys = std::mem::take(&mut self.pending_waiter_keys);

        for key in pending_keys {
            self.serve_waiters(&key);
        }
    }

    pub(crate) fn prune_closed_waiters(&mut self, key: &[u8]) {
        if let Some(queue) = self.waiters.get_mut(key) {
            queue.retain(|sender| !sender.is_closed());

            if queue.is_empty() {
                self.waiters.remove(key);
            }
        }
    }

    fn get(&mut self, key: &[u8]) -> Option<&Entry> {
        self.remove_if_expired(key);
        self.entries.get(key)
    }

    fn get_mut(&mut self, key: &[u8]) -> Option<&mut Entry> {
        self.remove_if_expired(key);
        self.entries.get_mut(key)
    }

    pub(super) fn incr(&mut self, key: &[u8]) -> Result<i64, DatabaseError> {
        match self.get_mut(key) {
            Some(entry) => match &entry.value {
                Value::String(value) => {
                    let num = std::str::from_utf8(value)
                        .map_err(|_| DatabaseError::InvalidInteger)?
                        .parse::<i64>()
                        .map_err(|_| DatabaseError::InvalidInteger)?
                        .checked_add(1)
                        .ok_or(DatabaseError::IntegerOverflow)?;

                    // Update the value in place to keep the original expiration time.
                    entry.value = Value::String(num.to_string().into_bytes());

                    self.mark_modified(key);

                    Ok(num)
                }
                Value::List(_) => Err(DatabaseError::WrongType),
            },
            // INCR treats a missing key as zero.
            None => {
                self.set_string(key.to_vec(), "1".to_string().into_bytes(), None);

                Ok(1)
            }
        }
    }

    pub(super) fn set_string(&mut self, key: Vec<u8>, value: Vec<u8>, expires_at: Option<Instant>) {
        self.mark_modified(&key);

        self.entries.insert(
            key,
            Entry {
                value: Value::String(value),
                expires_at,
            },
        );
    }

    pub(super) fn get_string(&mut self, key: &[u8]) -> Result<Option<Vec<u8>>, DatabaseError> {
        match self.get(key).map(|entry| &entry.value) {
            Some(Value::String(value)) => Ok(Some(value.clone())),
            Some(Value::List(_)) => Err(DatabaseError::WrongType),
            None => Ok(None),
        }
    }

    pub(crate) fn pop_front(
        &mut self,
        key: &[u8],
        count: usize,
    ) -> Result<Option<Vec<Vec<u8>>>, DatabaseError> {
        let Some(entry) = self.get_mut(key) else {
            return Ok(None);
        };

        let Value::List(list) = &mut entry.value else {
            return Err(DatabaseError::WrongType);
        };

        let count = count.min(list.len());
        let items = list.drain(..count).collect();

        if list.is_empty() {
            self.entries.remove(key);
        }

        // A count of zero removes nothing, so WATCH stays valid.
        if count != 0 {
            self.mark_modified(key);
        }

        Ok(Some(items))
    }

    pub(crate) fn list_len(&mut self, key: &[u8]) -> Result<usize, DatabaseError> {
        match self.get(key) {
            Some(entry) => match &entry.value {
                Value::List(list) => Ok(list.len()),
                _ => Err(DatabaseError::WrongType),
            },
            None => Ok(0),
        }
    }

    pub(super) fn list_range(
        &mut self,
        key: &[u8],
        start: isize,
        stop: isize,
    ) -> Result<Vec<Vec<u8>>, DatabaseError> {
        let Some(entry) = self.get(key) else {
            return Ok(Vec::new());
        };
        let Value::List(list) = &entry.value else {
            return Err(DatabaseError::WrongType);
        };

        let len = isize::try_from(list.len()).map_err(|_| DatabaseError::ListLengthOutOfRange)?;

        // Negative indexes count from the end. For example, -1 is the last item.
        let start = if start < 0 {
            (len + start).max(0)
        } else {
            start
        };

        let stop = if stop < 0 { len + stop } else { stop };

        if start >= len || stop < 0 || start > stop {
            return Ok(Vec::new());
        }

        let stop = stop.min(len - 1);

        Ok(list
            .range(start as usize..=stop as usize)
            .cloned()
            .collect())
    }

    pub(super) fn push_list(
        &mut self,
        key: Vec<u8>,
        items: Vec<Vec<u8>>,
        end: ListEnd,
    ) -> Result<usize, DatabaseError> {
        self.remove_if_expired(&key);

        let entry = self.entries.entry(key.clone()).or_insert_with(|| Entry {
            value: Value::List(VecDeque::new()),
            expires_at: None,
        });

        let Value::List(list) = &mut entry.value else {
            return Err(DatabaseError::WrongType);
        };

        for item in items {
            match end {
                ListEnd::Front => list.push_front(item),
                ListEnd::Back => list.push_back(item),
            }
        }

        let len = list.len();

        self.mark_modified(&key);

        // Say EXEC runs RPUSH and then LPOP on the same key. If we gave
        // the item to a waiting client now, what would LPOP get? Save the
        // key and check the list again after the transaction finishes.
        if self.waiters.contains_key(&key) {
            self.pending_waiter_keys.push(key);
        }

        Ok(len)
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn is_expired(&self, key: &[u8]) -> bool {
        self.entries.get(key).is_some_and(|entry| {
            entry
                .expires_at
                .is_some_and(|expiry| Instant::now() >= expiry)
        })
    }

    pub(super) fn remove_if_expired(&mut self, key: &[u8]) -> bool {
        if self.is_expired(key) {
            self.entries.remove(key);
            self.mark_modified(key);
            return true;
        }

        false
    }
}

#[cfg(test)]
impl Database {
    pub(super) fn expire_now(&mut self, key: &[u8]) {
        self.entries.get_mut(key).unwrap().expires_at = Some(Instant::now());
    }

    pub(super) fn watcher_count(&self, key: &[u8]) -> usize {
        self.watched_keys.get(key).map_or(0, HashMap::len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn incr_preserves_the_existing_expiration_deadline() {
        let mut db = Database::new();
        let deadline = Instant::now() + Duration::from_secs(60);
        db.set_string(b"key".to_vec(), b"5".to_vec(), Some(deadline));

        assert_eq!(db.incr(b"key"), Ok(6));
        assert_eq!(db.get(b"key").unwrap().expires_at, Some(deadline));
    }
}
