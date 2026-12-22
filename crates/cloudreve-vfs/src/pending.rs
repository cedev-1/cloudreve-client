//! Requests of the NFS adapter that may outlive the RPC that made them.
//!
//! An RPC held longer than the client's soft timeout fails the app, so a
//! slow one is answered `NFS3ERR_JUKEBOX` while its work goes on here, and
//! the client's resend — the same call, nothing marks it as a resend —
//! picks the result up. Hence the care below about what "the same call"
//! means: a later, different request must never get an older one's answer.

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use nfs3_server::nfs3_types::nfs3::nfsstat3;
use tokio::sync::watch;

pub(crate) type Reply<T> = Result<T, nfsstat3>;

/// A finished request whose client never came back (it gave up, or the app
/// went away) is dropped after this long. Above the client's longest pause
/// before a resend (30 s, see `nfs::READ_JUKEBOX_AFTER`).
const ABANDONED_TTL: Duration = Duration::from_secs(120);

/// One request's work, running as its own task.
pub(crate) struct Running<T> {
    touched: Mutex<Instant>,
    done: watch::Receiver<Option<Reply<T>>>,
}

impl<T: Clone + Send + Sync + 'static> Running<T> {
    pub(crate) fn start(op: impl Future<Output = Reply<T>> + Send + 'static) -> Arc<Self> {
        let (tx, done) = watch::channel(None);
        tokio::spawn(async move {
            let result = op.await;
            tx.send_replace(Some(result));
        });
        Arc::new(Self { touched: Mutex::new(Instant::now()), done })
    }

    /// The result, or `None` if it is still running after `budget`.
    pub(crate) async fn wait(&self, budget: Duration) -> Option<Reply<T>> {
        let mut done = self.done.clone();
        let result = match tokio::time::timeout(budget, done.wait_for(Option::is_some)).await {
            Ok(Ok(result)) => result.clone(),
            Ok(Err(_)) => Some(Err(nfsstat3::NFS3ERR_IO)), // its task panicked
            Err(_) => None,
        };
        if result.is_none() {
            *self.touched.lock().unwrap() = Instant::now();
        }
        result
    }

    /// The result if there is one already.
    fn finished(&self) -> Option<Reply<T>> {
        self.done.borrow().clone()
    }

    /// Resolves once the work is over, however it ended.
    fn end(&self) -> impl Future<Output = ()> + Send + 'static {
        let mut done = self.done.clone();
        async move {
            let _ = done.wait_for(Option::is_some).await;
        }
    }

    pub(crate) fn is_running(&self) -> bool {
        // The sender goes with the task: closed means over.
        self.done.has_changed().is_ok()
    }

    fn abandoned(&self) -> bool {
        !self.is_running() && self.touched.lock().unwrap().elapsed() >= ABANDONED_TTL
    }
}

/// Requests that change nothing, by their arguments.
pub(crate) struct Pending<K, T> {
    map: Mutex<HashMap<K, Arc<Running<T>>>>,
}

impl<K, T> Default for Pending<K, T> {
    fn default() -> Self {
        Self { map: Mutex::new(HashMap::new()) }
    }
}

impl<K: Eq + Hash, T: Clone + Send + Sync + 'static> Pending<K, T> {
    pub(crate) fn get(&self, key: &K) -> Option<Arc<Running<T>>> {
        let mut map = self.map.lock().unwrap();
        map.retain(|_, running| !running.abandoned());
        map.get(key).cloned()
    }

    /// The request `key` already running (or finished and not collected
    /// yet), or a new one; `true` for the former.
    pub(crate) fn join_or_start(
        &self,
        key: K,
        op: impl Future<Output = Reply<T>> + Send + 'static,
    ) -> (Arc<Running<T>>, bool) {
        let mut map = self.map.lock().unwrap();
        map.retain(|_, running| !running.abandoned());
        if let Some(running) = map.get(&key) {
            return (running.clone(), true);
        }
        let running = Running::start(op);
        map.insert(key, running.clone());
        (running, false)
    }

    /// Forgets `running`, unless `key` is another request by now.
    pub(crate) fn remove(&self, key: &K, running: &Arc<Running<T>>) {
        let mut map = self.map.lock().unwrap();
        if map.get(key).is_some_and(|current| Arc::ptr_eq(current, running)) {
            map.remove(key);
        }
    }

    /// Keeps only the requests `keep` accepts: the others' answers are out
    /// of date for whoever asks from now on.
    pub(crate) fn retain(&self, keep: impl Fn(&K) -> bool) {
        self.map.lock().unwrap().retain(|key, _| keep(key));
    }

    /// Answers a question about names or attributes within `budget`, or
    /// JUKEBOX. Cheap when the answer is quick, as it nearly always is (from
    /// memory): no task is started until `op` outlives the budget.
    ///
    /// A resend whose first attempt finished meanwhile asks again — what
    /// that attempt fetched usually makes it instant, and the answer is
    /// current — and gets the first answer only if asking is slow again (a
    /// folder that takes longer to list than its listing stays fresh).
    pub(crate) async fn ask<F>(&self, key: K, budget: Duration, op: impl FnOnce() -> F) -> Reply<T>
    where
        F: Future<Output = Reply<T>> + Send + 'static,
    {
        let first = self.get(&key);
        let mut earlier = None;
        if let Some(running) = first {
            earlier = running.finished();
            if earlier.is_none() {
                let Some(result) = running.wait(budget).await else {
                    return Err(nfsstat3::NFS3ERR_JUKEBOX);
                };
                self.remove(&key, &running);
                return result;
            }
            self.remove(&key, &running);
        }
        let mut op = Box::pin(op());
        if let Ok(result) = tokio::time::timeout(budget, &mut op).await {
            return result;
        }
        let running = Running::start(op);
        match earlier {
            Some(result) => result, // the new attempt still refreshes the facade
            None => {
                self.map.lock().unwrap().insert(key, running);
                Err(nfsstat3::NFS3ERR_JUKEBOX)
            }
        }
    }
}

/// What a WRITE or a resize changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Change {
    Write { node: u64, offset: u64, len: u64 },
    Resize { node: u64, size: u64 },
}

impl Change {
    pub(crate) fn node(&self) -> u64 {
        match *self {
            Change::Write { node, .. } | Change::Resize { node, .. } => node,
        }
    }

    /// Whether the order of the two matters.
    fn overlaps(&self, other: &Change) -> bool {
        if self.node() != other.node() {
            return false;
        }
        match (*self, *other) {
            (Change::Write { offset: a, len: a_len, .. }, Change::Write { offset: b, len: b_len, .. }) => {
                a < b.saturating_add(b_len) && b < a.saturating_add(a_len)
            }
            _ => true,
        }
    }
}

struct Applying {
    running: Arc<Running<()>>,
    data: Arc<Vec<u8>>,
    /// A later change overlaps this one: a new request for the same change
    /// must be applied again, on top.
    superseded: bool,
}

/// WRITEs and resizes in progress, applied in the order they came in where
/// that matters.
#[derive(Default)]
pub(crate) struct Changes {
    map: Mutex<HashMap<Change, Applying>>,
}

impl Changes {
    /// Joins the same change already being applied — same place AND same
    /// bytes — if nothing overlapping came after it. Otherwise applies this
    /// one, once every earlier overlapping change is over: one the client
    /// gave up on must not land on top of it.
    pub(crate) fn join_or_start(
        &self,
        change: Change,
        data: Arc<Vec<u8>>,
        op: impl Future<Output = Reply<()>> + Send + 'static,
    ) -> Arc<Running<()>> {
        let mut map = self.map.lock().unwrap();
        map.retain(|_, applying| !applying.running.abandoned());
        if let Some(applying) = map.get(&change) {
            if !applying.superseded && applying.data == data {
                return applying.running.clone();
            }
        }
        let mut earlier = Vec::new();
        for (other, applying) in map.iter_mut() {
            if other.overlaps(&change) {
                applying.superseded = true;
                earlier.push(applying.running.end());
            }
        }
        let running = Running::start(async move {
            for end in earlier {
                end.await;
            }
            op.await
        });
        map.insert(change, Applying { running: running.clone(), data, superseded: false });
        running
    }

    /// Forgets `running`, unless `change` is another request by now.
    pub(crate) fn remove(&self, change: &Change, running: &Arc<Running<()>>) {
        let mut map = self.map.lock().unwrap();
        if map.get(change).is_some_and(|current| Arc::ptr_eq(&current.running, running)) {
            map.remove(change);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SHORT: Duration = Duration::from_millis(50);
    const LONG: Duration = Duration::from_secs(5);

    fn write_at(offset: u64, len: u64) -> Change {
        Change::Write { node: 7, offset, len }
    }

    /// A change that appends `tag` to `log` after `delay`.
    fn logging(log: &Arc<Mutex<Vec<&'static str>>>, tag: &'static str, delay: Duration) -> impl Future<Output = Reply<()>> + Send + 'static {
        let log = log.clone();
        async move {
            tokio::time::sleep(delay).await;
            log.lock().unwrap().push(tag);
            Ok(())
        }
    }

    #[test]
    fn writes_overlap_by_range_and_a_resize_overlaps_the_whole_file() {
        assert!(write_at(0, 100).overlaps(&write_at(99, 10)));
        assert!(!write_at(0, 100).overlaps(&write_at(100, 10)));
        assert!(Change::Resize { node: 7, size: 5 }.overlaps(&write_at(100, 10)));
        assert!(!Change::Resize { node: 8, size: 5 }.overlaps(&write_at(100, 10)));
    }

    #[tokio::test]
    async fn an_overlapping_write_lands_after_the_slow_one_it_follows() {
        let changes = Changes::default();
        let log = Arc::new(Mutex::new(Vec::new()));
        let slow = changes.join_or_start(write_at(0, 4), Arc::new(b"AAAA".to_vec()), logging(&log, "slow", SHORT * 4));
        assert!(slow.wait(SHORT).await.is_none());
        let next = changes.join_or_start(write_at(2, 4), Arc::new(b"BBBB".to_vec()), logging(&log, "next", Duration::ZERO));
        assert_eq!(next.wait(LONG).await, Some(Ok(())));
        assert_eq!(*log.lock().unwrap(), ["slow", "next"]);
    }

    #[tokio::test]
    async fn a_resend_joins_only_the_same_bytes_with_nothing_newer_over_them() {
        let changes = Changes::default();
        let log = Arc::new(Mutex::new(Vec::new()));
        let (a, b) = (Arc::new(b"AAAA".to_vec()), Arc::new(b"BBBB".to_vec()));

        let first = changes.join_or_start(write_at(0, 4), a.clone(), logging(&log, "a", SHORT));
        let resend = changes.join_or_start(write_at(0, 4), a.clone(), logging(&log, "a again", SHORT));
        assert!(Arc::ptr_eq(&first, &resend));

        let other = changes.join_or_start(write_at(0, 4), b, logging(&log, "b", SHORT));
        assert!(!Arc::ptr_eq(&first, &other), "other bytes are another request");
        let back = changes.join_or_start(write_at(0, 4), a, logging(&log, "a anew", SHORT));
        assert_eq!(back.wait(LONG).await, Some(Ok(())));
        assert_eq!(*log.lock().unwrap(), ["a", "b", "a anew"]);
    }

    #[tokio::test]
    async fn a_question_too_slow_twice_is_answered_with_the_first_answer() {
        let pending: Pending<u64, u32> = Pending::default();
        let slow = |answer: u32| move || async move {
            tokio::time::sleep(SHORT * 4).await;
            Ok::<u32, nfsstat3>(answer)
        };
        assert_eq!(pending.ask(1, SHORT, slow(10)).await, Err(nfsstat3::NFS3ERR_JUKEBOX));
        tokio::time::sleep(SHORT * 6).await;
        assert_eq!(pending.ask(1, SHORT, slow(20)).await, Ok(10));
        // Once it can be answered in time, the answer is the current one.
        assert_eq!(pending.ask(1, LONG, || async { Ok(30) }).await, Ok(30));
    }

    #[tokio::test]
    async fn a_question_still_running_is_joined_not_asked_twice() {
        let pending: Pending<u64, u32> = Pending::default();
        let asked = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let op = |asked: Arc<std::sync::atomic::AtomicU32>| move || async move {
            asked.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            tokio::time::sleep(SHORT * 4).await;
            Ok::<u32, nfsstat3>(1)
        };
        assert_eq!(pending.ask(1, SHORT, op(asked.clone())).await, Err(nfsstat3::NFS3ERR_JUKEBOX));
        assert_eq!(pending.ask(1, LONG, op(asked.clone())).await, Ok(1));
        assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_panicking_request_is_an_io_error_not_a_hang() {
        let running: Arc<Running<()>> = Running::start(async {
            if true {
                panic!("boom");
            }
            Ok(())
        });
        assert_eq!(running.wait(LONG).await, Some(Err(nfsstat3::NFS3ERR_IO)));
    }
}
