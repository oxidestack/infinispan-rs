//! The two components of the triangle write path of a `DIST_SYNC` cache that keep state between messages:
//! `TriangleOrderManager` (`distribution/TriangleOrderManager.java`), which numbers a primary owner's backup writes
//! per segment and makes a backup apply them in that order, and `CommandAckCollector`
//! (`util/concurrent/CommandAckCollector.java`), where a write's originator waits for the backups' acks.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::{Notify, oneshot};

use crate::ch::address::Address;

#[derive(Debug)]
struct Sequencer {
    sender_topology: i32,
    sender_sequence: i64,
    receiver_topology: i32,
    receiver_sequence: i64,
}

struct Segment {
    sequencer: Mutex<Sequencer>,
    delivered: Notify,
}

/// `TriangleOrderManager`: per segment, the sequence numbers of backup writes, starting again at 1 in every topology.
pub struct TriangleOrderManager {
    segments: Box<[Segment]>,
    current_topology: Box<dyn Fn() -> i32 + Send + Sync>,
}

/// `OutdatedTopologyException.RETRY_NEXT_TOPOLOGY`: the write belongs to a topology that is no longer current.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutdatedTopology;

impl TriangleOrderManager {
    /// The order of `segments` segments; `current_topology` returns the id of the installed topology.
    pub fn new(segments: usize, current_topology: impl Fn() -> i32 + Send + Sync + 'static) -> Self {
        let segments = (0..segments)
            .map(|_| Segment { sequencer: Mutex::new(Sequencer { sender_topology: -1, sender_sequence: 1, receiver_topology: -1, receiver_sequence: 1 }), delivered: Notify::new() })
            .collect();
        Self { segments, current_topology: Box::new(current_topology) }
    }

    /// `next`: the sequence number of the next backup write of `segment`, which runs under `topology_id`.
    ///
    /// # Panics
    /// If `segment` is not a segment of this cache.
    pub fn next(&self, segment: usize, topology_id: i32) -> Result<i64, OutdatedTopology> {
        self.check(topology_id)?;
        let sequence = {
            let mut s = self.segments[segment].sequencer.lock().unwrap();
            if s.sender_topology < topology_id {
                s.sender_topology = topology_id;
                s.sender_sequence = 1;
            } else if s.sender_topology > topology_id {
                return Err(OutdatedTopology);
            }
            let next = s.sender_sequence;
            s.sender_sequence += 1;
            next
        };
        self.check(topology_id)?;
        Ok(sequence)
    }

    fn check(&self, topology_id: i32) -> Result<(), OutdatedTopology> {
        if topology_id == (self.current_topology)() { Ok(()) } else { Err(OutdatedTopology) }
    }

    /// `isNext`: whether the backup write `sequence` of `segment`, sent under `topology_id`, may run. A write of an
    /// older topology always may (it is then refused by its topology check), one of a newer topology never.
    pub fn is_next(&self, segment: usize, sequence: i64, topology_id: i32) -> bool {
        let current = (self.current_topology)();
        if topology_id < current {
            return true;
        }
        if topology_id > current {
            return false;
        }
        let mut s = self.segments[segment].sequencer.lock().unwrap();
        if s.receiver_topology < topology_id {
            s.receiver_topology = topology_id;
            s.receiver_sequence = 1;
        }
        s.receiver_topology > topology_id || s.receiver_sequence == sequence
    }

    /// `markDelivered`: the write `sequence` ran; the next one of its segment may.
    pub fn mark_delivered(&self, segment: usize, sequence: i64, topology_id: i32) {
        let seg = &self.segments[segment];
        {
            let mut s = seg.sequencer.lock().unwrap();
            if s.receiver_topology == topology_id && s.receiver_sequence == sequence {
                s.receiver_sequence += 1;
            }
        }
        seg.delivered.notify_waiters();
    }

    /// Notified after every [`Self::mark_delivered`] of `segment`: create it before asking [`Self::is_next`].
    pub(crate) fn delivered(&self, segment: usize) -> tokio::sync::futures::Notified<'_> {
        self.segments[segment].delivered.notified()
    }
}

struct Pending<E> {
    topology_id: i32,
    /// The acks still awaited: a backup, and the segment for a write of many keys.
    backups: Vec<(Address, Option<i32>)>,
    done: oneshot::Sender<Result<(), E>>,
}

type PendingWrites<E> = Arc<Mutex<HashMap<i64, Pending<E>>>>;

/// `CommandAckCollector`: the writes this node originated that wait for their backups' acks, by invocation id.
/// `E` is how a write fails.
pub(crate) struct AckCollector<E> {
    pending: PendingWrites<E>,
}

/// One write's wait; dropping it forgets the write.
pub(crate) struct AckWait<E> {
    pending: PendingWrites<E>,
    id: i64,
    topology_id: i32,
    /// Resolves when every backup acked, or with the failure one of them reported.
    pub(crate) done: oneshot::Receiver<Result<(), E>>,
}

impl<E> Drop for AckWait<E> {
    fn drop(&mut self) {
        let mut pending = self.pending.lock().unwrap();
        // a retry registered under the same id, in a newer topology, stays
        if pending.get(&self.id).is_some_and(|p| p.topology_id == self.topology_id) {
            pending.remove(&self.id);
        }
    }
}

impl<E> Default for AckCollector<E> {
    fn default() -> Self {
        Self { pending: Arc::default() }
    }
}

impl<E> AckCollector<E> {
    /// `create` and `createSegmentBasedCollector`: the write `id` of `topology_id` waits for an ack from each of
    /// `backups`, of the segment where one is named; none of them means it is done.
    pub(crate) fn register(&self, id: i64, topology_id: i32, backups: Vec<(Address, Option<i32>)>) -> AckWait<E> {
        let (done, receiver) = oneshot::channel();
        if backups.is_empty() {
            let _ = done.send(Ok(()));
        } else {
            self.pending.lock().unwrap().insert(id, Pending { topology_id, backups, done });
        }
        AckWait { pending: self.pending.clone(), id, topology_id, done: receiver }
    }

    /// `backupAck`: `from` applied the write of `segment`; an ack of another topology is ignored.
    pub(crate) fn ack(&self, id: i64, from: &Address, topology_id: i32, segment: i32) {
        let mut pending = self.pending.lock().unwrap();
        let Some(p) = pending.get_mut(&id).filter(|p| p.topology_id == topology_id) else { return };
        p.backups.retain(|(b, s)| b != from || s.is_some_and(|s| s != segment));
        if p.backups.is_empty()
            && let Some(p) = pending.remove(&id)
        {
            let _ = p.done.send(Ok(()));
        }
    }

    /// `completeExceptionally`.
    pub(crate) fn fail(&self, id: i64, topology_id: i32, error: E) {
        let mut pending = self.pending.lock().unwrap();
        if pending.get(&id).is_some_and(|p| p.topology_id == topology_id)
            && let Some(p) = pending.remove(&id)
        {
            let _ = p.done.send(Err(error));
        }
    }

    /// `onMembersChange`: a backup that left is not waited for.
    pub(crate) fn members_changed(&self, members: &[Address]) {
        let mut pending = self.pending.lock().unwrap();
        let done: Vec<i64> = pending
            .iter_mut()
            .filter_map(|(id, p)| {
                p.backups.retain(|(b, _)| members.contains(b));
                p.backups.is_empty().then_some(*id)
            })
            .collect();
        for id in done {
            if let Some(p) = pending.remove(&id) {
                let _ = p.done.send(Ok(()));
            }
        }
    }

    /// The number of writes waiting.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.pending.lock().unwrap().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(n: i64) -> Address {
        Address::uuid(n, n)
    }

    #[test]
    fn a_write_is_done_when_every_backup_acked_in_its_topology_or_left() {
        let acks: AckCollector<()> = AckCollector::default();
        let mut wait = acks.register(1, 3, vec![(member(1), None), (member(2), None)]);
        acks.ack(1, &member(1), 2, 0);
        acks.ack(1, &member(1), 3, 0);
        assert!(wait.done.try_recv().is_err());
        acks.members_changed(&[member(1)]);
        assert_eq!(wait.done.try_recv().unwrap(), Ok(()));
        assert_eq!(acks.len(), 0);
    }

    #[test]
    fn a_write_of_many_keys_waits_for_every_segment_of_every_backup() {
        let acks: AckCollector<()> = AckCollector::default();
        let mut wait = acks.register(1, 3, vec![(member(1), Some(4)), (member(1), Some(5)), (member(2), Some(5))]);
        acks.ack(1, &member(1), 3, 5);
        acks.ack(1, &member(2), 3, 5);
        assert!(wait.done.try_recv().is_err(), "segment 4 is not acked");
        acks.ack(1, &member(1), 3, 4);
        assert_eq!(wait.done.try_recv().unwrap(), Ok(()));
    }

    #[test]
    fn a_failure_ends_the_wait_and_a_dropped_wait_leaves_a_retry_alone() {
        let acks: AckCollector<u8> = AckCollector::default();
        let mut first = acks.register(1, 3, vec![(member(1), None)]);
        acks.fail(1, 3, 7);
        assert_eq!(first.done.try_recv().unwrap(), Err(7));
        let retry = acks.register(1, 4, vec![(member(1), None)]);
        drop(first);
        assert_eq!(acks.len(), 1);
        drop(retry);
        assert_eq!(acks.len(), 0);
    }
}
