//! `distribution/TriangleOrderManagerTest`: the per-segment sequence numbers of backup writes, and the order a backup
//! delivers them in.

use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};

use infinispan::cache::triangle::{OutdatedTopology, TriangleOrderManager};

fn manager(segments: usize, topology: i32) -> (TriangleOrderManager, Arc<AtomicI32>) {
    let current = Arc::new(AtomicI32::new(topology));
    let read = current.clone();
    (TriangleOrderManager::new(segments, move || read.load(Ordering::SeqCst)), current)
}

#[test]
fn test_invalid_topology_id() {
    let (order, _) = manager(4, 1);
    assert_eq!(order.next(0, 0), Err(OutdatedTopology));
    assert_eq!(order.next(1, 2), Err(OutdatedTopology));
}

#[test]
fn test_sequence() {
    let (order, _) = manager(4, 0);
    assert_eq!(order.next(0, 0), Ok(1));
    assert_eq!(order.next(1, 0), Ok(1));
    assert_eq!(order.next(1, 0), Ok(2));
}

#[test]
fn test_sequence_with_topology_change() {
    let (order, topology) = manager(5, 1);
    assert_eq!(order.next(1, 1), Ok(1));
    assert_eq!(order.next(1, 1), Ok(2));

    topology.store(2, Ordering::SeqCst);
    assert_eq!(order.next(1, 2), Ok(1));
    assert_eq!(order.next(1, 2), Ok(2));
    assert_eq!(order.next(4, 2), Ok(1));

    topology.store(3, Ordering::SeqCst);
    for segment in 1..=4 {
        assert_eq!(order.next(segment, 3), Ok(1));
    }
}

#[test]
fn test_deliver_order() {
    let (order, _) = manager(4, 0);
    assert!(order.is_next(1, 1, 0));
    assert!(!order.is_next(1, 2, 0));
    assert!(!order.is_next(1, 3, 0));

    order.mark_delivered(1, 1, 0);
    assert!(order.is_next(1, 2, 0));
    assert!(!order.is_next(1, 3, 0));

    order.mark_delivered(1, 2, 0);
    assert!(order.is_next(1, 3, 0));

    order.mark_delivered(1, 3, 0);
    order.mark_delivered(2, 1, 0);
    order.mark_delivered(3, 1, 0);
    order.mark_delivered(3, 2, 0);
}

#[test]
fn test_unblock_old_topology() {
    let (order, topology) = manager(4, 1);
    // same topology, but an incorrect sequence number
    assert!(!order.is_next(0, 2, 1));

    // a newer topology unlocks everything of the older ones
    topology.store(2, Ordering::SeqCst);
    assert!(order.is_next(0, 2, 1));

    // a topology newer than the current one is blocked
    assert!(!order.is_next(0, 1, 3));

    // and runs once installed (the correct sequence number)
    topology.store(3, Ordering::SeqCst);
    assert!(order.is_next(0, 1, 3));
}
