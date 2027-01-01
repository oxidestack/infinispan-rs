//! The stream commands and answers recorded from two Java 15.0.19 nodes (`tests/vectors/stream.hex`): each is read
//! and written back byte for byte.

use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::commands::stream::{Reduced, Reducer, StreamCommand, StreamItem, StreamOp};
use infinispan::topology::messages::{Response, ResponseValue};
use infinispan::topology::wire::{ObjectInput, ObjectOutput};

fn vectors() -> Vec<(String, Vec<u8>)> {
    include_str!("vectors/stream.hex")
        .lines()
        .map(|line| {
            let (label, hex) = line.split_once('\t').expect("label TAB hex");
            let bytes = (0..hex.len()).step_by(2).map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex")).collect();
            (label.to_string(), bytes)
        })
        .collect()
}

#[test]
fn every_recorded_frame_is_read_and_written_back() {
    let mut commands = 0;
    for (label, bytes) in vectors() {
        if label.ends_with("Command") {
            let command = CacheRpcCommand::from_bytes(&bytes).unwrap_or_else(|e| panic!("{label}: {e}"));
            assert_eq!(command.cache_name, "app", "{label}");
            assert_eq!(command.to_bytes(), bytes, "{label}");
            commands += 1;
        } else {
            let response = ObjectInput::new(&bytes).read_response().unwrap_or_else(|e| panic!("{label}: {e}"));
            let mut out = ObjectOutput::new();
            out.write_response(&response);
            assert_eq!(out.into_bytes(), bytes, "{label}");
        }
    }
    assert_eq!(commands, 17);
}

#[test]
fn the_recorded_frames_say_what_java_was_asked() {
    let all = vectors();
    let frame = |label: &str| &all.iter().find(|(l, _)| l == label).expect("recorded").1;
    let command = |label: &str| match CacheRpcCommand::from_bytes(frame(label)).unwrap().payload {
        CacheRpcPayload::Stream(c) => c,
        other => panic!("{other:?}"),
    };
    let StreamCommand::Initial(c) = command("iterate-filter-map-key/InitialPublisherCommand") else { panic!() };
    assert!(c.track_keys, "a map hides the keys");
    assert!(matches!(c.ops[..], [StreamOp::Filter(_), StreamOp::Map(_)]));
    let StreamCommand::Reduction(r) = command("count-filter/ReductionPublisherRequestCommand") else { panic!() };
    assert!(matches!(r.ops[..], [StreamOp::Filter(_)]));

    let answer = |label: &str| match ObjectInput::new(frame(label)).read_response().unwrap() {
        Response::Successful(Some(v)) => *v,
        other => panic!("{other:?}"),
    };
    let ResponseValue::Publisher(batch) = answer("iterate/PublisherResponse") else { panic!() };
    assert!(matches!(batch.results[..], [StreamItem::Entry(_)]));
    assert_eq!(batch.segment_results.len(), 1);
    assert!(!batch.complete);
    for label in ["foreach-lifespan/InitialPublisherCommand", "foreach-remove/InitialPublisherCommand"] {
        let StreamCommand::Initial(c) = command(label) else { panic!() };
        assert!(matches!(c.ops.last(), Some(StreamOp::ForEach(_))), "{label}");
        assert_eq!(c.track_keys, label.starts_with("foreach-remove"), "{label}");
    }
    let StreamCommand::Reduction(r) = command("collect/ReductionPublisherRequestCommand") else { panic!() };
    assert!(matches!(r.ops[..], [StreamOp::Map(_), StreamOp::FlatMap(_)]));
    assert!(matches!(r.reducer, Reducer::GroupAndCount(_)));
    let ResponseValue::Reduced(groups) = answer("collect/SegmentPublisherResult") else { panic!() };
    assert!(matches!(&groups.value, Reduced::Groups(g) if g.len() == 6), "{groups:?}");
    let ResponseValue::Reduced(count) = answer("count/SegmentPublisherResult") else { panic!() };
    assert_eq!(count.value, Reduced::Count(2));
}
