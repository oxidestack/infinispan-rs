//! Bytes from the network never bring a node down: whatever a peer sends, a reader answers with an error.
//! Each case here panicked, overflowed the stack or asked for an unbounded allocation.

mod common;

use common::{unhex, vector_lines};
use infinispan::cache::testing::ReplCluster;
use infinispan::cache::versioned::VersionedWrapper;
use infinispan::commands::object::CacheObject;
use infinispan::commands::rpc::{CacheRpcCommand, CacheRpcPayload};
use infinispan::commands::write::WriteCommand;
use infinispan::marshall::global::read_nullable;
use infinispan::marshall::java_serial::decode_stream;
use infinispan::marshall::marshall_util::unmarshall_size;
use infinispan::marshall::primitives::{ByteReader, PrimitiveValue};
use infinispan::marshall::{Error, lambda};
use infinispan::statetransfer::int_set::{IntSet, IntSetClass};
use infinispan::topology::commands::TopologyCommand;
use infinispan::topology::messages::Response;
use infinispan::topology::wire::ObjectInput;

/// Every reader a frame from another node reaches. A result of either kind is fine; only a panic is not.
fn read_everything(b: &[u8]) {
    let _ = TopologyCommand::from_bytes(b);
    let _ = CacheRpcCommand::from_bytes(b);
    let _ = CacheRpcCommand::peek_cache_name(b);
    let _ = ObjectInput::new(b).read_response();
}

fn frames() -> Vec<Vec<u8>> {
    let frames: Vec<Vec<u8>> = ["topology_wire.hex", "java_pair_topology.hex", "state_transfer.hex", "write_commands.hex", "expiry.hex", "responses.hex"]
        .iter()
        .flat_map(|f| vector_lines(f).into_iter().flatten())
        // the columns that hold a frame: an ID_INTERNAL object in hex
        .filter(|c| c.starts_with("02") && c.len() % 2 == 0 && c.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(|c| unhex(&c))
        .collect();
    assert!(frames.len() > 60, "{} frames", frames.len());
    frames
}

#[test]
fn a_truncated_frame_is_an_error() {
    for frame in frames() {
        for n in 0..frame.len() {
            read_everything(&frame[..n]);
        }
    }
}

#[test]
fn a_frame_with_any_byte_changed_never_panics() {
    for frame in frames() {
        let mut f = frame.clone();
        for i in 0..f.len() {
            let was = f[i];
            for v in [0x00, 0x7f, 0x80, 0xff, was.wrapping_add(1), was.wrapping_sub(1)] {
                f[i] = v;
                read_everything(&f);
            }
            f[i] = was;
        }
    }
}

#[test]
fn a_truncated_address_is_a_decode_error() {
    // ID_INTERNAL JGROUPS_ADDRESS, not a back-reference, jgroups UUID flag, then 3 of its 16 bytes
    assert!(ObjectInput::new(&[2, 20, 1, 2, 0, 0, 0]).read_address().is_err());
    // an address kind jgroups does not model
    assert!(ObjectInput::new(&[2, 20, 1, 0, 0x7f, 0x7f]).read_address().is_err());
    // an IpAddress is a physical address: no member is one
    assert!(ObjectInput::new(&[2, 20, 1, 16, 4, 127, 0, 0, 1, 0, 80]).read_address().is_err());
}

#[test]
fn a_negative_length_is_a_decode_error() {
    assert_eq!(ByteReader::new(&[1]).read_raw(usize::MAX), Err(Error::Eof));
    assert!(ByteReader::new(&[0xff, 0xff, 0xff, 0xff, 0]).read_utf().is_err());
    // ID_ARRAY, large, all null, Object[], length -1
    let bytes = [6, 0xc0 | 0x28 | 7, 0, 0xff, 0xff, 0xff, 0xff];
    assert!(matches!(read_nullable(&mut ByteReader::new(&bytes)), Err(Error::Malformed(_))));
    // lambda with 2^31-1 captured arguments
    let mut b = vec![0u8; 4 * 7 + 4 + 4];
    b.extend([0x7f, 0xff, 0xff, 0xff, 0x0f]);
    assert!(lambda::read(&mut ByteReader::new(&b)).is_err());
}

#[test]
fn an_over_long_size_is_a_decode_error() {
    assert!(unmarshall_size(&mut ByteReader::new(&[0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01])).is_err());
    assert!(unmarshall_size(&mut ByteReader::new(&[0x7f, 0xff, 0xff, 0xff, 0x7f])).is_err());
}

#[test]
fn an_all_null_array_that_costs_nothing_on_the_wire_is_bounded() {
    let bytes = [6, 0xc0 | 0x28 | 7, 0, 0x7f, 0xff, 0xff, 0xff];
    assert!(matches!(read_nullable(&mut ByteReader::new(&bytes)), Err(Error::Malformed(_))));
}

#[test]
fn nested_arrays_are_bounded() {
    let mut b = Vec::new();
    for _ in 0..1_000_000 {
        b.extend([6, 0x40 | 7, 0, 0]); // ID_ARRAY, small, mixed, Object[], one element
    }
    assert!(matches!(read_nullable(&mut ByteReader::new(&b)), Err(Error::Malformed(_))));
}

#[test]
fn a_huge_or_negative_segment_set_is_a_decode_error() {
    // RangeSet of 2^32-1, SingletonIntSet of -1
    assert!(ObjectInput::new(&[0, 0xff, 0xff, 0xff, 0xff, 0x0f]).read_int_set().is_err());
    assert!(ObjectInput::new(&[3, 0xff, 0xff, 0xff, 0xff, 0x0f]).read_int_set().is_err());
    let ok = ObjectInput::new(&[0, 0x80, 0x02]).read_int_set().unwrap();
    assert_eq!(ok, IntSet::range(256).with_class(IntSetClass::Range));
}

#[test]
fn a_deep_or_self_multiplying_java_stream_is_a_decode_error() {
    let header = [0xac, 0xed, 0x00, 0x05];
    // a class whose superclass is a class whose superclass ... : TC_OBJECT, then TC_CLASSDESC forever
    let mut deep = header.to_vec();
    deep.push(0x73);
    for _ in 0..200_000 {
        deep.extend([0x72, 0, 1, b'a', 0, 0, 0, 0, 0, 0, 0, 0, 0x02, 0, 0, 0x78]);
    }
    assert!(decode_stream(&deep).is_err());
    // an object whose writeObject data holds an object whose data holds ...
    let mut nested = header.to_vec();
    nested.extend([0x73, 0x72, 0, 1, b'a', 0, 0, 0, 0, 0, 0, 0, 0, 0x03, 0, 0, 0x78, 0x70]);
    for _ in 0..200_000 {
        nested.extend([0x73, 0x71, 0x00, 0x7e, 0x00, 0x00]);
    }
    assert!(decode_stream(&nested).is_err());
    // a 1 MiB byte array, then thousands of back-references to it
    let mut copies = header.to_vec();
    copies.extend([0x75, 0x72, 0, 2, b'[', b'B', 0, 0, 0, 0, 0, 0, 0, 0, 0x02, 0, 0, 0x78, 0x70, 0, 0x10, 0, 0]);
    copies.resize(copies.len() + (1 << 20), 0);
    for _ in 0..4096 {
        copies.extend([0x71, 0x00, 0x7e, 0x00, 0x01]);
    }
    assert!(decode_stream(&copies).is_err());
}

#[test]
fn a_version_at_the_largest_long_wraps_as_javas_does() {
    let wrapped = VersionedWrapper::encode_object(&CacheObject::Primitive(PrimitiveValue::IntObj(7)), i64::MAX).unwrap();
    let put = infinispan::commands::compute_function::CacheLambda::mockserver_put(CacheObject::string("v"));
    let next = put.apply(Some(&CacheObject::User(wrapped))).unwrap().unwrap();
    let CacheObject::User(u) = next else { panic!("not a wrapper") };
    assert_eq!(VersionedWrapper::decode(u.bytes()).unwrap().version, i64::MIN);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_for_a_segment_the_cache_does_not_have_is_answered_with_an_exception() {
    let cluster = ReplCluster::start(1, &["c"]).await;
    let engine = cluster.cache(0, "c").engine().clone();
    let put = vector_lines("write_commands.hex").into_iter().find(|l| l[0] == "put:plain").unwrap();
    let mut command = CacheRpcCommand::from_bytes(&unhex(&put[1])).unwrap();
    command.cache_name = "c".into();
    let CacheRpcPayload::Single(WriteCommand::Put(mut put)) = command.payload.clone() else { panic!("not a put") };
    put.topology_id = engine.topology_id().unwrap();
    for segment in [256, i32::MAX, -1] {
        put.segment = segment;
        command.payload = CacheRpcPayload::Single(WriteCommand::Put(put.clone()));
        let answer = engine.handle_rpc(&command.to_bytes()).await.unwrap().expect("an answer");
        assert!(matches!(ObjectInput::new(&answer).read_response().unwrap(), Response::Exception(_)), "{segment}");
    }
}

#[test]
fn an_exception_nested_without_end_is_an_error() {
    // ExceptionResponse, then a CacheException with no message whose cause is another, and so on
    let mut causes = vec![0x02, 0x05];
    for _ in 0..100_000 {
        causes.extend([0x02, 0x92, 0x00, 0x03, 0x01]);
    }
    assert!(matches!(ObjectInput::new(&causes).read_response(), Err(Error::Malformed(_))));
    // one CacheException that claims more suppressed exceptions than a response may hold, all of them bare
    let mut wide = vec![0x02, 0x05, 0x02, 0x92, 0x00, 0x03, 0x01, 0x00];
    let mut size = infinispan::marshall::primitives::ByteWriter::new();
    infinispan::marshall::marshall_util::marshall_size(&mut size, 100_000);
    wide.extend(size.into_bytes());
    for _ in 0..100_000 {
        wide.extend([0x02, 0x92, 0x00, 0x00]);
    }
    assert!(matches!(ObjectInput::new(&wide).read_response(), Err(Error::Malformed(_))));
}
