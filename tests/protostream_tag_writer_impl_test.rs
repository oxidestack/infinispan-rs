//! ProtoStream's `core/src/test/java/org/infinispan/protostream/impl/TagWriterImplTest.java`: every kind of field
//! written and read back, over random data.

use infinispan::protostream::{TagReader, TagWriter};

/// xorshift64, from a fixed seed.
struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn encode_and_decode(prefix: Vec<u8>, seed: u64) {
    let mut random = Random(seed);
    let b = random.next() & 1 == 1;
    let i = random.next() as i32;
    let l = random.next() as i64;
    let d = random.next() as f64 / u64::MAX as f64;
    let f = d as f32;
    let s: String = (0..10)
        .map(|_| char::from(b'a' + (random.next() % 25) as u8))
        .collect();
    let bytes: Vec<u8> = (0..15).map(|_| random.next() as u8).collect();

    let start = prefix.len();
    let mut w = TagWriter::over(prefix);
    w.write_bool(1, b);
    w.write_int32(2, i);
    w.write_sint32(3, i);
    w.write_uint32(4, i.unsigned_abs());
    w.write_int64(5, l);
    w.write_sint64(6, l);
    w.write_uint64(7, l.unsigned_abs());
    w.write_double(8, d);
    w.write_float(9, f);
    w.write_string(10, &s);
    w.write_bytes(11, &bytes);
    w.write_bytes(12, &bytes[1..3]);
    let written = w.into_bytes();

    let mut r = TagReader::new(&written[start..]);
    let field =
        |expected: u32, r: &mut TagReader<'_>| assert_eq!(r.read_tag().unwrap() >> 3, expected);
    field(1, &mut r);
    assert_eq!(r.read_bool().unwrap(), b);
    field(2, &mut r);
    assert_eq!(r.read_int32().unwrap(), i);
    field(3, &mut r);
    assert_eq!(r.read_sint32().unwrap(), i);
    field(4, &mut r);
    assert_eq!(r.read_uint32().unwrap(), i.unsigned_abs());
    field(5, &mut r);
    assert_eq!(r.read_int64().unwrap(), l);
    field(6, &mut r);
    assert_eq!(r.read_sint64().unwrap(), l);
    field(7, &mut r);
    assert_eq!(r.read_uint64().unwrap(), l.unsigned_abs());
    field(8, &mut r);
    assert_eq!(r.read_double().unwrap(), d);
    field(9, &mut r);
    assert_eq!(r.read_float().unwrap(), f);
    field(10, &mut r);
    assert_eq!(r.read_string().unwrap(), s);
    field(11, &mut r);
    assert_eq!(r.read_bytes().unwrap(), bytes);
    field(12, &mut r);
    assert_eq!(r.read_bytes().unwrap(), &bytes[1..3]);
    assert_eq!(r.read_tag().unwrap(), 0);
}

#[test]
fn test_byte_array_encode_and_decode() {
    for seed in 1..=64 {
        encode_and_decode(Vec::new(), seed * 0x9e37_79b9);
    }
}

/// Upstream's second case writes to a stream; here the writer appends to a buffer that already holds bytes.
#[test]
fn test_output_stream_encode_and_decode() {
    for seed in 1..=64 {
        encode_and_decode(vec![0xff; 3], seed * 0x517c_c1b7);
    }
}
