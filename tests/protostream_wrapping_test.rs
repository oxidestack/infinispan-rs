//! ProtoStream's `core/src/test/java/org/infinispan/protostream/WrappingTest.java`.

mod protostream_support;

use infinispan::protostream::wrapped::{Instant, Value};
use infinispan::protostream::{Message, Result, TagReader, TagWriter, TypeRef};
use protostream_support::{FEMALE, GENDER, MALE, User};

fn roundtrip(input: Value<'_>) {
    let bytes = input.to_bytes();
    assert_eq!(Value::from_bytes(&bytes).unwrap(), input);
}

/// The test's marshaller of `int[]` as a message with one repeated field.
#[derive(Debug, Default, PartialEq)]
struct IntArray(Vec<i32>);

impl Message for IntArray {
    const TYPE: TypeRef<'static> =
        TypeRef::Name(std::borrow::Cow::Borrowed("sample_bank_account.int_array"));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        self.0.iter().for_each(|&v| w.write_int32(1, v));
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut array = IntArray::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x08 => array.0.push(r.read_int32()?),
                tag => {
                    r.skip_field(tag)?;
                }
            }
        }
        Ok(array)
    }
}

/// The test's marshaller of a list of users.
#[derive(Debug, Default, PartialEq)]
struct UserList(Vec<User>);

impl Message for UserList {
    const TYPE: TypeRef<'static> =
        TypeRef::Name(std::borrow::Cow::Borrowed("sample_bank_account.user_list"));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        self.0
            .iter()
            .try_for_each(|user| w.write_message(1, |w| user.encode(w)))
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut list = UserList::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x0a => list.0.push(r.read_message(User::decode)?),
                tag => {
                    r.skip_field(tag)?;
                }
            }
        }
        Ok(list)
    }
}

fn message_roundtrip<M: Message + PartialEq + std::fmt::Debug>(input: M) {
    let bytes = input.to_value().unwrap().to_bytes();
    let Value::Message { ty, body } = Value::from_bytes(&bytes).unwrap() else {
        panic!("not a message")
    };
    assert_eq!(ty, M::TYPE);
    assert_eq!(M::from_bytes(&body).unwrap(), input);
}

#[test]
fn test_marshall_int_array() {
    message_roundtrip(IntArray(vec![4, 7, 8]));
}

#[test]
fn test_marshall_user_list() {
    message_roundtrip(UserList(vec![
        User::new(1, "X1", "Y1"),
        User::new(2, "X2", "Y2"),
        User::new(3, "X3", "Y3"),
    ]));
}

#[test]
fn test_marshall_byte() {
    roundtrip(Value::Byte(3));
}

#[test]
fn test_marshall_short() {
    roundtrip(Value::Short(3));
}

#[test]
fn test_marshall_char() {
    roundtrip(Value::Char(u16::from(b'c')));
}

/// Upstream passes a `double` here too, the value it passes kept.
#[allow(clippy::approx_constant)]
#[test]
fn test_marshall_float() {
    roundtrip(Value::Double(3.14));
}

#[test]
#[allow(clippy::approx_constant)]
fn test_marshall_double() {
    roundtrip(Value::Double(3.14));
}

#[test]
fn test_marshall_boolean() {
    roundtrip(Value::Bool(true));
    roundtrip(Value::Bool(false));
}

#[test]
fn test_marshall_int() {
    roundtrip(Value::Int32(3));
}

#[test]
fn test_marshall_long() {
    roundtrip(Value::Int64(3));
}

#[test]
fn test_marshall_string() {
    roundtrip(Value::String("xyz".into()));
}

#[test]
fn test_marshall_bytes() {
    roundtrip(Value::Bytes(vec![1, 2, 3, 4].into()));
}

#[test]
fn test_marshall_enum() {
    roundtrip(Value::Enum {
        ty: GENDER,
        number: MALE,
    });
    roundtrip(Value::Enum {
        ty: GENDER,
        number: FEMALE,
    });
}

#[test]
fn test_marshall_date() {
    roundtrip(Value::DateMillis(1_700_000_000_000));
}

#[test]
fn test_marshall_instant() {
    roundtrip(Value::Instant(
        Instant::of_epoch_second(1_700_000_000, 123_456_789).unwrap(),
    ));
}

#[test]
fn test_marshall_object() {
    message_roundtrip(User::new(1, "John", "Batman"));
}

#[test]
fn test_marshall_null() {
    roundtrip(Value::Null);
}
