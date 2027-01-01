//! The codec cases of ProtoStream's `core/src/test/java/org/infinispan/protostream/ProtobufUtilTest.java`. The rest
//! of that class is canonical JSON and message-size computation, which are not ported.

mod protostream_support;

use infinispan::protostream::wrapped::{Elements, Value};
use infinispan::protostream::{Message, TagWriter};
use protostream_support::{Account, Address, BRL, Limits, USD, User, unwrap, upstream};

fn user() -> User {
    let mut user = User::new(1, "John", "Batman");
    user.addresses.push(Address {
        street: "Bond Street".into(),
        post_code: "W23".into(),
        number: 2,
        commercial: false,
    });
    user
}

fn padded(mut bytes: Vec<u8>) -> Vec<u8> {
    bytes.resize(bytes.len() + 20, 42);
    bytes
}

#[test]
fn test_from_byte_array_with_extra_padding() {
    assert!(User::from_bytes(&padded(user().to_bytes().unwrap())).is_err());
}

#[test]
fn test_from_wrapped_byte_array_with_extra_padding() {
    assert!(Value::from_bytes(&padded(user().to_value().unwrap().to_bytes())).is_err());
}

#[test]
fn test_message_wrapping() {
    let value = user().to_value().unwrap();
    let mut w = TagWriter::new();
    value.write(&mut w, Elements::Wrapped);
    assert_eq!(value.to_bytes(), w.into_bytes());
    assert_eq!(value.to_bytes(), upstream("user_two_addresses.wrapped"));
}

#[test]
fn test_array_of_enum() {
    let account = Account {
        id: 1,
        description: "test account".into(),
        creation_date: 1_500_508_800_000,
        limits: Some(Limits {
            max_daily: 1.5,
            max_transaction: 3.5,
            payees: vec!["Madoff".into(), "Ponzi".into()],
        }),
        hard_limits: Some(Limits {
            max_daily: 5.0,
            max_transaction: 35.0,
            payees: Vec::new(),
        }),
        blurb: vec![Vec::new(), vec![123], vec![1, 2, 3, 4]],
        currencies: vec![USD, BRL],
    };
    let bytes = account.to_value().unwrap().to_bytes();
    assert_eq!(bytes, upstream("account_two_currencies.wrapped"));
    let body = unwrap(&bytes, Account::TYPE);
    assert_eq!(Account::from_bytes(&body).unwrap(), account);
}
