//! ProtoStream's `core/src/test/java/org/infinispan/protostream/MarshallingTest.java`, its byte-array methods. The
//! `InputStream` methods read the same bytes through a reader the port does not have.

mod protostream_support;

use infinispan::protostream::Message;
use protostream_support::{Account, Address, BRL, Limits, MALE, User, upstream};

#[test]
fn test_marshall_user_using_byte_array() {
    let user = User::new(1, "John", "Batman");
    let bytes = user.to_bytes().unwrap();
    assert_eq!(bytes, upstream("user_one_address.body"));
    let decoded = User::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.id, 1);
    assert_eq!(decoded.name, "John");
    assert_eq!(decoded.surname, "Batman");
    assert_eq!(decoded.gender, MALE);
    assert_eq!(
        decoded.addresses,
        [Address {
            street: "Old Street".into(),
            post_code: "XYZ42".into(),
            number: -12,
            commercial: false,
        }]
    );
    assert_eq!(decoded.account_ids, [1, 3]);
}

#[test]
fn test_marshall_account() {
    let account = Account {
        id: 1,
        description: "test account".into(),
        // Upstream takes the current time; a recorded vector needs a fixed one.
        creation_date: 1_500_508_800_000,
        limits: None,
        hard_limits: Some(Limits::default()),
        blurb: vec![Vec::new(), vec![1, 2, 3]],
        currencies: vec![BRL],
    };
    let bytes = account.to_bytes().unwrap();
    assert_eq!(bytes, upstream("account.body"));
    let decoded = Account::from_bytes(&bytes).unwrap();

    assert_eq!(decoded.id, 1);
    assert_eq!(decoded.description, "test account");
    assert_eq!(decoded.creation_date, account.creation_date);
    assert_eq!(decoded.blurb, [Vec::new(), vec![1, 2, 3]]);
    assert_eq!(decoded.currencies, [BRL]);
}
