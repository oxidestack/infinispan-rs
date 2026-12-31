//! ProtoStream's `types/src/test/java/org/infinispan/protostream/types/java/TypesMarshallingTest.java`: its
//! `WRAPPED_MESSAGE` and `BYTE_ARRAY` methods. `INPUT_STREAM` reads the same bytes and `JSON` is not ported.

mod protostream_support;

use std::fmt::Debug;

use infinispan::protostream::types::{self, containers};
use infinispan::protostream::wrapped::{Container, Elements, Instant, Value};
use infinispan::protostream::{Message, Result, TagReader, TagWriter, TypeRef};

/// Both of upstream's methods: the message body, and the message wrapped.
fn check<M: Message + PartialEq + Debug>(original: M) {
    assert_eq!(
        M::from_bytes(&original.to_bytes().unwrap()).unwrap(),
        original
    );
    let bytes = original.to_value().unwrap().to_bytes();
    let Value::Message { ty, body } = Value::from_bytes(&bytes).unwrap() else {
        panic!("not a message")
    };
    assert_eq!(ty, M::TYPE);
    assert_eq!(M::from_bytes(&body).unwrap(), original);
}

fn check_value(original: Value<'_>) {
    assert_eq!(Value::from_bytes(&original.to_bytes()).unwrap(), original);
}

#[test]
fn test_instant() {
    for instant in [
        Instant::of_epoch_second(0, 0),
        Instant::of_epoch_second(1_700_000_000, 1),
    ] {
        let instant = instant.unwrap();
        check_value(Value::Instant(instant));
        assert_eq!(
            Instant::from_bytes(&instant.to_bytes().unwrap()).unwrap(),
            instant
        );
    }
}

#[test]
fn test_date() {
    for millis in [0, 1_700_000_000_000] {
        check_value(Value::DateMillis(millis));
        let date = types::Date { millis };
        assert_eq!(
            types::Date::from_bytes(&date.to_bytes().unwrap()).unwrap(),
            date
        );
    }
}

#[test]
fn test_uuid() {
    check(types::Uuid {
        most_significant_bits: 0x0123_4567_89ab_4def,
        least_significant_bits: 0x8edc_ba98_7654_3210,
    });
}

#[test]
fn test_bit_set() {
    check(types::BitSet::from_le_bytes(&[5, 0, 0x80, 0xff, 1]));
}

#[test]
fn test_big_decimal() {
    let unscaled = types::BigInteger::from_be_bytes(&(-2_551_234_i32).to_be_bytes()).unwrap();
    check(types::BigDecimal { unscaled, scale: 4 });
}

#[test]
fn test_big_integer() {
    check(types::BigInteger::from_be_bytes(&1_234_567_890_i32.to_be_bytes()).unwrap());
}

#[test]
fn test_local_date() {
    check(types::LocalDate { epoch_day: 5_777 });
}

#[test]
fn test_local_date_time() {
    let time = types::LocalTime {
        nano_of_day: 59 * 60 * 1_000_000_000,
    };
    check(types::LocalDateTime {
        date: types::LocalDate { epoch_day: 5_777 },
        time,
    });
}

#[test]
fn test_local_time() {
    check(types::LocalTime {
        nano_of_day: 86_399 * 1_000_000_000 + 59,
    });
}

#[test]
fn test_month() {
    let number = types::Month::October.number();
    check_value(Value::Enum {
        ty: types::Month::TYPE,
        number,
    });
    assert_eq!(
        types::Month::from_number(number).unwrap(),
        types::Month::October
    );
}

#[test]
fn test_month_day() {
    check(types::MonthDay {
        month: 10,
        day_of_month: 26,
    });
}

#[test]
fn test_offset_time() {
    let time = types::LocalTime {
        nano_of_day: 86_399 * 1_000_000_000 + 10,
    };
    check(types::OffsetTime {
        time,
        offset: types::ZoneOffset::of("Z").unwrap(),
    });
}

#[test]
fn test_period() {
    check(types::Period {
        years: 10,
        months: 4,
        days: 3,
    });
}

#[test]
fn test_year() {
    check(types::Year(1985));
}

#[test]
fn test_zone_id() {
    check(types::ZoneId::of("Europe/Madrid").unwrap());
}

#[test]
fn test_offset() {
    check(types::ZoneOffset::of("+07:00").unwrap());
}

#[test]
fn test_zoned_time() {
    let instant = Instant::of_epoch_second(499_111_140, 0).unwrap();
    check(types::ZonedDateTime {
        instant,
        zone: types::ZoneId::of("+07:00").unwrap(),
    });
}

/// The test's `Book`.
#[derive(Debug, Default, PartialEq)]
struct Book {
    title: String,
    description: String,
    publication_year: i32,
}

impl Message for Book {
    const TYPE: TypeRef<'static> = TypeRef::Name(std::borrow::Cow::Borrowed("Book"));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_string(1, &self.title);
        w.write_string(2, &self.description);
        w.write_int32(3, self.publication_year);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut book = Book {
            publication_year: 2023,
            ..Book::default()
        };
        loop {
            match r.read_tag()? {
                0 => break,
                0x0a => book.title = r.read_string()?.into_owned(),
                0x12 => book.description = r.read_string()?.into_owned(),
                0x18 => book.publication_year = r.read_int32()?,
                tag => {
                    r.skip_field(tag)?;
                }
            }
        }
        Ok(book)
    }
}

/// The collections the upstream test is parameterised over, and its arrays.
const COLLECTIONS: [&str; 5] = [
    containers::ARRAY_LIST,
    containers::HASH_SET,
    containers::LINKED_HASH_SET,
    containers::LINKED_LIST,
    containers::TREE_SET,
];

fn container<'a>(name: &'a str, elements: Vec<Value<'a>>) -> Value<'a> {
    let ty = TypeRef::Name(name.into());
    Value::Container(Box::new(Container {
        ty,
        message: Default::default(),
        elements,
    }))
}

fn strings() -> Vec<Value<'static>> {
    ["a", "b", "c"]
        .into_iter()
        .map(|s| Value::String(s.into()))
        .collect()
}

fn books() -> Vec<Value<'static>> {
    (1..=3)
        .map(|n| Book {
            title: format!("Book{n}"),
            description: format!("Description{n}"),
            publication_year: 2019 + n,
        })
        .map(|book| book.to_value().unwrap())
        .collect()
}

#[test]
fn test_container_with_string() {
    for name in COLLECTIONS.into_iter().chain([containers::STRING_ARRAY]) {
        check_value(container(name, strings()));
    }
}

#[test]
fn test_container_with_books() {
    for name in COLLECTIONS.into_iter().chain([containers::OBJECT_ARRAY]) {
        check_value(container(name, books()));
    }
}

#[test]
fn test_primitive_collection_compatibility() {
    let list = container(
        containers::ARRAY_LIST,
        ["a1", "a2", "a3"].map(|s| Value::String(s.into())).to_vec(),
    );
    for (written, read) in [
        (Elements::Bare, Elements::Wrapped),
        (Elements::Wrapped, Elements::Bare),
    ] {
        assert_eq!(
            Value::from_bytes_with(&list.to_bytes_with(written), read).unwrap(),
            list
        );
    }
}
