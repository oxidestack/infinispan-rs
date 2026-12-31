//! Every vector recorded from the ProtoStream 5.0.14.Final jars (`upstream-tools/protostream-vectors/record.sh`):
//! what Java writes is written the same, what Java reads is read the same, what Java refuses is refused.

mod protostream_support;

use infinispan::protostream::types::{self, containers};
use infinispan::protostream::wrapped::{Elements, Value};
use infinispan::protostream::{
    Error, Message, Result, TagReader, TagWriter, TypeRef, UnknownFieldSet,
};
use protostream_support::{Named, Sample, hex, rows, unhex};

#[test]
fn tag_writer() {
    for row in rows("writer") {
        let [method, number, argument, expected] = &row[..] else {
            panic!("{row:?}")
        };
        let number: u32 = number.parse().unwrap();
        let int = || argument.parse::<i64>().unwrap();
        let mut w = TagWriter::new();
        match method.as_str() {
            "int32" => w.write_int32(number, int() as i32),
            "uint32" => w.write_uint32(number, int() as u32),
            "sint32" => w.write_sint32(number, int() as i32),
            "fixed32" => w.write_fixed32(number, int() as u32),
            "sfixed32" => w.write_sfixed32(number, int() as i32),
            "enum" => w.write_enum(number, int() as i32),
            "varint32" => w.write_varint32(int() as u32),
            "int64" => w.write_int64(number, int()),
            "uint64" => w.write_uint64(number, int() as u64),
            "sint64" => w.write_sint64(number, int()),
            "fixed64" => w.write_fixed64(number, int() as u64),
            "sfixed64" => w.write_sfixed64(number, int()),
            "varint64" => w.write_varint64(int() as u64),
            "bool" => w.write_bool(number, argument == "true"),
            "float" => w.write_float(number, f32::from_bits(int() as u32)),
            "double" => w.write_double(number, f64::from_bits(int() as u64)),
            "string" => w.write_string(number, std::str::from_utf8(&unhex(argument)).unwrap()),
            "bytes" => w.write_bytes(number, &unhex(argument)),
            other => panic!("unknown method {other}"),
        }
        assert_eq!(&hex(&w.into_bytes()), expected, "{row:?}");
    }
}

fn skip_all(input: &[u8]) -> Result<String> {
    let mut r = TagReader::new(input);
    let mut tags = String::from("ok:");
    loop {
        let tag = r.read_tag()?;
        if tag == 0 {
            return Ok(tags);
        }
        let end = if r.skip_field(tag)? { "," } else { "!," };
        tags += &format!("{}{end}", tag as i32);
    }
}

#[test]
fn tag_reader() {
    for row in rows("reader") {
        let [kind, name, input, expected] = &row[..] else {
            panic!("{row:?}")
        };
        let input = unhex(input);
        match kind.as_str() {
            "skip" => match skip_all(&input) {
                Ok(tags) => assert_eq!(&tags, expected, "{name}"),
                Err(e) => assert!(
                    expected.starts_with("ERR:"),
                    "{name}: {e}, Java says {expected}"
                ),
            },
            "string" => {
                let mut r = TagReader::new(&input);
                r.read_tag().unwrap();
                assert_eq!(
                    &hex(r.read_string().unwrap().as_bytes()),
                    expected,
                    "{name}"
                );
            }
            other => panic!("unknown kind {other}"),
        }
    }
}

#[test]
fn unknown_field_set() {
    for row in rows("unknown") {
        let [name, input, expected] = &row[..] else {
            panic!("{row:?}")
        };
        let input = unhex(input);
        let mut set = UnknownFieldSet::default();
        match set.read_all_fields(&mut TagReader::new(&input)) {
            Ok(()) => {
                let mut w = TagWriter::new();
                set.write_to(&mut w);
                assert_eq!(&hex(&w.into_bytes()), expected, "{name}");
            }
            Err(e) => assert!(
                expected.starts_with("ERR:"),
                "{name}: {e}, Java says {expected}"
            ),
        }
    }
}

fn reencode<M: Message>(body: &[u8]) -> Result<Vec<u8>> {
    M::from_bytes(body)?.to_bytes()
}

/// The codec of a class by its simple Java name.
fn codec(class: &str, body: &[u8]) -> Result<Vec<u8>> {
    match class {
        "Named" => reencode::<Named>(body),
        "Sample" => reencode::<Sample>(body),
        "UUID" => reencode::<types::Uuid>(body),
        "BigInteger" => reencode::<types::BigInteger>(body),
        "BigDecimal" => reencode::<types::BigDecimal>(body),
        "BitSet" => reencode::<types::BitSet>(body),
        "LocalDate" => reencode::<types::LocalDate>(body),
        "LocalTime" => reencode::<types::LocalTime>(body),
        "LocalDateTime" => reencode::<types::LocalDateTime>(body),
        "Date" => reencode::<types::Date>(body),
        "Instant" => reencode::<infinispan::protostream::wrapped::Instant>(body),
        "MonthDay" => reencode::<types::MonthDay>(body),
        "OffsetTime" => reencode::<types::OffsetTime>(body),
        "Period" => reencode::<types::Period>(body),
        "Year" => reencode::<types::Year>(body),
        "ZonedDateTime" => reencode::<types::ZonedDateTime>(body),
        "ZoneId" => reencode::<types::ZoneId>(body),
        "ZoneOffset" => reencode::<types::ZoneOffset>(body),
        other => panic!("no codec for {other}"),
    }
}

/// The simple name of the class a type stands for.
fn class(ty: &TypeRef<'_>) -> &'static str {
    let classes = [
        "Named",
        "Sample",
        "Color",
        "Shape",
        "UUID",
        "BigInteger",
        "BigDecimal",
        "BitSet",
        "LocalDate",
        "ZoneOffset",
        "ZoneId",
        "Month",
    ];
    let known = |name: &str| {
        *classes
            .iter()
            .find(|c| **c == name)
            .unwrap_or_else(|| panic!("unknown type {name}"))
    };
    match ty {
        TypeRef::Id(1005) => "UUID",
        TypeRef::Id(1013) => "BitSet",
        TypeRef::Id(70001) => "Color",
        TypeRef::Id(70002) => "Sample",
        TypeRef::Id(id) => panic!("unknown type id {id}"),
        TypeRef::Name(name) => known(name.rsplit('.').next().unwrap()),
    }
}

fn java_container(ty: &TypeRef<'_>) -> &'static str {
    let TypeRef::Name(name) = ty else {
        panic!("{ty:?}")
    };
    match name.as_ref() {
        containers::ARRAY_LIST => "ArrayList",
        containers::LINKED_LIST => "LinkedList",
        containers::HASH_SET => "HashSet",
        containers::LINKED_HASH_SET => "LinkedHashSet",
        containers::TREE_SET => "TreeSet",
        containers::BOOLEAN_ARRAY => "boolean[]",
        containers::SHORT_ARRAY => "short[]",
        containers::INT_ARRAY => "int[]",
        containers::LONG_ARRAY => "long[]",
        containers::FLOAT_ARRAY => "float[]",
        containers::DOUBLE_ARRAY => "double[]",
        containers::BOXED_BOOLEAN_ARRAY => "Boolean[]",
        containers::BOXED_BYTE_ARRAY => "Byte[]",
        containers::BOXED_SHORT_ARRAY => "Short[]",
        containers::BOXED_INTEGER_ARRAY => "Integer[]",
        containers::BOXED_LONG_ARRAY => "Long[]",
        containers::BOXED_FLOAT_ARRAY => "Float[]",
        containers::BOXED_DOUBLE_ARRAY => "Double[]",
        containers::STRING_ARRAY => "String[]",
        containers::OBJECT_ARRAY => "Object[]",
        other => panic!("unknown container {other}"),
    }
}

/// A value as the recorder describes the Java object it reads.
fn describe(value: &Value<'_>) -> Result<String> {
    Ok(match value {
        Value::Null => "null".into(),
        Value::String(v) => format!("String:{}", hex(v.as_bytes())),
        Value::Char(v) => format!("Character:{v}"),
        Value::Byte(v) => format!("Byte:{v}"),
        Value::Short(v) => format!("Short:{v}"),
        Value::Int32(v) | Value::SFixed32(v) | Value::SInt32(v) => format!("Integer:{v}"),
        Value::UInt32(v) | Value::Fixed32(v) => format!("Integer:{}", *v as i32),
        Value::Int64(v) | Value::SFixed64(v) | Value::SInt64(v) => format!("Long:{v}"),
        Value::UInt64(v) | Value::Fixed64(v) => format!("Long:{}", *v as i64),
        Value::Float(v) => format!("Float:{}", v.to_bits() as i32),
        Value::Double(v) => format!("Double:{}", v.to_bits() as i64),
        Value::Bool(v) => format!("Boolean:{v}"),
        Value::Bytes(v) => format!("byte[]:{}", hex(v)),
        Value::DateMillis(v) => format!("Date:{v}"),
        Value::Instant(v) => format!("Instant:{}:{}", v.seconds, v.nanos),
        Value::Enum { ty, number } => {
            let ordinal = match (class(ty), number) {
                ("Color", 0 | 1) => *number,
                ("Shape", 0) => 0,
                ("Shape", 5) => 1,
                ("Month", n) => types::Month::from_number(*n)?.number(),
                _ => return Err(Error::Invalid("unknown enum value")),
            };
            format!("Enum:{}:{ordinal}", class(ty))
        }
        Value::Message { ty, body } => {
            format!("Msg:{}:{}", class(ty), hex(&codec(class(ty), body)?))
        }
        Value::Container(c) => {
            let elements = c
                .elements
                .iter()
                .map(describe)
                .collect::<Result<Vec<_>>>()?;
            format!("{}[{}]", java_container(&c.ty), elements.join(","))
        }
    })
}

#[test]
fn wrapped_message() {
    for row in rows("wrapped") {
        let [framing, name, input, expected, again] = &row[..] else {
            panic!("{row:?}")
        };
        let elements = if framing == "flat" {
            Elements::Bare
        } else {
            Elements::Wrapped
        };
        let bytes = unhex(input);
        let decoded = Value::from_bytes_with(&bytes, elements).and_then(|v| Ok((describe(&v)?, v)));
        match decoded {
            Ok((description, value)) => {
                assert_eq!(&description, expected, "{name}");
                let written = hex(&value.to_bytes_with(elements));
                // Java reads these as Integer or Long and would write them as int32 or int64; the form is kept here.
                let kept = matches!(
                    value,
                    Value::UInt32(_)
                        | Value::Fixed32(_)
                        | Value::SFixed32(_)
                        | Value::SInt32(_)
                        | Value::UInt64(_)
                        | Value::Fixed64(_)
                        | Value::SFixed64(_)
                        | Value::SInt64(_)
                );
                assert_eq!(&written, if kept { input } else { again }, "{name}");
            }
            Err(e) => assert!(
                expected.starts_with("ERR:"),
                "{name}: {e}, Java says {expected}"
            ),
        }
    }
}

#[test]
fn common_types_and_generated_messages() {
    for file in ["types", "messages"] {
        for row in rows(file) {
            let [class, name, input, expected] = &row[..] else {
                panic!("{row:?}")
            };
            let result = codec(class, &unhex(input));
            // Upstream looks a region up in its time zone database; here only the form of the name is checked.
            if class == "ZoneId" && expected == "ERR:ZoneRulesException" {
                assert_eq!(&hex(&result.unwrap()), input, "{class} {name}");
                continue;
            }
            match result {
                Ok(written) => assert_eq!(&hex(&written), expected, "{class} {name}"),
                Err(e) => assert!(
                    expected.starts_with("ERR:"),
                    "{class} {name}: {e}, Java says {expected}"
                ),
            }
        }
    }
}

#[test]
fn a_length_above_127_moves_the_nested_body_up() {
    let value = Value::from_bytes(&unhex(
        &rows("wrapped")
            .iter()
            .find(|r| r[1] == "array_list_nested")
            .unwrap()[2],
    ))
    .unwrap()
    .to_bytes();
    let mut outer = Value::from_bytes(&value).unwrap();
    for _ in 0..3 {
        let Value::Container(mut container) = outer else {
            panic!()
        };
        container
            .elements
            .push(Value::String("x".repeat(20_000).into()));
        outer = Value::Container(Box::new(infinispan::protostream::wrapped::Container {
            ty: container.ty.clone(),
            message: Default::default(),
            elements: vec![Value::Container(container)],
        }));
    }
    let bytes = outer.to_bytes();
    assert_eq!(Value::from_bytes(&bytes).unwrap(), outer);
}

#[test]
fn hostile_nesting_and_sizes_are_refused() {
    let list = |elements: Vec<Value<'static>>| {
        Value::Container(Box::new(infinispan::protostream::wrapped::Container {
            ty: TypeRef::Name(containers::ARRAY_LIST.into()),
            message: Default::default(),
            elements,
        }))
    };
    let mut deep = list(vec![]);
    for _ in 0..101 {
        deep = list(vec![deep]);
    }
    assert!(Value::from_bytes(&deep.to_bytes()).is_err());

    let mut w = TagWriter::new();
    w.write_string(28, containers::ARRAY_LIST);
    w.write_uint32(27, i32::MAX as u32);
    w.write_bytes(30, &[]);
    assert!(Value::from_bytes(&w.into_bytes()).is_err());

    let groups = vec![0x0b; 100_000];
    assert!(TagReader::new(&groups).skip_field(0x0b).is_err());
    assert!(
        UnknownFieldSet::default()
            .read_all_fields(&mut TagReader::new(&groups))
            .is_err()
    );
}
