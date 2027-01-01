//! `WrappedMessage` (`core/src/main/java/org/infinispan/protostream/WrappedMessage.java`): a value that carries its
//! own type, so that a reader needs no schema to know what follows. Schema: [`super::MESSAGE_WRAPPING_PROTO`].
//!
//! Messages and enums are named by type id or full name and their bytes left to the caller: a [`super::Message`]
//! codec decodes a message body, and the type itself says what an enum number means.

use std::borrow::Cow;

use super::{Error, MAX_DEPTH, Result, TagReader, TagWriter, WireType};

const DOUBLE: u32 = WireType::Fixed64.tag(1);
const FLOAT: u32 = WireType::Fixed32.tag(2);
const INT64: u32 = WireType::Varint.tag(3);
const UINT64: u32 = WireType::Varint.tag(4);
const INT32: u32 = WireType::Varint.tag(5);
const FIXED64: u32 = WireType::Fixed64.tag(6);
const FIXED32: u32 = WireType::Fixed32.tag(7);
const BOOL: u32 = WireType::Varint.tag(8);
const STRING: u32 = WireType::LengthDelimited.tag(9);
const BYTES: u32 = WireType::LengthDelimited.tag(10);
const UINT32: u32 = WireType::Varint.tag(11);
const SFIXED32: u32 = WireType::Fixed32.tag(12);
const SFIXED64: u32 = WireType::Fixed64.tag(13);
const SINT32: u32 = WireType::Varint.tag(14);
const SINT64: u32 = WireType::Varint.tag(15);
const TYPE_NAME: u32 = WireType::LengthDelimited.tag(16);
const MESSAGE: u32 = WireType::LengthDelimited.tag(17);
const ENUM: u32 = WireType::Varint.tag(18);
const TYPE_ID: u32 = WireType::Varint.tag(19);
const CHAR: u32 = WireType::Varint.tag(20);
const SHORT: u32 = WireType::Varint.tag(21);
const BYTE: u32 = WireType::Varint.tag(22);
const DATE_MILLIS: u32 = WireType::Varint.tag(23);
const INSTANT_SECONDS: u32 = WireType::Varint.tag(24);
const INSTANT_NANOS: u32 = WireType::Varint.tag(25);
const EMPTY: u32 = WireType::Varint.tag(26);
const CONTAINER_SIZE: u32 = WireType::Varint.tag(27);
const CONTAINER_TYPE_NAME: u32 = WireType::LengthDelimited.tag(28);
const CONTAINER_TYPE_ID: u32 = WireType::Varint.tag(29);
const CONTAINER_MESSAGE: u32 = WireType::LengthDelimited.tag(30);

/// The most null elements one decode adds for containers whose input ends early.
pub const MAX_MISSING_ELEMENTS: usize = 65_536;

/// How a wrapped message, enum or container names its type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum TypeRef<'a> {
    /// The `@ProtoTypeId`.
    Id(u32),
    /// The full protobuf name, for a type without an id.
    Name(Cow<'a, str>),
}

/// How a container's elements are framed (`Configuration.wrapCollectionElements`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Elements {
    /// Each element that is not a scalar in its own `wrappedMessage` field: what Infinispan's marshallers configure.
    #[default]
    Wrapped,
    /// Elements written straight into the stream, ProtoStream's own default. Only scalars can be read back, plus one
    /// message or enum in the last place.
    Bare,
}

/// `java.time.Instant` as `WrappedMessage` carries it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Instant {
    /// Seconds from 1970-01-01T00:00:00Z.
    pub seconds: i64,
    /// Below 1 000 000 000.
    pub nanos: u32,
}

impl Instant {
    const SECONDS: std::ops::RangeInclusive<i64> = -31_557_014_167_219_200..=31_556_889_864_403_199;

    /// `Instant.ofEpochSecond`: nanoseconds outside a second carry into the seconds.
    pub fn of_epoch_second(seconds: i64, nano_adjustment: i64) -> Result<Instant> {
        let seconds = seconds
            .checked_add(nano_adjustment.div_euclid(1_000_000_000))
            .filter(|s| Self::SECONDS.contains(s))
            .ok_or(Error::Invalid("instant out of range"))?;
        Ok(Instant {
            seconds,
            nanos: nano_adjustment.rem_euclid(1_000_000_000) as u32,
        })
    }
}

/// An array or collection: its type, the container's own fields and its elements in wire order.
#[derive(Debug, Clone, PartialEq)]
pub struct Container<'a> {
    /// The container type.
    pub ty: TypeRef<'a>,
    /// The container message, empty for the types of [`super::types::containers`].
    pub message: Cow<'a, [u8]>,
    /// The elements, in the order they are on the wire.
    pub elements: Vec<Value<'a>>,
}

/// A wrapped value, one variant for each wire form. Decoding borrows strings and bytes from the input.
///
/// ProtoStream itself writes only the forms a Java value has; the unsigned, fixed and zig-zag ones it reads back as
/// `Integer` or `Long`. Here each keeps its form, so that decoding and encoding again gives the same bytes.
#[derive(Debug, Clone, PartialEq)]
pub enum Value<'a> {
    /// No value.
    Null,
    /// A Java `Double`.
    Double(f64),
    /// A Java `Float`.
    Float(f32),
    /// A Java `Long`.
    Int64(i64),
    /// uint64.
    UInt64(u64),
    /// A Java `Integer`.
    Int32(i32),
    /// fixed64.
    Fixed64(u64),
    /// fixed32.
    Fixed32(u32),
    /// A Java `Boolean`.
    Bool(bool),
    /// A Java `String`.
    String(Cow<'a, str>),
    /// A Java `byte[]`.
    Bytes(Cow<'a, [u8]>),
    /// uint32.
    UInt32(u32),
    /// sfixed32.
    SFixed32(i32),
    /// sfixed64.
    SFixed64(i64),
    /// sint32.
    SInt32(i32),
    /// sint64.
    SInt64(i64),
    /// A Java `char`, one UTF-16 unit.
    Char(u16),
    /// A Java `Short`.
    Short(i16),
    /// A Java `Byte`.
    Byte(i8),
    /// A `java.util.Date`.
    DateMillis(i64),
    /// A `java.time.Instant`.
    Instant(Instant),
    /// An enum constant: its type and protobuf number.
    #[allow(missing_docs)]
    Enum { ty: TypeRef<'a>, number: i32 },
    /// A message: its type and encoded body.
    #[allow(missing_docs)]
    Message {
        ty: TypeRef<'a>,
        body: Cow<'a, [u8]>,
    },
    /// An array or collection.
    Container(Box<Container<'a>>),
}

impl<'a> Value<'a> {
    /// `ProtobufUtil.toWrappedByteArray`, elements wrapped. A null value is no bytes at all.
    pub fn to_bytes(&self) -> Vec<u8> {
        self.to_bytes_with(Elements::Wrapped)
    }

    /// [`Value::to_bytes`] with the element framing given.
    pub fn to_bytes_with(&self, elements: Elements) -> Vec<u8> {
        let mut w = TagWriter::new();
        self.write(&mut w, elements);
        w.into_bytes()
    }

    /// `ProtobufUtil.fromWrappedByteArray`, elements wrapped. As upstream, bytes after a scalar are ignored.
    pub fn from_bytes(bytes: &'a [u8]) -> Result<Value<'a>> {
        Self::from_bytes_with(bytes, Elements::Wrapped)
    }

    /// [`Value::from_bytes`] with the element framing given.
    pub fn from_bytes_with(bytes: &'a [u8], elements: Elements) -> Result<Value<'a>> {
        Decoder {
            elements,
            missing: MAX_MISSING_ELEMENTS,
            depth: 0,
        }
        .message(&mut TagReader::new(bytes), false)
    }

    /// Writes the value's fields.
    pub fn write(&self, w: &mut TagWriter, elements: Elements) {
        match self {
            Value::Null => {}
            Value::Double(v) => w.write_double(1, *v),
            Value::Float(v) => w.write_float(2, *v),
            Value::Int64(v) => w.write_int64(3, *v),
            Value::UInt64(v) => w.write_uint64(4, *v),
            Value::Int32(v) => w.write_int32(5, *v),
            Value::Fixed64(v) => w.write_fixed64(6, *v),
            Value::Fixed32(v) => w.write_fixed32(7, *v),
            Value::Bool(v) => w.write_bool(8, *v),
            Value::String(v) => w.write_string(9, v),
            Value::Bytes(v) => w.write_bytes(10, v),
            Value::UInt32(v) => w.write_uint32(11, *v),
            Value::SFixed32(v) => w.write_sfixed32(12, *v),
            Value::SFixed64(v) => w.write_sfixed64(13, *v),
            Value::SInt32(v) => w.write_sint32(14, *v),
            Value::SInt64(v) => w.write_sint64(15, *v),
            Value::Char(v) => w.write_int32(20, i32::from(*v)),
            Value::Short(v) => w.write_int32(21, i32::from(*v)),
            Value::Byte(v) => w.write_int32(22, i32::from(*v)),
            Value::DateMillis(v) => w.write_int64(23, *v),
            Value::Instant(v) => {
                w.write_int64(24, v.seconds);
                w.write_int32(25, v.nanos as i32);
            }
            Value::Enum { ty, number } => {
                write_type(w, ty, 16, 19);
                w.write_enum(18, *number);
            }
            Value::Message { ty, body } => {
                write_type(w, ty, 16, 19);
                w.write_bytes(17, body);
            }
            Value::Container(container) => {
                write_type(w, &container.ty, 28, 29);
                w.write_uint32(27, container.elements.len() as u32);
                w.write_bytes(30, &container.message);
                for element in &container.elements {
                    match elements {
                        Elements::Bare => element.write_or_empty(w, elements),
                        Elements::Wrapped if element.is_scalar() => {
                            element.write_or_empty(w, elements)
                        }
                        Elements::Wrapped => w.length_delimited(17, |w| element.write(w, elements)),
                    }
                }
            }
        }
    }

    /// An element of a container, where a null has a field of its own.
    fn write_or_empty(&self, w: &mut TagWriter, elements: Elements) {
        match self {
            Value::Null => w.write_bool(26, true),
            value => value.write(w, elements),
        }
    }

    /// Whether a wrapped element goes into the stream as it is.
    fn is_scalar(&self) -> bool {
        !matches!(
            self,
            Value::Instant(_) | Value::Enum { .. } | Value::Message { .. } | Value::Container(_)
        )
    }
}

fn write_type(w: &mut TagWriter, ty: &TypeRef<'_>, name: u32, id: u32) {
    match ty {
        TypeRef::Name(value) => w.write_string(name, value),
        TypeRef::Id(value) => w.write_uint32(id, *value),
    }
}

/// A scalar, or the first tag of something longer.
enum First<'a> {
    Value(Value<'a>),
    Tag(u32),
}

struct Decoder {
    elements: Elements,
    missing: usize,
    depth: u32,
}

impl Decoder {
    fn message<'a>(&mut self, r: &mut TagReader<'a>, nulls: bool) -> Result<Value<'a>> {
        match scalar(r, nulls)? {
            First::Value(value) => Ok(value),
            First::Tag(tag) => self.custom(tag, r),
        }
    }

    /// Everything that takes more than one field, read to the end of the input (`readCustomObject`).
    fn custom<'a>(&mut self, mut tag: u32, r: &mut TagReader<'a>) -> Result<Value<'a>> {
        let mut name = None;
        let mut id = None;
        let mut number = None;
        let mut body = None;
        // A container or an instant, which carry no type of their own here.
        let mut value = None;
        let mut fields = 0;
        let mut expected;
        loop {
            fields += 1;
            expected = 2;
            match tag {
                CONTAINER_SIZE | CONTAINER_TYPE_ID | CONTAINER_TYPE_NAME | CONTAINER_MESSAGE => {
                    expected = 1;
                    value = Some(self.container(tag, r)?);
                }
                TYPE_NAME => name = Some(r.read_string()?),
                TYPE_ID => id = Some(r.read_uint32()?),
                ENUM => number = Some(r.read_enum()?),
                MESSAGE => body = Some(r.read_bytes()?),
                INSTANT_SECONDS | INSTANT_NANOS => {
                    let (seconds, nanos) = match value {
                        None => (0, 0),
                        Some(Value::Instant(i)) => (i.seconds, i64::from(i.nanos)),
                        Some(_) => return Err(Error::Invalid("instant field after a container")),
                    };
                    value = Some(Value::Instant(if tag == INSTANT_SECONDS {
                        Instant::of_epoch_second(r.read_int64()?, nanos)?
                    } else {
                        Instant::of_epoch_second(seconds, i64::from(r.read_int32()?))?
                    }));
                }
                _ => return Err(Error::Invalid("unexpected tag in a wrapped message")),
            }
            tag = r.read_tag()?;
            if tag == 0 {
                break;
            }
        }

        const INVALID: Error = Error::Invalid("invalid WrappedMessage encoding");
        if let Some(value) = value {
            return if fields == expected {
                Ok(value)
            } else {
                Err(INVALID)
            };
        }
        if name.is_none() && id.is_none() && body.is_none() {
            // A lone enum value, without its type, reads as null.
            return Ok(Value::Null);
        }
        let ty = match (name, id) {
            (Some(name), None) => TypeRef::Name(name),
            (None, Some(id)) => TypeRef::Id(id),
            _ => return Err(INVALID),
        };
        match (body, number) {
            _ if fields != 2 => Err(INVALID),
            (Some(body), _) => Ok(Value::Message {
                ty,
                body: body.into(),
            }),
            (None, Some(number)) => Ok(Value::Enum { ty, number }),
            (None, None) => Err(INVALID),
        }
    }

    fn container<'a>(&mut self, mut tag: u32, r: &mut TagReader<'a>) -> Result<Value<'a>> {
        let mut size = -1;
        let mut name = None;
        let mut id = None;
        let mut message = None;
        let mut fields = 0;
        while tag != 0 {
            match tag {
                CONTAINER_SIZE => size = r.read_int32()?,
                CONTAINER_TYPE_NAME => name = Some(r.read_string()?),
                CONTAINER_TYPE_ID => id = Some(r.read_uint32()?),
                CONTAINER_MESSAGE => message = Some(r.read_bytes()?),
                _ => return Err(Error::Invalid("unexpected tag in a wrapped container")),
            }
            fields += 1;
            if fields == 3 {
                break;
            }
            tag = r.read_tag()?;
        }
        const INVALID: Error = Error::Invalid("invalid WrappedMessage encoding");
        let ty = match (name, id) {
            (Some(name), None) => TypeRef::Name(name),
            (None, Some(id)) => TypeRef::Id(id),
            _ => return Err(INVALID),
        };
        let (Some(message), Ok(size), 3) = (message, usize::try_from(size), fields) else {
            return Err(INVALID);
        };

        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(Error::Invalid("containers nested too deep"));
        }
        // An element takes at least two bytes, which bounds what a claimed size may reserve.
        let mut elements = Vec::with_capacity(size.min(r.remaining() / 2));
        for _ in 0..size {
            if r.is_at_end() {
                self.missing = self
                    .missing
                    .checked_sub(1)
                    .ok_or(Error::Invalid("container elements missing"))?;
            }
            elements.push(match self.elements {
                Elements::Bare => self.message(r, true)?,
                Elements::Wrapped => self.element(r)?,
            });
        }
        self.depth -= 1;
        Ok(Value::Container(Box::new(Container {
            ty,
            message: message.into(),
            elements,
        })))
    }

    fn element<'a>(&mut self, r: &mut TagReader<'a>) -> Result<Value<'a>> {
        match scalar(r, true)? {
            First::Value(value) => Ok(value),
            First::Tag(MESSAGE) => self.message(&mut TagReader::new(r.read_bytes()?), true),
            First::Tag(_) => Err(Error::Invalid("unexpected tag for a container element")),
        }
    }
}

/// `tryReadPrimitive`: the end of the input reads as null.
fn scalar<'a>(r: &mut TagReader<'a>, nulls: bool) -> Result<First<'a>> {
    let value = match r.read_tag()? {
        0 => Value::Null,
        EMPTY => {
            if !nulls {
                return Err(Error::Invalid("a null where none is accepted"));
            }
            r.read_bool()?;
            Value::Null
        }
        STRING => Value::String(r.read_string()?),
        CHAR => Value::Char(r.read_int32()? as u16),
        SHORT => Value::Short(r.read_int32()? as i16),
        BYTE => Value::Byte(r.read_int32()? as i8),
        DATE_MILLIS => Value::DateMillis(r.read_int64()?),
        BYTES => Value::Bytes(r.read_bytes()?.into()),
        BOOL => Value::Bool(r.read_bool()?),
        DOUBLE => Value::Double(r.read_double()?),
        FLOAT => Value::Float(r.read_float()?),
        FIXED32 => Value::Fixed32(r.read_fixed32()?),
        SFIXED32 => Value::SFixed32(r.read_sfixed32()?),
        FIXED64 => Value::Fixed64(r.read_fixed64()?),
        SFIXED64 => Value::SFixed64(r.read_sfixed64()?),
        INT64 => Value::Int64(r.read_int64()?),
        UINT64 => Value::UInt64(r.read_uint64()?),
        SINT64 => Value::SInt64(r.read_sint64()?),
        INT32 => Value::Int32(r.read_int32()?),
        UINT32 => Value::UInt32(r.read_uint32()?),
        SINT32 => Value::SInt32(r.read_sint32()?),
        tag => return Ok(First::Tag(tag)),
    };
    Ok(First::Value(value))
}
