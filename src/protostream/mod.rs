//! ProtoStream 5.0.14.Final's codec, the protobuf layer Infinispan 15 marshals user values with: the tag reader and
//! writer ([`tag`]), unknown fields ([`unknown`]), [`wrapped`] (`WrappedMessage`, the self-describing envelope) and
//! the common Java types ([`types`]). Its byte forms are checked against vectors recorded from the real jars
//! (`upstream-tools/protostream-vectors/`, `tests/vectors/protostream_*.tsv`).
//!
//! Upstream generates a marshaller per class from annotations and reads `.proto` descriptors at run time. Here a
//! message codec is written in Rust, as an implementation of [`Message`], so neither the `.proto` parser nor the
//! descriptors (and with them ProtoStream's JSON conversion) are ported.
//!
//! Where this differs from ProtoStream, always on input it never writes itself:
//!
//! - a container that claims more elements than the input holds is filled with nulls, as upstream does, but only up
//!   to [`wrapped::MAX_MISSING_ELEMENTS`] nulls per decoded value;
//! - nesting (containers, unknown groups) is limited to [`MAX_DEPTH`] levels, where upstream runs out of stack;
//! - a `ZoneId` region name is checked for its form only, not against a time zone database;
//! - writing a lone surrogate is impossible, since a Rust string holds none.
//!
//! ```
//! use infinispan::protostream::wrapped::Value;
//!
//! let bytes = Value::Int32(5).to_bytes();
//! assert_eq!(bytes, [0x28, 0x05]);
//! assert_eq!(Value::from_bytes(&bytes).unwrap(), Value::Int32(5));
//! ```

pub mod persistence;
pub mod tag;
pub mod types;
pub mod unknown;
pub mod wrapped;

pub use tag::{TagReader, TagWriter, WireType};
pub use unknown::UnknownFieldSet;
pub use wrapped::{TypeRef, Value};

/// `Configuration.DEFAULT_MAX_NESTED_DEPTH`.
pub const MAX_DEPTH: u32 = 100;

/// `message-wrapping.proto`, the schema of [`wrapped`], as upstream ships it.
pub const MESSAGE_WRAPPING_PROTO: &str = include_str!("proto/message-wrapping.proto");
/// `common-java-types.proto`, the schema of [`types`], as ProtoStream's `types` jar ships it.
pub const COMMON_JAVA_TYPES_PROTO: &str = include_str!("proto/common-java-types.proto");
/// `common-java-container-types.proto`, the container types of [`types::containers`].
pub const COMMON_JAVA_CONTAINER_TYPES_PROTO: &str =
    include_str!("proto/common-java-container-types.proto");

/// What upstream reports as an exception while reading or writing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The protobuf encoding is broken (`MalformedProtobufException`).
    Malformed(&'static str),
    /// The encoding is sound but says something that cannot be read as the expected type.
    Invalid(&'static str),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Malformed(what) => write!(f, "malformed protobuf: {what}"),
            Error::Invalid(what) => write!(f, "invalid ProtoStream data: {what}"),
        }
    }
}

impl std::error::Error for Error {}

/// The result of reading or writing ProtoStream data.
pub type Result<T> = std::result::Result<T, Error>;

/// A protobuf message with a hand-written codec, what a generated ProtoStream marshaller does.
///
/// A decoder loops over [`TagReader::read_tag`], matches whole tags (number and wire type), keeps the last value of a
/// repeated scalar, and hands every other tag to [`UnknownFieldSet::read_single_field`] (a message that keeps unknown
/// fields) or [`TagReader::skip_field`], stopping when either returns `false`. An encoder writes its fields in
/// number order, then the unknown ones.
pub trait Message: Sized {
    /// How `WrappedMessage` names the type: its `@ProtoTypeId` if it has one, else its full name.
    const TYPE: TypeRef<'static>;

    /// Writes the message's fields.
    fn encode(&self, w: &mut TagWriter) -> Result<()>;

    /// Reads the message's fields to the end of `r`.
    fn decode(r: &mut TagReader<'_>) -> Result<Self>;

    /// The message body (`ProtobufUtil.toByteArray`).
    fn to_bytes(&self) -> Result<Vec<u8>> {
        let mut w = TagWriter::new();
        self.encode(&mut w)?;
        Ok(w.into_bytes())
    }

    /// Reads a message body (`ProtobufUtil.fromByteArray`).
    fn from_bytes(bytes: &[u8]) -> Result<Self> {
        Self::decode(&mut TagReader::new(bytes))
    }

    /// The message as a [`Value`] to be wrapped.
    fn to_value(&self) -> Result<Value<'static>> {
        Ok(Value::Message {
            ty: Self::TYPE,
            body: self.to_bytes()?.into(),
        })
    }
}
