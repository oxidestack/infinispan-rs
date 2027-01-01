//! The types of `persistence.core.proto` (`marshall/persistence/impl/PersistenceContextInitializer.java`, core
//! 15.0.19.Final) that cross the wire with an entry. Each is checked against the bytes the persistence
//! `SerializationContext` of the real jar writes (`tests/vectors/user_schema.hex`).
//!
//! The rest of that schema (addresses, `MarshalledValueImpl`, event log and security types, and the cross-site
//! `IracMetadata` family) serves stores, the event log and cross-site replication and is not ported.

use super::tag::{TagReader, TagWriter, WireType};
use super::wrapped::{TypeRef, Value};
use super::{Error, Message, Result};
use crate::commands::metadata::{Expiry, NumericVersion};

/// `ByteString.MAX_LENGTH`.
const MAX_BYTE_STRING: usize = 255;

const fn varint(number: u32) -> u32 {
    WireType::Varint.tag(number)
}

const fn delimited(number: u32) -> u32 {
    WireType::LengthDelimited.tag(number)
}

/// Runs `field` on every tag of the message; `false` from it means the tag is not one of the type's fields.
fn fields<'a>(r: &mut TagReader<'a>, mut field: impl FnMut(u32, &mut TagReader<'a>) -> Result<bool>) -> Result<()> {
    loop {
        let tag = r.read_tag()?;
        if tag == 0 || (!field(tag, r)? && !r.skip_field(tag)?) {
            return Ok(());
        }
    }
}

/// A type of one `bytes` field, number 1, written even when empty.
macro_rules! bytes_message {
    ($(#[$doc:meta])* $name:ident, $id:literal, $max:expr) => {
        $(#[$doc])*
        #[derive(Debug, Clone, Default, PartialEq, Eq)]
        pub struct $name(pub Vec<u8>);

        impl Message for $name {
            const TYPE: TypeRef<'static> = TypeRef::Id($id);

            fn encode(&self, w: &mut TagWriter) -> Result<()> {
                w.write_bytes(1, &self.0);
                Ok(())
            }

            fn decode(r: &mut TagReader<'_>) -> Result<Self> {
                let mut bytes = None;
                fields(r, |tag, r| {
                    let known = tag == delimited(1);
                    if known {
                        bytes = Some(r.read_bytes()?);
                    }
                    Ok(known)
                })?;
                let bytes = bytes.ok_or(Error::Invalid("a required field is missing"))?;
                if bytes.len() > $max {
                    return Err(Error::Invalid("ByteString must be less than 256 bytes"));
                }
                Ok($name(bytes.to_vec()))
            }
        }
    };
}

bytes_message!(
    /// `commons.marshall.WrappedByteArray`.
    WrappedByteArray, 1, usize::MAX
);
bytes_message!(
    /// `marshall.protostream.impl.MarshallableUserObject`: the bytes the user marshaller wrote.
    MarshallableUserObject, 2, usize::MAX
);
bytes_message!(
    /// `util.ByteString`, at most 255 bytes.
    ByteString, 3, MAX_BYTE_STRING
);

impl Message for NumericVersion {
    const TYPE: TypeRef<'static> = TypeRef::Id(8);

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int64(1, self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut version = -1;
        fields(r, |tag, r| {
            let known = tag == varint(1);
            if known {
                version = r.read_int64()?;
            }
            Ok(known)
        })?;
        Ok(NumericVersion(version))
    }
}

/// `container.versioning.SimpleClusteredVersion`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimpleClusteredVersion {
    /// The cache topology the version was first created in.
    pub topology_id: i32,
    /// The version within that topology.
    pub version: i64,
}

impl Message for SimpleClusteredVersion {
    const TYPE: TypeRef<'static> = TypeRef::Id(9);

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int32(1, self.topology_id);
        w.write_int64(2, self.version);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let (mut topology_id, mut version) = (-1, -1);
        fields(r, |tag, r| {
            if tag == varint(1) {
                topology_id = r.read_int32()?;
            } else if tag == varint(2) {
                version = r.read_int64()?;
            } else {
                return Ok(false);
            }
            Ok(true)
        })?;
        Ok(SimpleClusteredVersion { topology_id, version })
    }
}

/// An `IncrementableEntryVersion`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryVersion {
    /// `NumericVersion`.
    Numeric(NumericVersion),
    /// `SimpleClusteredVersion`.
    Clustered(SimpleClusteredVersion),
}

impl EntryVersion {
    /// Writes the version as the field of its class.
    fn write(version: Option<Self>, w: &mut TagWriter, numeric: u32, clustered: u32) -> Result<()> {
        match version {
            None => Ok(()),
            Some(EntryVersion::Numeric(v)) => w.write_message(numeric, |w| v.encode(w)),
            Some(EntryVersion::Clustered(v)) => w.write_message(clustered, |w| v.encode(w)),
        }
    }
}

/// The two version fields of a message being read; the numeric one wins, as in the Java factories.
#[derive(Default)]
struct Versions(Option<NumericVersion>, Option<SimpleClusteredVersion>);

impl Versions {
    fn read(&mut self, tag: u32, r: &mut TagReader<'_>, numeric: u32, clustered: u32) -> Result<bool> {
        if tag == delimited(numeric) {
            self.0 = Some(r.read_message(NumericVersion::decode)?);
        } else if tag == delimited(clustered) {
            self.1 = Some(r.read_message(SimpleClusteredVersion::decode)?);
        } else {
            return Ok(false);
        }
        Ok(true)
    }

    fn get(self) -> Option<EntryVersion> {
        self.0.map(EntryVersion::Numeric).or(self.1.map(EntryVersion::Clustered))
    }
}

/// `metadata.EmbeddedMetadata` and its three subclasses: four types, told apart by [`Expiry`], with either kind of
/// version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PersistedMetadata {
    /// Which of the four classes, and its durations in milliseconds.
    pub expiry: Expiry,
    /// The entry's version.
    pub version: Option<EntryVersion>,
}

impl PersistedMetadata {
    const ID_PLAIN: u32 = 4;
    const ID_EXPIRABLE: u32 = 5;
    const ID_LIFESPAN: u32 = 6;
    const ID_MAX_IDLE: u32 = 7;

    /// The metadata as `WrappedMessage` carries it, under the type id of its class.
    pub fn to_value(&self) -> Result<Value<'static>> {
        let mut w = TagWriter::new();
        EntryVersion::write(self.version, &mut w, 1, 2)?;
        let id = match self.expiry {
            Expiry::Immortal => Self::ID_PLAIN,
            Expiry::Expirable { lifespan, max_idle } => {
                w.write_int64(3, lifespan);
                w.write_int64(4, max_idle);
                Self::ID_EXPIRABLE
            }
            Expiry::Lifespan(lifespan) => {
                w.write_int64(3, lifespan);
                Self::ID_LIFESPAN
            }
            Expiry::MaxIdle(max_idle) => {
                w.write_int64(3, max_idle);
                Self::ID_MAX_IDLE
            }
        };
        Ok(Value::Message { ty: TypeRef::Id(id), body: w.into_bytes().into() })
    }

    /// Reads a wrapped metadata of any of the four classes.
    pub fn from_value(value: &Value<'_>) -> Result<Self> {
        let Value::Message { ty: TypeRef::Id(id @ Self::ID_PLAIN..=Self::ID_MAX_IDLE), body } = value else {
            return Err(Error::Invalid("not an EmbeddedMetadata"));
        };
        let mut versions = Versions::default();
        let (mut third, mut fourth) = (-1, -1);
        fields(&mut TagReader::new(body), |tag, r| {
            if tag == varint(3) {
                third = r.read_int64()?;
            } else if tag == varint(4) {
                fourth = r.read_int64()?;
            } else {
                return versions.read(tag, r, 1, 2);
            }
            Ok(true)
        })?;
        let expiry = match *id {
            Self::ID_PLAIN => Expiry::Immortal,
            Self::ID_EXPIRABLE => Expiry::Expirable { lifespan: third, max_idle: fourth },
            Self::ID_LIFESPAN => Expiry::Lifespan(third),
            _ => Expiry::MaxIdle(third),
        };
        Ok(PersistedMetadata { expiry, version: versions.get() })
    }
}

/// `metadata.impl.PrivateMetadata` without its cross-site `IracMetadata`, which this port refuses.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PrivateMetadata {
    /// The entry's version.
    pub version: Option<EntryVersion>,
}

impl Message for PrivateMetadata {
    const TYPE: TypeRef<'static> = TypeRef::Id(13);

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        EntryVersion::write(self.version, w, 2, 3)
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut versions = Versions::default();
        let mut irac = false;
        fields(r, |tag, r| {
            irac |= tag == delimited(1);
            versions.read(tag, r, 2, 3)
        })?;
        if irac {
            return Err(Error::Invalid("IracMetadata (cross-site replication) is not ported"));
        }
        Ok(PrivateMetadata { version: versions.get() })
    }
}
