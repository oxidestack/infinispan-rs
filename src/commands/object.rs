//! `ObjectOutput.writeObject`/`ObjectInput.readObject` for the values a cache command carries: keys and
//! values are `null`, a `GlobalMarshaller` primitive (`String`, `Boolean`, `Long`, ...), or a *user
//! object*, which MockServer marshals with `JavaSerializationMarshaller` and which the
//! `GlobalMarshaller` wraps in its `ID_UNKNOWN` envelope (`marshall/wrapped_message.rs`).

use std::sync::Arc;

use crate::protostream::persistence::PrivateMetadata;
use crate::marshall::marshall_util::{marshall_size, unmarshall_size};
use crate::protostream::{self, Message};
use crate::commands::metadata::Metadata;
use crate::marshall::error::{Error, Result};
use crate::marshall::global::{self, Value};
use crate::marshall::primitives::PrimitiveValue;
use crate::marshall::wrapped_message::{unwrap_unknown, wrap_unknown};
use crate::topology::wire::{ID_NULL, ObjectInput, ObjectOutput};

const ID_UNKNOWN: u8 = 0x05;

/// A user object as the user marshaller wrote it: a Java serialization stream under
/// `JavaSerializationMarshaller`, a `WrappedMessage` under a ProtoStream one
/// ([`UserValue::of`], [`Schema`](crate::marshall::schema::Schema)).
///
/// An in-memory value keeps its allocation: [`UserValue::same_instance`] is Java's `==` for a value
/// the local node handed out, while a value that crossed the wire is a fresh instance, exactly like a
/// deserialised object (this is what makes `VersionedWrapper.equals` over a value type without
/// `equals` behave as it does in a cluster, see `cache::equality`).
#[derive(Debug, Clone)]
pub struct UserValue(Arc<Vec<u8>>);

impl UserValue {
    /// Wraps the user marshaller's bytes of an object.
    pub fn new(marshalled: Vec<u8>) -> Self {
        Self(Arc::new(marshalled))
    }
    /// The user marshaller's bytes.
    pub fn bytes(&self) -> &[u8] {
        &self.0
    }
    /// Java reference equality.
    pub fn same_instance(&self, other: &UserValue) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Content equality, for tests; Java `equals` semantics live in `cache::equality`.
impl PartialEq for UserValue {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

/// A key or value in the cache: null, a primitive the marshaller writes itself, or a user object.
#[derive(Debug, Clone, PartialEq)]
pub enum CacheObject {
    /// Java's `null`.
    Null,
    /// A string, number, boolean or array of them.
    Primitive(PrimitiveValue),
    /// Any other object, as the user marshaller wrote it.
    User(UserValue),
}

impl CacheObject {
    /// A string value.
    pub fn string(s: &str) -> Self {
        CacheObject::Primitive(PrimitiveValue::Str(s.to_string()))
    }
    /// Whether this is `null`.
    pub fn is_null(&self) -> bool {
        matches!(self, CacheObject::Null)
    }
    /// The string, if this is one.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            CacheObject::Primitive(PrimitiveValue::Str(s)) => Some(s),
            _ => None,
        }
    }
}

impl ObjectOutput {
    /// `writeObject(Object)` for a cache key or value.
    pub fn write_cache_object(&mut self, o: &CacheObject) {
        match o {
            CacheObject::Null => self.write_null(),
            CacheObject::Primitive(p) => global::write_nullable(&mut self.w, &Value::Primitive(p.clone())),
            CacheObject::User(u) => self.write_user_value(u),
        }
    }

    /// `GlobalMarshaller.writeUnknown` of an object the user marshaller wrote.
    pub fn write_user_value(&mut self, u: &UserValue) {
        self.w.write_raw(&wrap_unknown(u.bytes()));
    }

    /// `writeObject(PrivateMetadata)`: `null`, or the message of `persistence.core.proto` as the `GlobalMarshaller`
    /// writes it, in a `WrappedMessage` of its own (no `MarshallableUserObject` around it).
    pub fn write_private_metadata(&mut self, m: Option<&PrivateMetadata>) {
        match m {
            None => self.write_null(),
            Some(m) => {
                let wrapped = m.to_value().expect("a version always encodes").to_bytes();
                self.w.write_unsigned_byte(ID_UNKNOWN);
                self.w.write_int(wrapped.len() as i32);
                self.w.write_raw(&wrapped);
            }
        }
    }

    /// `UnsignedNumeric.writeUnsignedInt`: 7-bit groups, least significant first.
    pub fn write_unsigned_int(&mut self, mut v: u32) {
        while v & !0x7f != 0 {
            self.w.write_unsigned_byte((v & 0x7f) as u8 | 0x80);
            v >>= 7;
        }
        self.w.write_unsigned_byte(v as u8);
    }
}

impl ObjectInput<'_> {
    /// `readObject()` for a `PrivateMetadata`, which may be `null`.
    pub fn read_private_metadata(&mut self) -> Result<Option<PrivateMetadata>> {
        match self.r.read_unsigned_byte()? {
            ID_NULL => Ok(None),
            ID_UNKNOWN => {
                let len = self.r.read_int()?;
                let len = usize::try_from(len).map_err(|_| Error::Malformed("negative PrivateMetadata length".into()))?;
                let invalid = |e: protostream::Error| Error::Malformed(e.to_string());
                match protostream::wrapped::Value::from_bytes(self.r.read_raw(len)?).map_err(invalid)? {
                    protostream::wrapped::Value::Message { ty, body } if ty == PrivateMetadata::TYPE => {
                        PrivateMetadata::from_bytes(&body).map(Some).map_err(invalid)
                    }
                    other => Err(Error::Malformed(format!("not a PrivateMetadata: {other:?}"))),
                }
            }
            tag => Err(Error::UnknownTag { what: "PrivateMetadata type byte", value: tag.into() }),
        }
    }

    /// `readObject()` for a cache key or value.
    pub fn read_cache_object(&mut self) -> Result<CacheObject> {
        let mut peek = self.r;
        let tag = peek.read_unsigned_byte()?;
        match tag {
            ID_NULL => {
                self.r.read_unsigned_byte()?;
                Ok(CacheObject::Null)
            }
            ID_UNKNOWN => {
                let len = peek.read_int()?;
                if len < 0 {
                    return Err(Error::Malformed("negative user object length".into()));
                }
                let whole = self.r.read_raw(1 + 4 + len as usize)?;
                Ok(CacheObject::User(UserValue::new(unwrap_unknown(whole)?)))
            }
            _ => match global::read_nullable(&mut self.r)? {
                Value::Primitive(p) => Ok(CacheObject::Primitive(p)),
                other => Err(Error::Malformed(format!("unsupported cache object {other:?}"))),
            },
        }
    }

    /// `UnsignedNumeric.readUnsignedInt`.
    pub fn read_unsigned_int(&mut self) -> Result<u32> {
        let mut result = 0u32;
        let mut shift = 0;
        loop {
            let b = self.r.read_unsigned_byte()?;
            result |= ((b & 0x7f) as u32) << shift;
            if b & 0x80 == 0 {
                return Ok(result);
            }
            shift += 7;
            if shift > 28 {
                return Err(Error::Malformed("unsigned int too long".into()));
            }
        }
    }
}

/// The externalizer ids of the `Metadata*CacheValue` classes, in the order of the plain ones.
pub const ID_METADATA_IMMORTAL_VALUE: u8 = 42;
/// The externalizer id of `MetadataMortalCacheValue`.
pub const ID_METADATA_MORTAL_VALUE: u8 = 43;
/// The externalizer id of `MetadataTransientCacheValue`.
pub const ID_METADATA_TRANSIENT_VALUE: u8 = 44;
/// The externalizer id of `MetadataTransientMortalCacheValue`.
pub const ID_METADATA_TRANSIENT_MORTAL_VALUE: u8 = 45;

/// The externalizer id of `ImmortalCacheValue`.
pub const ID_IMMORTAL_VALUE: u8 = 11;
/// The externalizer id of `MortalCacheValue`.
pub const ID_MORTAL_VALUE: u8 = 12;

/// The externalizer id of `TransientCacheValue`.
pub const ID_TRANSIENT_VALUE: u8 = 13;
/// The externalizer id of `TransientMortalCacheValue`.
pub const ID_TRANSIENT_MORTAL_VALUE: u8 = 14;

/// `ImmortalCacheValue`, `MortalCacheValue`, `TransientCacheValue` and `TransientMortalCacheValue`
/// (`container/entries/*CacheValue.java`, externalizers ids 11 to 14), and the `Metadata*CacheValue` classes
/// (`container/entries/metadata/`, ids 42 to 45) of an entry that stores its metadata: what a `ClusteredGetCommand`
/// returns.
#[derive(Debug, Clone, PartialEq)]
pub struct InternalCacheValue {
    /// The value.
    pub value: CacheObject,
    /// `(created, lifespan)` of a mortal value, milliseconds.
    pub mortal: Option<(i64, i64)>,
    /// `(last_used, max_idle)` of a transient value, milliseconds.
    pub transient: Option<(i64, i64)>,
    /// The metadata of a `Metadata*CacheValue`. The durations of `mortal` and `transient` are then its own: they
    /// are not written beside it.
    pub metadata: Option<Metadata>,
    /// The entry's version, when it has one.
    pub internal_metadata: Option<PrivateMetadata>,
}

impl ObjectOutput {
    /// `UnsignedNumeric.writeUnsignedLong`.
    pub fn write_unsigned_long(&mut self, mut v: u64) {
        while v & !0x7f != 0 {
            self.w.write_unsigned_byte((v & 0x7f) as u8 | 0x80);
            v >>= 7;
        }
        self.w.write_unsigned_byte(v as u8);
    }

    /// Writes `v` with the externalizer of its value class (immortal, mortal, transient or both, with or without
    /// metadata).
    pub fn write_internal_cache_value(&mut self, v: &InternalCacheValue) {
        let plain = match (v.mortal, v.transient) {
            (None, None) => ID_IMMORTAL_VALUE,
            (Some(_), None) => ID_MORTAL_VALUE,
            (None, Some(_)) => ID_TRANSIENT_VALUE,
            (Some(_), Some(_)) => ID_TRANSIENT_MORTAL_VALUE,
        };
        self.write_internal_header(match v.metadata {
            None => plain,
            Some(_) => plain - ID_IMMORTAL_VALUE + ID_METADATA_IMMORTAL_VALUE,
        });
        self.write_cache_object(&v.value);
        self.write_private_metadata(v.internal_metadata.as_ref());
        if let Some(m) = &v.metadata {
            self.write_metadata(Some(m));
        }
        for (time, duration) in [v.mortal, v.transient].into_iter().flatten() {
            self.write_unsigned_long(time as u64);
            if v.metadata.is_none() {
                self.w.write_long(duration);
            }
        }
    }
}

impl ObjectInput<'_> {
    /// `UnsignedNumeric.readUnsignedLong`.
    pub fn read_unsigned_long(&mut self) -> Result<u64> {
        let mut result = 0u64;
        let mut shift = 0;
        loop {
            let b = self.r.read_unsigned_byte()?;
            result |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                return Ok(result);
            }
            shift += 7;
            if shift > 63 {
                return Err(Error::Malformed("unsigned long too long".into()));
            }
        }
    }

    /// Reads an `InternalCacheValue` of any of the eight value classes.
    pub fn read_internal_cache_value(&mut self) -> Result<InternalCacheValue> {
        if self.r.read_unsigned_byte()? != crate::topology::wire::ID_INTERNAL {
            return Err(Error::Malformed("InternalCacheValue is not an internal object".into()));
        }
        let id = self.r.read_unsigned_byte()?;
        let (plain, stores_metadata) = match id {
            ID_IMMORTAL_VALUE..=ID_TRANSIENT_MORTAL_VALUE => (id, false),
            ID_METADATA_IMMORTAL_VALUE..=ID_METADATA_TRANSIENT_MORTAL_VALUE => (id - ID_METADATA_IMMORTAL_VALUE + ID_IMMORTAL_VALUE, true),
            other => return Err(Error::UnknownTag { what: "InternalCacheValue externalizer id", value: other as i64 }),
        };
        let value = self.read_cache_object()?;
        let internal_metadata = self.read_private_metadata()?;
        let metadata = if stores_metadata {
            Some(self.read_metadata()?.ok_or_else(|| Error::Malformed("null metadata".into()))?)
        } else {
            None
        };
        let mortal = match plain {
            ID_MORTAL_VALUE | ID_TRANSIENT_MORTAL_VALUE => {
                let created = self.read_unsigned_long()? as i64;
                Some((created, match &metadata {
                    Some(m) => m.lifespan_ms(),
                    None => self.r.read_long()?,
                }))
            }
            _ => None,
        };
        let transient = match plain {
            ID_TRANSIENT_VALUE | ID_TRANSIENT_MORTAL_VALUE => {
                let last_used = self.read_unsigned_long()? as i64;
                Some((last_used, match &metadata {
                    Some(m) => m.max_idle_ms(),
                    None => self.r.read_long()?,
                }))
            }
            _ => None,
        };
        Ok(InternalCacheValue { value, mortal, transient, metadata, internal_metadata })
    }
}

impl ObjectOutput {
    /// `MarshallUtil.marshallMap` of cache objects: the size, then each key and value.
    pub(crate) fn write_map(&mut self, entries: &[(CacheObject, CacheObject)]) {
        marshall_size(&mut self.w, entries.len() as i32);
        for (key, value) in entries {
            self.write_cache_object(key);
            self.write_cache_object(value);
        }
    }

    /// `marshallMap(internalMetadataMap)`.
    pub(crate) fn write_internal_metadata_map(&mut self, entries: &[(CacheObject, Option<PrivateMetadata>)]) {
        marshall_size(&mut self.w, entries.len() as i32);
        for (key, metadata) in entries {
            self.write_cache_object(key);
            self.write_private_metadata(metadata.as_ref());
        }
    }
}

impl ObjectInput<'_> {
    /// The size of a marshalled map, which is never `null` here. The entries are read one by one, so a size beyond the
    /// frame fails at its end without having reserved anything for it.
    fn read_map_size(&mut self) -> Result<i32> {
        let size = unmarshall_size(&mut self.r)?;
        if size < 0 {
            return Err(Error::Malformed("null or negative map size".into()));
        }
        Ok(size)
    }

    /// `MarshallUtil.unmarshallMap` of cache objects, in the stream's order.
    pub(crate) fn read_map(&mut self) -> Result<Vec<(CacheObject, CacheObject)>> {
        let size = self.read_map_size()?;
        let mut entries = Vec::new();
        for _ in 0..size {
            entries.push((self.read_cache_object()?, self.read_cache_object()?));
        }
        Ok(entries)
    }

    /// `unmarshallMap` of an `internalMetadataMap`.
    pub(crate) fn read_internal_metadata_map(&mut self) -> Result<Vec<(CacheObject, Option<PrivateMetadata>)>> {
        let size = self.read_map_size()?;
        let mut entries = Vec::new();
        for _ in 0..size {
            entries.push((self.read_cache_object()?, self.read_private_metadata()?));
        }
        Ok(entries)
    }
}
