//! The function a `ComputeCommand` carries. `EncoderCache.compute` wraps the user's function in a
//! `BiFunctionMapper` (`cache/impl/EncoderCache.java:1123-1127`, externalizer id 126,
//! `BiFunctionMapper.java:59-83`) that writes the function, then the key and value `DataConversion`s
//! (`encoding/DataConversion.java:353-374`). The function is an object of the application's schema, which the
//! `GlobalMarshaller` writes as any other user object. A Java lambda (`marshall/core/LambdaMarshaller.java`) cannot
//! run here and is refused: register the operation by type id instead.

use std::sync::Arc;

use crate::marshall::error::{Error, Result};
use crate::topology::wire::{ID_INTERNAL, ObjectInput, ObjectOutput};

use super::object::{CacheObject, UserValue};

/// The externalizer id of `BiFunctionMapper`.
pub const ID_BI_FUNCTION_MAPPER: u8 = 126;
const ID_ANNOTATED: u8 = 0x04;
const ID_CLASS: u8 = 144;
const MEDIA_TYPE_EXTERNALIZER: &str = "org.infinispan.commons.dataconversion.MediaType$MediaTypeExternalizer";

/// `MediaType` as `MediaTypeExternalizer` writes it (no parameters: a parameterised media type is not modelled).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MediaType {
    /// `MediaTypeIds` id
    Internal(i16),
    /// A media type by its name.
    Custom(String),
}

/// `DataConversion.writeTo`/`readFrom`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DataConversion {
    /// Whether it converts keys rather than values.
    pub is_key: bool,
    /// The encoder's id.
    pub encoder_id: i16,
    /// The wrapper's id; `0` for none.
    pub wrapper_id: i8,
    /// The media type the caller reads and writes.
    pub request_media_type: MediaType,
}

impl DataConversion {
    /// The conversion a default (object storage) cache uses: `IdentityEncoder` (id 1) and no wrapper,
    /// request media type `MediaTypeIds` 1 (taken from the vectors).
    pub fn identity(is_key: bool) -> Self {
        Self { is_key, encoder_id: 1, wrapper_id: 0, request_media_type: MediaType::Internal(1) }
    }
}

/// `BiFunctionMapper`: the function plus the cache's key and value conversions.
#[derive(Debug, Clone, PartialEq)]
pub struct BiFunctionMapper {
    /// The remapping function: a [`BiFunction`](crate::marshall::schema::BiFunction) of the application's schema.
    pub function: UserValue,
    /// How keys are converted.
    pub key_conversion: DataConversion,
    /// How values are converted.
    pub value_conversion: DataConversion,
}

impl BiFunctionMapper {
    /// The mapper of `function` for a default cache: identity conversions for keys and values.
    pub fn for_default_cache(function: UserValue) -> Self {
        Self { function, key_conversion: DataConversion::identity(true), value_conversion: DataConversion::identity(false) }
    }
}

impl ObjectOutput {
    fn write_data_conversion(&mut self, dc: &DataConversion) {
        self.w.write_byte(if dc.is_key { 2 } else { 0 });
        self.w.write_short(dc.encoder_id);
        self.w.write_byte(dc.wrapper_id);
        // writeObject(MediaType): ID_ANNOTATED, writeObject(externalizer class), externalizer body
        self.w.write_unsigned_byte(ID_ANNOTATED);
        self.write_internal_header(ID_CLASS);
        self.w.write_utf(MEDIA_TYPE_EXTERNALIZER);
        match &dc.request_media_type {
            MediaType::Internal(id) => {
                self.w.write_boolean(true);
                self.w.write_short(*id);
            }
            MediaType::Custom(s) => {
                self.w.write_boolean(false);
                self.w.write_utf(s);
            }
        }
        // writeObject(params): the empty map (`MapExternalizer.EMPTYMAP`)
        self.write_internal_header(crate::topology::wire::ID_MAPS);
        self.w.write_unsigned_byte(7);
    }

    /// `writeObject(BiFunctionMapper)`.
    pub fn write_bi_function_mapper(&mut self, m: &BiFunctionMapper) {
        self.write_internal_header(ID_BI_FUNCTION_MAPPER);
        self.write_user_value(&m.function);
        self.write_data_conversion(&m.key_conversion);
        self.write_data_conversion(&m.value_conversion);
    }
}

impl ObjectInput<'_> {
    fn read_data_conversion(&mut self) -> Result<DataConversion> {
        let flags = self.r.read_byte()?;
        let encoder_id = self.r.read_short()?;
        let wrapper_id = self.r.read_byte()?;
        if self.r.read_unsigned_byte()? != ID_ANNOTATED {
            return Err(Error::Malformed("DataConversion media type is not annotated".into()));
        }
        self.expect_internal(ID_CLASS, "Class header")?;
        let ext = self.r.read_utf()?;
        if ext != MEDIA_TYPE_EXTERNALIZER {
            return Err(Error::Malformed(format!("unexpected media type externalizer {ext}")));
        }
        let request_media_type = if self.r.read_boolean()? {
            MediaType::Internal(self.r.read_short()?)
        } else {
            MediaType::Custom(self.r.read_utf()?)
        };
        self.expect_internal(crate::topology::wire::ID_MAPS, "Map header")?;
        if self.r.read_unsigned_byte()? != 7 {
            return Err(Error::Malformed("media type parameters are not modelled".into()));
        }
        Ok(DataConversion { is_key: flags & 2 == 2, encoder_id, wrapper_id, request_media_type })
    }

    /// `readObject()` for a `BiFunctionMapper`, around an application's function.
    pub fn read_bi_function_mapper(&mut self) -> Result<BiFunctionMapper> {
        if self.r.read_unsigned_byte()? != ID_INTERNAL {
            return Err(Error::Malformed("compute function is not an internal object".into()));
        }
        let id = self.r.read_unsigned_byte()?;
        if id != ID_BI_FUNCTION_MAPPER {
            return Err(Error::UnknownTag { what: "compute function externalizer id", value: id as i64 });
        }
        let function = match self.read_cache_object()? {
            CacheObject::User(object) => object,
            other => return Err(Error::Malformed(format!("not a compute function: {other:?}"))),
        };
        let key_conversion = self.read_data_conversion()?;
        let value_conversion = self.read_data_conversion()?;
        Ok(BiFunctionMapper { function, key_conversion, value_conversion })
    }
}

/// Shared handle so commands stay cheap to clone.
pub type SharedMapper = Arc<BiFunctionMapper>;
