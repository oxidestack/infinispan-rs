//! `UnknownFieldSetImpl`: the fields a decoder does not know, kept to be written back.

use super::{Error, MAX_DEPTH, Result, TagReader, TagWriter, WireType};

#[derive(Debug, Clone, PartialEq, Eq)]
enum Unknown {
    Varint(u64),
    Fixed64(u64),
    Fixed32(u32),
    Bytes(Box<[u8]>),
    Group(UnknownFieldSet),
}

/// Unknown fields by tag. They are written in tag order, each tag's values in the order they were read.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UnknownFieldSet {
    fields: Vec<(u32, Unknown)>,
}

impl UnknownFieldSet {
    /// Whether no field is kept.
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// Reads fields up to the end of the input or an end-group tag.
    pub fn read_all_fields(&mut self, r: &mut TagReader<'_>) -> Result<()> {
        self.read_fields(r, 0)
    }

    /// Reads the value of `tag`; `false` for an end-group tag, which ends the reader's loop.
    pub fn read_single_field(&mut self, tag: u32, r: &mut TagReader<'_>) -> Result<bool> {
        self.read_field(tag, r, 0)
    }

    fn read_fields(&mut self, r: &mut TagReader<'_>, depth: u32) -> Result<()> {
        loop {
            let tag = r.read_tag()?;
            if tag == 0 || !self.read_field(tag, r, depth)? {
                return Ok(());
            }
        }
    }

    fn read_field(&mut self, tag: u32, r: &mut TagReader<'_>, depth: u32) -> Result<bool> {
        let value = match WireType::of(tag)? {
            WireType::Varint => Unknown::Varint(r.read_varint64()?),
            WireType::Fixed64 => Unknown::Fixed64(r.read_fixed64()?),
            WireType::Fixed32 => Unknown::Fixed32(r.read_fixed32()?),
            WireType::LengthDelimited => Unknown::Bytes(r.read_bytes()?.into()),
            WireType::StartGroup => {
                if depth >= MAX_DEPTH {
                    return Err(Error::Invalid("groups nested too deep"));
                }
                let mut group = UnknownFieldSet::default();
                group.read_fields(r, depth + 1)?;
                r.check_last_tag_was(tag + 1)?;
                Unknown::Group(group)
            }
            WireType::EndGroup => return Ok(false),
        };
        self.fields.push((tag, value));
        Ok(true)
    }

    /// Writes the fields back.
    pub fn write_to(&self, w: &mut TagWriter) {
        // Upstream sorts its tags as signed ints.
        let mut sorted: Vec<&(u32, Unknown)> = self.fields.iter().collect();
        sorted.sort_by_key(|(tag, _)| *tag as i32);
        for (tag, value) in sorted {
            let number = tag >> 3;
            match value {
                Unknown::Varint(v) => w.write_uint64(number, *v),
                Unknown::Fixed64(v) => w.write_fixed64(number, *v),
                Unknown::Fixed32(v) => w.write_fixed32(number, *v),
                Unknown::Bytes(v) => w.write_bytes(number, v),
                Unknown::Group(group) => {
                    w.write_varint32(*tag);
                    group.write_to(w);
                    w.write_tag(number, WireType::EndGroup);
                }
            }
        }
    }
}
