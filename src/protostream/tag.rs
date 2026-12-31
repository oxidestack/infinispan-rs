//! `TagWriterImpl` and `TagReaderImpl`: the protobuf wire format over byte slices.

use std::borrow::Cow;

use super::{Error, MAX_DEPTH, Result};

/// The protobuf wire types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WireType {
    /// int32, int64, uint32, uint64, sint32, sint64, bool, enum.
    Varint = 0,
    /// fixed64, sfixed64, double.
    Fixed64 = 1,
    /// string, bytes, nested messages.
    LengthDelimited = 2,
    /// Opens a proto2 group.
    StartGroup = 3,
    /// Closes a proto2 group.
    EndGroup = 4,
    /// fixed32, sfixed32, float.
    Fixed32 = 5,
}

impl WireType {
    /// The tag of `number` with this wire type.
    pub const fn tag(self, number: u32) -> u32 {
        (number << 3) | self as u32
    }

    /// The wire type in a tag's lower three bits.
    pub fn of(tag: u32) -> Result<WireType> {
        Ok(match tag & 7 {
            0 => WireType::Varint,
            1 => WireType::Fixed64,
            2 => WireType::LengthDelimited,
            3 => WireType::StartGroup,
            4 => WireType::EndGroup,
            5 => WireType::Fixed32,
            _ => return Err(Error::Malformed("invalid wire type")),
        })
    }
}

/// Writes tagged fields into a growing buffer.
#[derive(Debug, Default)]
pub struct TagWriter {
    out: Vec<u8>,
    depth: u32,
}

impl TagWriter {
    /// An empty writer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends to `out`.
    pub fn over(out: Vec<u8>) -> Self {
        TagWriter { out, depth: 0 }
    }

    /// Everything written.
    pub fn into_bytes(self) -> Vec<u8> {
        self.out
    }

    /// A varint without a tag, the value taken as unsigned.
    pub fn write_varint32(&mut self, value: u32) {
        self.write_varint64(u64::from(value));
    }

    /// A varint without a tag.
    pub fn write_varint64(&mut self, mut value: u64) {
        while value >= 0x80 {
            self.out.push(value as u8 | 0x80);
            value >>= 7;
        }
        self.out.push(value as u8);
    }

    /// The tag of field `number`.
    pub fn write_tag(&mut self, number: u32, wire_type: WireType) {
        self.write_varint32(wire_type.tag(number));
    }

    /// A negative value takes ten bytes, sign-extended.
    pub fn write_int32(&mut self, number: u32, value: i32) {
        self.write_uint64(number, i64::from(value) as u64);
    }

    /// An enum number, as int32.
    pub fn write_enum(&mut self, number: u32, value: i32) {
        self.write_int32(number, value);
    }

    /// A uint32 field.
    pub fn write_uint32(&mut self, number: u32, value: u32) {
        self.write_tag(number, WireType::Varint);
        self.write_varint32(value);
    }

    /// A sint32 field, zig-zag.
    pub fn write_sint32(&mut self, number: u32, value: i32) {
        self.write_uint32(number, ((value << 1) ^ (value >> 31)) as u32);
    }

    /// An int64 field.
    pub fn write_int64(&mut self, number: u32, value: i64) {
        self.write_uint64(number, value as u64);
    }

    /// A uint64 field.
    pub fn write_uint64(&mut self, number: u32, value: u64) {
        self.write_tag(number, WireType::Varint);
        self.write_varint64(value);
    }

    /// A sint64 field, zig-zag.
    pub fn write_sint64(&mut self, number: u32, value: i64) {
        self.write_uint64(number, ((value << 1) ^ (value >> 63)) as u64);
    }

    /// A fixed32 field.
    pub fn write_fixed32(&mut self, number: u32, value: u32) {
        self.write_tag(number, WireType::Fixed32);
        self.out.extend_from_slice(&value.to_le_bytes());
    }

    /// An sfixed32 field.
    pub fn write_sfixed32(&mut self, number: u32, value: i32) {
        self.write_fixed32(number, value as u32);
    }

    /// A fixed64 field.
    pub fn write_fixed64(&mut self, number: u32, value: u64) {
        self.write_tag(number, WireType::Fixed64);
        self.out.extend_from_slice(&value.to_le_bytes());
    }

    /// An sfixed64 field.
    pub fn write_sfixed64(&mut self, number: u32, value: i64) {
        self.write_fixed64(number, value as u64);
    }

    /// A bool field.
    pub fn write_bool(&mut self, number: u32, value: bool) {
        self.write_tag(number, WireType::Varint);
        self.out.push(u8::from(value));
    }

    /// The raw bits, as `Float.floatToRawIntBits` gives them.
    pub fn write_float(&mut self, number: u32, value: f32) {
        self.write_fixed32(number, value.to_bits());
    }

    /// A double field, its raw bits.
    pub fn write_double(&mut self, number: u32, value: f64) {
        self.write_fixed64(number, value.to_bits());
    }

    /// A string field.
    pub fn write_string(&mut self, number: u32, value: &str) {
        self.write_bytes(number, value.as_bytes());
    }

    /// A bytes field.
    pub fn write_bytes(&mut self, number: u32, value: &[u8]) {
        self.write_tag(number, WireType::LengthDelimited);
        self.write_varint32(value.len() as u32);
        self.out.extend_from_slice(value);
    }

    /// A nested message as field `number`, refused beyond [`MAX_DEPTH`] levels (`writeNestedMessage`).
    pub fn write_message(
        &mut self,
        number: u32,
        body: impl FnOnce(&mut TagWriter) -> Result<()>,
    ) -> Result<()> {
        if self.depth >= MAX_DEPTH {
            return Err(Error::Invalid("maximum nested message depth exceeded"));
        }
        self.depth += 1;
        let written = self.length_delimited(number, body);
        self.depth -= 1;
        written
    }

    /// Field `number` holding whatever `body` writes: the body goes straight into this buffer behind a one-byte
    /// length, and moves up only when its length needs more.
    pub(super) fn length_delimited<R>(
        &mut self,
        number: u32,
        body: impl FnOnce(&mut TagWriter) -> R,
    ) -> R {
        self.write_tag(number, WireType::LengthDelimited);
        let at = self.out.len();
        self.out.push(0);
        let result = body(self);
        let length = self.out.len() - at - 1;
        if length < 0x80 {
            self.out[at] = length as u8;
        } else {
            let width = (usize::BITS - length.leading_zeros()).div_ceil(7) as usize;
            self.out.resize(self.out.len() + width - 1, 0);
            self.out.copy_within(at + 1..at + 1 + length, at + width);
            let mut rest = length;
            for byte in &mut self.out[at..at + width] {
                *byte = rest as u8 | 0x80;
                rest >>= 7;
            }
            self.out[at + width - 1] &= 0x7f;
        }
        result
    }
}

/// Reads tagged fields from a byte slice, borrowing strings and bytes from it.
#[derive(Debug)]
pub struct TagReader<'a> {
    buf: &'a [u8],
    pos: usize,
    last_tag: u32,
}

impl<'a> TagReader<'a> {
    /// A reader of the whole of `buf`.
    pub fn new(buf: &'a [u8]) -> Self {
        TagReader {
            buf,
            pos: 0,
            last_tag: 0,
        }
    }

    /// Whether all the input is read.
    pub fn is_at_end(&self) -> bool {
        self.pos == self.buf.len()
    }

    /// The bytes not read yet.
    pub fn remaining(&self) -> usize {
        self.buf.len() - self.pos
    }

    /// The next tag, or 0 at the end of the input.
    pub fn read_tag(&mut self) -> Result<u32> {
        if self.is_at_end() {
            self.last_tag = 0;
            return Ok(0);
        }
        let value = self.read_varint64()?;
        // Upstream holds a tag in an int: the varint must be that int sign-extended.
        let tag = value as u32;
        self.last_tag = tag;
        if i64::from(tag as i32) as u64 != value {
            return Err(Error::Malformed(
                "tag larger than the largest allowed value",
            ));
        }
        WireType::of(tag)?;
        if tag >> 3 == 0 {
            return Err(Error::Malformed("field number smaller than 1"));
        }
        Ok(tag)
    }

    /// Fails unless the last tag read was `expected` (0: the end of the input).
    pub fn check_last_tag_was(&self, expected: u32) -> Result<()> {
        if self.last_tag == expected || (expected == 0 && self.is_at_end()) {
            Ok(())
        } else {
            Err(Error::Malformed(
                "unexpected tag at the end of a message or group",
            ))
        }
    }

    /// Skips the value of `tag`, a whole group included; `false` for an end-group tag.
    pub fn skip_field(&mut self, tag: u32) -> Result<bool> {
        match WireType::of(tag)? {
            WireType::EndGroup => return Ok(false),
            WireType::StartGroup => {}
            scalar => return self.skip_scalar(scalar).map(|()| true),
        }
        // The end tags still awaited, innermost last: a stack of its own, so that nesting costs no recursion.
        let mut ends = vec![tag + 1];
        while let Some(&end) = ends.last() {
            let next = self.read_tag()?;
            if next == 0 {
                return Err(Error::Malformed("group not closed"));
            }
            match WireType::of(next)? {
                WireType::StartGroup => ends.push(next + 1),
                WireType::EndGroup => {
                    self.check_last_tag_was(end)?;
                    ends.pop();
                }
                scalar => self.skip_scalar(scalar)?,
            }
        }
        Ok(true)
    }

    fn skip_scalar(&mut self, wire_type: WireType) -> Result<()> {
        match wire_type {
            WireType::Varint => self.read_varint64().map(drop),
            WireType::Fixed32 => self.take(4).map(drop),
            WireType::Fixed64 => self.take(8).map(drop),
            WireType::LengthDelimited => self.read_bytes().map(drop),
            WireType::StartGroup | WireType::EndGroup => Ok(()),
        }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        let taken = self
            .buf
            .get(self.pos..)
            .and_then(|rest| rest.get(..length))
            .ok_or(Error::Malformed("message truncated"))?;
        self.pos += length;
        Ok(taken)
    }

    /// Up to ten bytes; bits beyond the 64th are dropped.
    pub fn read_varint64(&mut self) -> Result<u64> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let &byte = self
                .buf
                .get(self.pos)
                .ok_or(Error::Malformed("message truncated"))?;
            self.pos += 1;
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
        }
        Err(Error::Malformed("malformed varint"))
    }

    /// The low 32 bits of a varint.
    pub fn read_varint32(&mut self) -> Result<u32> {
        Ok(self.read_varint64()? as u32)
    }

    /// An int32 value.
    pub fn read_int32(&mut self) -> Result<i32> {
        Ok(self.read_varint32()? as i32)
    }

    /// A uint32 value.
    pub fn read_uint32(&mut self) -> Result<u32> {
        self.read_varint32()
    }

    /// An enum number.
    pub fn read_enum(&mut self) -> Result<i32> {
        self.read_int32()
    }

    /// A sint32 value.
    pub fn read_sint32(&mut self) -> Result<i32> {
        let value = self.read_varint32()?;
        Ok((value >> 1) as i32 ^ -((value & 1) as i32))
    }

    /// An int64 value.
    pub fn read_int64(&mut self) -> Result<i64> {
        Ok(self.read_varint64()? as i64)
    }

    /// A uint64 value.
    pub fn read_uint64(&mut self) -> Result<u64> {
        self.read_varint64()
    }

    /// A sint64 value.
    pub fn read_sint64(&mut self) -> Result<i64> {
        let value = self.read_varint64()?;
        Ok((value >> 1) as i64 ^ -((value & 1) as i64))
    }

    /// A fixed32 value.
    pub fn read_fixed32(&mut self) -> Result<u32> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(
            bytes.try_into().expect("four bytes taken"),
        ))
    }

    /// An sfixed32 value.
    pub fn read_sfixed32(&mut self) -> Result<i32> {
        Ok(self.read_fixed32()? as i32)
    }

    /// A fixed64 value.
    pub fn read_fixed64(&mut self) -> Result<u64> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes(
            bytes.try_into().expect("eight bytes taken"),
        ))
    }

    /// An sfixed64 value.
    pub fn read_sfixed64(&mut self) -> Result<i64> {
        Ok(self.read_fixed64()? as i64)
    }

    /// A float value.
    pub fn read_float(&mut self) -> Result<f32> {
        Ok(f32::from_bits(self.read_fixed32()?))
    }

    /// A double value.
    pub fn read_double(&mut self) -> Result<f64> {
        Ok(f64::from_bits(self.read_fixed64()?))
    }

    /// A bool value: any non-zero varint is true.
    pub fn read_bool(&mut self) -> Result<bool> {
        Ok(self.read_varint64()? != 0)
    }

    /// A length-delimited value.
    pub fn read_bytes(&mut self) -> Result<&'a [u8]> {
        // A length is an int upstream: the top bit makes it negative.
        let length = self.read_int32()?;
        let length = usize::try_from(length).map_err(|_| Error::Malformed("negative length"))?;
        self.take(length)
    }

    /// A string field, malformed UTF-8 replaced as the JDK replaces it.
    pub fn read_string(&mut self) -> Result<Cow<'a, str>> {
        Ok(java_utf8(self.read_bytes()?))
    }

    /// A nested message field, which `body` must read to its end.
    pub fn read_message<T>(
        &mut self,
        body: impl FnOnce(&mut TagReader<'a>) -> Result<T>,
    ) -> Result<T> {
        let mut nested = TagReader::new(self.read_bytes()?);
        let value = body(&mut nested)?;
        nested.check_last_tag_was(0)?;
        Ok(value)
    }
}

/// `new String(bytes, UTF_8)`. It differs from [`String::from_utf8_lossy`] only on an encoded surrogate
/// (`ED A0..BF xx`), which the JDK replaces with one U+FFFD, not one for each byte.
fn java_utf8(bytes: &[u8]) -> Cow<'_, str> {
    if let Ok(text) = std::str::from_utf8(bytes) {
        return Cow::Borrowed(text);
    }
    let mut text = String::with_capacity(bytes.len());
    let mut rest = bytes;
    loop {
        match std::str::from_utf8(rest) {
            Ok(valid) => {
                text.push_str(valid);
                return Cow::Owned(text);
            }
            Err(error) => {
                let (valid, bad) = rest.split_at(error.valid_up_to());
                text.push_str(std::str::from_utf8(valid).expect("checked up to here"));
                text.push(char::REPLACEMENT_CHARACTER);
                let skip = match bad {
                    [0xed, 0xa0..=0xbf, 0x80..=0xbf, ..] => 3,
                    [0xed, 0xa0..=0xbf, ..] => 2,
                    _ => error.error_len().unwrap_or(bad.len()),
                };
                rest = &bad[skip..];
            }
        }
    }
}
