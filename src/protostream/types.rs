//! ProtoStream's `types` module: the adapters of `common-java-types.proto` ([`super::COMMON_JAVA_TYPES_PROTO`]), each a
//! [`Message`], and the names of the container types.
//!
//! The adapters' schema is proto2: a field upstream's factory needs must be present, fields it does not know are
//! skipped, and each type rejects the values its Java class rejects.

use super::wrapped::Instant;
use super::{Error, Message, Result, TagReader, TagWriter, TypeRef, WireType};

/// The type names of `common-java-container-types.proto`, for [`super::wrapped::Container`].
pub mod containers {
    macro_rules! names {
        ($($constant:ident = $name:literal),* $(,)?) => {
            $(#[doc = $name] pub const $constant: &str = concat!("org.infinispan.protostream.commons.", $name);)*
        };
    }
    names! {
        ARRAY_LIST = "ArrayList",
        LINKED_LIST = "LinkedList",
        HASH_SET = "HashSet",
        LINKED_HASH_SET = "LinkedHashSet",
        TREE_SET = "TreeSet",
        BOOLEAN_ARRAY = "BooleanArray",
        SHORT_ARRAY = "ShortArray",
        INT_ARRAY = "IntArray",
        LONG_ARRAY = "LongArray",
        FLOAT_ARRAY = "FloatArray",
        DOUBLE_ARRAY = "DoubleArray",
        BOXED_BOOLEAN_ARRAY = "BoxedBooleanArray",
        BOXED_BYTE_ARRAY = "BoxedByteArray",
        BOXED_SHORT_ARRAY = "BoxedShortArray",
        BOXED_INTEGER_ARRAY = "BoxedIntegerArray",
        BOXED_LONG_ARRAY = "BoxedLongArray",
        BOXED_FLOAT_ARRAY = "BoxedFloatArray",
        BOXED_DOUBLE_ARRAY = "BoxedDoubleArray",
        STRING_ARRAY = "StringArray",
        OBJECT_ARRAY = "ObjectArray",
    }
}

macro_rules! named {
    ($name:literal) => {
        TypeRef::Name(std::borrow::Cow::Borrowed(concat!(
            "org.infinispan.protostream.commons.",
            $name
        )))
    };
}

/// Runs `field` on every tag of the message; `false` from it means the tag is not one of the type's fields.
fn fields<'a>(
    r: &mut TagReader<'a>,
    mut field: impl FnMut(u32, &mut TagReader<'a>) -> Result<bool>,
) -> Result<()> {
    loop {
        let tag = r.read_tag()?;
        if tag == 0 || (!field(tag, r)? && !r.skip_field(tag)?) {
            return Ok(());
        }
    }
}

fn required<T>(value: Option<T>) -> Result<T> {
    value.ok_or(Error::Invalid("a required field is missing"))
}

const fn varint(number: u32) -> u32 {
    WireType::Varint.tag(number)
}

const fn fixed64(number: u32) -> u32 {
    WireType::Fixed64.tag(number)
}

const fn delimited(number: u32) -> u32 {
    WireType::LengthDelimited.tag(number)
}

/// `java.util.UUID`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Uuid {
    /// `getMostSignificantBits()`.
    pub most_significant_bits: u64,
    /// `getLeastSignificantBits()`.
    pub least_significant_bits: u64,
}

impl Message for Uuid {
    const TYPE: TypeRef<'static> = TypeRef::Id(1005);

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_fixed64(3, self.most_significant_bits);
        w.write_fixed64(4, self.least_significant_bits);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        // Fields 1 and 2 are the varint form of older releases, which wins when present.
        let (mut old_most, mut old_least, mut most, mut least) = (None, None, None, None);
        fields(r, |tag, r| {
            if tag == varint(1) {
                old_most = Some(r.read_uint64()?);
            } else if tag == varint(2) {
                old_least = Some(r.read_uint64()?);
            } else if tag == fixed64(3) {
                most = Some(r.read_fixed64()?);
            } else if tag == fixed64(4) {
                least = Some(r.read_fixed64()?);
            } else {
                return Ok(false);
            }
            Ok(true)
        })?;
        let (most, least) = if old_most.is_some() {
            (old_most, old_least)
        } else {
            (most, least)
        };
        Ok(Uuid {
            most_significant_bits: required(most)?,
            least_significant_bits: required(least)?,
        })
    }
}

/// The single length-delimited or string field of an adapter.
fn single_bytes<'a>(r: &mut TagReader<'a>) -> Result<&'a [u8]> {
    let mut value = None;
    fields(r, |tag, r| {
        let known = tag == delimited(1);
        if known {
            value = Some(r.read_bytes()?);
        }
        Ok(known)
    })?;
    required(value)
}

/// The single varint field of an adapter.
fn single_varint(r: &mut TagReader<'_>, number: u32) -> Result<u64> {
    let mut value = None;
    fields(r, |tag, r| {
        let known = tag == varint(number);
        if known {
            value = Some(r.read_varint64()?);
        }
        Ok(known)
    })?;
    required(value)
}

/// `java.math.BigInteger`: big-endian two's complement in as few bytes as hold it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigInteger(Box<[u8]>);

impl BigInteger {
    /// `new BigInteger(bytes)`; an empty array is no number.
    pub fn from_be_bytes(mut bytes: &[u8]) -> Result<Self> {
        while let [first, second, ..] = bytes {
            if !((*first == 0 && *second < 0x80) || (*first == 0xff && *second >= 0x80)) {
                break;
            }
            bytes = &bytes[1..];
        }
        if bytes.is_empty() {
            return Err(Error::Invalid("zero length BigInteger"));
        }
        Ok(BigInteger(bytes.into()))
    }

    /// `toByteArray()`.
    pub fn as_be_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl Message for BigInteger {
    const TYPE: TypeRef<'static> = named!("BigInteger");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_bytes(1, &self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        BigInteger::from_be_bytes(single_bytes(r)?)
    }
}

/// `java.math.BigDecimal`: `unscaled * 10^-scale`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigDecimal {
    /// `unscaledValue()`.
    pub unscaled: BigInteger,
    /// `scale()`.
    pub scale: i32,
}

impl Message for BigDecimal {
    const TYPE: TypeRef<'static> = named!("BigDecimal");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_bytes(1, self.unscaled.as_be_bytes());
        w.write_int32(2, self.scale);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let (mut unscaled, mut scale) = (None, 0);
        fields(r, |tag, r| {
            if tag == delimited(1) {
                unscaled = Some(r.read_bytes()?);
            } else if tag == varint(2) {
                scale = r.read_int32()?;
            } else {
                return Ok(false);
            }
            Ok(true)
        })?;
        Ok(BigDecimal {
            unscaled: BigInteger::from_be_bytes(required(unscaled)?)?,
            scale,
        })
    }
}

/// `java.util.BitSet` as `toByteArray` gives it: bit `n` is bit `n % 8` of byte `n / 8`, no trailing zero bytes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BitSet(Box<[u8]>);

impl BitSet {
    /// `BitSet.valueOf(bytes)`.
    pub fn from_le_bytes(bytes: &[u8]) -> Self {
        let length = bytes
            .iter()
            .rposition(|&b| b != 0)
            .map_or(0, |last| last + 1);
        BitSet(bytes[..length].into())
    }

    /// `toByteArray()`.
    pub fn as_le_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl Message for BitSet {
    const TYPE: TypeRef<'static> = TypeRef::Id(1013);

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_bytes(1, &self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        Ok(BitSet::from_le_bytes(single_bytes(r)?))
    }
}

/// `java.time.LocalDate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LocalDate {
    /// Days from 1970-01-01.
    pub epoch_day: i64,
}

impl Message for LocalDate {
    const TYPE: TypeRef<'static> = named!("LocalDate");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int64(1, self.epoch_day);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let epoch_day = single_varint(r, 1)? as i64;
        if !(-365_243_219_162..=365_241_780_471).contains(&epoch_day) {
            return Err(Error::Invalid("epoch day out of range"));
        }
        Ok(LocalDate { epoch_day })
    }
}

/// `java.time.LocalTime`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LocalTime {
    /// Below 86 400 000 000 000.
    pub nano_of_day: u64,
}

impl Message for LocalTime {
    const TYPE: TypeRef<'static> = named!("LocalTime");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_uint64(1, self.nano_of_day);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let nano_of_day = single_varint(r, 1)?;
        if nano_of_day >= 86_400_000_000_000 {
            return Err(Error::Invalid("nano of day out of range"));
        }
        Ok(LocalTime { nano_of_day })
    }
}

/// Two nested messages, fields 1 and 2, both required.
fn pair<A: Message, B: Message>(r: &mut TagReader<'_>) -> Result<(A, B)> {
    let (mut first, mut second) = (None, None);
    fields(r, |tag, r| {
        if tag == delimited(1) {
            first = Some(r.read_message(A::decode)?);
        } else if tag == delimited(2) {
            second = Some(r.read_message(B::decode)?);
        } else {
            return Ok(false);
        }
        Ok(true)
    })?;
    Ok((required(first)?, required(second)?))
}

/// `java.time.LocalDateTime`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct LocalDateTime {
    /// The date.
    pub date: LocalDate,
    /// The time.
    pub time: LocalTime,
}

impl Message for LocalDateTime {
    const TYPE: TypeRef<'static> = named!("LocalDateTime");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_message(1, |w| self.date.encode(w))?;
        w.write_message(2, |w| self.time.encode(w))
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let (date, time) = pair(r)?;
        Ok(LocalDateTime { date, time })
    }
}

/// `java.util.Date` outside a wrapped message, where it is [`super::Value::DateMillis`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Date {
    /// Milliseconds from 1970-01-01T00:00:00Z.
    pub millis: i64,
}

impl Message for Date {
    const TYPE: TypeRef<'static> = named!("Date");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int64(23, self.millis);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        Ok(Date {
            millis: single_varint(r, 23)? as i64,
        })
    }
}

/// `java.time.Instant` outside a wrapped message, where it is [`super::Value::Instant`].
impl Message for Instant {
    const TYPE: TypeRef<'static> = named!("Instant");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int64(24, self.seconds);
        w.write_int32(25, self.nanos as i32);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let (mut seconds, mut nanos) = (None, None);
        fields(r, |tag, r| {
            if tag == varint(24) {
                seconds = Some(r.read_int64()?);
            } else if tag == varint(25) {
                nanos = Some(r.read_int32()?);
            } else {
                return Ok(false);
            }
            Ok(true)
        })?;
        Instant::of_epoch_second(required(seconds)?, i64::from(required(nanos)?))
    }
}

/// `java.time.Month`, an enum: it travels as [`super::Value::Enum`] under [`Month::TYPE`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[allow(missing_docs)]
pub enum Month {
    January,
    February,
    March,
    April,
    May,
    June,
    July,
    August,
    September,
    October,
    November,
    December,
}

impl Month {
    /// How `WrappedMessage` names the enum.
    pub const TYPE: TypeRef<'static> = named!("Month");

    const ALL: [Month; 12] = [
        Month::January,
        Month::February,
        Month::March,
        Month::April,
        Month::May,
        Month::June,
        Month::July,
        Month::August,
        Month::September,
        Month::October,
        Month::November,
        Month::December,
    ];

    /// The enum's protobuf number, 0 for January.
    pub fn number(self) -> i32 {
        self as i32
    }

    /// The month of a protobuf number.
    pub fn from_number(number: i32) -> Result<Month> {
        usize::try_from(number)
            .ok()
            .and_then(|n| Self::ALL.get(n).copied())
            .ok_or(Error::Invalid("unknown Month value"))
    }
}

/// `java.time.MonthDay`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct MonthDay {
    /// 1 to 12.
    pub month: u8,
    /// 1 to the month's length, 29 for February.
    pub day_of_month: u8,
}

impl Message for MonthDay {
    const TYPE: TypeRef<'static> = named!("MonthDay");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int32(1, self.month.into());
        w.write_int32(2, self.day_of_month.into());
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let (mut month, mut day) = (None, None);
        fields(r, |tag, r| {
            if tag == varint(1) {
                month = Some(r.read_int32()?);
            } else if tag == varint(2) {
                day = Some(r.read_int32()?);
            } else {
                return Ok(false);
            }
            Ok(true)
        })?;
        let (month, day) = (required(month)?, required(day)?);
        let longest = match month {
            1..=12 => [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][month as usize - 1],
            _ => return Err(Error::Invalid("month out of range")),
        };
        if !(1..=longest).contains(&day) {
            return Err(Error::Invalid("day of month out of range"));
        }
        Ok(MonthDay {
            month: month as u8,
            day_of_month: day as u8,
        })
    }
}

/// `java.time.ZoneOffset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct ZoneOffset {
    total_seconds: i32,
}

impl ZoneOffset {
    /// `ZoneOffset.of`: `Z`, `+h`, `+hh`, `+hhmm`, `+hh:mm`, `+hhmmss` or `+hh:mm:ss`, up to 18 hours.
    pub fn of(id: &str) -> Result<ZoneOffset> {
        const INVALID: Error = Error::Invalid("invalid zone offset id");
        if id == "Z" {
            return Ok(ZoneOffset { total_seconds: 0 });
        }
        let (sign, digits) = match id.as_bytes() {
            [b'+', digits @ ..] => (1, digits),
            [b'-', digits @ ..] => (-1, digits),
            _ => return Err(INVALID),
        };
        let number = |pair: &[u8]| match pair {
            [a @ b'0'..=b'9', b @ b'0'..=b'9'] => {
                Ok(i32::from(a - b'0') * 10 + i32::from(b - b'0'))
            }
            _ => Err(INVALID),
        };
        let (hours, minutes, seconds) = match digits {
            [h] => (number(&[b'0', *h])?, 0, 0),
            [h1, h2] => (number(&[*h1, *h2])?, 0, 0),
            [h1, h2, m1, m2] | [h1, h2, b':', m1, m2] => {
                (number(&[*h1, *h2])?, number(&[*m1, *m2])?, 0)
            }
            [h1, h2, m1, m2, s1, s2] | [h1, h2, b':', m1, m2, b':', s1, s2] => (
                number(&[*h1, *h2])?,
                number(&[*m1, *m2])?,
                number(&[*s1, *s2])?,
            ),
            _ => return Err(INVALID),
        };
        let total = hours * 3600 + minutes * 60 + seconds;
        if minutes > 59 || seconds > 59 || total > 18 * 3600 {
            return Err(INVALID);
        }
        Ok(ZoneOffset {
            total_seconds: sign * total,
        })
    }

    /// `getTotalSeconds()`.
    pub fn total_seconds(self) -> i32 {
        self.total_seconds
    }

    /// `getId()`.
    pub fn id(self) -> String {
        if self.total_seconds == 0 {
            return "Z".into();
        }
        let sign = if self.total_seconds < 0 { '-' } else { '+' };
        let total = self.total_seconds.unsigned_abs();
        let mut id = format!("{sign}{:02}:{:02}", total / 3600, total / 60 % 60);
        if !total.is_multiple_of(60) {
            id += &format!(":{:02}", total % 60);
        }
        id
    }
}

impl Message for ZoneOffset {
    const TYPE: TypeRef<'static> = named!("ZoneOffset");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_string(1, &self.id());
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        ZoneOffset::of(&String::from_utf8_lossy(single_bytes(r)?))
    }
}

/// `java.time.ZoneId`, held as its normalised id.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ZoneId(Box<str>);

impl ZoneId {
    /// `ZoneId.of`, except that a region name is checked for its form only, not against a time zone database.
    pub fn of(id: &str) -> Result<ZoneId> {
        if id.len() <= 1 || id.starts_with(['+', '-']) {
            return Ok(ZoneId(ZoneOffset::of(id)?.id().into()));
        }
        let prefix = ["UTC", "GMT", "UT"].into_iter().find(|p| id.starts_with(p));
        if let Some(prefix) = prefix {
            let rest = &id[prefix.len()..];
            if rest.starts_with(['+', '-']) {
                let offset = ZoneOffset::of(rest)?;
                return Ok(ZoneId(match offset.total_seconds {
                    0 => prefix.into(),
                    _ => format!("{prefix}{}", offset.id()).into(),
                }));
            }
        }
        let region = id.starts_with(|c: char| c.is_ascii_alphabetic())
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"~/._+-".contains(&b));
        if region {
            Ok(ZoneId(id.into()))
        } else {
            Err(Error::Invalid("invalid zone id"))
        }
    }

    /// `getId()`.
    pub fn id(&self) -> &str {
        &self.0
    }
}

impl Message for ZoneId {
    const TYPE: TypeRef<'static> = named!("ZoneId");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_string(1, &self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        ZoneId::of(&String::from_utf8_lossy(single_bytes(r)?))
    }
}

/// `java.time.OffsetTime`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetTime {
    /// The time.
    pub time: LocalTime,
    /// The offset.
    pub offset: ZoneOffset,
}

impl Message for OffsetTime {
    const TYPE: TypeRef<'static> = named!("OffsetTime");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_message(1, |w| self.time.encode(w))?;
        w.write_message(2, |w| self.offset.encode(w))
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let (time, offset) = pair(r)?;
        Ok(OffsetTime { time, offset })
    }
}

/// `java.time.Period`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Period {
    /// Years.
    pub years: i32,
    /// Months.
    pub months: i32,
    /// Days.
    pub days: i32,
}

impl Message for Period {
    const TYPE: TypeRef<'static> = named!("Period");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int32(1, self.years);
        w.write_int32(2, self.months);
        w.write_int32(3, self.days);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut parts = [None; 3];
        fields(r, |tag, r| {
            let known = [varint(1), varint(2), varint(3)]
                .iter()
                .position(|&t| t == tag);
            if let Some(index) = known {
                parts[index] = Some(r.read_int32()?);
            }
            Ok(known.is_some())
        })?;
        let [years, months, days] = parts;
        Ok(Period {
            years: required(years)?,
            months: required(months)?,
            days: required(days)?,
        })
    }
}

/// `java.time.Year`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Year(pub i32);

impl Message for Year {
    const TYPE: TypeRef<'static> = named!("Year");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int32(1, self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let year = single_varint(r, 1)? as i32;
        if !(-999_999_999..=999_999_999).contains(&year) {
            return Err(Error::Invalid("year out of range"));
        }
        Ok(Year(year))
    }
}

/// `java.time.ZonedDateTime`: the instant and the zone; the local date and time follow from them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZonedDateTime {
    /// The instant.
    pub instant: Instant,
    /// The zone.
    pub zone: ZoneId,
}

impl Message for ZonedDateTime {
    const TYPE: TypeRef<'static> = named!("ZonedDateTime");

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int64(1, self.instant.seconds);
        w.write_uint32(2, self.instant.nanos);
        w.write_string(3, self.zone.id());
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let (mut seconds, mut nanos, mut zone) = (None, None, None);
        fields(r, |tag, r| {
            if tag == varint(1) {
                seconds = Some(r.read_int64()?);
            } else if tag == varint(2) {
                nanos = Some(r.read_int32()?);
            } else if tag == delimited(3) {
                zone = Some(r.read_string()?);
            } else {
                return Ok(false);
            }
            Ok(true)
        })?;
        Ok(ZonedDateTime {
            instant: Instant::of_epoch_second(required(seconds)?, i64::from(required(nanos)?))?,
            zone: ZoneId::of(&required(zone)?)?,
        })
    }
}
