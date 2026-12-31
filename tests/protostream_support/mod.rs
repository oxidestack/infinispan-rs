//! What the ProtoStream tests share: the recorded vectors, and the codecs of the classes the recorder declares
//! (`upstream-tools/protostream-vectors/gen/vectors/`).

#![allow(dead_code)]

use infinispan::protostream::types::Uuid;
use infinispan::protostream::{
    Error, Message, Result, TagReader, TagWriter, TypeRef, UnknownFieldSet,
};

/// The tab-separated rows of `tests/vectors/protostream_<name>.tsv`.
pub fn rows(name: &str) -> Vec<Vec<String>> {
    let path = format!(
        "{}/tests/vectors/protostream_{name}.tsv",
        env!("CARGO_MANIFEST_DIR")
    );
    let text = std::fs::read_to_string(path).unwrap();
    let rows: Vec<Vec<String>> = text
        .lines()
        .filter(|l| !l.starts_with('#'))
        .map(|l| l.split('\t').map(str::to_owned).collect())
        .collect();
    assert!(!rows.is_empty(), "no vectors in {name}");
    rows
}

pub fn unhex(text: &str) -> Vec<u8> {
    if text == "-" {
        return Vec::new();
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

pub fn hex(bytes: &[u8]) -> String {
    if bytes.is_empty() {
        return "-".into();
    }
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// `vectors.Named`: a message without a type id.
#[derive(Debug, Default, PartialEq)]
pub struct Named {
    pub label: Option<String>,
}

impl Message for Named {
    const TYPE: TypeRef<'static> = TypeRef::Name(std::borrow::Cow::Borrowed("vectors.Named"));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        if let Some(label) = &self.label {
            w.write_string(1, label);
        }
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut named = Named::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x0a => named.label = Some(r.read_string()?.into_owned()),
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(named)
    }
}

/// `vectors.Sample`, its codec written as ProtoStream's processor generates it for a proto3 schema with
/// `allowNullFields`.
#[derive(Debug, Default)]
pub struct Sample {
    text: Option<String>,
    boxed_int: Option<i32>,
    plain_int: i32,
    boxed_long: Option<i64>,
    flag: bool,
    boxed_flag: Option<bool>,
    blob: Option<Vec<u8>>,
    id: Option<Uuid>,
    color: Option<i32>,
    names: Vec<String>,
    sessions: Vec<(String, Option<Uuid>)>,
    ratio: f64,
    signed: i64,
    unknown: UnknownFieldSet,
}

impl Message for Sample {
    const TYPE: TypeRef<'static> = TypeRef::Id(70002);

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        if let Some(v) = &self.text {
            w.write_string(1, v);
        }
        if let Some(v) = self.boxed_int {
            w.write_int32(2, v);
        }
        w.write_int32(3, self.plain_int);
        if let Some(v) = self.boxed_long {
            w.write_int64(4, v);
        }
        w.write_bool(5, self.flag);
        if let Some(v) = self.boxed_flag {
            w.write_bool(6, v);
        }
        if let Some(v) = &self.blob {
            w.write_bytes(7, v);
        }
        if let Some(v) = &self.id {
            w.write_message(8, |w| v.encode(w))?;
        }
        if let Some(v) = self.color {
            w.write_enum(9, v);
        }
        for name in &self.names {
            w.write_string(10, name);
        }
        for (key, value) in &self.sessions {
            let value = value.ok_or(Error::Invalid("a null map value cannot be written"))?;
            w.write_message(11, |w| {
                w.write_string(1, key);
                w.write_message(2, |w| value.encode(w))
            })?;
        }
        w.write_double(12, self.ratio);
        w.write_sint64(13, self.signed);
        self.unknown.write_to(w);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut s = Sample::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x0a => s.text = Some(r.read_string()?.into_owned()),
                0x10 => s.boxed_int = Some(r.read_int32()?),
                0x18 => s.plain_int = r.read_int32()?,
                0x20 => s.boxed_long = Some(r.read_int64()?),
                0x28 => s.flag = r.read_bool()?,
                0x30 => s.boxed_flag = Some(r.read_bool()?),
                0x3a => s.blob = Some(r.read_bytes()?.to_vec()),
                0x42 => s.id = Some(r.read_message(Uuid::decode)?),
                0x48 => {
                    let number = r.read_enum()?;
                    // Upstream's generated code fails on a number the enum does not declare.
                    if !(0..=1).contains(&number) {
                        return Err(Error::Invalid("unknown Color value"));
                    }
                    s.color = Some(number);
                }
                0x52 => s.names.push(r.read_string()?.into_owned()),
                0x5a => {
                    let (key, value) = r.read_message(|r| {
                        let (mut key, mut value) = (String::new(), None);
                        let mut tag = r.read_tag()?;
                        if tag == 0x0a {
                            key = r.read_string()?.into_owned();
                            tag = r.read_tag()?;
                        }
                        if tag == 0x12 {
                            value = Some(r.read_message(Uuid::decode)?);
                        }
                        Ok((key, value))
                    })?;
                    match s.sessions.iter_mut().find(|(k, _)| *k == key) {
                        Some(entry) => entry.1 = value,
                        None => s.sessions.push((key, value)),
                    }
                }
                0x61 => s.ratio = r.read_double()?,
                0x68 => s.signed = r.read_sint64()?,
                tag => {
                    if !s.unknown.read_single_field(tag, r)? {
                        break;
                    }
                }
            }
        }
        Ok(s)
    }
}

/// ProtoStream's `domain.User.Gender`, by number.
pub const MALE: i32 = 0;
/// ProtoStream's `domain.User.Gender`, by number.
pub const FEMALE: i32 = 1;

/// The type name of ProtoStream's `domain.User.Gender`.
pub const GENDER: TypeRef<'static> = TypeRef::Name(std::borrow::Cow::Borrowed(
    "sample_bank_account.User.Gender",
));

/// The fields of ProtoStream's `domain.Address` its tests set.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Address {
    pub street: String,
    pub post_code: String,
    pub number: i32,
}

impl Message for Address {
    const TYPE: TypeRef<'static> = TypeRef::Name(std::borrow::Cow::Borrowed(
        "sample_bank_account.User.Address",
    ));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_string(1, &self.street);
        w.write_string(2, &self.post_code);
        w.write_int32(3, self.number);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut address = Address::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x0a => address.street = r.read_string()?.into_owned(),
                0x12 => address.post_code = r.read_string()?.into_owned(),
                0x18 => address.number = r.read_int32()?,
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(address)
    }
}

/// The fields of ProtoStream's `domain.User` its tests set, at their upstream numbers.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct User {
    pub id: i32,
    pub account_ids: Vec<i32>,
    pub name: String,
    pub surname: String,
    pub addresses: Vec<Address>,
    pub gender: i32,
}

impl User {
    pub fn new(id: i32, name: &str, surname: &str) -> User {
        User {
            id,
            account_ids: vec![1, 3],
            name: name.into(),
            surname: surname.into(),
            addresses: vec![Address {
                street: "Old Street".into(),
                post_code: "XYZ42".into(),
                number: -12,
            }],
            gender: MALE,
        }
    }
}

impl Message for User {
    const TYPE: TypeRef<'static> =
        TypeRef::Name(std::borrow::Cow::Borrowed("sample_bank_account.User"));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int32(1, self.id);
        for &account in &self.account_ids {
            w.write_int32(2, account);
        }
        w.write_string(3, &self.name);
        w.write_string(4, &self.surname);
        for address in &self.addresses {
            w.write_message(6, |w| address.encode(w))?;
        }
        w.write_enum(8, self.gender);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut user = User::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x08 => user.id = r.read_int32()?,
                0x10 => user.account_ids.push(r.read_int32()?),
                0x1a => user.name = r.read_string()?.into_owned(),
                0x22 => user.surname = r.read_string()?.into_owned(),
                0x32 => user.addresses.push(r.read_message(Address::decode)?),
                0x40 => user.gender = r.read_enum()?,
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(user)
    }
}
