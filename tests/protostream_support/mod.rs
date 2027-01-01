//! What the ProtoStream tests share: the recorded vectors, and the codecs of the classes the recorder declares
//! (`upstream-tools/protostream-vectors/gen/vectors/`).

#![allow(dead_code)]

use infinispan::protostream::types::Uuid;
use infinispan::protostream::wrapped::Value;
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
    pub commercial: bool,
}

impl Message for Address {
    const TYPE: TypeRef<'static> = TypeRef::Name(std::borrow::Cow::Borrowed(
        "sample_bank_account.User.Address",
    ));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_string(1, &self.street);
        w.write_string(2, &self.post_code);
        w.write_int32(3, self.number);
        w.write_bool(4, self.commercial);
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
                0x20 => address.commercial = r.read_bool()?,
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
                commercial: false,
            }],
            gender: MALE,
        }
    }
}

impl Message for User {
    /// `@TypeId(100042)` in `sample_bank_account/bank.proto`.
    const TYPE: TypeRef<'static> = TypeRef::Id(100_042);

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

/// One of the byte forms `vectors.Upstream` records for the inputs of ProtoStream's own tests.
pub fn upstream(name: &str) -> Vec<u8> {
    let row = rows("upstream").into_iter().find(|row| row[0] == name);
    unhex(&row.unwrap_or_else(|| panic!("no vector {name}"))[1])
}

/// A message body wrapped under a type name.
pub fn wrap(name: &str, body: Vec<u8>) -> Vec<u8> {
    Value::Message {
        ty: TypeRef::Name(name.into()),
        body: body.into(),
    }
    .to_bytes()
}

/// The body of a wrapped message, which must be named `ty`.
pub fn unwrap(bytes: &[u8], ty: TypeRef<'_>) -> Vec<u8> {
    match Value::from_bytes(bytes).unwrap() {
        Value::Message { ty: found, body } => {
            assert_eq!(found, ty);
            body.into_owned()
        }
        other => panic!("not a message: {other:?}"),
    }
}

/// ProtoStream's `domain.Account.Currency.USD`, by number.
pub const USD: i32 = 2;
/// ProtoStream's `domain.Account.Currency.BRL`, by number.
pub const BRL: i32 = 3;

/// ProtoStream's `domain.Account.Limits`, as `LimitsMarshaller` writes it.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Limits {
    pub max_daily: f64,
    pub max_transaction: f64,
    pub payees: Vec<String>,
}

impl Message for Limits {
    const TYPE: TypeRef<'static> = TypeRef::Name(std::borrow::Cow::Borrowed(
        "sample_bank_account.Account.Limits",
    ));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_double(1, self.max_daily);
        w.write_double(2, self.max_transaction);
        for payee in &self.payees {
            w.write_string(3, payee);
        }
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut limits = Limits::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x09 => limits.max_daily = r.read_double()?,
                0x11 => limits.max_transaction = r.read_double()?,
                0x1a => limits.payees.push(r.read_string()?.into_owned()),
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(limits)
    }
}

/// ProtoStream's `domain.Account`, as `AccountMarshaller` writes it. The date is its epoch milliseconds.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Account {
    pub id: i32,
    pub description: String,
    pub creation_date: u64,
    pub limits: Option<Limits>,
    pub hard_limits: Option<Limits>,
    pub blurb: Vec<Vec<u8>>,
    pub currencies: Vec<i32>,
}

impl Message for Account {
    const TYPE: TypeRef<'static> =
        TypeRef::Name(std::borrow::Cow::Borrowed("sample_bank_account.Account"));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        w.write_int32(1, self.id);
        w.write_string(2, &self.description);
        w.write_fixed64(3, self.creation_date);
        if let Some(limits) = &self.limits {
            w.write_message(4, |w| limits.encode(w))?;
        }
        if let Some(limits) = &self.hard_limits {
            w.write_message(5, |w| limits.encode(w))?;
        }
        for blurb in &self.blurb {
            w.write_bytes(6, blurb);
        }
        for &currency in &self.currencies {
            w.write_enum(7, currency);
        }
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut account = Account::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x08 => account.id = r.read_int32()?,
                0x12 => account.description = r.read_string()?.into_owned(),
                0x19 => account.creation_date = r.read_fixed64()?,
                0x22 => account.limits = Some(r.read_message(Limits::decode)?),
                0x2a => account.hard_limits = Some(r.read_message(Limits::decode)?),
                0x32 => account.blurb.push(r.read_bytes()?.to_vec()),
                0x38 => account.currencies.push(r.read_enum()?),
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(account)
    }
}

/// The class `X` of `FullBufferReadTest` and `SerializationContextImplTest`, in either of their schemas.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct X {
    pub f1: Option<i32>,
    pub f2: Option<i64>,
}

impl Message for X {
    const TYPE: TypeRef<'static> = TypeRef::Name(std::borrow::Cow::Borrowed("test.X"));

    fn encode(&self, w: &mut TagWriter) -> Result<()> {
        if let Some(v) = self.f1 {
            w.write_int32(1, v);
        }
        if let Some(v) = self.f2 {
            w.write_int64(2, v);
        }
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> Result<Self> {
        let mut x = X::default();
        loop {
            match r.read_tag()? {
                0 => break,
                0x08 => x.f1 = Some(r.read_int32()?),
                0x10 => x.f2 = Some(r.read_int64()?),
                tag => {
                    if !r.skip_field(tag)? {
                        break;
                    }
                }
            }
        }
        Ok(x)
    }
}
