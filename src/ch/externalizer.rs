//! `DefaultConsistentHash.Externalizer` (core 15.0.19.Final): the segment count, the number of owners,
//! the members, the capacity factors as a `float[]`, then each segment's owners as indices into the
//! members.

use super::default_consistent_hash::DefaultConsistentHash;
use crate::marshall::error::{Error, Result};
use crate::marshall::global::{self, Value};
use crate::marshall::primitives::PrimitiveValue;
use crate::statetransfer::int_set::MAX_SEGMENTS;
use crate::topology::wire::{ID_DEFAULT_CONSISTENT_HASH, ID_NULL, ObjectInput, ObjectOutput, Reusable, require_members};

impl ObjectOutput {
    /// `writeObject(DefaultConsistentHash)`.
    pub fn write_default_consistent_hash(&mut self, ch: &DefaultConsistentHash) {
        self.write_internal_header(ID_DEFAULT_CONSISTENT_HASH);
        self.write_reusable(Reusable::Dch(Box::new(ch.clone())), true, |o| {
            o.w.write_int(ch.num_segments() as i32);
            o.w.write_int(ch.num_owners());
            o.write_address_list(ch.members());
            match ch.capacity_factor_array() {
                None => o.write_null(),
                Some(cf) => {
                    global::write_nullable(&mut o.w, &Value::Primitive(PrimitiveValue::FloatArray(cf.to_vec())));
                }
            }
            for s in 0..ch.num_segments() {
                let owners = ch.locate_owners_for_segment(s);
                o.w.write_int(owners.len() as i32);
                for &i in owners.indices() {
                    o.w.write_int(i as i32);
                }
            }
        });
    }
}

impl ObjectInput<'_> {
    /// `readObject()` for a `DefaultConsistentHash`. Malformed counts and owner indices are errors.
    pub fn read_default_consistent_hash(&mut self) -> Result<DefaultConsistentHash> {
        self.expect_internal(ID_DEFAULT_CONSISTENT_HASH, "DefaultConsistentHash header")?;
        match self.read_reusable(true, |o| Ok(Reusable::Dch(Box::new(read_body(o)?))))? {
            Reusable::Dch(c) => Ok(*c),
            _ => Err(Error::Malformed("back-reference is not a DefaultConsistentHash".into())),
        }
    }
}

fn read_body(o: &mut ObjectInput<'_>) -> Result<DefaultConsistentHash> {
    let malformed = |what: &str| Error::Malformed(what.into());
    let num_segments = o.r.read_int()?;
    let num_owners = o.r.read_int()?;
    let members = o.read_address_list()?;
    require_members(&members)?;
    let mut peek = o.r;
    let capacity_factors = if peek.read_unsigned_byte()? == ID_NULL {
        o.r.read_unsigned_byte()?;
        None
    } else {
        match global::read_nullable(&mut o.r)? {
            Value::Primitive(PrimitiveValue::FloatArray(cf)) if cf.len() == members.len() => Some(cf.into()),
            _ => return Err(malformed("capacity factors are not a float[] as long as the members")),
        }
    };
    // Every segment takes at least 8 bytes, so a count beyond that is refused before it is allocated.
    let most = (o.r.remaining() / 8).min(MAX_SEGMENTS as usize);
    if num_owners < 1 || num_segments < 1 || num_segments as usize > most {
        return Err(malformed("bad segment or owner count"));
    }
    let mut segments = Vec::with_capacity(num_segments as usize);
    for _ in 0..num_segments {
        let size = o.r.read_int()?;
        if size < 1 || size as usize > members.len() {
            return Err(malformed("bad segment owner count"));
        }
        let mut owners = Vec::with_capacity(size as usize);
        for _ in 0..size {
            let index = o.r.read_int()?;
            if index < 0 || index as usize >= members.len() {
                return Err(malformed("segment owner index out of range"));
            }
            owners.push(index as u32);
        }
        segments.push(owners);
    }
    Ok(DefaultConsistentHash::from_indices(num_owners, members.into(), capacity_factors, segments.into_iter()))
}
