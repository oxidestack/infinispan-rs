//! An application's schema: the ProtoStream types it puts in a cache and the operations it ships to other nodes,
//! each under its type id. It is what `SerializationContextInitializer`s register in the user
//! `SerializationContext` (`marshall/protostream/impl/SerializationContextRegistryImpl.java`, core 15.0.19.Final),
//! with the part Java takes from the classes themselves: `apply`, `test`, `accept`, `equals` and `hashCode`.
//!
//! A node reads a type only if it registered it, and answers any other with the text of Java's
//! `SerializationContext`. Each registration is a [`Message`] codec:
//!
//! ```
//! use infinispan::commands::object::{CacheObject, UserValue};
//! use infinispan::marshall::schema::{BiFunction, Schema};
//! use infinispan::marshall::Result;
//! use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
//!
//! struct Put(String);
//!
//! impl Message for Put {
//!     const TYPE: TypeRef<'static> = TypeRef::Id(100_000);
//!     fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
//!         w.write_string(1, &self.0);
//!         Ok(())
//!     }
//!     fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
//!         let mut name = String::new();
//!         loop {
//!             match r.read_tag()? {
//!                 0 => return Ok(Put(name)),
//!                 10 => name = r.read_string()?.into_owned(),
//!                 tag => _ = r.skip_field(tag)?,
//!             }
//!         }
//!     }
//! }
//!
//! impl BiFunction for Put {
//!     fn apply(&self, _key: &CacheObject, _value: Option<&CacheObject>) -> Result<Option<CacheObject>> {
//!         Ok(Some(CacheObject::string(&self.0)))
//!     }
//! }
//!
//! let mut schema = Schema::default();
//! schema.bi_function::<Put>().unwrap();
//! let wire = UserValue::of(&Put("v".into())).unwrap();
//! let function = schema.read_bi_function(&wire).unwrap();
//! assert_eq!(function.apply(&CacheObject::Null, None).unwrap(), Some(CacheObject::string("v")));
//! ```

use crate::cache::encoder_cache::Cache;
use crate::commands::stream::StreamItem;
use crate::topology::support::BoxFuture;
use crate::ch::java_util::uuid_hash_code;
use crate::protostream::types::Uuid;
use std::any::TypeId;
use std::collections::HashMap;
use std::fmt;

use super::error::{Error, Result};
use crate::commands::object::{CacheObject, UserValue};
use crate::manager::CacheManager;
use crate::topology::messages::Throwable;
use crate::protostream::wrapped::{TypeRef, Value};
use crate::protostream::{self, Message};

/// `java.util.function.Function` of an application, such as a mapper.
pub trait Function: Send + Sync {
    /// `apply(value)`.
    fn apply(&self, value: &CacheObject) -> Result<CacheObject>;
}

/// `java.util.function.BiFunction` of an application, what `compute` ships to the owners.
pub trait BiFunction: Send + Sync {
    /// `apply(key, value)`: the new value, or `None` to remove the entry.
    fn apply(&self, key: &CacheObject, value: Option<&CacheObject>) -> Result<Option<CacheObject>>;
}

/// `java.util.function.Predicate` of an application.
pub trait Predicate: Send + Sync {
    /// `test(value)`.
    fn test(&self, value: &CacheObject) -> Result<bool>;
}

/// `Predicate<Map.Entry>` of an application: the `filter` of a stream over a cache's entries.
pub trait EntryPredicate: Send + Sync {
    /// `test(entry)`.
    fn test_entry(&self, key: &CacheObject, value: &CacheObject) -> Result<bool>;
}

/// `Function<Map.Entry, R>` of an application: the `map` of a stream over a cache's entries.
pub trait EntryFunction: Send + Sync {
    /// `apply(entry)`.
    fn apply_entry(&self, key: &CacheObject, value: &CacheObject) -> Result<CacheObject>;
}

/// `java.util.function.Consumer` of an application.
pub trait Consumer: Send + Sync {
    /// `accept(value)`.
    fn accept(&self, value: &CacheObject) -> Result<()>;
}

/// `Function<EmbeddedCacheManager, ?>` of an application, what the cluster executor runs on each member it is
/// submitted to. It may block.
pub trait ManagerFunction: Send + Sync {
    /// `apply(manager)`: the value the submitter is answered with.
    fn apply(&self, manager: &CacheManager) -> std::result::Result<CacheObject, Throwable>;
}

/// `Runnable` of an application, submitted to the cluster executor. It may block.
pub trait Runnable: Send + Sync {
    /// `run()`, with the manager of the node it runs on.
    fn run(&self, manager: &CacheManager) -> std::result::Result<(), Throwable>;
}

/// `Function<R, Stream<S>>` of an application: the `flatMap` of a stream, after a `map`.
pub trait FlatMapper: Send + Sync {
    /// `apply(value)`: the values the stream continues with.
    fn apply(&self, value: &CacheObject) -> Result<Vec<CacheObject>>;
}

/// `java.util.function.BiConsumer<Cache, R>` of an application: what a stream's `forEach` runs, with the cache, on the
/// member that holds the result.
pub trait CacheConsumer: Send + Sync {
    /// `accept(cache, result)`.
    fn accept<'a>(&'a self, cache: &'a Cache, item: &'a StreamItem) -> BoxFuture<'a, Result<()>>;
}

type Read<T> = fn(&[u8]) -> Result<Box<T>>;
type Equals = fn(&[u8], &[u8]) -> bool;
type HashCode = fn(&[u8]) -> Result<i32>;

#[derive(Clone, Copy, Default)]
struct Registration {
    /// The codec's Rust type, which a type id belongs to.
    class: Option<TypeId>,
    function: Option<Read<dyn Function>>,
    bi_function: Option<Read<dyn BiFunction>>,
    predicate: Option<Read<dyn Predicate>>,
    consumer: Option<Read<dyn Consumer>>,
    manager_function: Option<Read<dyn ManagerFunction>>,
    runnable: Option<Read<dyn Runnable>>,
    cache_consumer: Option<Read<dyn CacheConsumer>>,
    flat_mapper: Option<Read<dyn FlatMapper>>,
    group_and_count: bool,
    entry_predicate: Option<Read<dyn EntryPredicate>>,
    entry_function: Option<Read<dyn EntryFunction>>,
    equals: Option<Equals>,
    hash_code: Option<HashCode>,
}

fn invalid(e: protostream::Error) -> Error {
    Error::Malformed(e.to_string())
}

fn body_of<M: Message>(body: &[u8]) -> Result<M> {
    M::from_bytes(body).map_err(invalid)
}

/// `SerializationContext`'s refusal of an unregistered type id, or of an unregistered type name.
fn unknown(ty: &TypeRef<'_>) -> Error {
    Error::UnknownType(match ty {
        TypeRef::Id(id) => format!("Unknown type id : {id}"),
        TypeRef::Name(name) => format!("No marshaller registered for Protobuf type {name}"),
    })
}

/// The types every user `SerializationContext` has: ProtoStream's common Java types and `NullValue`.
fn built_in(ty: &TypeRef<'_>) -> bool {
    match ty {
        // `NullValue`, `UUID`, `BitSet`
        TypeRef::Id(id) => matches!(id, 128 | 1005 | 1013),
        TypeRef::Name(name) => name.starts_with("org.infinispan.protostream.commons."),
    }
}

/// The type and body of the message `value` holds.
fn open(value: &[u8]) -> Result<(TypeRef<'_>, std::borrow::Cow<'_, [u8]>)> {
    match Value::from_bytes(value).map_err(invalid)? {
        Value::Message { ty, body } => Ok((ty, body)),
        other => Err(Error::Malformed(format!("not a message: {other:?}"))),
    }
}

impl UserValue {
    /// The user object `message`, as a ProtoStream user marshaller writes it.
    pub fn of<M: Message>(message: &M) -> protostream::Result<Self> {
        Ok(Self::new(message.to_value()?.to_bytes()))
    }

    /// The message this object is, if it is an `M`.
    pub fn message<M: Message>(&self) -> Result<M> {
        let (ty, body) = open(self.bytes())?;
        if ty != M::TYPE {
            return Err(Error::Malformed(format!("the message is of type {ty:?}, not {:?}", M::TYPE)));
        }
        body_of(&body)
    }
}

/// The registry of an application's types and operations. Fill it before the caches start and share it in
/// [`CacheConfig::schema`](crate::cache::write_pipeline::CacheConfig::schema).
#[derive(Clone, Default)]
pub struct Schema {
    types: HashMap<TypeRef<'static>, Registration>,
}

impl fmt::Debug for Schema {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.types.keys()).finish()
    }
}

impl Schema {
    /// Registering a type again adds the roles, as its Java class has all its interfaces at once
    /// (`registerMarshaller` replaces the same class's marshaller); another type may not take its type id.
    fn add<M: Message + 'static>(&mut self, mut registration: Registration) -> Result<()> {
        registration.class = Some(TypeId::of::<M>());
        if let Some(old) = self.types.get(&M::TYPE) {
            if old.class != registration.class {
                return Err(Error::Malformed(format!("type {:?} is already used by another codec", M::TYPE)));
            }
            registration.function = registration.function.or(old.function);
            registration.bi_function = registration.bi_function.or(old.bi_function);
            registration.predicate = registration.predicate.or(old.predicate);
            registration.consumer = registration.consumer.or(old.consumer);
            registration.manager_function = registration.manager_function.or(old.manager_function);
            registration.runnable = registration.runnable.or(old.runnable);
            registration.cache_consumer = registration.cache_consumer.or(old.cache_consumer);
            registration.flat_mapper = registration.flat_mapper.or(old.flat_mapper);
            registration.group_and_count |= old.group_and_count;
            registration.entry_predicate = registration.entry_predicate.or(old.entry_predicate);
            registration.entry_function = registration.entry_function.or(old.entry_function);
            registration.equals = registration.equals.or(old.equals);
            registration.hash_code = registration.hash_code.or(old.hash_code);
        }
        self.types.insert(M::TYPE, registration);
        Ok(())
    }

    /// A message whose class keeps `Object`'s `equals`: only the very same instance is equal to it.
    pub fn message<M: Message + 'static>(&mut self) -> Result<()> {
        self.add::<M>(Registration::default())
    }

    /// A message whose class has an `equals`, which conditional writes compare values with.
    pub fn comparable<M: Message + PartialEq + 'static>(&mut self) -> Result<()> {
        self.add::<M>(Registration { equals: Some(equals::<M>), ..Registration::default() })
    }

    /// A message used as a key: `hash_code` is its Java class's `hashCode`, which decides the segment.
    pub fn key<M: Message + PartialEq + JavaHashCode + 'static>(&mut self) -> Result<()> {
        self.add::<M>(Registration {
            equals: Some(equals::<M>),
            hash_code: Some(|body| Ok(body_of::<M>(body)?.java_hash_code())),
            ..Registration::default()
        })
    }

    /// A shipped [`Function`].
    pub fn function<F: Message + Function + 'static>(&mut self) -> Result<()> {
        self.add::<F>(Registration { function: Some(|body| Ok(Box::new(body_of::<F>(body)?))), ..Registration::default() })
    }

    /// A shipped [`BiFunction`].
    pub fn bi_function<F: Message + BiFunction + 'static>(&mut self) -> Result<()> {
        self.add::<F>(Registration { bi_function: Some(|body| Ok(Box::new(body_of::<F>(body)?))), ..Registration::default() })
    }

    /// A shipped [`Predicate`].
    pub fn predicate<P: Message + Predicate + 'static>(&mut self) -> Result<()> {
        self.add::<P>(Registration { predicate: Some(|body| Ok(Box::new(body_of::<P>(body)?))), ..Registration::default() })
    }

    /// A shipped [`Consumer`].
    pub fn consumer<C: Message + Consumer + 'static>(&mut self) -> Result<()> {
        self.add::<C>(Registration { consumer: Some(|body| Ok(Box::new(body_of::<C>(body)?))), ..Registration::default() })
    }

    /// A shipped [`ManagerFunction`].
    pub fn manager_function<F: Message + ManagerFunction + 'static>(&mut self) -> Result<()> {
        self.add::<F>(Registration { manager_function: Some(|body| Ok(Box::new(body_of::<F>(body)?))), ..Registration::default() })
    }

    /// A shipped [`Runnable`].
    pub fn runnable<R: Message + Runnable + 'static>(&mut self) -> Result<()> {
        self.add::<R>(Registration { runnable: Some(|body| Ok(Box::new(body_of::<R>(body)?))), ..Registration::default() })
    }

    /// A shipped [`CacheConsumer`].
    pub fn cache_consumer<C: Message + CacheConsumer + 'static>(&mut self) -> Result<()> {
        self.add::<C>(Registration { cache_consumer: Some(|body| Ok(Box::new(body_of::<C>(body)?))), ..Registration::default() })
    }

    /// A shipped [`FlatMapper`].
    pub fn flat_mapper<F: Message + FlatMapper + 'static>(&mut self) -> Result<()> {
        self.add::<F>(Registration { flat_mapper: Some(|body| Ok(Box::new(body_of::<F>(body)?))), ..Registration::default() })
    }

    /// A shipped `Supplier` of `Collectors.groupingBy(identity(), counting())`, what a stream's `collect` counts with.
    pub fn group_and_count<S: Message + 'static>(&mut self) -> Result<()> {
        self.add::<S>(Registration { group_and_count: true, ..Registration::default() })
    }

    /// A shipped [`EntryPredicate`].
    pub fn entry_predicate<P: Message + EntryPredicate + 'static>(&mut self) -> Result<()> {
        self.add::<P>(Registration { entry_predicate: Some(|body| Ok(Box::new(body_of::<P>(body)?))), ..Registration::default() })
    }

    /// A shipped [`EntryFunction`].
    pub fn entry_function<F: Message + EntryFunction + 'static>(&mut self) -> Result<()> {
        self.add::<F>(Registration { entry_function: Some(|body| Ok(Box::new(body_of::<F>(body)?))), ..Registration::default() })
    }

    /// Refuses a user object this node cannot read, as Java does when the request that carries it arrives: its
    /// message and enum types, those of a container's elements included, must be registered or ProtoStream's own.
    /// An empty schema refuses nothing: the cache then carries user objects as bytes, whatever wrote them.
    pub fn check(&self, value: &UserValue) -> Result<()> {
        if self.types.is_empty() {
            return Ok(());
        }
        self.check_wrapped(&Value::from_bytes(value.bytes()).map_err(invalid)?)
    }

    fn check_wrapped(&self, value: &Value<'_>) -> Result<()> {
        match value {
            Value::Message { ty, .. } | Value::Enum { ty, .. } if !built_in(ty) && !self.types.contains_key(ty) => Err(unknown(ty)),
            Value::Container(c) => c.elements.iter().try_for_each(|e| self.check_wrapped(e)),
            _ => Ok(()),
        }
    }

    /// The registration of the message `value` holds, with its body.
    fn resolve<'a>(&self, value: &'a UserValue) -> Result<(Registration, std::borrow::Cow<'a, [u8]>)> {
        let (ty, body) = open(value.bytes())?;
        match self.types.get(&ty) {
            Some(r) => Ok((*r, body)),
            None => Err(unknown(&ty)),
        }
    }

    fn read<T: ?Sized>(&self, value: &UserValue, role: fn(Registration) -> Option<Read<T>>, what: &str) -> Result<Box<T>> {
        let (registration, body) = self.resolve(value)?;
        let read = role(registration).ok_or_else(|| Error::Malformed(format!("the type is not a {what}")))?;
        read(&body)
    }

    /// The function `value` is.
    pub fn read_function(&self, value: &UserValue) -> Result<Box<dyn Function>> {
        self.read(value, |r| r.function, "Function")
    }

    /// The bi-function `value` is.
    pub fn read_bi_function(&self, value: &UserValue) -> Result<Box<dyn BiFunction>> {
        self.read(value, |r| r.bi_function, "BiFunction")
    }

    /// The consumer with a cache `value` is.
    pub fn read_cache_consumer(&self, value: &UserValue) -> Result<Box<dyn CacheConsumer>> {
        self.read(value, |r| r.cache_consumer, "BiConsumer")
    }

    /// The flat mapper `value` is.
    pub fn read_flat_mapper(&self, value: &UserValue) -> Result<Box<dyn FlatMapper>> {
        self.read(value, |r| r.flat_mapper, "Function")
    }

    /// Fails unless `value` is a registered supplier of [`Self::group_and_count`].
    pub fn check_group_and_count(&self, value: &UserValue) -> Result<()> {
        let (ty, _) = open(value.bytes())?;
        match self.types.get(&ty) {
            Some(r) if r.group_and_count => Ok(()),
            Some(_) => Err(Error::Malformed(format!("{ty:?} is not a registered Supplier"))),
            None => Err(unknown(&ty)),
        }
    }

    /// The predicate `value` is.
    pub fn read_predicate(&self, value: &UserValue) -> Result<Box<dyn Predicate>> {
        self.read(value, |r| r.predicate, "Predicate")
    }

    /// The consumer `value` is.
    pub fn read_consumer(&self, value: &UserValue) -> Result<Box<dyn Consumer>> {
        self.read(value, |r| r.consumer, "Consumer")
    }

    /// The manager function `value` is.
    pub fn read_manager_function(&self, value: &UserValue) -> Result<Box<dyn ManagerFunction>> {
        self.read(value, |r| r.manager_function, "Function")
    }

    /// The runnable `value` is.
    pub fn read_runnable(&self, value: &UserValue) -> Result<Box<dyn Runnable>> {
        self.read(value, |r| r.runnable, "Runnable")
    }

    /// The entry predicate `value` is.
    pub fn read_entry_predicate(&self, value: &UserValue) -> Result<Box<dyn EntryPredicate>> {
        self.read(value, |r| r.entry_predicate, "Predicate of entries")
    }

    /// The entry function `value` is.
    pub fn read_entry_function(&self, value: &UserValue) -> Result<Box<dyn EntryFunction>> {
        self.read(value, |r| r.entry_function, "Function of entries")
    }

    /// The Java `hashCode` of the key `value`.
    pub fn java_hash_code(&self, value: &UserValue) -> Result<i32> {
        let (ty, body) = open(value.bytes())?;
        // ProtoStream's own `UUID` needs no registration
        if ty == Uuid::TYPE {
            return Ok(body_of::<Uuid>(&body)?.java_hash_code());
        }
        let registration = self.types.get(&ty).ok_or_else(|| unknown(&ty))?;
        let hash_code = registration.hash_code.ok_or_else(|| Error::Malformed("the type is not registered as a key".into()))?;
        hash_code(&body)
    }

    /// `equals` of two distinct instances of registered messages; `None` when `a` is not one with an `equals`.
    pub fn equals(&self, a: &UserValue, b: &UserValue) -> Option<bool> {
        if self.types.is_empty() {
            return None;
        }
        let (ty, a) = open(a.bytes()).ok()?;
        let equals = self.types.get(&ty)?.equals?;
        Some(matches!(open(b.bytes()), Ok((other, b)) if other == ty && equals(&a, &b)))
    }
}

/// `Object.hashCode()` of a key's Java class.
pub trait JavaHashCode {
    /// The value Java computes, from the same fields.
    fn java_hash_code(&self) -> i32;
}

impl JavaHashCode for Uuid {
    fn java_hash_code(&self) -> i32 {
        uuid_hash_code(self.most_significant_bits as i64, self.least_significant_bits as i64)
    }
}

fn equals<M: Message + PartialEq>(a: &[u8], b: &[u8]) -> bool {
    matches!((body_of::<M>(a), body_of::<M>(b)), (Ok(a), Ok(b)) if a == b)
}
