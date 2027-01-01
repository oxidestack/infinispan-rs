//! Exceptions as `ThrowableExternalizer` writes them (`marshall/exts/ThrowableExternalizer.java:50-295`,
//! externalizer id 146): a `short` number for the exception's class, then what that class carries, which for most is
//! the message, the cause (another exception, or null) and the suppressed exceptions. Stack traces stay behind.
//! `WriteSkewException` (25) exists in transactions only and is not modelled.

use std::borrow::Cow;

use super::wire::{ID_INTERNAL, ID_NULL, ObjectInput, ObjectOutput};
use crate::marshall::error::{Error, Result};
use crate::marshall::marshall_util::{marshall_size, marshall_string, unmarshall_size, unmarshall_string};

/// The externalizer id of `ThrowableExternalizer`.
pub const ID_EXCEPTIONS: u8 = 146;

/// `org.infinispan.commons.TimeoutException`: not the `java.util.concurrent.TimeoutException`
/// the externalizer numbers (23), so it is written by name.
pub const TIMEOUT_EXCEPTION: &str = "org.infinispan.commons.TimeoutException";

/// How deep causes and suppressed exceptions may nest in a value read: the reader recurses per level.
const MAX_DEPTH: u32 = 32;
/// How many exceptions one response may hold. An exception takes a few bytes on the wire and many more in memory.
const MAX_THROWABLES: u32 = 1024;

/// The class of an exception, as `ThrowableExternalizer` numbers it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExceptionKind {
    /// `AllOwnersLostException` (0): carries nothing.
    AllOwnersLost,
    /// `AvailabilityException` (1).
    Availability,
    /// `CacheConfigurationException` (2).
    CacheConfiguration,
    /// `CacheException` (3).
    CacheException,
    /// `CacheListenerException` (4).
    CacheListener,
    /// `CacheUnreachableException` (5): message only.
    CacheUnreachable,
    /// `CacheJoinException` (6).
    CacheJoinException,
    /// `ConcurrentChangeException` (7): carries nothing.
    ConcurrentChange,
    /// `ContainerFullException` (8): message only.
    ContainerFull,
    /// `DeadlockDetectedException` (9): message only.
    DeadlockDetected,
    /// `EmbeddedCacheManagerStartupException` (10).
    CacheManagerStartup,
    /// `EncodingException` (11).
    Encoding,
    /// `IncorrectListenerException` (12): message only.
    IncorrectListener,
    /// `IllegalLifecycleStateException` (13).
    IllegalLifecycleState,
    /// `InvalidCacheUsageException` (14).
    InvalidCacheUsage,
    /// `InvalidTransactionException` (15).
    InvalidTransaction,
    /// `MarshallingException` (16).
    Marshalling,
    /// `OutdatedTopologyException` (18): `true` for `RETRY_SAME_TOPOLOGY` (`topologyIdDelta == 0`).
    OutdatedTopology {
        /// Whether the command is retried in the same topology.
        retry_same_topology: bool,
    },
    /// `PersistenceException` (19).
    Persistence,
    /// `RemoteException` (20).
    Remote,
    /// `RpcException` (21).
    Rpc,
    /// `SuspectException` (22).
    SuspectException,
    /// `java.util.concurrent.TimeoutException` (23): message only.
    Timeout,
    /// `UserRaisedFunctionalException` (24): the cause only.
    UserRaisedFunctional,
    /// `MissingMembersException` (26): message only.
    MissingMembers,
    /// `UNKNOWN` (-1): a class the externalizer does not number, written by name.
    Generic(Cow<'static, str>),
}

/// What follows the number.
enum Body {
    Nothing,
    Message,
    Full,
    Outdated(bool),
    Cause,
}

impl ExceptionKind {
    fn id(&self) -> i16 {
        use ExceptionKind::*;
        match self {
            AllOwnersLost => 0,
            Availability => 1,
            CacheConfiguration => 2,
            CacheException => 3,
            CacheListener => 4,
            CacheUnreachable => 5,
            CacheJoinException => 6,
            ConcurrentChange => 7,
            ContainerFull => 8,
            DeadlockDetected => 9,
            CacheManagerStartup => 10,
            Encoding => 11,
            IncorrectListener => 12,
            IllegalLifecycleState => 13,
            InvalidCacheUsage => 14,
            InvalidTransaction => 15,
            Marshalling => 16,
            OutdatedTopology { .. } => 18,
            Persistence => 19,
            Remote => 20,
            Rpc => 21,
            SuspectException => 22,
            Timeout => 23,
            UserRaisedFunctional => 24,
            MissingMembers => 26,
            Generic(_) => -1,
        }
    }

    /// The kind with number `id`, for those that a number alone names.
    fn numbered(id: i16) -> Option<Self> {
        use ExceptionKind::*;
        Some(match id {
            0 => AllOwnersLost,
            1 => Availability,
            2 => CacheConfiguration,
            3 => CacheException,
            4 => CacheListener,
            5 => CacheUnreachable,
            6 => CacheJoinException,
            7 => ConcurrentChange,
            8 => ContainerFull,
            9 => DeadlockDetected,
            10 => CacheManagerStartup,
            11 => Encoding,
            12 => IncorrectListener,
            13 => IllegalLifecycleState,
            14 => InvalidCacheUsage,
            15 => InvalidTransaction,
            16 => Marshalling,
            19 => Persistence,
            20 => Remote,
            21 => Rpc,
            22 => SuspectException,
            23 => Timeout,
            24 => UserRaisedFunctional,
            26 => MissingMembers,
            _ => return None,
        })
    }

    fn body(&self) -> Body {
        use ExceptionKind::*;
        match self {
            AllOwnersLost | ConcurrentChange => Body::Nothing,
            CacheUnreachable | ContainerFull | DeadlockDetected | IncorrectListener | Timeout | MissingMembers => Body::Message,
            OutdatedTopology { retry_same_topology } => Body::Outdated(*retry_same_topology),
            UserRaisedFunctional => Body::Cause,
            _ => Body::Full,
        }
    }
}

/// An exception: its class, message, cause and suppressed exceptions. A field its class does not carry on the wire
/// is not written and reads back empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Throwable {
    /// The exception's class.
    pub kind: ExceptionKind,
    /// The exception's message.
    pub message: Option<String>,
    /// `getCause()`.
    pub cause: Option<Box<Throwable>>,
    /// `getSuppressed()`.
    pub suppressed: Vec<Throwable>,
}

impl Throwable {
    /// An exception with no cause and nothing suppressed.
    pub fn new(kind: ExceptionKind, message: Option<String>) -> Self {
        Self { kind, message, cause: None, suppressed: Vec::new() }
    }
}

impl ObjectOutput {
    /// `writeObject(Throwable)`.
    pub fn write_throwable(&mut self, t: &Throwable) {
        self.write_internal_header(ID_EXCEPTIONS);
        self.w.write_short(t.kind.id());
        match t.kind.body() {
            Body::Nothing => {}
            Body::Message => marshall_string(&mut self.w, t.message.as_deref()),
            Body::Outdated(same) => self.w.write_boolean(same),
            Body::Cause => self.write_cause(t.cause.as_deref()),
            Body::Full => {
                if let ExceptionKind::Generic(class) = &t.kind {
                    self.w.write_utf(class);
                }
                marshall_string(&mut self.w, t.message.as_deref());
                self.write_cause(t.cause.as_deref());
                marshall_size(&mut self.w, t.suppressed.len() as i32);
                for s in &t.suppressed {
                    self.write_throwable(s);
                }
            }
        }
    }

    fn write_cause(&mut self, cause: Option<&Throwable>) {
        match cause {
            None => self.write_null(),
            Some(c) => self.write_throwable(c),
        }
    }
}

impl ObjectInput<'_> {
    /// `readObject()` for an exception, with its causes and suppressed exceptions.
    pub fn read_throwable(&mut self) -> Result<Throwable> {
        let mut left = MAX_THROWABLES;
        self.read_nested_throwable(0, &mut left)
    }

    fn read_nested_throwable(&mut self, depth: u32, left: &mut u32) -> Result<Throwable> {
        if depth == MAX_DEPTH {
            return Err(Error::Malformed("exceptions nested too deeply".into()));
        }
        *left = left.checked_sub(1).ok_or_else(|| Error::Malformed("too many exceptions".into()))?;
        self.expect_internal(ID_EXCEPTIONS, "Throwable header")?;
        let id = self.r.read_short()?;
        let kind = match id {
            18 => ExceptionKind::OutdatedTopology { retry_same_topology: self.r.read_boolean()? },
            -1 => {
                let class = self.r.read_utf()?;
                ExceptionKind::Generic(if class == TIMEOUT_EXCEPTION { Cow::Borrowed(TIMEOUT_EXCEPTION) } else { Cow::Owned(class) })
            }
            _ => ExceptionKind::numbered(id).ok_or(Error::UnknownTag { what: "ThrowableExternalizer id", value: id as i64 })?,
        };
        let mut t = Throwable::new(kind, None);
        match t.kind.body() {
            Body::Nothing | Body::Outdated(_) => {}
            Body::Message => t.message = unmarshall_string(&mut self.r)?,
            Body::Cause => t.cause = self.read_cause(depth, left)?,
            Body::Full => {
                t.message = unmarshall_string(&mut self.r)?;
                t.cause = self.read_cause(depth, left)?;
                // Java writes an array that is never null and holds no null
                let n = unmarshall_size(&mut self.r)?;
                for _ in 0..n.max(0) {
                    t.suppressed.push(self.read_nested_throwable(depth + 1, left)?);
                }
            }
        }
        Ok(t)
    }

    fn read_cause(&mut self, depth: u32, left: &mut u32) -> Result<Option<Box<Throwable>>> {
        let mut peek = self.r;
        match peek.read_unsigned_byte()? {
            ID_NULL => {
                self.r = peek;
                Ok(None)
            }
            ID_INTERNAL => Ok(Some(Box::new(self.read_nested_throwable(depth + 1, left)?))),
            other => Err(Error::UnknownTag { what: "exception cause type byte", value: other as i64 }),
        }
    }
}
