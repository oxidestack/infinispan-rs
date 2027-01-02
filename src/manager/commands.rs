//! `ReplicableRunnableCommand` and `ReplicableManagerFunctionCommand` (`manager/impl/`, core 15.0.19.Final) and what
//! the node that receives one does with it. Both are `ID_INTERNAL`, externalizer id 31, a core-command byte, the
//! `short` command id and the operation; the function command adds the `Subject` it runs as, `null` without
//! Infinispan's authorization, which the port does not have.

use std::sync::Arc;

use super::{BlockingPool, CacheManager};
use crate::commands::object::CacheObject;
use crate::marshall::error::{Error, Result};
use crate::topology::commands::ID_REPLICABLE_COMMAND;
use crate::topology::messages::{ExceptionKind, Response, ResponseValue, Throwable};
use crate::topology::wire::{ID_INTERNAL, ID_NULL, ObjectInput, ObjectOutput};
use crate::marshall::primitives::PrimitiveValue;

/// `ReplicableRunnableCommand.COMMAND_ID`.
pub const RUNNABLE_COMMAND_ID: u8 = 59;
/// `ReplicableManagerFunctionCommand.COMMAND_ID`.
pub const MANAGER_FUNCTION_COMMAND_ID: u8 = 60;

/// A command of the cluster executor, its operation as it crosses the wire.
#[derive(Debug, Clone, PartialEq)]
pub enum ExecutorCommand {
    /// `ReplicableRunnableCommand`.
    Runnable(CacheObject),
    /// `ReplicableManagerFunctionCommand`, without a `Subject`.
    ManagerFunction(CacheObject),
}

impl ExecutorCommand {
    /// Whether `bytes` frame one of the two commands, as opposed to a topology command.
    pub fn is_executor_command(bytes: &[u8]) -> bool {
        matches!(bytes, [ID_INTERNAL, ID_REPLICABLE_COMMAND, _, 0, RUNNABLE_COMMAND_ID | MANAGER_FUNCTION_COMMAND_ID, ..])
    }

    /// The command's bytes.
    pub fn to_bytes(&self) -> Vec<u8> {
        let (id, operation) = match self {
            Self::Runnable(o) => (RUNNABLE_COMMAND_ID, o),
            Self::ManagerFunction(o) => (MANAGER_FUNCTION_COMMAND_ID, o),
        };
        let mut o = ObjectOutput::new();
        o.write_internal_header(ID_REPLICABLE_COMMAND);
        o.w.write_byte(0); // a core command, not a module command
        o.w.write_short(i16::from(id));
        o.write_cache_object(operation);
        if id == MANAGER_FUNCTION_COMMAND_ID {
            o.write_null(); // the Subject
        }
        o.into_bytes()
    }

    /// Reads a command from its bytes.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let mut i = ObjectInput::new(bytes);
        i.expect_internal(ID_REPLICABLE_COMMAND, "ReplicableCommand header")?;
        let _core = i.r.read_byte()?;
        let id = i.r.read_short()?;
        let operation = i.read_cache_object()?;
        match u8::try_from(id) {
            Ok(RUNNABLE_COMMAND_ID) => Ok(Self::Runnable(operation)),
            Ok(MANAGER_FUNCTION_COMMAND_ID) => {
                let subject = i.r.read_unsigned_byte()?;
                if subject != ID_NULL {
                    return Err(Error::UnknownTag { what: "Subject of a function command (only null)", value: subject.into() });
                }
                Ok(Self::ManagerFunction(operation))
            }
            _ => Err(Error::UnknownTag { what: "cluster executor command id", value: id.into() }),
        }
    }
}

impl BlockingPool {
    /// Runs `task` on a blocking thread once one of `max-threads` is free, and refuses it when the queue is full, as
    /// `BlockingRejectedExecutionHandler` refuses a thread that may not block: the caller is what reads the cluster's
    /// commands, which must not run them itself.
    async fn run(
        self,
        task: impl FnOnce() -> std::result::Result<CacheObject, Throwable> + Send + 'static,
    ) -> std::result::Result<CacheObject, Throwable> {
        let Ok(admitted) = self.admitted.try_acquire_owned() else {
            let full = exception("org.infinispan.commons.util.concurrent.CacheBackpressureFullException", None);
            log::error!("ISPN000071: Caught exception when handling command: CacheBackpressureFullException");
            return Err(full);
        };
        // never closed, so there is always a thread to wait for
        let running = self.running.acquire_owned().await;
        let task = tokio::task::spawn_blocking(move || {
            // held by what runs, not by what waits for its answer
            let _permits = (admitted, running);
            task()
        });
        task.await.unwrap_or_else(|_| Err(panicked()))
    }
}

pub(super) fn exception(class: &'static str, message: Option<String>) -> Throwable {
    Throwable::new(ExceptionKind::Generic(class.into()), message)
}

/// What a panic of an application's operation is answered with, as `GlobalInboundInvocationHandler` answers a
/// `Throwable` that is no `Exception`.
pub(super) fn panicked() -> Throwable {
    Throwable::new(ExceptionKind::CacheException, Some("Problems invoking command.".into()))
}

/// The operation a received object is, refused as Java refuses it when unmarshalling or casting it.
fn resolve<T: ?Sized>(
    object: &CacheObject,
    read: impl FnOnce(&crate::commands::object::UserValue) -> Result<Box<T>>,
) -> std::result::Result<Box<T>, Throwable> {
    match object {
        CacheObject::User(u) => read(u).map_err(|e| {
            let class = match e {
                Error::UnknownType(_) => "java.lang.IllegalArgumentException",
                _ => "java.lang.ClassCastException",
            };
            exception(class, Some(e.to_string()))
        }),
        CacheObject::Null => Err(exception("java.lang.NullPointerException", None)),
        CacheObject::Primitive(_) => Err(exception("java.lang.ClassCastException", Some("the object is not an operation".into()))),
    }
}

impl CacheManager {
    /// Runs a received command and returns the marshalled answer, which a sender that expects none does not get.
    /// The operation runs on the runtime's blocking threads, so it may block.
    pub async fn handle_command(self: Arc<Self>, request: &[u8]) -> Vec<u8> {
        let command = ExecutorCommand::from_bytes(request);
        let outcome = match command {
            Ok(command) => self.invoke(command).await,
            Err(e) => Err(exception("java.lang.IllegalArgumentException", Some(e.to_string()))),
        };
        let response = match outcome {
            Ok(CacheObject::Null) => return vec![ID_NULL],
            Ok(CacheObject::Primitive(PrimitiveValue::BooleanObj(b))) => {
                Response::Successful(Some(Box::new(ResponseValue::Boolean(b))))
            }
            Ok(value) => Response::Successful(Some(Box::new(ResponseValue::Object(value)))),
            // `convertToResponse`: a node that is shutting down answers that it does not have the component
            Err(t) if t.kind == ExceptionKind::IllegalLifecycleState => Response::CacheNotFound,
            Err(t) => Response::exception_of(t),
        };
        let mut o = ObjectOutput::new();
        o.write_response(&response);
        o.into_bytes()
    }

    async fn invoke(self: Arc<Self>, command: ExecutorCommand) -> std::result::Result<CacheObject, Throwable> {
        let pool = self.blocking_pool();
        let task: Box<dyn FnOnce() -> std::result::Result<CacheObject, Throwable> + Send> = match command {
            ExecutorCommand::ManagerFunction(object) => {
                let function = resolve(&object, |u| self.schema.read_manager_function(u))?;
                Box::new(move || function.apply(&self))
            }
            ExecutorCommand::Runnable(object) => {
                let runnable = resolve(&object, |u| self.schema.read_runnable(u))?;
                Box::new(move || runnable.run(&self).map(|()| CacheObject::Null))
            }
        };
        pool.run(task).await
    }
}
