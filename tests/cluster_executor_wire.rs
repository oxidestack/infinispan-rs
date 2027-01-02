//! The cluster executor's two commands and their answers against the bytes of the real 15.0.19.Final marshaller
//! (tests/vectors/cluster_executor.hex), and what a member answers to what it cannot run.

mod common;

use std::sync::Arc;

use common::*;
use infinispan::commands::object::{CacheObject, UserValue};
use infinispan::manager::CacheManager;
use infinispan::manager::commands::ExecutorCommand;
use infinispan::marshall::schema::{ManagerFunction, Runnable, Schema};
use infinispan::protostream::{self, Message, TagReader, TagWriter, TypeRef};
use infinispan::topology::commands::TopologyCommand;
use infinispan::topology::messages::{ExceptionKind, Response, ResponseValue, Throwable};
use infinispan::topology::wire::{ObjectInput, ObjectOutput};

fn vector(name: &str) -> Vec<u8> {
    let lines = vector_lines("cluster_executor.hex");
    unhex(&lines.iter().find(|l| l[0] == name).unwrap_or_else(|| panic!("{name}"))[1])
}

/// The operations of upstream-tools/topology-vectors' AppTypes that the vectors carry.
macro_rules! message {
    ($name:ident, $id:literal) => {
        struct $name;

        impl Message for $name {
            const TYPE: TypeRef<'static> = TypeRef::Id($id);

            fn encode(&self, _w: &mut TagWriter) -> protostream::Result<()> {
                Ok(())
            }

            fn decode(_r: &mut TagReader<'_>) -> protostream::Result<Self> {
                Ok($name)
            }
        }
    };
}

message!(ReloadCertificate, 65615);
message!(Seen, 100011);

impl ManagerFunction for ReloadCertificate {
    fn apply(&self, _m: &CacheManager) -> Result<CacheObject, Throwable> {
        Ok(CacheObject::Null)
    }
}

impl ManagerFunction for Seen {
    fn apply(&self, _m: &CacheManager) -> Result<CacheObject, Throwable> {
        Ok(CacheObject::string("java1=reload"))
    }
}

struct Record(String);

impl Message for Record {
    const TYPE: TypeRef<'static> = TypeRef::Id(100010);

    fn encode(&self, w: &mut TagWriter) -> protostream::Result<()> {
        w.write_string(1, &self.0);
        Ok(())
    }

    fn decode(r: &mut TagReader<'_>) -> protostream::Result<Self> {
        let mut text = String::new();
        loop {
            match r.read_tag()? {
                0 => return Ok(Record(text)),
                10 => text = r.read_string()?.into_owned(),
                tag => _ = r.skip_field(tag)?,
            }
        }
    }
}

impl Runnable for Record {
    fn run(&self, _m: &CacheManager) -> Result<(), Throwable> {
        Ok(())
    }
}

fn manager() -> Arc<CacheManager> {
    let mut schema = Schema::default();
    schema.manager_function::<ReloadCertificate>().unwrap();
    schema.manager_function::<Seen>().unwrap();
    schema.runnable::<Record>().unwrap();
    CacheManager::new(None, Arc::new(schema))
}

#[test]
fn java_commands() {
    for name in ["reload", "seen", "fail", "record"] {
        let java = vector(&format!("command:{name}"));
        assert!(ExecutorCommand::is_executor_command(&java), "{name}");
        assert!(TopologyCommand::from_bytes(&java).is_err(), "{name}");
        assert_eq!(ExecutorCommand::from_bytes(&java).unwrap().to_bytes(), java, "{name}");
    }
}

#[test]
fn the_operations_encode_as_java_marshalls_them() {
    let of = |m: protostream::Result<UserValue>| CacheObject::User(m.unwrap());
    let reload = ExecutorCommand::ManagerFunction(of(UserValue::of(&ReloadCertificate)));
    assert_eq!(reload.to_bytes(), vector("command:reload"));
    let record = ExecutorCommand::Runnable(of(UserValue::of(&Record("hello".into()))));
    assert_eq!(record.to_bytes(), vector("command:record"));
}

#[tokio::test]
async fn a_java_command_is_answered_with_the_bytes_java_answers_with() {
    for (command, answer) in [("reload", "null"), ("record", "null"), ("seen", "string")] {
        let answered = manager().handle_command(&vector(&format!("command:{command}"))).await;
        assert_eq!(answered, vector(&format!("answer:{answer}")), "{command}");
    }
}

#[tokio::test]
async fn an_unregistered_operation_is_refused_as_java_refuses_it() {
    for name in ["reload", "record"] {
        let bare = CacheManager::new(None, Arc::default());
        let answered = bare.handle_command(&vector(&format!("command:{name}"))).await;
        assert_eq!(answered, vector(&format!("refused:{name}")), "{name}");
    }
}

#[test]
fn java_answers() {
    for name in ["answer:string", "answer:exception", "refused:reload"] {
        let java = vector(name);
        let mut input = ObjectInput::new(&java);
        let response = input.read_response().unwrap();
        assert_eq!(input.r.remaining(), 0);
        let mut o = ObjectOutput::new();
        o.write_response(&response);
        assert_eq!(o.into_bytes(), java, "{name}");
    }
    let Response::Successful(Some(value)) = ObjectInput::new(&vector("answer:string")).read_response().unwrap() else {
        panic!("a value")
    };
    assert_eq!(*value, ResponseValue::Object(CacheObject::string("java1=reload")));
}

fn refusal(answer: &[u8]) -> Throwable {
    match ObjectInput::new(answer).read_response().unwrap() {
        Response::Exception(t) => *t,
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn an_operation_in_the_wrong_role_is_a_class_cast_exception() {
    // a Runnable type in a function command, and a value that is no message at all
    let record = UserValue::of(&Record("x".into())).unwrap();
    for object in [CacheObject::User(record), CacheObject::string("x")] {
        let command = ExecutorCommand::ManagerFunction(object).to_bytes();
        let t = refusal(&manager().handle_command(&command).await);
        assert_eq!(t.kind, ExceptionKind::Generic("java.lang.ClassCastException".into()));
    }
}

#[tokio::test]
async fn a_damaged_command_is_answered_with_an_exception() {
    let java = vector("command:record");
    for end in 0..java.len() {
        refusal(&manager().handle_command(&java[..end]).await);
    }
    for at in 0..java.len() {
        for byte in [0x00, 0x7f, 0xff] {
            let mut damaged = java.clone();
            damaged[at] = byte;
            // whatever it decodes to, it is answered
            assert!(!manager().handle_command(&damaged).await.is_empty());
        }
    }
    // a function command whose Subject is not null
    let mut with_subject = vector("command:reload");
    *with_subject.last_mut().unwrap() = 2;
    refusal(&manager().handle_command(&with_subject).await);
}
