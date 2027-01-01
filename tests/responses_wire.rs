//! The responses the real 15.0.19.Final marshaller writes (tests/vectors/responses.hex): each
//! decoded and written back byte for byte, and upstream's `RemoteExceptionExternalizerTest`.

mod common;

use common::*;
use infinispan::topology::messages::{ExceptionKind, Throwable};
use infinispan::topology::wire::{ObjectInput, ObjectOutput};

fn reencodes(prefix: &str) {
    let mut failed = Vec::new();
    for line in vector_lines("responses.hex").iter().filter(|l| l[0].starts_with(prefix)) {
        let java = unhex(&line[1]);
        let mut input = ObjectInput::new(&java);
        match input.read_response() {
            Ok(response) => {
                let mut o = ObjectOutput::new();
                o.write_response(&response);
                if o.into_bytes() != java || input.r.remaining() != 0 {
                    failed.push(format!("{}: read {response:?}", line[0]));
                }
            }
            Err(e) => failed.push(format!("{}: {e:?}", line[0])),
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[test]
fn java_exception_responses() {
    reencodes("ex:");
}

#[test]
fn java_internal_cache_values() {
    reencodes("icv:");
}

#[test]
fn java_unsure_response() {
    reencodes("resp:unsure");
}

fn round_trip(t: Throwable) -> Throwable {
    let mut o = ObjectOutput::new();
    o.write_throwable(&t);
    let bytes = o.into_bytes();
    let back = ObjectInput::new(&bytes).read_throwable().unwrap();
    assert_eq!(back, t);
    back
}

fn simple(kind: ExceptionKind) -> Throwable {
    let name = format!("{kind:?}");
    Throwable::new(kind, Some(name))
}

fn java(class: &'static str) -> Throwable {
    Throwable::new(ExceptionKind::Generic(class.into()), Some(class.into()))
}

/// `RemoteExceptionExternalizerTest.testKnownThrowable`
#[test]
fn known_throwable() {
    let mut cause = java("java.lang.IllegalStateException");
    cause.suppressed = vec![
        java("java.lang.IllegalArgumentException"),
        java("java.lang.IllegalStateException"),
        simple(ExceptionKind::IllegalLifecycleState),
    ];
    let mut remote = simple(ExceptionKind::Remote);
    remote.cause = Some(Box::new(cause));
    let back = round_trip(remote);
    let cause = back.cause.unwrap();
    assert_eq!(cause.message.as_deref(), Some("java.lang.IllegalStateException"));
    let messages: Vec<_> = cause.suppressed.iter().map(|s| s.message.as_deref().unwrap()).collect();
    assert_eq!(messages, ["java.lang.IllegalArgumentException", "java.lang.IllegalStateException", "IllegalLifecycleState"]);
}

/// `RemoteExceptionExternalizerTest.testGenericThrowable`
#[test]
fn generic_throwable() {
    let mut exception = java("java.lang.IllegalStateException");
    exception.suppressed = vec![java("java.lang.IllegalArgumentException"), java("java.lang.IllegalStateException")];
    let back = round_trip(exception);
    assert_eq!(back.kind, ExceptionKind::Generic("java.lang.IllegalStateException".into()));
    assert_eq!(back.message.as_deref(), Some("java.lang.IllegalStateException"));
    let messages: Vec<_> = back.suppressed.iter().map(|s| s.message.as_deref().unwrap()).collect();
    assert_eq!(messages, ["java.lang.IllegalArgumentException", "java.lang.IllegalStateException"]);
}
