// SPDX-License-Identifier: Apache-2.0

//! A serializer of texts that fails once, as a test asks it to.

use std::{
  borrow::Cow,
  panic::panic_any,
  sync::{atomic::AtomicUsize, Arc, Mutex},
};

use fraktor_actor_kernel::kernel::message::Message;
use fraktor_remote_port::RemoteSerializerPort;

use super::super::scripted_failure::{FailureKind, ScriptedFailure};

/// The call that fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailingCall {
  Identifier,
  Manifest,
  Serialize,
  /// `Serialize` behind more bytes than a frame takes.
  SerializeTooMuch,
  Deserialize,
}

/// How the failure reaches the kernel.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Way {
  Returns,
  Panics,
}

#[derive(Clone, Copy, Debug)]
pub struct Script {
  pub call: FailingCall,
  pub way: Way,
  pub text_panics: bool,
  pub gives_text_once: bool,
  pub drop_panics: bool,
  pub kind: FailureKind,
}

/// Says whether a failure is an overflow.
type Judge = fn(&ScriptedFailure) -> bool;

#[derive(Clone, Default)]
pub struct ScriptedSerializer(Arc<Mutex<Option<Script>>>, Arc<Mutex<Option<Judge>>>);

impl ScriptedSerializer {
  pub fn fail_next(&self, script: Script) {
    *self.0.lock().unwrap() = Some(script);
  }

  /// From now on `judge` says which failures are overflows. Without it none is.
  pub fn judge_with(&self, judge: Judge) {
    *self.1.lock().unwrap() = Some(judge);
  }

  fn run(&self, call: FailingCall) -> Result<(), ScriptedFailure> {
    let Some(script) = self.0.lock().unwrap().take_if(|script| script.call == call) else { return Ok(()) };
    let Script { kind, text_panics, gives_text_once, drop_panics, .. } = script;
    let failure = ScriptedFailure {
      kind,
      text: "the serializer failed",
      text_panics,
      gives_text_once,
      texts: AtomicUsize::new(0),
      drop_panics,
    };
    match script.way {
      | Way::Returns => Err(failure),
      | Way::Panics => panic_any(failure),
    }
  }
}

impl RemoteSerializerPort<Message> for ScriptedSerializer {
  type Error = ScriptedFailure;

  fn identifier(&self, _: &Message) -> Result<u32, ScriptedFailure> {
    self.run(FailingCall::Identifier).map(|()| 71)
  }

  fn manifest<'a>(&'a self, _: &'a Message) -> Result<Cow<'a, str>, ScriptedFailure> {
    self.run(FailingCall::Manifest).map(|()| "text".into())
  }

  fn serialize(&self, message: &Message, write: &mut dyn FnMut(&[u8])) -> Result<(), ScriptedFailure> {
    write(message.downcast_ref::<String>().map_or(&b"system"[..], String::as_bytes));
    self.run(FailingCall::Serialize)?;
    if self.0.lock().unwrap().is_some_and(|script| script.call == FailingCall::SerializeTooMuch) {
      write(&[0; 513]);
    }
    self.run(FailingCall::SerializeTooMuch)
  }

  fn is_overflow(&self, error: &ScriptedFailure) -> bool {
    let judge = *self.1.lock().unwrap();
    judge.is_some_and(|judge| judge(error))
  }

  fn deserialize(&self, _: u32, _: &str, bytes: &[u8]) -> Result<Message, ScriptedFailure> {
    self.run(FailingCall::Deserialize)?;
    Ok(Message::new(String::from_utf8(bytes.to_vec()).expect("a text")))
  }
}
