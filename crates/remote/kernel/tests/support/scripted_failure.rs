// SPDX-License-Identifier: Apache-2.0

//! An error of the user that may panic wherever the kernel touches it.

use std::{
  error::Error,
  fmt::{Debug, Display, Formatter, Result},
  sync::atomic::{AtomicUsize, Ordering},
};

/// The class of the exception that a serializer of Pekko would throw.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
  NotSerializable,
  IllegalState,
}

pub struct ScriptedFailure {
  pub kind: FailureKind,
  pub text: &'static str,
  /// `Debug` and `Display` panic.
  pub text_panics: bool,
  /// `Debug` and `Display` panic from the second call on.
  pub gives_text_once: bool,
  /// The calls of `Debug` and `Display` so far.
  pub texts: AtomicUsize,
  pub drop_panics: bool,
}

impl ScriptedFailure {
  fn write(&self, trait_name: &str, f: &mut Formatter<'_>) -> Result {
    let earlier = self.texts.fetch_add(1, Ordering::Relaxed);
    assert!(!self.text_panics && !(self.gives_text_once && earlier > 0), "{trait_name} of the failure panics");
    f.write_str(self.text)
  }
}

impl Debug for ScriptedFailure {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    self.write("Debug", f)
  }
}

impl Display for ScriptedFailure {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    self.write("Display", f)
  }
}

impl Error for ScriptedFailure {}

impl Drop for ScriptedFailure {
  fn drop(&mut self) {
    assert!(!self.drop_panics, "Drop of the failure panics");
  }
}
