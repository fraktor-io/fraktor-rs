// SPDX-License-Identifier: Apache-2.0

//! The cause in the log of a message that a codec stage gives up, and of a stage that fails with it
//! (`Codecs.scala:176-210, 694-705`).

use alloc::format;
use core::{
  error::Error,
  fmt::{Debug, Display, Formatter, Result},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    logging::{LogClass, LogLevel, LogPublisher},
    supervision::{ActorError, FailureCause},
  },
  drop_one_by_one::DropOneByOne,
};

use crate::kernel::serialization::catch_panic;

/// Keeps the value that the serializer threw, and the text that was read from it once.
pub(super) struct CodecFailure {
  error: DropOneByOne<Option<ActorError>>,
  cause: FailureCause,
}

impl CodecFailure {
  pub(super) fn new(error: ActorError) -> Self {
    let name = error.cause_type();
    let shared = error.clone();
    let error = DropOneByOne(Some(error));
    // `from_actor_error` asks the value of the user for its text. `error` is an owner too, so a panic of that text
    // never drops the value while it unwinds.
    let cause = catch_panic(|| FailureCause::from_actor_error(shared)).unwrap_or_else(|panic| {
      drop(DropOneByOne(Some(panic)));
      FailureCause::from_actor_error(ActorError::message(format!("{name} gives no text")))
    });
    Self { error, cause }
  }

  /// Logs `text` with the value as the cause. A system that is gone gets no report.
  pub(super) fn report(&self, system: &WeakActorSystem, source: &str, text: &str) {
    if let Some(events) = system.event_stream() {
      let log = LogPublisher::new(&events, source, LogClass::new(0));
      log.publish_event(LogLevel::Error, text, Some(&self.cause), None, || None);
    }
  }

  fn text(&self) -> &str {
    self.cause.message().unwrap_or_else(|| self.cause.logged_name())
  }
}

impl Debug for CodecFailure {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    write!(f, "{}: {}", self.cause.logged_name(), self.text())
  }
}

impl Display for CodecFailure {
  fn fmt(&self, f: &mut Formatter<'_>) -> Result {
    f.write_str(self.text())
  }
}

impl Error for CodecFailure {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    self.error.as_ref().and_then(ActorError::as_source)
  }
}
