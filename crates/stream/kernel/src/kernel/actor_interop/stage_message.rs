// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! A message of the blueprint that its stages send more than once.

use alloc::boxed::Box;

use fraktor_actor_kernel::kernel::{message::Message, UserValue};

use crate::kernel::sync::Arc;

type Make = dyn Fn() -> Message + Send + Sync;

/// The acknowledgement or the completion message of an actor stage.
///
/// Pekko sends the same object each time (`ActorRefBackpressureSource.scala:91`,
/// `ActorRefBackpressureSinkStage.scala:82`). A [`Message`] can be sent so too, and becomes a
/// `StageMessage` by [`From`]. A typed actor takes its message out of the envelope, so a typed
/// reference needs an envelope of its own for each send.
///
/// A stage holds other values of the user beside this one, so the panic of its drop stays inside
/// (#4178).
pub struct StageMessage {
  make: UserValue<Arc<Make>>,
}

impl Clone for StageMessage {
  fn clone(&self) -> Self {
    Self { make: UserValue::new((*self.make).clone()) }
  }
}

impl StageMessage {
  /// Runs `make` for each message that a stage sends.
  #[must_use]
  pub fn made_by(make: impl Fn() -> Message + Send + Sync + 'static) -> Self {
    let make: Box<Make> = Box::new(make);
    Self { make: UserValue::new(Arc::from(make)) }
  }

  /// Returns the message for one send.
  pub(super) fn make(&self) -> Message {
    (self.make)()
  }
}

impl From<Message> for StageMessage {
  fn from(message: Message) -> Self {
    Self::made_by(move || message.clone())
  }
}
