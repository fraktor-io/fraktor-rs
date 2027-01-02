// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The classic side of the typed reference that a classic stage sends to.

use alloc::format;

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef as ClassicActorRef, message::Message, UserValue};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// A typed reference together with the classic one that `toClassic` returns
/// (`ActorRefAdapter.scala:60-68`).
///
/// In Pekko both send the same object. Here a typed reference may convert a message or put it in an
/// envelope, so the stage sends what [`Self::message`] makes to [`Self::classic`].
pub(crate) struct ClassicTarget<M> {
  typed: UserValue<ActorRef<M>>,
  classic: ClassicActorRef,
}

impl<M> Clone for ClassicTarget<M> {
  fn clone(&self) -> Self {
    Self { typed: UserValue::new((*self.typed).clone()), classic: self.classic.clone() }
  }
}

impl<M> ClassicTarget<M> {
  /// Converts `typed`. An implementation of the user may run here, so the caller guards its own values
  /// before.
  ///
  /// # Panics
  ///
  /// Panics if no classic actor is behind `typed`.
  pub(crate) fn of(typed: ActorRef<M>) -> Self {
    Self::try_of(typed).unwrap_or_else(|typed| {
      // `Debug` runs code of the implementation, and a panic in it must not meet this one.
      let refusal = format!("Only adapted classic ActorRefs permissible ({:?})", *typed);
      panic!("{refusal}");
    })
  }

  /// Converts `typed` as [`Self::of`] does, or hands it back if no classic actor is behind it.
  pub(crate) fn try_of(typed: ActorRef<M>) -> Result<Self, UserValue<ActorRef<M>>> {
    let typed = UserValue::new(typed);
    match typed.classic_ref() {
      | Some(classic) => Ok(Self { typed, classic }),
      | None => Err(typed),
    }
  }

  /// The actor that the stage watches and sends to.
  pub(crate) const fn classic(&self) -> &ClassicActorRef {
    &self.classic
  }

  /// Makes what the stage sends to [`Self::classic`] for `message`.
  ///
  /// # Panics
  ///
  /// Panics if `typed` has a classic actor but no envelope for it, which its contract does not allow.
  pub(crate) fn message(&self, message: M) -> Message {
    let message = UserValue::new(message);
    match self.typed.envelope(message.into_inner()) {
      | Some(envelope) => envelope,
      // The reference that ignores every message needs no envelope, and ignores this one as well.
      | None if self.classic == ClassicActorRef::ignore() => Message::new(()),
      | None => {
        let refusal = format!("{:?} makes no message for its classic actor", *self.typed);
        panic!("{refusal}");
      },
    }
  }

  /// Sends `message` as the typed reference does, from no sender.
  pub(crate) fn tell(&self, message: M) {
    self.typed.tell(message);
  }
}
