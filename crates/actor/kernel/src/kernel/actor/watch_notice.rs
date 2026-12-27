// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The custom termination message `watch_with` registers, with the way to
//! compare it.

use core::any::Any;
use core::fmt;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::error::WatchMessageMismatchError;
use crate::kernel::message::Message;

/// A termination message passed to `watch_with` or `watch_with_any`, with the
/// equality of its type although the message is type-erased.
///
/// Pekko's `checkWatchingSame` compares the registered and the new message
/// with `!=` (`DeathWatch.scala:126-131`). A [`Message`] hides its payload
/// behind `dyn Any`, which has no equality, so the equality of the payload's
/// own type travels with it from the call that still knows the type. A type
/// without an equality of its own has that of a JVM class that does not define
/// `equals`: an object is equal only to itself.
pub(crate) struct WatchNotice {
  message: Message,
  same: fn(&Message, &Message) -> bool,
}

impl WatchNotice {
  /// Wraps `message`, keeping the equality of its type.
  pub(crate) fn new<M: Any + Send + Sync + PartialEq>(message: M) -> Self {
    Self { message: Message::new(message), same: same_payload::<M> }
  }

  /// Wraps `message`, keeping the equality of its type and its `Display`
  /// text, which the failure of a second registration renders.
  pub(crate) fn with_display<M: Any + Send + Sync + PartialEq + fmt::Display>(message: M) -> Self {
    Self { message: Message::with_display(message), same: same_payload::<M> }
  }

  /// Wraps `message` of a type without an equality: it is the same message
  /// only as itself.
  pub(crate) fn by_identity<M: Any + Send + Sync>(message: M) -> Self {
    Self { message: Message::new(message), same: Message::is_same_object }
  }

  /// Returns the termination message to register.
  pub(crate) fn message(&self) -> Message {
    self.message.clone()
  }

  /// Mirrors `checkWatchingSame`: `watcher` already watches `target` with
  /// `previous` (`None` for the plain `Terminated`), and asks to watch it
  /// again with `requested`.
  ///
  /// # Errors
  ///
  /// Returns [`WatchMessageMismatchError`] when the two are not equal: one registration carries one message, and changing it needs an
  /// unwatch first.
  pub(crate) fn check_watching_same(
    watcher: &ActorRef,
    target: &ActorRef,
    previous: Option<&Message>,
    requested: Option<&Self>,
  ) -> Result<(), WatchMessageMismatchError> {
    if Self::is_same(previous, requested) {
      return Ok(());
    }
    Err(WatchMessageMismatchError::new(
      watcher.clone(),
      target.clone(),
      previous.map(Message::display_text),
      requested.map(|notice| notice.message.display_text()),
    ))
  }

  /// Returns whether `requested` is the same termination message as the
  /// registered `previous`, by the equality of its type, as Pekko's `!=`
  /// compares.
  fn is_same(previous: Option<&Message>, requested: Option<&Self>) -> bool {
    match (previous, requested) {
      | (None, None) => true,
      | (Some(previous), Some(requested)) => (requested.same)(previous, &requested.message),
      | _ => false,
    }
  }
}

/// Compares two payloads as values of `M`; a payload of another type is a
/// different message.
fn same_payload<M: Any + PartialEq>(previous: &Message, requested: &Message) -> bool {
  match (previous.downcast_ref::<M>(), requested.downcast_ref::<M>()) {
    | (Some(previous), Some(requested)) => previous == requested,
    | _ => false,
  }
}
