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

use alloc::format;
use alloc::string::String;
use core::any::Any;
use core::fmt;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;

/// A termination message passed to `watch_with`, with an equality that
/// compares it by type and value although the message is type-erased.
///
/// Pekko's `checkWatchingSame` compares the registered and the new message
/// with `!=` (`DeathWatch.scala:126-131`). A [`Message`] hides its payload
/// behind `dyn Any`, which has no equality, so the equality of the payload's
/// own type travels with it from the call that still knows the type.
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

  /// Returns the termination message to register.
  pub(crate) fn into_message(self) -> Message {
    self.message
  }

  /// Mirrors `checkWatchingSame`: `watcher` already watches `target` with
  /// `previous` (`None` for the plain `Terminated`), and asks to watch it
  /// again with `requested`.
  ///
  /// # Panics
  ///
  /// Panics with the text of Pekko's `IllegalStateException` when the two
  /// differ in type or value: one registration carries one message, and
  /// changing it needs an unwatch first.
  pub(crate) fn check_watching_same(
    watcher: &ActorRef,
    target: &ActorRef,
    previous: Option<&Message>,
    requested: Option<&Self>,
  ) {
    if !Self::is_same(previous, requested) {
      Self::fail_watching_same(watcher, target, previous, requested);
    }
  }

  /// Returns whether `requested` is the same termination message as the
  /// registered `previous`, by type and value, as Pekko's `!=` compares.
  pub(crate) fn is_same(previous: Option<&Message>, requested: Option<&Self>) -> bool {
    match (previous, requested) {
      | (None, None) => true,
      | (Some(previous), Some(requested)) => (requested.same)(previous, &requested.message),
      | _ => false,
    }
  }

  /// Fails as Pekko's `checkWatchingSame` throws `IllegalStateException`.
  ///
  /// # Panics
  ///
  /// Always panics, with the original's text.
  pub(crate) fn fail_watching_same(
    watcher: &ActorRef,
    target: &ActorRef,
    previous: Option<&Message>,
    requested: Option<&Self>,
  ) -> ! {
    panic!(
      "Watch({watcher}, {target}) termination message was not overwritten from [{}] to [{}]. If this was intended, \
       unwatch first before using `watch` / `watchWith` with another message.",
      describe(previous),
      describe(requested.map(|notice| &notice.message)),
    )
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

/// Renders an optional termination message as Scala renders an `Option`.
fn describe(message: Option<&Message>) -> String {
  match message {
    | Some(message) => format!("Some({})", message.display_text()),
    | None => String::from("None"),
  }
}
