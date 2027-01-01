// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The delivering side of a typed actor reference.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef},
  drop_one_by_one::DropOneByOne,
  message::Message,
};

use super::ErasedMessage;

/// The side of a typed actor reference that delivers its messages.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.ActorRefImpl`. An
/// [`ActorRef`](crate::actor_ref::ActorRef) holds one implementation and
/// takes its identity from it: two references are equal when their actors
/// have the same path and uid. A reference that wraps the kernel's actor
/// reference and the synchronous references of the test kit are the
/// implementations.
pub trait ActorRefImpl<T>: Send + Sync {
  /// Delivers `message` to the actor.
  fn tell(&self, message: T);

  /// Returns what [`tell`](Self::tell) sends to the kernel's actor for `message`, and sends
  /// nothing.
  ///
  /// The event stream makes the message of a typed subscriber with it. Everything that is not
  /// the send itself, such as the conversion of a narrowed reference, happens here, so that a
  /// failure of it can be told from one of the send.
  ///
  /// A reference that has no kernel actor behind it cannot subscribe to the event stream. It
  /// keeps the default, which delivers at once and returns `None`.
  #[doc(hidden)]
  fn envelope(&self, message: T) -> Option<Message> {
    self.tell(message);
    None
  }

  /// Does what [`envelope`](Self::envelope) does for [`tell_boxed`](Self::tell_boxed).
  #[doc(hidden)]
  fn envelope_boxed(&self, message: ErasedMessage) -> Option<Message>
  where
    T: From<Box<dyn Any + Send>>,
  {
    self.envelope(T::from(message.into_payload()))
  }

  /// Does what [`envelope`](Self::envelope) does for [`tell_any`](Self::tell_any).
  #[doc(hidden)]
  fn envelope_any(&self, message: ErasedMessage) -> Option<Message> {
    self.tell_any(message);
    None
  }

  /// Delivers through a typed view of a reference whose protocol is a boxed message.
  fn tell_boxed(&self, message: ErasedMessage)
  where
    T: From<Box<dyn Any + Send>>,
  {
    self.tell(T::from(message.into_payload()));
  }

  /// Delivers a type-erased `message` to the actor.
  ///
  /// Used by [`ActorRef::unsafe_upcast`](crate::actor_ref::ActorRef::unsafe_upcast)
  /// and heterogeneous interceptor context views so messages of another type
  /// can reach nested behaviors without matching the outer type `T`.
  ///
  /// # Panics
  ///
  /// Panics on reference implementations that do not accept erased messages.
  fn tell_any(&self, message: ErasedMessage) {
    // The message goes as the panic unwinds, and its drop may panic, too.
    let _message = DropOneByOne(Some(message));
    panic!("actor ref {} does not accept erased messages", self.path());
  }

  /// Returns the path of the actor.
  fn path(&self) -> &ActorPath;

  /// Returns the uid of the actor incarnation this reference names.
  fn uid(&self) -> i32;

  /// Returns the kernel's reference to the actor, when a kernel actor is
  /// behind this reference.
  ///
  /// Mirrors `ActorRefAdapter.toClassic`, which answers for a reference that
  /// wraps a classic one. The references of the synchronous test kit have
  /// no kernel actor behind them and keep the default `None`.
  fn classic_ref(&self) -> Option<ClassicActorRef> {
    None
  }

  /// Returns the kernel's reference to the child this reference names, when a
  /// context returned this reference for a child it spawned in a kernel
  /// system.
  ///
  /// `spawn` hands such a child out as a reference that puts each message
  /// of the child's own type in the kernel's mailbox directly, as Pekko's
  /// `ActorRefAdapter.tell` does. Every other reference keeps the default
  /// `None`.
  #[doc(hidden)]
  fn spawned_classic_child(&self) -> Option<ClassicActorRef> {
    None
  }
}
