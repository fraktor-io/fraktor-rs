// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! References that address a typed actor.

mod actor_ref_resolver;
mod resolver_id;

pub use actor_ref_resolver::ActorRefResolver;

use alloc::{boxed::Box, sync::Arc};
use core::{
  any::Any,
  convert::Infallible,
  fmt,
  hash::{Hash, Hasher},
};

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::error::InvalidMessageError;

use crate::internal::{
  actor_ref::{ActorRefImpl, AnyActorRef, ErasedMessage, IgnoreRef, NarrowRef, NothingRef, UpcastRef},
  adapter::classic::ClassicRef,
};

/// A handle that sends messages of type `T` to one actor.
///
/// Mirrors `org.apache.pekko.actor.typed.ActorRef`. Equality and hashing
/// follow Pekko's `ActorRefImpl`: two references are equal when they name the
/// same path and the same uid, whatever their message types.
pub struct ActorRef<T> {
  inner: Arc<dyn ActorRefImpl<T>>,
}

impl<T> ActorRef<T> {
  /// Creates a reference that delivers through `inner`.
  pub fn new(inner: Arc<dyn ActorRefImpl<T>>) -> Self {
    Self { inner }
  }

  /// Sends `message` to the actor.
  ///
  /// Mirrors `ActorRef.tell` and `!`.
  pub fn tell(&self, message: T) {
    self.inner.tell(message);
  }

  /// Sends the message in `message` to the actor, or refuses `None` before
  /// delivery.
  ///
  /// Mirrors the `null` guard of `ActorRefAdapter.tell`
  /// (`ActorRefAdapter.scala:35-38`), with `None` in place of Pekko's
  /// `null`: [`tell`](Self::tell) takes a `T`, which cannot be missing.
  ///
  /// # Errors
  ///
  /// Returns [`InvalidMessageError::null_message`] when `message` is
  /// `None`, and sends nothing.
  pub fn try_tell(&self, message: Option<T>) -> Result<(), InvalidMessageError> {
    let message = message.ok_or_else(InvalidMessageError::null_message)?;
    self.tell(message);
    Ok(())
  }

  /// Returns the kernel's reference to the actor, when a kernel actor is
  /// behind this reference.
  ///
  /// Mirrors `ActorRefAdapter.toClassic`. The reference names the actor for
  /// the kernel's own operations, such as watching or stopping it. A typed
  /// actor receives only what its typed references send, so a message told
  /// through the kernel's reference fails the actor, as a message of another
  /// class fails a Pekko behavior with a `ClassCastException`.
  pub fn classic_ref(&self) -> Option<ClassicActorRef> {
    self.inner.classic_ref()
  }

  /// Returns the path of the actor.
  pub fn path(&self) -> &ActorPath {
    self.inner.path()
  }

  /// Returns the unique identifier of the actor incarnation.
  pub fn uid(&self) -> i32 {
    self.inner.uid()
  }
}

impl<T: 'static> ActorRef<T> {
  /// Returns a reference that ignores all incoming messages.
  ///
  /// Mirrors Pekko's `IgnoreActorRef` (`ActorRef.scala:501-526`) and
  /// `ActorSystem.ignoreRef` (`ActorSystemAdapter.scala:93-94`): its path is
  /// `fraktor://local/ignore`, its `uid` is `0`, `tell` silently discards
  /// messages without forwarding to dead letters, `watch` and `unwatch` are
  /// no-ops, and adapting through `to_classic` / `to_typed` preserves the
  /// singleton kernel ignore reference.
  #[must_use]
  pub fn ignore() -> Self {
    Self::new(Arc::new(IgnoreRef::new()))
  }

  /// Returns a reference to the same actor that accepts no message.
  ///
  /// Pekko's `ActorRef` is contravariant, so every `ActorRef[T]` is an
  /// `ActorRef[Nothing]`; signals such as `Terminated` carry that type.
  /// Rust has no variance on this handle, so the conversion is explicit, and
  /// `Infallible` plays the part of `Nothing`.
  pub fn to_nothing(&self) -> ActorRef<Infallible> {
    ActorRef::new(Arc::new(NothingRef::new(self.inner.clone())))
  }

  /// Returns a reference to the same actor that accepts `U`, a message type
  /// the actor's `T` can be made from; each message arrives as
  /// `T::from(message)`.
  ///
  /// Mirrors `ActorRef.narrow[U <: T]`, which is always safe. Rust has no
  /// subtyping between message types, so `T: From<U>` stands for `U <: T`.
  /// The reference names the same actor: it is equal to this one and has
  /// its path and uid.
  #[must_use]
  pub fn narrow<U: 'static>(&self) -> ActorRef<U>
  where
    T: From<U>,
  {
    // Identity narrowing preserves the reference's boxed delivery path (ActorRefImpl.scala:29).
    if let Some(same) = (self as &dyn Any).downcast_ref::<ActorRef<U>>() {
      return same.clone();
    }
    ActorRef::new(Arc::new(NarrowRef::new(self.inner.clone())))
  }

  /// Returns a reference to the same actor that accepts messages of type `U`.
  ///
  /// Mirrors `ActorRef.unsafeUpcast`. Messages sent through the returned
  /// reference are delivered type-erased so outer interceptors whose outer
  /// message type does not match `U` bypass them to nested behaviors.
  #[must_use]
  pub fn unsafe_upcast<U: Send + 'static>(&self) -> ActorRef<U> {
    ActorRef::new(Arc::new(UpcastRef::new(self.inner.clone())))
  }
}

impl ActorRef<Box<dyn Any + Send>> {
  /// Sends a message of any type to the actor in a box, with the name of its type.
  ///
  /// A `Box<dyn Any + Send>` given to [`tell`](Self::tell) does not say what its message is called.
  /// [`serialize-messages`](fraktor_actor_kernel::kernel::serialization::SerializationSettings::with_serialize_messages)
  /// looks at that name, as Pekko looks at `getClass.getName`
  /// (`actor/dungeon/Dispatch.scala:189-193`). It then knows only the messages whose types are
  /// registered, and refuses all others.
  pub fn tell_erased<M: Send + 'static>(&self, message: M) {
    self.inner.tell_boxed(ErasedMessage::new(message));
  }

  /// Returns a reference to the same actor that accepts `U`, and delivers
  /// each message boxed.
  ///
  /// A context returns a spawned child as a reference of boxed messages;
  /// `spawn` gives it back typed with the child's message type.
  pub(crate) fn typed<U: Send + 'static>(&self) -> ActorRef<U> {
    ActorRef::new(Arc::new(AnyActorRef::new(self.inner.clone())))
  }

  /// Returns the reference to a child a context spawned for a behavior of
  /// message type `U`, which accepts `U`.
  ///
  /// A child spawned in a kernel system is sent each `U` in one envelope
  /// straight to its mailbox, as Pekko's `ActorRefAdapter.tell` is
  /// `classicRef ! msg`; any other child, such as one of the synchronous
  /// test kit, is reached as [`Self::typed`] reaches it.
  pub(crate) fn typed_child<U: Send + 'static>(&self) -> ActorRef<U> {
    match self.inner.spawned_classic_child() {
      | Some(target) => ActorRef::new(Arc::new(ClassicRef::new(target))),
      | None => self.typed(),
    }
  }
}

impl<T> Clone for ActorRef<T> {
  fn clone(&self) -> Self {
    Self { inner: self.inner.clone() }
  }
}

impl<T, U> PartialEq<ActorRef<U>> for ActorRef<T> {
  fn eq(&self, other: &ActorRef<U>) -> bool {
    self.inner.uid() == other.inner.uid() && self.inner.path() == other.inner.path()
  }
}

impl<T> Eq for ActorRef<T> {}

impl<T> Hash for ActorRef<T> {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.inner.uid().hash(state);
  }
}

impl<T> fmt::Debug for ActorRef<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Actor[{}#{}]", self.inner.path(), self.inner.uid())
  }
}
