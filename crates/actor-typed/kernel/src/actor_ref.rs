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
use fraktor_actor_kernel::kernel::actor::actor_ref::{ActorRef as ClassicActorRef, ErasedClassicRefHandle};
use fraktor_actor_kernel::kernel::actor::error::InvalidMessageError;
use fraktor_actor_kernel::kernel::message::Message;

use crate::internal::{
  actor_ref::{ActorRefImpl, AnyActorRef, ErasedMessage, IgnoreRef, NarrowRef, NothingRef, UpcastRef},
  adapter::classic::{carry, ClassicRef, ErasedClassicHandleRef},
};

enum ActorRefInner<T> {
  /// Direct handle to a kernel actor, avoiding an extra `Arc<ClassicRef<T>>`
  /// heap allocation and virtual dispatch on every `tell`.
  Classic { target: ErasedClassicRefHandle, carry: fn(T) -> Message },
  /// Type-erased handle for testkit, narrowed, upcast, ignore, or custom refs.
  Dynamic(Arc<dyn ActorRefImpl<T>>),
}

/// A handle that sends messages of type `T` to one actor.
///
/// Mirrors `org.apache.pekko.actor.typed.ActorRef`. Equality and hashing
/// follow Pekko's `ActorRefImpl`: two references are equal when they name the
/// same path and the same uid, whatever their message types.
pub struct ActorRef<T> {
  inner: ActorRefInner<T>,
}

impl<T> ActorRef<T> {
  /// Creates a reference that delivers through `inner`.
  pub fn new(inner: Arc<dyn ActorRefImpl<T>>) -> Self {
    Self { inner: ActorRefInner::Dynamic(inner) }
  }

  /// Creates a direct typed reference to a kernel actor with zero heap
  /// allocations on targets with pointer-sized atomics.
  pub(crate) fn from_classic(target: ClassicActorRef) -> Self
  where
    T: Send + 'static,
  {
    match ErasedClassicRefHandle::from_actor_ref(target.clone()) {
      | Some(handle) => Self { inner: ActorRefInner::Classic { target: handle, carry: carry::<T> } },
      | None => Self::new(Arc::new(ClassicRef::new(target))),
    }
  }

  /// Sends `message` to the actor.
  ///
  /// Mirrors `ActorRef.tell` and `!`.
  #[inline]
  pub fn tell(&self, message: T) {
    match &self.inner {
      | ActorRefInner::Classic { target, carry } => target.tell_no_sender(carry(message)),
      | ActorRefInner::Dynamic(inner) => inner.tell(message),
    }
  }

  /// Sends `message`, which was made from the dead letter `event`, to the actor.
  ///
  /// If the actor does not take it, the dead letters get `event` and not `message`, as a
  /// subscriber of Pekko is told the event itself (`event/EventStream.scala:51-54`).
  #[doc(hidden)]
  pub fn tell_made_from(&self, message: T, event: Message) {
    match &self.inner {
      | ActorRefInner::Classic { target, carry } => target.tell_no_sender(carry(message).made_from(Some(event))),
      | ActorRefInner::Dynamic(inner) => inner.tell_made_from(message, event),
    }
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
    match &self.inner {
      | ActorRefInner::Classic { target, .. } => Some(target.to_classic()),
      | ActorRefInner::Dynamic(inner) => inner.classic_ref(),
    }
  }

  /// Returns the path of the actor.
  pub fn path(&self) -> &ActorPath {
    match &self.inner {
      | ActorRefInner::Classic { target, .. } => target.path_ref(),
      | ActorRefInner::Dynamic(inner) => inner.path(),
    }
  }

  /// Returns the unique identifier of the actor incarnation.
  pub fn uid(&self) -> i32 {
    match &self.inner {
      | ActorRefInner::Classic { target, .. } => target.uid(),
      | ActorRefInner::Dynamic(inner) => inner.uid(),
    }
  }
}

impl<T: 'static> ActorRef<T> {
  fn as_dyn_impl(&self) -> Arc<dyn ActorRefImpl<T>> {
    match &self.inner {
      | ActorRefInner::Classic { target, carry } => Arc::new(ErasedClassicHandleRef::new(target.clone(), *carry)),
      | ActorRefInner::Dynamic(inner) => Arc::clone(inner),
    }
  }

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
    match &self.inner {
      | ActorRefInner::Classic { target, .. } => {
        ActorRef { inner: ActorRefInner::Classic { target: target.clone(), carry: carry::<Infallible> } }
      },
      | ActorRefInner::Dynamic(inner) => ActorRef::new(Arc::new(NothingRef::new(inner.clone()))),
    }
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
    ActorRef::new(Arc::new(NarrowRef::new(self.as_dyn_impl())))
  }

  /// Returns a reference to the same actor that accepts messages of type `U`.
  ///
  /// Mirrors `ActorRef.unsafeUpcast`. Messages sent through the returned
  /// reference are delivered type-erased so outer interceptors whose outer
  /// message type does not match `U` bypass them to nested behaviors.
  #[must_use]
  pub fn unsafe_upcast<U: Send + 'static>(&self) -> ActorRef<U> {
    ActorRef::new(Arc::new(UpcastRef::new(self.as_dyn_impl())))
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
    match &self.inner {
      | ActorRefInner::Classic { target, .. } => ErasedMessage::new(message).deliver(&target.to_classic()),
      | ActorRefInner::Dynamic(inner) => inner.tell_boxed(ErasedMessage::new(message)),
    }
  }

  /// Returns a reference to the same actor that accepts `U`, and delivers
  /// each message boxed.
  ///
  /// A context returns a spawned child as a reference of boxed messages;
  /// `spawn` gives it back typed with the child's message type.
  pub(crate) fn typed<U: Send + 'static>(&self) -> ActorRef<U> {
    ActorRef::new(Arc::new(AnyActorRef::new(self.as_dyn_impl())))
  }

  /// Returns the reference to a child a context spawned for a behavior of
  /// message type `U`, which accepts `U`.
  ///
  /// A child spawned in a kernel system is sent each `U` in one envelope
  /// straight to its mailbox, as Pekko's `ActorRefAdapter.tell` is
  /// `classicRef ! msg`; any other child, such as one of the synchronous
  /// test kit, is reached as [`Self::typed`] reaches it.
  pub(crate) fn typed_child<U: Send + 'static>(&self) -> ActorRef<U> {
    match &self.inner {
      | ActorRefInner::Classic { target, .. } => {
        ActorRef { inner: ActorRefInner::Classic { target: target.clone(), carry: carry::<U> } }
      },
      | ActorRefInner::Dynamic(inner) => match inner.spawned_classic_child() {
        | Some(target) => ActorRef::from_classic(target),
        | None => self.typed(),
      },
    }
  }
}

impl<T> Clone for ActorRef<T> {
  fn clone(&self) -> Self {
    let inner = match &self.inner {
      | ActorRefInner::Classic { target, carry } => ActorRefInner::Classic { target: target.clone(), carry: *carry },
      | ActorRefInner::Dynamic(inner) => ActorRefInner::Dynamic(Arc::clone(inner)),
    };
    Self { inner }
  }
}

impl<T, U> PartialEq<ActorRef<U>> for ActorRef<T> {
  fn eq(&self, other: &ActorRef<U>) -> bool {
    self.uid() == other.uid() && self.path() == other.path()
  }
}

impl<T> Eq for ActorRef<T> {}

impl<T> Hash for ActorRef<T> {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.uid().hash(state);
  }
}

impl<T> fmt::Debug for ActorRef<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Actor[{}#{}]", self.path(), self.uid())
  }
}
