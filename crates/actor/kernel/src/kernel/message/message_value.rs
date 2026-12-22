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

//! A type-erased message sent to an actor.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use core::any::{self, Any, TypeId};
use core::fmt;
use core::marker::PhantomData;

use crate::kernel::message::queued_envelope::EnvelopePlace;
use crate::kernel::routing::consistent_hashing::{ConsistentHashKey, ConsistentHashable};
use crate::kernel::sync::{arc_dyn, Arc};

#[cfg(test)]
#[path = "message_value_test.rs"]
mod tests;

/// A type-erased payload that retains its Rust type name for diagnostics.
trait Payload: Any + Send + Sync {
  fn payload_type_id(&self) -> TypeId;
  fn type_name(&self) -> &'static str;
  fn unwrapped_type_name(&self) -> &'static str {
    self.type_name()
  }
  fn as_any(&self) -> Option<&dyn Any>;
  fn take_into(&mut self, slot: &mut dyn Any);
  fn take_erased(&mut self) -> Box<dyn Any + Send>;
  fn fmt_display(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result>;
  fn has_display(&self) -> bool;
  fn consistent_hash_key(&self) -> Option<ConsistentHashKey> {
    None
  }
}

/// A payload without `Display` text. `T` names the type meant for logs
/// when `M` is a transport envelope.
struct PlainPayload<M, T>(Option<M>, PhantomData<fn() -> T>);

impl<M: Any + Send + Sync, T: 'static> Payload for PlainPayload<M, T> {
  fn payload_type_id(&self) -> TypeId {
    TypeId::of::<M>()
  }

  fn type_name(&self) -> &'static str {
    any::type_name::<M>()
  }

  fn unwrapped_type_name(&self) -> &'static str {
    any::type_name::<T>()
  }

  fn as_any(&self) -> Option<&dyn Any> {
    self.0.as_ref().map(|value| value as &dyn Any)
  }

  fn take_into(&mut self, slot: &mut dyn Any) {
    if let Some(target) = slot.downcast_mut::<Option<M>>() {
      *target = self.0.take();
    }
  }

  fn take_erased(&mut self) -> Box<dyn Any + Send> {
    Box::new(self.0.take().expect("owned message has a payload"))
  }

  fn fmt_display(&self, _formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
    None
  }

  fn has_display(&self) -> bool {
    false
  }
}

/// The wrapper [`Message::with_display`] uses: it keeps the value's
/// `Display` text, as Pekko keeps the `toString` of the object it sends.
struct DisplayPayload<M: fmt::Display>(Option<M>);

impl<M: Any + Send + Sync + fmt::Display> Payload for DisplayPayload<M> {
  fn payload_type_id(&self) -> TypeId {
    TypeId::of::<M>()
  }

  fn type_name(&self) -> &'static str {
    any::type_name::<M>()
  }

  fn as_any(&self) -> Option<&dyn Any> {
    self.0.as_ref().map(|value| value as &dyn Any)
  }

  fn take_into(&mut self, slot: &mut dyn Any) {
    if let Some(target) = slot.downcast_mut::<Option<M>>() {
      *target = self.0.take();
    }
  }

  fn take_erased(&mut self) -> Box<dyn Any + Send> {
    Box::new(self.0.take().expect("owned message has a payload"))
  }

  fn fmt_display(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
    self.0.as_ref().map(|value| fmt::Display::fmt(value, formatter))
  }

  fn has_display(&self) -> bool {
    true
  }
}

/// The wrapper [`Message::from_hashable`] uses: it carries a
/// [`ConsistentHashable`] payload so consistent-hashing routers can read its
/// key without an envelope or mapping.
struct HashablePayload<M: ConsistentHashable>(Option<M>);

impl<M: Any + ConsistentHashable> Payload for HashablePayload<M> {
  fn payload_type_id(&self) -> TypeId {
    TypeId::of::<M>()
  }

  fn type_name(&self) -> &'static str {
    any::type_name::<M>()
  }

  fn as_any(&self) -> Option<&dyn Any> {
    self.0.as_ref().map(|value| value as &dyn Any)
  }

  fn take_into(&mut self, slot: &mut dyn Any) {
    if let Some(target) = slot.downcast_mut::<Option<M>>() {
      *target = self.0.take();
    }
  }

  fn take_erased(&mut self) -> Box<dyn Any + Send> {
    Box::new(self.0.take().expect("owned message has a payload"))
  }

  fn fmt_display(&self, _formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
    None
  }

  fn has_display(&self) -> bool {
    false
  }

  fn consistent_hash_key(&self) -> Option<ConsistentHashKey> {
    self.0.as_ref().map(ConsistentHashable::consistent_hash_key)
  }
}

/// Renders a payload through its `fmt_display`, for `display_text`.
struct DisplayAdapter<'a>(&'a dyn Payload);

impl fmt::Display for DisplayAdapter<'_> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self.0.fmt_display(formatter) {
      | Some(result) => result,
      | None => formatter.write_str(""),
    }
  }
}

/// What a message allocates beside the count of its handles.
struct MessageBlock<P: ?Sized> {
  place: EnvelopePlace,
  payload: P,
}

impl<P: Payload> MessageBlock<P> {
  fn shared(payload: P) -> Arc<MessageBlock<dyn Payload>> {
    arc_dyn::<_, MessageBlock<dyn Payload>>(Self { place: EnvelopePlace::empty(), payload }, |pointer| pointer)
  }
}

/// A message that carries a value of any type that can cross a thread.
///
/// Mirrors the object an `org.apache.pekko.actor.Actor` receives in its
/// `receive` partial function. Pekko messages are untyped `AnyRef`; the port
/// keeps the same type erasure so that a mailbox can hold messages of
/// different types, while requiring `Send + Sync` because a message may cross
/// the boundary of its shard and because a test probe hands the same message
/// both to an auto pilot and to its queue.
///
/// A message is cheap to clone: cloning shares the payload instead of copying
/// it, which is how one delivery reaches more than one consumer. The payload
/// lies beside its count and beside a place for the envelope that carries it
/// through a mailbox, so sending a message is one allocation.
#[derive(Clone)]
pub struct Message {
  block: Arc<MessageBlock<dyn Payload>>,
}

impl Message {
  /// Wraps a value as a message.
  ///
  /// A `Message` given to this function is returned unchanged, so forwarding a
  /// message keeps the payload a recipient can compare against.
  pub fn new<M: Any + Send + Sync>(payload: M) -> Self {
    match (&payload as &dyn Any).downcast_ref::<Self>() {
      | Some(inner) => inner.clone(),
      | None => Self::with_unwrapped_type::<M, M>(payload),
    }
  }

  /// Wraps `payload` and records the type `T` it encloses for dead letter logs.
  ///
  /// The payload itself stays available as `M` for routing and downcasting.
  #[doc(hidden)]
  pub fn with_unwrapped_type<M: Any + Send + Sync, T: 'static>(payload: M) -> Self {
    Self { block: MessageBlock::shared(PlainPayload::<M, T>(Some(payload), PhantomData)) }
  }

  /// Wraps a value as a message, keeping its `Display` text.
  ///
  /// Mirrors sending a Pekko message whose `toString` a log line can
  /// print: [`display_text`](Self::display_text) answers with the
  /// value's `Display`. A `Message` cannot be given to this function,
  /// because a `Message` has no `Display` of its own; forwarding a
  /// message that already carries a text goes through
  /// [`Message::new`], which returns a `Message` unchanged and so
  /// keeps the text it was wrapped with.
  pub fn with_display<M: Any + Send + Sync + fmt::Display>(payload: M) -> Self {
    Self { block: MessageBlock::shared(DisplayPayload(Some(payload))) }
  }

  /// Wraps a [`ConsistentHashable`] value as a message, preserving its
  /// consistent hash key for consistent-hashing routers.
  pub fn from_hashable<M: Any + ConsistentHashable>(payload: M) -> Self {
    Self { block: MessageBlock::shared(HashablePayload(Some(payload))) }
  }

  /// Returns the consistent hash key when this message was built with
  /// [`from_hashable`](Self::from_hashable).
  #[must_use]
  pub fn consistent_hash_key(&self) -> Option<ConsistentHashKey> {
    self.block.payload.consistent_hash_key()
  }

  /// Returns the text Pekko's `value.toString` would print for the
  /// payload.
  ///
  /// A value wrapped with [`with_display`](Self::with_display) answers
  /// with its `Display`; a plain string, an integer, or a boolean
  /// answers with its own text, without quotes; anything else answers
  /// with the name of its type.
  pub fn display_text(&self) -> String {
    if self.block.payload.has_display() {
      return format!("{}", DisplayAdapter(&self.block.payload));
    }
    self.primitive_display_text().unwrap_or_else(|| self.payload_type_name().to_string())
  }

  fn primitive_display_text(&self) -> Option<String> {
    self
      .text_display_text()
      .or_else(|| self.signed_integer_display_text())
      .or_else(|| self.unsigned_integer_display_text())
      .or_else(|| self.boolean_display_text())
  }

  fn text_display_text(&self) -> Option<String> {
    if let Some(text) = self.downcast_ref::<&'static str>() {
      return Some((*text).to_string());
    }
    self.downcast_ref::<String>().cloned()
  }

  fn signed_integer_display_text(&self) -> Option<String> {
    if let Some(value) = self.downcast_ref::<i32>() {
      return Some(value.to_string());
    }
    if let Some(value) = self.downcast_ref::<i64>() {
      return Some(value.to_string());
    }
    if let Some(value) = self.downcast_ref::<i8>() {
      return Some(value.to_string());
    }
    if let Some(value) = self.downcast_ref::<i16>() {
      return Some(value.to_string());
    }
    if let Some(value) = self.downcast_ref::<i128>() {
      return Some(value.to_string());
    }
    self.downcast_ref::<isize>().map(ToString::to_string)
  }

  fn unsigned_integer_display_text(&self) -> Option<String> {
    if let Some(value) = self.downcast_ref::<u32>() {
      return Some(value.to_string());
    }
    if let Some(value) = self.downcast_ref::<u64>() {
      return Some(value.to_string());
    }
    if let Some(value) = self.downcast_ref::<u8>() {
      return Some(value.to_string());
    }
    if let Some(value) = self.downcast_ref::<u16>() {
      return Some(value.to_string());
    }
    if let Some(value) = self.downcast_ref::<u128>() {
      return Some(value.to_string());
    }
    self.downcast_ref::<usize>().map(ToString::to_string)
  }

  fn boolean_display_text(&self) -> Option<String> {
    self.downcast_ref::<bool>().map(ToString::to_string)
  }

  /// Returns the payload as the given type, or `None` if it has another type.
  pub fn downcast_ref<T: Any>(&self) -> Option<&T> {
    self.block.payload.as_any().and_then(|any| any.downcast_ref::<T>())
  }

  /// Moves an unshared payload into a type-erased box, retaining its concrete type.
  ///
  /// # Errors
  ///
  /// Returns the original message when another handle shares its payload.
  pub fn try_into_erased_payload(self) -> Result<Box<dyn Any + Send>, Self> {
    let mut message = self;
    match Arc::get_mut(&mut message.block) {
      | Some(block) => Ok(block.payload.take_erased()),
      | None => Err(message),
    }
  }

  /// Calls `inspect` with a borrow of the concrete payload as `dyn Any`.
  pub fn inspect_payload<R>(&self, inspect: impl FnOnce(&dyn Any) -> R) -> R {
    inspect(self.block.payload.as_any().expect("message has a payload"))
  }

  /// Moves the payload out as `T` when this message is its sole owner.
  ///
  /// Returns `Err(self)` unchanged when another clone shares the payload or
  /// when the payload has a type other than `T`.
  ///
  /// # Errors
  ///
  /// Returns `Err(self)` when the payload does not match `T` or is shared.
  pub fn try_into_inner<T: Any>(self) -> Result<T, Self> {
    let mut message = self;
    let mut inner: Option<T> = None;
    if let Some(block) = Arc::get_mut(&mut message.block) {
      block.payload.take_into(&mut inner);
    }
    inner.ok_or(message)
  }

  /// Returns whether `other` is a handle on the very payload this one holds,
  /// rather than on an equal one.
  pub(crate) fn is_same_instance(&self, other: &Message) -> bool {
    Arc::ptr_eq(&self.block, &other.block)
  }

  /// Returns whether this is the only handle on the message.
  ///
  /// The owner of the handle can rely on a `true`. The count it reads may be
  /// old, but it is not from before this handle was made. There was no other
  /// handle at that moment, and no `Weak` is made of a message, so every later
  /// handle would be a copy of this one. A copy that somebody made while the
  /// owner lent the handle shows in the count.
  pub(super) fn is_unshared(&self) -> bool {
    Arc::strong_count(&self.block) == 1
  }

  /// Returns the place for the envelope that carries this message.
  pub(super) fn place(&self) -> &EnvelopePlace {
    &self.block.place
  }

  /// Returns the type of the payload it carries.
  ///
  /// A publisher that receives a `Message` needs this to route the message by
  /// the class of what it carries rather than the class of `Message` itself,
  /// which is how `EventStream` behaves in Pekko: an event is published to the
  /// subscribers of `event.getClass`.
  pub(crate) fn payload_type_id(&self) -> TypeId {
    self.block.payload.payload_type_id()
  }

  /// Returns the name of the type of the payload it carries.
  ///
  /// This is the type a receiver can downcast the message to.
  pub fn payload_type_name(&self) -> &'static str {
    self.block.payload.type_name()
  }

  /// Returns the payload type name to use in dead letter logs.
  pub(crate) fn unwrapped_type_name(&self) -> &'static str {
    self.block.payload.unwrapped_type_name()
  }

  /// Returns whether the payload has the given type.
  pub fn is<T: Any>(&self) -> bool {
    self.block.payload.as_any().is_some_and(|any| any.is::<T>())
  }
}

impl fmt::Debug for Message {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self.downcast_ref::<&'static str>() {
      | Some(text) => write!(formatter, "{text:?}"),
      | None => match self.downcast_ref::<i32>() {
        | Some(number) => write!(formatter, "{number}"),
        | None => formatter.write_str("<message of an unknown type>"),
      },
    }
  }
}

impl PartialEq<str> for Message {
  fn eq(&self, other: &str) -> bool {
    match self.downcast_ref::<&'static str>() {
      | Some(text) => *text == other,
      | None => false,
    }
  }
}

impl PartialEq<&str> for Message {
  fn eq(&self, other: &&str) -> bool {
    self == *other
  }
}

impl PartialEq<str> for &Message {
  fn eq(&self, other: &str) -> bool {
    *self == other
  }
}

impl PartialEq<Message> for &str {
  fn eq(&self, other: &Message) -> bool {
    other == *self
  }
}
