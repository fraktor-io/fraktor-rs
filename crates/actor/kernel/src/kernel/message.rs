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
// Copyright (C) 2013-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Messages and envelopes that travel between actors.

mod auto_received_kind;
mod envelope;
mod marked_payload;
mod message_cast;
mod message_envelope;
mod message_kind;
mod message_transport;
mod untaken_message;

pub(crate) use auto_received_kind::AutoReceivedKind;
pub use envelope::Envelope;
use marked_payload::{Mark, MarkedPayload};
pub use message_cast::MessageCast;
pub use message_envelope::MessageEnvelope;
pub(crate) use message_kind::MessageKind;
pub use message_transport::MessageTransport;
pub(crate) use untaken_message::UntakenMessage;

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use core::any::{self, Any, TypeId};
use core::fmt;

use crate::kernel::actor::{
  actor_ref::ActorRef,
  actor_selection::ActorSelectionMessage,
  dead_letter::{DeadLetter, SuppressedDeadLetter},
  death_watch::AddressTerminated,
  receive_timeout::ReceiveTimeout,
  Kill, PoisonPill, Terminated,
};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::executor::SharedTables;
use crate::kernel::routing::consistent_hashing::{ConsistentHashKey, ConsistentHashable};
use crate::kernel::sync::{arc_dyn, Arc};

#[cfg(test)]
#[path = "message_test.rs"]
mod tests;

/// A type-erased payload that retains its Rust type name for diagnostics.
trait Payload: Any + Send + Sync {
  fn payload_type_id(&self) -> TypeId;
  fn transport(&self) -> Option<&dyn MessageTransport> {
    None
  }
  /// Returns what the message is to the cell of an actor. Each payload type
  /// has this function of its own, in which its type is a constant.
  fn kind(&self) -> MessageKind {
    MessageKind::of_type(self.payload_type_id())
  }
  fn marker_type_id(&self) -> TypeId {
    self.payload_type_id()
  }
  fn receive_timeout_type_id(&self) -> TypeId {
    self.payload_type_id()
  }
  fn type_name(&self) -> &'static str;
  fn unwrapped_type_name(&self) -> &'static str {
    self.type_name()
  }
  fn as_any(&self) -> Option<&dyn Any>;
  fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    None
  }
  /// Moves the unshared payload into a type-erased box, or returns `Err(self)`.
  #[cfg(target_has_atomic = "ptr")]
  fn into_erased(self: Arc<Self>) -> Result<Box<dyn Any + Send + Sync>, Arc<dyn Payload>>;
  fn take_into(&mut self, _slot: &mut dyn Any) -> bool {
    false
  }
  /// Takes the payload out, or `None` while somebody else holds it.
  fn take_erased(&mut self) -> Option<Box<dyn Any + Send + Sync>> {
    None
  }
  fn fmt_display(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result>;
  fn has_display(&self) -> bool;
  fn consistent_hash_key(&self) -> Option<ConsistentHashKey> {
    None
  }
  /// Returns whether a router gives the message to its head, whatever its type says.
  fn is_for_routing_head(&self) -> bool {
    false
  }
  /// Returns the message without the mark that gives it to the head of a router, when it has one.
  fn without_routing_head(&self) -> Option<Message> {
    None
  }
  /// Returns the dead letter that the message was made from, when it is marked with one.
  fn dead_letter_event(&self) -> Option<&Message> {
    None
  }
}

/// Moves a payload out through `Arc::get_mut` as a type-erased box, or returns
/// `Err(payload)` unchanged when shared.
#[cfg(target_has_atomic = "ptr")]
fn take_erased_arc<P: Payload>(mut payload: Arc<P>) -> Result<Box<dyn Any + Send + Sync>, Arc<dyn Payload>> {
  match Arc::get_mut(&mut payload).and_then(Payload::take_erased) {
    | Some(erased) => Ok(erased),
    | None => Err(payload),
  }
}

/// A payload without `Display` text.
struct PlainPayload<M>(Option<M>);

impl<M: Any + Send + Sync> Payload for PlainPayload<M> {
  fn payload_type_id(&self) -> TypeId {
    TypeId::of::<M>()
  }

  fn type_name(&self) -> &'static str {
    any::type_name::<M>()
  }

  fn as_any(&self) -> Option<&dyn Any> {
    self.0.as_ref().map(|value| value as &dyn Any)
  }

  fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    self.0.as_mut().map(|value| value as &mut dyn Any)
  }

  #[cfg(target_has_atomic = "ptr")]
  fn into_erased(self: Arc<Self>) -> Result<Box<dyn Any + Send + Sync>, Arc<dyn Payload>> {
    take_erased_arc(self)
  }

  fn take_into(&mut self, slot: &mut dyn Any) -> bool {
    if let Some(target) = slot.downcast_mut::<Option<M>>() {
      *target = self.0.take();
      return target.is_some();
    }
    false
  }

  fn take_erased(&mut self) -> Option<Box<dyn Any + Send + Sync>> {
    self.0.take().map(|payload| Box::new(payload) as _)
  }

  fn fmt_display(&self, _formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
    None
  }

  fn has_display(&self) -> bool {
    false
  }
}

/// The wrapper [`Message::from_envelope`] uses: the kernel reads the markers
/// off the message inside, and logs name its type.
///
/// On pointer-atomic targets the envelope is stored directly without an
/// `Option` wrapper so types without a niche (such as a `Mutex`-backed typed
/// message envelope) pay no discriminant padding while still supporting owned
/// extraction via `Arc::try_unwrap`.
#[cfg(target_has_atomic = "ptr")]
struct EnvelopePayload<M: MessageEnvelope>(M);

#[cfg(target_has_atomic = "ptr")]
impl<M: MessageEnvelope> EnvelopePayload<M> {
  const fn new(envelope: M) -> Self {
    Self(envelope)
  }
}

#[cfg(target_has_atomic = "ptr")]
impl<M: MessageEnvelope> Payload for EnvelopePayload<M> {
  fn transport(&self) -> Option<&dyn MessageTransport> {
    self.0.transport()
  }

  fn payload_type_id(&self) -> TypeId {
    TypeId::of::<M>()
  }

  fn marker_type_id(&self) -> TypeId {
    self.0.message_type_id()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    self.0.receive_timeout_type_id()
  }

  fn type_name(&self) -> &'static str {
    any::type_name::<M>()
  }

  fn unwrapped_type_name(&self) -> &'static str {
    self.0.message_type_name()
  }

  fn as_any(&self) -> Option<&dyn Any> {
    Some(&self.0 as &dyn Any)
  }

  fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    Some(&mut self.0 as &mut dyn Any)
  }

  fn into_erased(self: Arc<Self>) -> Result<Box<dyn Any + Send + Sync>, Arc<dyn Payload>> {
    match Arc::try_unwrap(self) {
      | Ok(Self(envelope)) => Ok(Box::new(envelope)),
      | Err(shared) => Err(shared),
    }
  }

  fn fmt_display(&self, _formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
    None
  }

  fn has_display(&self) -> bool {
    false
  }
}

#[cfg(not(target_has_atomic = "ptr"))]
struct EnvelopePayload<M: MessageEnvelope>(Option<M>);

#[cfg(not(target_has_atomic = "ptr"))]
impl<M: MessageEnvelope> EnvelopePayload<M> {
  const fn new(envelope: M) -> Self {
    Self(Some(envelope))
  }
}

#[cfg(not(target_has_atomic = "ptr"))]
impl<M: MessageEnvelope> Payload for EnvelopePayload<M> {
  fn transport(&self) -> Option<&dyn MessageTransport> {
    self.0.as_ref().and_then(MessageEnvelope::transport)
  }

  fn payload_type_id(&self) -> TypeId {
    TypeId::of::<M>()
  }

  fn marker_type_id(&self) -> TypeId {
    self.0.as_ref().map_or_else(TypeId::of::<M::Message>, MessageEnvelope::message_type_id)
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    self.0.as_ref().map_or_else(TypeId::of::<M::Message>, MessageEnvelope::receive_timeout_type_id)
  }

  fn type_name(&self) -> &'static str {
    any::type_name::<M>()
  }

  fn unwrapped_type_name(&self) -> &'static str {
    self.0.as_ref().map_or_else(any::type_name::<M::Message>, MessageEnvelope::message_type_name)
  }

  fn as_any(&self) -> Option<&dyn Any> {
    self.0.as_ref().map(|envelope| envelope as &dyn Any)
  }

  fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    self.0.as_mut().map(|envelope| envelope as &mut dyn Any)
  }

  fn take_into(&mut self, slot: &mut dyn Any) -> bool {
    if let Some(target) = slot.downcast_mut::<Option<M>>() {
      *target = self.0.take();
      return target.is_some();
    }
    false
  }

  fn take_erased(&mut self) -> Option<Box<dyn Any + Send + Sync>> {
    self.0.take().map(|payload| Box::new(payload) as _)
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

  fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    self.0.as_mut().map(|value| value as &mut dyn Any)
  }

  #[cfg(target_has_atomic = "ptr")]
  fn into_erased(self: Arc<Self>) -> Result<Box<dyn Any + Send + Sync>, Arc<dyn Payload>> {
    take_erased_arc(self)
  }

  fn take_into(&mut self, slot: &mut dyn Any) -> bool {
    if let Some(target) = slot.downcast_mut::<Option<M>>() {
      *target = self.0.take();
      return target.is_some();
    }
    false
  }

  fn take_erased(&mut self) -> Option<Box<dyn Any + Send + Sync>> {
    self.0.take().map(|payload| Box::new(payload) as _)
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

  fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    self.0.as_mut().map(|value| value as &mut dyn Any)
  }

  #[cfg(target_has_atomic = "ptr")]
  fn into_erased(self: Arc<Self>) -> Result<Box<dyn Any + Send + Sync>, Arc<dyn Payload>> {
    take_erased_arc(self)
  }

  fn take_into(&mut self, slot: &mut dyn Any) -> bool {
    if let Some(target) = slot.downcast_mut::<Option<M>>() {
      *target = self.0.take();
      return target.is_some();
    }
    false
  }

  fn take_erased(&mut self) -> Option<Box<dyn Any + Send + Sync>> {
    self.0.take().map(|payload| Box::new(payload) as _)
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
/// lies beside its count, so a message is one allocation.

#[derive(Clone)]
pub struct Message {
  payload: Arc<dyn Payload>,
}

impl Message {
  /// Wraps a value as a message.
  ///
  /// A `Message` given to this function is returned unchanged, so forwarding a
  /// message keeps the payload a recipient can compare against.
  pub fn new<M: Any + Send + Sync>(payload: M) -> Self {
    let mut payload = PlainPayload(Some(payload));
    // A message moves out as it is, so forwarding one leaves its count alone.
    match (&mut payload.0 as &mut dyn Any).downcast_mut::<Option<Self>>().and_then(Option::take) {
      | Some(message) => message,
      | None => Self { payload: arc_dyn::<_, dyn Payload>(payload, |pointer| pointer) },
    }
  }

  /// Wraps an envelope, whose markers and logged type are those of the
  /// message inside.
  ///
  /// The envelope itself stays available as `M` for routing and downcasting.
  #[doc(hidden)]
  pub fn from_envelope<M: MessageEnvelope>(envelope: M) -> Self {
    Self { payload: arc_dyn::<_, dyn Payload>(EnvelopePayload::new(envelope), |pointer| pointer) }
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
    Self { payload: arc_dyn::<_, dyn Payload>(DisplayPayload(Some(payload)), |pointer| pointer) }
  }

  /// Wraps a [`ConsistentHashable`] value as a message, preserving its
  /// consistent hash key for consistent-hashing routers.
  pub fn from_hashable<M: Any + ConsistentHashable>(payload: M) -> Self {
    Self { payload: arc_dyn::<_, dyn Payload>(HashablePayload(Some(payload)), |pointer| pointer) }
  }

  /// Returns the consistent hash key when this message was built with
  /// [`from_hashable`](Self::from_hashable).
  #[must_use]
  pub fn consistent_hash_key(&self) -> Option<ConsistentHashKey> {
    self.payload.consistent_hash_key()
  }

  /// Returns the text Pekko's `value.toString` would print for the
  /// payload.
  ///
  /// A value wrapped with [`with_display`](Self::with_display) answers
  /// with its `Display`; a plain string, an integer, or a boolean
  /// answers with its own text, without quotes; anything else answers
  /// with the name of its type.
  pub fn display_text(&self) -> String {
    if self.payload.has_display() {
      return format!("{}", DisplayAdapter(&*self.payload));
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
    self.payload.as_any().and_then(|any| any.downcast_ref::<T>())
  }

  /// Returns a mutable reference to the payload as `T` when this message is its
  /// sole owner, avoiding interior-mutability locks on single-owner deliveries.
  #[doc(hidden)]
  pub fn downcast_mut<T: Any>(&mut self) -> Option<&mut T> {
    Arc::get_mut(&mut self.payload).and_then(Payload::as_any_mut).and_then(|any| any.downcast_mut::<T>())
  }

  /// Returns whether both messages are handles of one object, as `eq` of the
  /// JVM compares two references.
  ///
  /// Clones of a message are handles of one object. Two messages made from
  /// equal values are not.
  #[must_use]
  pub fn is_same_object(&self, other: &Self) -> bool {
    Arc::ptr_eq(&self.payload, &other.payload)
  }

  /// Moves an unshared payload into a type-erased box, retaining its concrete type.
  ///
  /// # Errors
  ///
  /// Returns the original message when another handle shares its payload.
  pub fn try_into_erased_payload(self) -> Result<Box<dyn Any + Send>, Self> {
    #[cfg(target_has_atomic = "ptr")]
    {
      self.payload.into_erased().map(|boxed| boxed as Box<dyn Any + Send>).map_err(|payload| Self { payload })
    }
    #[cfg(not(target_has_atomic = "ptr"))]
    {
      let mut message = self;
      message.payload_mut().and_then(Payload::take_erased).map(|boxed| boxed as Box<dyn Any + Send>).ok_or(message)
    }
  }

  /// Returns the payload when no other handle shares it.
  fn payload_mut(&mut self) -> Option<&mut dyn Payload> {
    Arc::get_mut(&mut self.payload)
  }

  /// Returns this message as one that a router gives to its head.
  pub(crate) fn for_routing_head(self) -> Self {
    self.marked(Mark::RoutingHead)
  }

  fn marked(self, mark: Mark) -> Self {
    Self { payload: arc_dyn::<_, dyn Payload>(MarkedPayload::new(self, mark), |pointer| pointer) }
  }

  /// Returns whether it was made with [`for_routing_head`](Self::for_routing_head).
  pub(crate) fn is_for_routing_head(&self) -> bool {
    self.payload.is_for_routing_head()
  }

  /// Returns this message as one that is sent anew, which no router gives to its head for the sake of
  /// [`for_routing_head`](Self::for_routing_head). Every other mark stays.
  pub(crate) fn without_routing_head(self) -> Self {
    self.payload.without_routing_head().unwrap_or(self)
  }

  /// Returns this message as one that was made from `event`, the result of
  /// [`dead_letter_event`](Self::dead_letter_event), or as it is without one.
  ///
  /// The receiver reads the message as before. If nobody takes it, it becomes what `event` would
  /// have become, as a subscriber of Pekko is told the event itself (`event/EventStream.scala:51-54`).
  #[doc(hidden)]
  #[must_use]
  pub fn made_from(self, event: Option<Self>) -> Self {
    match event {
      | Some(event) if self.payload.dead_letter_event().is_none() => self.marked(Mark::DeadLetterEvent(event)),
      | _ => self,
    }
  }

  /// Returns the `DeadLetter` or the `SuppressedDeadLetter` that this message is or was made from.
  #[doc(hidden)]
  #[must_use]
  pub fn dead_letter_event(&self) -> Option<Self> {
    if let Some(event) = self.payload.dead_letter_event() {
      return Some(event.clone());
    }
    (self.is::<DeadLetter>() || self.is::<SuppressedDeadLetter>()).then(|| self.clone())
  }

  /// Returns what the dead letters get of this message: the dead letter it was made from, or itself.
  ///
  /// Nobody takes the message that was made from it, so a panic of its drop stays inside, and the
  /// system of `dead_letters` logs it.
  pub(crate) fn into_refused(self, dead_letters: &ActorRef) -> Self {
    let Some(event) = self.payload.dead_letter_event().cloned() else {
      return self;
    };
    SharedTables::drop_untaken(self, || dead_letters.system_tables());
    event
  }

  /// Calls `inspect` with a borrow of the concrete payload as `dyn Any`.
  ///
  /// # Panics
  ///
  /// Panics if the payload has been moved out. The methods that move it out
  /// consume the message, so a caller does not see this panic.
  pub fn inspect_payload<R>(&self, inspect: impl FnOnce(&dyn Any) -> R) -> R {
    inspect(self.payload.as_any().expect("message has a payload"))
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
    if let Some(payload) = Arc::get_mut(&mut message.payload) {
      if payload.take_into(&mut inner) {
        if let Some(value) = inner {
          return Ok(value);
        }
      }
    }
    #[cfg(target_has_atomic = "ptr")]
    if message.payload.payload_type_id() == TypeId::of::<T>() {
      return match message.payload.into_erased() {
        | Ok(boxed) => match boxed.downcast::<T>() {
          | Ok(value) => Ok(*value),
          | Err(other) => Err(Self::new(other)),
        },
        | Err(payload) => Err(Self { payload }),
      };
    }
    Err(message)
  }

  /// Returns the type of the payload it carries.
  ///
  /// A publisher that receives a `Message` needs this to route the message by
  /// the class of what it carries rather than the class of `Message` itself,
  /// which is how `EventStream` behaves in Pekko: an event is published to the
  /// subscribers of `event.getClass`.
  pub(crate) fn payload_type_id(&self) -> TypeId {
    self.payload.payload_type_id()
  }

  /// Returns the transport of a message that needs unwrapping for verification.
  pub(crate) fn transport(&self) -> Option<&dyn MessageTransport> {
    self.payload.transport()
  }

  /// Returns what the message is to the cell of an actor, which its payload
  /// answers in one call.
  fn payload_kind(&self) -> MessageKind {
    self.payload.kind()
  }

  /// Returns the type whose `DeadLetterSuppression` and `ControlMessage`
  /// markers this message has: that of the message inside an envelope, or of
  /// the payload.
  pub(crate) fn marker_type_id(&self) -> TypeId {
    self.payload.marker_type_id()
  }

  /// Returns the type whose `NotInfluenceReceiveTimeout` marker this message
  /// has.
  pub(crate) fn receive_timeout_type_id(&self) -> TypeId {
    self.payload.receive_timeout_type_id()
  }

  /// Returns the name of the type of the payload it carries.
  ///
  /// This is the type a receiver can downcast the message to.
  pub fn payload_type_name(&self) -> &'static str {
    self.payload.type_name()
  }

  /// Returns the type name of the payload, or of the message inside a typed envelope. Logs name a
  /// message by it, as Pekko names the class of a `WrappedMessage`'s message.
  pub fn unwrapped_type_name(&self) -> &'static str {
    self.payload.unwrapped_type_name()
  }

  /// Returns whether the payload has the given type.
  pub fn is<T: Any>(&self) -> bool {
    self.payload.as_any().is_some_and(|any| any.is::<T>())
  }

  /// Returns whether a message from another system can do harm, so that a system in untrusted mode does not
  /// accept it (Pekko's `PossiblyHarmful`, `Actor.scala:36-40`).
  ///
  /// These are the messages that Pekko gives the marker: [`PoisonPill`], [`Kill`], [`Terminated`],
  /// `AddressTerminated`, [`ReceiveTimeout`], every [`SystemMessage`] and [`ActorSelectionMessage`]
  /// (`Actor.scala:47-153`, `SystemMessage.scala:202`, `ActorSelection.scala:291-297`). Of a selection it
  /// looks at the selection only, and not at the message inside.
  #[must_use]
  pub fn is_possibly_harmful(&self) -> bool {
    let message = self.marker_type_id();
    [
      TypeId::of::<PoisonPill>(),
      TypeId::of::<Kill>(),
      TypeId::of::<Terminated>(),
      TypeId::of::<AddressTerminated>(),
      TypeId::of::<ReceiveTimeout>(),
      TypeId::of::<SystemMessage>(),
      TypeId::of::<ActorSelectionMessage>(),
    ]
    .contains(&message)
  }

  /// Returns whether the cell of an actor receives the message itself, rather
  /// than the actor (Pekko's `AutoReceivedMessage`).
  pub(crate) fn is_auto_received(&self) -> bool {
    matches!(MessageKind::of(self), MessageKind::AutoReceived(_))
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
