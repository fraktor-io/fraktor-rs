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

//! Unit tests for [`Message`](super::Message).

use super::{EnvelopePayload, Message, MessageEnvelope, Payload};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::{DeadLetter, SuppressedDeadLetter};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{
  actor_ref::ActorRef, actor_selection::ActorSelectionMessage, death_watch::AddressTerminated,
  receive_timeout::ReceiveTimeout, Actor, ActorContext, Identify, Kill, PoisonPill, Props, Terminated,
};
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::sync::{arc_dyn, Arc};
use crate::kernel::tests::ChannelBoundary;
use alloc::boxed::Box;
use alloc::{format, string::String, vec::Vec};
use core::any::{self, Any, TypeId};
use core::fmt;
#[cfg(target_has_atomic = "ptr")]
use core::mem::size_of;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use fraktor_actor_domain::actor::Address;

#[test]
fn a_static_string_equals_the_same_text() {
  let message = Message::new("hello world");

  assert_eq!(message, *"hello world");
}

#[test]
fn a_static_string_differs_from_other_text() {
  let message = Message::new("hello world");

  assert_ne!(message, *"goodbye");
}

#[test]
fn a_non_string_payload_never_equals_text() {
  let message = Message::new(42_u32);

  assert_ne!(message, *"42");
}

#[test]
fn downcast_returns_the_payload_of_the_matching_type() {
  let message = Message::new(42_u32);

  assert_eq!(message.downcast_ref::<u32>(), Some(&42));
  assert_eq!(message.downcast_ref::<i64>(), None);
}

#[test]
fn debug_shows_the_text_of_a_static_string() {
  let message = Message::new("hello world");

  assert_eq!(format!("{message:?}"), "\"hello world\"");
}

#[derive(Debug, PartialEq, Eq)]
struct UniquePayload(u32);

#[test]
fn try_into_inner_unwraps_a_unique_non_clone_payload() {
  let message = Message::new(UniquePayload(7));

  assert_eq!(message.try_into_inner::<UniquePayload>().ok(), Some(UniquePayload(7)));
}

#[test]
fn try_into_inner_keeps_message_on_type_mismatch_or_shared_clone() {
  let message = Message::new(UniquePayload(7));
  let message = message.try_into_inner::<u32>().expect_err("wrong type must return Err(self)");
  let shared = message.clone();
  let returned = message.try_into_inner::<UniquePayload>().expect_err("shared clone must return Err(self)");

  assert_eq!(returned.downcast_ref::<UniquePayload>(), Some(&UniquePayload(7)));
  assert_eq!(shared.downcast_ref::<UniquePayload>(), Some(&UniquePayload(7)));
}

#[test]
fn try_into_erased_payload_preserves_a_shared_message() {
  let message = Message::new(UniquePayload(7));
  let shared = message.clone();
  let returned = message.try_into_erased_payload().expect_err("shared clone must return Err(self)");

  assert_eq!(returned.downcast_ref::<UniquePayload>(), Some(&UniquePayload(7)));
  assert_eq!(shared.downcast_ref::<UniquePayload>(), Some(&UniquePayload(7)));
  drop(shared);
  let owned = returned.try_into_erased_payload().expect("message is owned once the other handle is dropped");
  assert_eq!(*owned.downcast::<UniquePayload>().expect("the original payload type"), UniquePayload(7));
}

#[test]
fn display_text_formats_display_strings_integers_and_booleans() {
  assert_eq!(Message::with_display(7_u32).display_text(), "7");
  assert_eq!(Message::new("static text").display_text(), "static text");
  assert_eq!(Message::new(String::from("owned text")).display_text(), "owned text");
  assert_eq!(Message::new(-1_i32).display_text(), "-1");
  assert_eq!(Message::new(-2_i64).display_text(), "-2");
  assert_eq!(Message::new(-3_i8).display_text(), "-3");
  assert_eq!(Message::new(-4_i16).display_text(), "-4");
  assert_eq!(Message::new(-5_i128).display_text(), "-5");
  assert_eq!(Message::new(-6_isize).display_text(), "-6");
  assert_eq!(Message::new(1_u32).display_text(), "1");
  assert_eq!(Message::new(2_u64).display_text(), "2");
  assert_eq!(Message::new(3_u8).display_text(), "3");
  assert_eq!(Message::new(4_u16).display_text(), "4");
  assert_eq!(Message::new(5_u128).display_text(), "5");
  assert_eq!(Message::new(6_usize).display_text(), "6");
  assert_eq!(Message::new(true).display_text(), "true");
  assert_eq!(Message::new(false).display_text(), "false");
}

#[test]
fn display_text_falls_back_to_the_payload_type_name() {
  assert_eq!(Message::new(UniquePayload(7)).display_text(), core::any::type_name::<UniquePayload>());
}

/// A payload that counts how often it is asked what it is.
struct Questioned(Arc<AtomicUsize>);

impl Payload for Questioned {
  fn payload_type_id(&self) -> TypeId {
    self.0.fetch_add(1, Ordering::SeqCst);
    TypeId::of::<Self>()
  }

  fn type_name(&self) -> &'static str {
    any::type_name::<Self>()
  }

  fn as_any(&self) -> Option<&dyn Any> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Some(self)
  }

  #[cfg(target_has_atomic = "ptr")]
  fn into_erased(self: Arc<Self>) -> Result<Box<dyn Any + Send + Sync>, Arc<dyn Payload>> {
    Err(self)
  }

  fn fmt_display(&self, _formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
    None
  }

  fn has_display(&self) -> bool {
    false
  }
}

/// Counts what it receives without looking at it.
struct Counting(Arc<AtomicUsize>);

impl Actor for Counting {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn an_ordinary_message_is_asked_once_what_it_is_on_its_way_to_the_actor() {
  let mut system = ActorSystem::new("QuestionedPayload", Arc::new(ChannelBoundary::new()));
  let received = Arc::new(AtomicUsize::new(0));
  let actor = system.actor_of(Props::new({
    let received = Arc::clone(&received);
    move || Counting(Arc::clone(&received))
  }));
  system.run_until_idle();
  let questions = Arc::new(AtomicUsize::new(0));
  let payload = Questioned(Arc::clone(&questions));

  actor.tell(Message { payload: arc_dyn::<_, dyn Payload>(payload, |pointer| pointer) }, system.dead_letters());
  system.run_until_idle();

  assert_eq!(received.load(Ordering::SeqCst), 1, "the actor received the message");
  assert_eq!(questions.load(Ordering::SeqCst), 1);
}

// `Actor.scala:47-153`, `SystemMessage.scala:202`, `ActorSelection.scala:291-297`.
#[test]
fn the_messages_that_pekko_marks_are_possibly_harmful() {
  let actor = ActorRef::ignore();
  let selection = ActorSelectionMessage::new(Message::new("harmless"), Vec::new(), false);
  for message in [
    Message::new(PoisonPill),
    Message::new(Kill),
    Message::new(Terminated::new(actor.clone(), true, false)),
    Message::new(AddressTerminated::new(Address::new("fraktor", "gone"))),
    Message::new(ReceiveTimeout::new(Duration::from_secs(1))),
    Message::new(SystemMessage::Terminate),
    Message::new(SystemMessage::Watch { watchee: actor.clone(), watcher: actor }),
    Message::new(selection),
  ] {
    assert!(message.is_possibly_harmful(), "{}", message.payload_type_name());
  }
}

#[test]
fn other_messages_are_not_possibly_harmful() {
  for message in [Message::new("hello"), Message::new(Identify::new(1)), Message::with_display(7_u8)] {
    assert!(!message.is_possibly_harmful(), "{}", message.payload_type_name());
  }
}

#[derive(Debug, PartialEq, Eq)]
struct CustomEnvelope(u64);

impl MessageEnvelope for CustomEnvelope {
  type Message = u64;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<u64>()
  }
}

#[test]
fn from_envelope_try_into_inner_extracts_unique_and_preserves_mismatch_or_shared() {
  let message = Message::from_envelope(CustomEnvelope(99));
  let message = message.try_into_inner::<u64>().expect_err("wrong type must return Err(self)");
  let shared = message.clone();
  let returned = message.try_into_inner::<CustomEnvelope>().expect_err("shared clone must return Err(self)");

  assert_eq!(returned.downcast_ref::<CustomEnvelope>(), Some(&CustomEnvelope(99)));
  assert_eq!(shared.downcast_ref::<CustomEnvelope>(), Some(&CustomEnvelope(99)));
  drop(shared);

  assert_eq!(returned.try_into_inner::<CustomEnvelope>().ok(), Some(CustomEnvelope(99)));
}

#[test]
fn from_envelope_try_into_erased_payload_extracts_unique_and_preserves_shared() {
  let message = Message::from_envelope(CustomEnvelope(42));
  let shared = message.clone();
  let returned = message.try_into_erased_payload().expect_err("shared clone must return Err(self)");

  assert_eq!(returned.downcast_ref::<CustomEnvelope>(), Some(&CustomEnvelope(42)));
  assert_eq!(shared.downcast_ref::<CustomEnvelope>(), Some(&CustomEnvelope(42)));
  drop(shared);

  let owned = returned.try_into_erased_payload().expect("unique envelope must extract as erased payload");
  assert_eq!(*owned.downcast::<CustomEnvelope>().expect("original envelope type"), CustomEnvelope(42));
}

#[test]
fn routing_head_wrapping_envelope_preserves_owned_extraction() {
  let message = Message::from_envelope(CustomEnvelope(7)).for_routing_head();
  let message = message.try_into_inner::<u64>().expect_err("wrong type must preserve head wrapper");
  assert!(message.is_for_routing_head());
  let shared = message.clone();
  let returned = message.try_into_inner::<CustomEnvelope>().expect_err("shared head wrapper must return Err(self)");
  assert!(returned.is_for_routing_head());
  drop(shared);
  assert_eq!(returned.try_into_inner::<CustomEnvelope>().ok(), Some(CustomEnvelope(7)));

  let head_erased = Message::from_envelope(CustomEnvelope(8)).for_routing_head();
  let shared_erased = head_erased.clone();
  let returned_erased = head_erased.try_into_erased_payload().expect_err("shared head wrapper must return Err(self)");
  assert!(returned_erased.is_for_routing_head());
  drop(shared_erased);
  let owned = returned_erased.try_into_erased_payload().expect("unique head wrapper must extract erased payload");
  assert_eq!(*owned.downcast::<CustomEnvelope>().expect("original envelope type"), CustomEnvelope(8));
}

#[test]
fn a_message_made_from_a_dead_letter_reads_as_itself_and_is_refused_as_the_dead_letter() {
  let nobody = ActorRef::ignore().no_sender();
  let letter = Message::new(DeadLetter::new("undelivered", nobody.clone(), nobody.clone()));
  let suppressed = Message::new(SuppressedDeadLetter::new("undelivered", nobody.clone(), nobody.clone()));
  for event in [letter, suppressed] {
    let made = Message::from_envelope(CustomEnvelope(7)).made_from(event.dead_letter_event());
    assert_eq!(made.downcast_ref::<CustomEnvelope>(), Some(&CustomEnvelope(7)));
    assert_eq!(made.marker_type_id(), Message::from_envelope(CustomEnvelope(7)).marker_type_id());
    assert!(!made.is::<DeadLetter>() && !made.is::<SuppressedDeadLetter>());

    // What is made from it in turn, as behind a message adapter, keeps the first dead letter.
    let again = Message::new(8_u32).made_from(made.dead_letter_event());
    assert!(again.for_routing_head().into_refused(&nobody).is_same_object(&event));

    let shared = made.clone();
    let returned = made.try_into_inner::<CustomEnvelope>().expect_err("another handle shares the message");
    drop(shared);
    assert!(returned.clone().into_refused(&nobody).is_same_object(&event));
    assert_eq!(returned.try_into_inner::<CustomEnvelope>().ok(), Some(CustomEnvelope(7)));
  }
}

#[test]
fn a_message_that_is_sent_anew_loses_the_mark_of_the_routing_head_and_no_other() {
  let nobody = ActorRef::ignore().no_sender();
  let plain = Message::from_envelope(CustomEnvelope(7));
  assert!(plain.clone().without_routing_head().is_same_object(&plain));
  let twice = plain.clone().for_routing_head().for_routing_head();
  assert!(twice.without_routing_head().is_same_object(&plain));

  let letter = Message::new(DeadLetter::new("undelivered", nobody.clone(), nobody.clone()));
  let made = || plain.clone().made_from(Some(letter.clone()));
  let inside = plain.clone().for_routing_head().made_from(Some(letter.clone()));
  for marked in [made(), made().for_routing_head(), inside] {
    let sent = marked.without_routing_head();
    assert!(!sent.is_for_routing_head());
    assert_eq!(sent.downcast_ref::<CustomEnvelope>(), Some(&CustomEnvelope(7)));
    assert!(sent.into_refused(&nobody).is_same_object(&letter));
  }

  // The mark leaves no handle behind, so the message can still be taken out.
  let alone = Message::from_envelope(CustomEnvelope(8)).for_routing_head().without_routing_head();
  assert_eq!(alone.try_into_inner::<CustomEnvelope>().ok(), Some(CustomEnvelope(8)));
}

#[test]
fn a_message_made_from_any_other_event_is_refused_as_itself() {
  let nobody = ActorRef::ignore();
  let event = Message::new("an event");
  let message = Message::new(7_u32);
  let made = message.clone().made_from(event.dead_letter_event());
  assert!(made.is_same_object(&message));
  assert!(made.into_refused(&nobody).is_same_object(&message));
}

/// A value whose drop panics.
struct Unruly;

impl Drop for Unruly {
  fn drop(&mut self) {
    panic!("the drop panics (expected)");
  }
}

#[test]
fn a_refused_message_keeps_the_panic_of_its_drop_from_the_dead_letter() {
  let nobody = ActorRef::ignore();
  let letter = Message::new(DeadLetter::new("undelivered", nobody.clone(), nobody.clone()));
  let made = Message::new(Unruly).made_from(letter.dead_letter_event());
  assert!(made.into_refused(&nobody).is_same_object(&letter));
}

#[cfg(target_has_atomic = "ptr")]
#[test]
fn envelope_payload_adds_no_option_padding_on_ptr_atomic_targets() {
  assert_eq!(size_of::<EnvelopePayload<CustomEnvelope>>(), size_of::<CustomEnvelope>());
}
