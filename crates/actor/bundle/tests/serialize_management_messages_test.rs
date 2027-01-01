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

//! A router decides once where a message goes, by the message as it was sent (#3708).
//!
//! `RoutedActorCell.sendMessage` asks `isManagementMessage` of the envelope it is given, and the cell of
//! the head verifies the message after that (`routing/RoutedActorCell.scala:145-150`,
//! `actor/dungeon/Dispatch.scala:172-179`, commit `9fbd2283b1cf701c90a1223bf621942c191db61f`).

use std::sync::{mpsc, Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, dead_letter::DeadLetter, setup::ActorSystemSetup,
    supervision::ActorError, Actor, ActorContext, PoisonPill, Props, UnhandledMessage,
  },
  event::EventClass,
  message::Message,
  routing::{
    management::GetRoutees,
    router_config::{PoolKind, RouterConfig},
  },
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationSettings, Serializer, SerializerId,
  },
};

const DECODED: &str = "read back as text";

/// Reads every message back as a text.
struct Texts;

impl Serializer for Texts {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(9002)
  }

  fn class_name(&self) -> &str {
    "app.Texts"
  }

  fn include_manifest(&self) -> bool {
    true
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(DECODED))
  }
}

struct Worker(mpsc::Sender<Message>);

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.send(message).expect("the test listens");
    Ok(())
  }
}

fn system() -> ActorSystem {
  let serialization = SerializationSetup::new(|cx| {
    let bound =
      vec![cx.types().register::<GetRoutees>("app.GetRoutees"), cx.types().register::<&'static str>("app.Text")];
    vec![SerializerDetails::new("texts", Arc::new(Texts), bound)]
  });
  let settings = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
  let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(serialization);
  ActorSystem::with_setup("ManagementMessages", Arc::new(ChannelBoundary::new()), setup)
}

/// A management message that is read back as a text stays with the head, which does not know it.
#[test]
fn a_management_message_goes_to_the_head_whatever_is_read_back() {
  let mut system = system();
  let (sender, routed) = mpsc::channel();
  let router =
    system.actor_of(Props::new(move || Worker(sender.clone())).with_router(RouterConfig::new(PoolKind::RoundRobin, 1)));
  let (sender, unhandled) = mpsc::channel();
  let listener = system.downgrade().function_ref("unhandled", move |_, message| drop(sender.send(message)));
  system.event_stream().subscribe(Some(listener), EventClass::of::<UnhandledMessage>());
  system.run_until_idle();

  router.tell(GetRoutees, router.no_sender());
  system.run_until_idle();

  assert!(routed.try_iter().next().is_none(), "no routee gets a management message");
  let unhandled: Vec<_> = unhandled.try_iter().collect();
  let [event] = unhandled.as_slice() else { panic!("the head hands back one message: {}", unhandled.len()) };
  let event = event.downcast_ref::<UnhandledMessage>().expect("an unhandled message");
  assert_eq!(event.message().downcast_ref::<&str>(), Some(&DECODED));
  assert_eq!(event.recipient(), &router);
}

/// What a stopped router turns away is the message that was read back, and nothing around it.
#[test]
fn a_management_message_to_a_stopped_router_is_a_dead_letter_as_it_was_read() {
  let mut system = system();
  let (sender, _routed) = mpsc::channel();
  let router =
    system.actor_of(Props::new(move || Worker(sender.clone())).with_router(RouterConfig::new(PoolKind::RoundRobin, 1)));
  system.run_until_idle();
  router.tell(PoisonPill, router.no_sender());
  let (sender, letters) = mpsc::channel();
  let listener = system.downgrade().function_ref("letters", move |_, message| drop(sender.send(message)));
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

  router.tell(GetRoutees, router.no_sender());
  system.run_until_idle();

  let letters: Vec<_> = letters.try_iter().collect();
  let letters: Vec<_> = letters.iter().filter_map(|letter| letter.downcast_ref::<DeadLetter>()).collect();
  let [letter] = letters.as_slice() else { panic!("one dead letter: {}", letters.len()) };
  assert_eq!(letter.message().downcast_ref::<&str>(), Some(&DECODED));
  assert_eq!(letter.message().payload_type_name(), core::any::type_name::<&str>());
}

/// Starts a router with one routee, which passes on what it receives.
fn router(system: &mut ActorSystem) -> (ActorRef, mpsc::Receiver<Message>) {
  let (sender, routed) = mpsc::channel();
  let worker = Props::new(move || Worker(sender.clone()));
  (system.actor_of(worker.with_router(RouterConfig::new(PoolKind::RoundRobin, 1))), routed)
}

/// Passes on every event of the type `E`.
fn events_of<E: 'static>(system: &ActorSystem, name: &str) -> mpsc::Receiver<Message> {
  let (sender, events) = mpsc::channel();
  let listener = system.downgrade().function_ref(name, move |_, event| drop(sender.send(event)));
  system.event_stream().subscribe(Some(listener), EventClass::of::<E>());
  events
}

/// Asserts that a routee has the text, and that no head has left it unhandled.
fn assert_routed(routed: &mpsc::Receiver<Message>, unhandled: &mpsc::Receiver<Message>) {
  let routed: Vec<_> = routed.try_iter().collect();
  assert_eq!(routed.iter().map(|it| it.downcast_ref::<&str>()).collect::<Vec<_>>(), [Some(&DECODED)]);
  assert!(unhandled.try_iter().next().is_none(), "no head gets the text");
}

/// Each send asks `isManagementMessage` of the message it is given
/// (`routing/RoutedActorCell.scala:145-150`), so what an earlier router gave its head is a message like
/// any other to the next send (#3738). One of the routers still starts, and holds the message until then.
#[test]
fn what_a_head_left_unhandled_goes_to_a_routee_when_it_is_sent_again() {
  let mut system = system();
  let (first, routed_by_first) = router(&mut system);
  let (second, routed_by_second) = router(&mut system);
  let unhandled = events_of::<UnhandledMessage>(&system, "unhandled");
  system.run_until_idle();
  first.tell(GetRoutees, first.no_sender());
  system.run_until_idle();
  let event = unhandled.try_recv().expect("the head of the first router does not know the text");
  let event = event.downcast_ref::<UnhandledMessage>().expect("an unhandled message");

  let (starting, routed_by_starting) = router(&mut system);
  for (target, routed) in [(first, routed_by_first), (second, routed_by_second), (starting, routed_by_starting)] {
    target.tell(event.message().clone(), target.no_sender());
    system.run_until_idle();
    assert_routed(&routed, &unhandled);
  }
}

/// The same holds of what a stopped router turned away.
#[test]
fn what_a_stopped_head_turned_away_goes_to_a_routee_of_the_next_router() {
  let mut system = system();
  let (first, _routed) = router(&mut system);
  let (second, routed) = router(&mut system);
  system.run_until_idle();
  first.tell(PoisonPill, first.no_sender());
  let letters = events_of::<DeadLetter>(&system, "letters");
  let unhandled = events_of::<UnhandledMessage>(&system, "unhandled");
  first.tell(GetRoutees, first.no_sender());
  system.run_until_idle();
  let letter = letters.try_recv().expect("the first router has stopped");
  let letter = letter.downcast_ref::<DeadLetter>().expect("a dead letter");

  second.tell(letter.message().clone(), second.no_sender());
  system.run_until_idle();
  assert_routed(&routed, &unhandled);
}
