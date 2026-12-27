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

//! Who a message names as its sender when it was sent without one, at the
//! places that the replay of `message_sender_contract.qnt` does not reach
//! (#101).

use std::{
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  dead_letter::{DeadLetterSuppression, SuppressedDeadLetter},
  deploy::GroupKind,
  supervision::ActorError,
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::{
  management::AddRoutee, router_config::GroupRouterConfig, CustomRoutee, Routee,
};

/// The senders that a reader saw.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<ActorRef>>>);

impl Seen {
  fn note(&self, sender: ActorRef) {
    self.0.lock().unwrap().push(sender);
  }

  fn take(&self) -> Vec<ActorRef> {
    mem::take(&mut *self.0.lock().unwrap())
  }
}

fn system() -> ActorSystem {
  ActorSystem::new("MissingSender", Arc::new(ChannelBoundary::new()))
}

struct Aside;

struct Quiet;

impl DeadLetterSuppression for Quiet {}

/// Puts an `Aside` into the stash, and takes the stash out at anything else.
struct Stashing(Seen);

impl Actor for Stashing {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Aside>() {
      context.stash()?;
    } else {
      for (_, sender) in context.clear_stash() {
        self.0.note(sender);
      }
    }
    Ok(())
  }
}

/// Notes the sender that a suppressed dead letter names.
struct Listener(Seen);

impl Actor for Listener {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let letter = message.downcast_ref::<SuppressedDeadLetter>().expect("the only class it listens to");
    if letter.message().is::<Quiet>() {
      self.0.note(letter.sender().clone());
    }
    Ok(())
  }
}

impl CustomRoutee for Seen {
  fn send(&self, _message: Message, sender: ActorRef) {
    self.note(sender);
  }
}

// `StashSupport.clearStash` hands out the envelopes (`Stash.scala:259-263`),
// whose sender is the dead letters when nobody sent the message
// (`AbstractDispatcher.scala:51`).
#[test]
fn a_cleared_stash_names_the_dead_letters_when_nobody_sent_the_message() {
  let mut system = system();
  let seen = Seen::default();
  let noted = seen.clone();
  let actor = system.actor_of(Props::new(move || Stashing(noted.clone())));
  let asker = system.function_ref("asker", |_, _| {});

  actor.tell(Aside, actor.no_sender());
  actor.tell(Aside, asker.clone());
  actor.tell((), actor.no_sender());
  system.run_until_idle();

  assert_eq!(seen.take(), [system.dead_letters(), asker]);
}

// `RoutedActorCell.sendMessage` routes `envelope.sender`
// (`RoutedActorCell.scala:145-150`).
#[test]
fn a_custom_routee_gets_the_dead_letters_when_nobody_sent_the_message() {
  let mut system = system();
  let seen = Seen::default();
  let router = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, vec![])));
  let asker = system.function_ref("asker", |_, _| {});
  router.tell(AddRoutee::new(Routee::Custom(Arc::new(seen.clone()))), router.no_sender());
  system.run_until_idle();

  router.tell((), router.no_sender());
  router.tell((), asker.clone());
  system.run_until_idle();

  assert_eq!(seen.take(), [system.dead_letters(), asker]);
}

// `publishSupressedDeadLetter` puts `provider.deadLetters` in for
// `Actor.noSender` (`ActorRef.scala:694-696`).
#[test]
fn a_suppressed_dead_letter_names_the_dead_letters_when_nobody_sent_the_message() {
  let mut system = system();
  system.register_dead_letter_suppression::<Quiet>();
  let seen = Seen::default();
  let noted = seen.clone();
  let listener = system.actor_of(Props::new(move || Listener(noted.clone())));
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<SuppressedDeadLetter>()));
  let stopped = system.actor_of(Props::new(|| Stashing(Seen::default())));
  let asker = system.function_ref("asker", |_, _| {});
  system.stop(&stopped);
  system.run_until_idle();

  stopped.tell(Quiet, stopped.no_sender());
  stopped.tell(Quiet, asker.clone());
  system.dead_letters().tell(Quiet, stopped.no_sender());
  system.run_until_idle();

  assert_eq!(seen.take(), [system.dead_letters(), asker, system.dead_letters()]);
}

// `InternalActorRef.provider` of the reference (`ActorRef.scala:253`), read by
// an ask that has to name the dead letters (`AskSupport.scala:292,404,409`).
#[test]
fn a_reference_knows_the_dead_letters_of_the_system_it_sends_into() {
  let mut system = system();
  let dead_letters = system.dead_letters();
  let actor = system.actor_of(Props::new(|| Stashing(Seen::default())));
  let router = system.actor_of(Props::empty().with_group_router(GroupRouterConfig::new(GroupKind::RoundRobin, vec![])));
  let function = system.function_ref("function", |_, _| {});
  system.run_until_idle();

  assert_eq!(actor.provider_dead_letters(), Some(dead_letters.clone()));
  assert_eq!(router.provider_dead_letters(), Some(dead_letters.clone()));
  assert_eq!(dead_letters.provider_dead_letters(), Some(dead_letters.clone()));
  assert_eq!(function.provider_dead_letters(), None, "a function reference belongs to no provider");
  assert_eq!(actor.no_sender().provider_dead_letters(), None, "nobody belongs to no provider");

  system.stop(&actor);
  system.run_until_idle();
  assert_eq!(actor.provider_dead_letters(), Some(dead_letters), "also once the actor has stopped");
}
