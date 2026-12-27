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

//! What a system message leads to that is sent to a reference that names no actor (#2572) or to
//! dead letters (#3241).

use std::{boxed::Box, format, mem, slice, string::String, sync::Mutex, vec, vec::Vec};

use fraktor_actor_kernel_domain::actor::Address;

use crate::kernel::{
  actor::{
    actor_path::{ActorPath, RootActorPath},
    actor_ref::ActorRef,
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    supervision::ActorError,
    Actor, ActorContext, Props, Terminated,
  },
  dispatch::{Failure, RestartCause, SystemMessage},
  event::{EventClass, EventStreamBus},
  executor::Executor,
  message::Message,
  sync::Arc,
  tests::ChannelBoundary,
};

mod empty_ref_system_message_mbt_test;

struct Sink;

impl Actor for Sink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// One published dead letter: its payload, its sender and its recipient.
#[derive(Clone, Debug, PartialEq)]
enum Seen {
  Dead(String, ActorRef, ActorRef),
  Suppressed(String, ActorRef, ActorRef),
}

struct Fixture {
  executor: Executor,
  _bus: EventStreamBus,
  seen: Arc<Mutex<Vec<Seen>>>,
  notices: Arc<Mutex<Vec<ActorRef>>>,
}

impl Fixture {
  fn new() -> Self {
    let root = RootActorPath::new(Address::new("pekko", "EmptyReference"));
    let executor = Executor::new(ActorPath::from_root(root), Arc::new(ChannelBoundary::new()));
    let bus = EventStreamBus::new();
    executor.set_dead_letter_bus(bus.downgrade());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let inbox = seen.clone();
    let collector = executor.function_ref("collector", move |_: Option<&ActorRef>, message: Message| {
      let event = if let Some(dead) = message.downcast_ref::<DeadLetter>() {
        Seen::Dead(payload(dead.message()), dead.sender().clone(), dead.recipient().clone())
      } else if let Some(dead) = message.downcast_ref::<SuppressedDeadLetter>() {
        Seen::Suppressed(payload(dead.message()), dead.sender().clone(), dead.recipient().clone())
      } else {
        return;
      };
      inbox.lock().unwrap().push(event);
    });
    bus.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
    bus.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
    Self { executor, _bus: bus, seen, notices: Arc::default() }
  }

  /// The reference that a path without an actor resolves to.
  fn nobody(&self) -> ActorRef {
    self.executor.resolve_actor_ref(&self.executor.user_guardian().path().with_child("nobody"))
  }

  fn actor(&self) -> ActorRef {
    self.executor.try_spawn_user(Props::new(|| Sink), None).unwrap()
  }

  /// A function reference that notes whose end it is told.
  fn watcher(&self) -> ActorRef {
    let inbox = self.notices.clone();
    self.executor.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
      if let Some(ended) = message.downcast_ref::<Terminated>() {
        inbox.lock().unwrap().push(ended.target().clone());
      }
    })
  }

  fn take_notices(&self) -> Vec<ActorRef> {
    mem::take(&mut *self.notices.lock().unwrap())
  }

  /// What was published since the last call. An ordinary message told to
  /// `empty` comes last, so that an empty answer is no lost subscription.
  fn seen_before_a_plain_message(&self, empty: &ActorRef) -> Vec<Seen> {
    let dead_letters = self.executor.dead_letters();
    empty.tell("plain", dead_letters.clone());
    let mut seen = mem::take(&mut *self.seen.lock().unwrap());
    assert_eq!(seen.pop(), Some(Seen::Dead("plain".into(), dead_letters, empty.clone())));
    seen
  }
}

fn payload(message: &Message) -> String {
  if let Some(system) = message.downcast_ref::<SystemMessage>() {
    return format!("{system:?}").split([' ', '(', '{']).next().unwrap_or_default().into();
  }
  message.downcast_ref::<&str>().map_or_else(|| "another payload".into(), |text| (*text).into())
}

fn notification(actor: &ActorRef) -> SystemMessage {
  SystemMessage::DeathWatchNotification { actor: actor.clone(), existence_confirmed: true, address_terminated: false }
}

/// `Terminate` and `DeathWatchNotification` are `DeadLetterSuppression`
/// (`SystemMessage.scala:247, 280-285`), and the sender that
/// `sendSystemMessage` names is `deadLetters` (`ActorRef.scala:651-654`).
#[test]
fn terminate_and_a_death_watch_notification_are_suppressed_dead_letters_of_the_empty_reference() {
  let fixture = Fixture::new();
  let empty = fixture.nobody();
  let actor = fixture.actor();
  let dead_letters = fixture.executor.dead_letters();

  fixture.executor.send_system_message(&empty, SystemMessage::Terminate);
  let terminate = Seen::Suppressed("Terminate".into(), dead_letters.clone(), empty.clone());
  assert_eq!(fixture.seen_before_a_plain_message(&empty), [terminate]);

  let notice = Seen::Suppressed("DeathWatchNotification".into(), dead_letters, empty.clone());
  fixture.executor.send_system_message(&empty, notification(&actor));
  assert_eq!(fixture.seen_before_a_plain_message(&empty), slice::from_ref(&notice));

  empty.send_death_watch_notification(&actor, true, false);
  assert_eq!(fixture.seen_before_a_plain_message(&empty), [notice], "also without the tables of the caller");
}

/// Sends `target` each message that is no `Watch` and is not suppressed, and
/// returns those that led to a letter.
fn published_for_the_rest(fixture: &Fixture, target: &ActorRef) -> Vec<(&'static str, Vec<Seen>)> {
  let actor = fixture.actor();
  let ignored = [
    ("Create", SystemMessage::Create { failure: None }),
    ("Suspend", SystemMessage::Suspend),
    ("Resume", SystemMessage::Resume { cause: None }),
    ("Recreate", SystemMessage::Recreate { cause: RestartCause::new(ActorError::message("restart")) }),
    ("Failed", SystemMessage::failed(Box::new(Failure::new(actor.clone(), ActorError::message("failed"))))),
    ("Supervise", SystemMessage::Supervise { child: actor.clone(), is_async: false }),
    ("Unwatch", SystemMessage::Unwatch { watchee: target.clone(), watcher: actor }),
  ];
  ignored
    .into_iter()
    .map(|(name, message)| {
      fixture.executor.send_system_message(target, message);
      (name, fixture.seen_before_a_plain_message(target))
    })
    .filter(|(_, seen)| !seen.is_empty())
    .collect()
}

/// `specialHandle` answers `false` for these, and `sendSystemMessage` ignores
/// the answer (`ActorRef.scala:651-654, 691`).
#[test]
fn every_other_system_message_to_an_empty_reference_is_ignored() {
  let fixture = Fixture::new();
  assert_eq!(published_for_the_rest(&fixture, &fixture.nobody()), []);
}

/// Only a `Watch` of the reference itself by somebody else is answered
/// (`ActorRef.scala:666-670`). A wrong answer to an empty watcher would show as
/// a suppressed `DeathWatchNotification`.
#[test]
fn an_empty_reference_answers_only_the_watch_of_somebody_else_on_itself() {
  let fixture = Fixture::new();
  let empty = fixture.nobody();
  let actor = fixture.actor();
  let watcher = fixture.watcher();

  let watch = |watchee: &ActorRef, watcher: &ActorRef| {
    let message = SystemMessage::Watch { watchee: watchee.clone(), watcher: watcher.clone() };
    fixture.executor.send_system_message(&empty, message);
    (fixture.take_notices(), fixture.seen_before_a_plain_message(&empty))
  };
  assert_eq!(watch(&empty, &watcher), (vec![empty.clone()], vec![]));
  let again = fixture.nobody();
  assert_eq!(watch(&again, &watcher), (vec![again.clone()], vec![]), "another handle of the same missing path");
  assert_eq!(watch(&actor, &watcher), (vec![], vec![]), "a watch of another actor");
  assert_eq!(watch(&actor, &empty), (vec![], vec![]), "a watch of another actor by the reference");
  assert_eq!(watch(&empty, &empty), (vec![], vec![]), "a watch of the reference by itself");
  assert_eq!(watch(&again, &again), (vec![], vec![]), "the same with other handles");
}

/// `DeadLetterActorRef` inherits `sendSystemMessage` (`ActorRef.scala:705-706`,
/// `:651-654`), so both ends of the letter are `deadLetters` (`:688-696`).
#[test]
fn terminate_and_a_death_watch_notification_to_dead_letters_are_suppressed_dead_letters() {
  let fixture = Fixture::new();
  let actor = fixture.actor();
  let dead_letters = fixture.executor.dead_letters();

  fixture.executor.send_system_message(&dead_letters, SystemMessage::Terminate);
  let terminate = Seen::Suppressed("Terminate".into(), dead_letters.clone(), dead_letters.clone());
  assert_eq!(fixture.seen_before_a_plain_message(&dead_letters), [terminate]);

  let notice = Seen::Suppressed("DeathWatchNotification".into(), dead_letters.clone(), dead_letters.clone());
  fixture.executor.send_system_message(&dead_letters, notification(&actor));
  assert_eq!(fixture.seen_before_a_plain_message(&dead_letters), slice::from_ref(&notice));

  dead_letters.send_death_watch_notification(&actor, true, false);
  assert_eq!(fixture.seen_before_a_plain_message(&dead_letters), [notice], "also without the tables of the caller");
}

/// As for an empty reference: `sendSystemMessage` ignores that `specialHandle`
/// answers `false` (`ActorRef.scala:651-654, 671, 691`).
#[test]
fn every_other_system_message_to_dead_letters_is_ignored() {
  let fixture = Fixture::new();
  assert_eq!(published_for_the_rest(&fixture, &fixture.executor.dead_letters()), []);
}

/// `DeadLetterActorRef` turns the rule of the empty reference around: it answers
/// a `Watch` that names it on neither side (`ActorRef.scala:717-722`).
#[test]
fn dead_letters_answer_only_a_watch_that_does_not_name_them() {
  let fixture = Fixture::new();
  let empty = fixture.nobody();
  let actor = fixture.actor();
  let watcher = fixture.watcher();
  let dead_letters = fixture.executor.dead_letters();

  let watch = |watchee: &ActorRef, watcher: &ActorRef| {
    let message = SystemMessage::Watch { watchee: watchee.clone(), watcher: watcher.clone() };
    fixture.executor.send_system_message(&dead_letters, message);
    (fixture.take_notices(), fixture.seen_before_a_plain_message(&dead_letters))
  };
  assert_eq!(watch(&actor, &watcher), (vec![actor.clone()], vec![]), "a watch of a live actor");
  assert_eq!(watch(&empty, &watcher), (vec![empty.clone()], vec![]), "a watch of a missing path");
  assert_eq!(watch(&dead_letters, &watcher), (vec![], vec![]), "a watch of dead letters");
  assert_eq!(watch(&actor, &dead_letters), (vec![], vec![]), "a watch by dead letters");
  assert_eq!(watch(&dead_letters, &dead_letters), (vec![], vec![]), "a watch of dead letters by themselves");
}

/// A target that is no empty reference keeps its own rules.
#[test]
fn other_targets_handle_system_messages_as_before() {
  let fixture = Fixture::new();
  let empty = fixture.nobody();
  let dead_letters = fixture.executor.dead_letters();
  let stopped = fixture.actor();
  fixture.executor.run_until_idle();
  fixture.executor.stop(&stopped);
  fixture.executor.run_until_idle();
  assert!(stopped.is_terminated());
  let function = fixture.executor.function_ref("function", |_: Option<&ActorRef>, _: Message| {});
  fixture.seen_before_a_plain_message(&empty);

  for target in [&stopped, &function] {
    fixture.executor.send_system_message(target, SystemMessage::Suspend);
    let suspend = Seen::Dead("Suspend".into(), target.clone(), target.clone());
    assert_eq!(fixture.seen_before_a_plain_message(&empty), [suspend]);
  }
  fixture.executor.send_system_message(&stopped, SystemMessage::Terminate);
  let terminate = Seen::Suppressed("Terminate".into(), stopped, dead_letters);
  assert_eq!(fixture.seen_before_a_plain_message(&empty), [terminate]);
}
