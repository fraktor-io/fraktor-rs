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

//! An actor that takes its messages by value and is done with one whose `Drop` panics (#3919).
//!
//! Pekko only forgets a message (`ActorCell.scala:578`), so its end fails nobody.

use std::{
  io, mem,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  message::Message,
};

type Journal = Arc<Mutex<Vec<String>>>;

fn note(journal: &Journal, entry: impl Into<String>) {
  journal.lock().expect("no panic holds the journal").push(entry.into());
}

/// A value whose drop panics.
struct Brittle(&'static str, Journal);

impl Drop for Brittle {
  fn drop(&mut self) {
    note(&self.1, format!("dropped {}", self.0));
    panic!("the drop of {} panics", self.0);
  }
}

enum Request {
  Next,
  Discard(Vec<Brittle>),
  DiscardAndFail(Brittle),
  DiscardAtTheEnd(Brittle),
}

struct Worker {
  journal: Journal,
  at_the_start: Vec<Brittle>,
  at_the_end: Option<Brittle>,
}

impl Actor for Worker {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    note(&self.journal, "started");
    for value in self.at_the_start.drain(..) {
      context.discard(Message::new(value));
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(value) = self.at_the_end.take() {
      context.discard(Message::new(value));
    }
    note(&self.journal, "stopped");
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.try_into_inner::<Request>() {
      | Ok(Request::Next) => note(&self.journal, "next"),
      | Ok(Request::Discard(values)) => {
        for value in values {
          context.discard(Message::new(value));
        }
      },
      | Ok(Request::DiscardAndFail(value)) => {
        context.discard(Message::new(value));
        return Err(io::Error::other("the actor fails").into());
      },
      | Ok(Request::DiscardAtTheEnd(value)) => {
        self.at_the_end = Some(value);
        context.stop(&context.self_ref());
      },
      | Err(message) => context.unhandled(message),
    }
    Ok(())
  }

  fn retains_message_during_receive(&self) -> bool {
    false
  }
}

/// Discards a value for each message that is one. The cell keeps a copy of the message meanwhile.
struct Keeper(Journal);

impl Actor for Keeper {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Brittle>() {
      context.discard(Message::new(Brittle("the discarded", self.0.clone())));
    } else {
      note(&self.0, "next");
    }
    Ok(())
  }
}

struct Scene {
  system: ActorSystem,
  worker: ActorRef,
  journal: Journal,
}

impl Scene {
  fn start(name: &str) -> Self {
    Self::start_with(name, &[])
  }

  /// The first instance of the worker discards a value for each of `names` as it starts.
  fn start_with(name: &str, names: &'static [&'static str]) -> Self {
    let journal = Journal::default();
    // The listener that logs dead letters would hold an unhandled message for a while.
    let quiet = ActorSystemSetup::empty().with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
    let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), quiet);
    let errors = journal.clone();
    let listener = system.downgrade().function_ref("errors", move |_, message| {
      if let Some(error) = message.downcast_ref::<Error>() {
        note(&errors, format!("error: {}", error.message().unwrap_or_default()));
      }
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Error>()));
    let of_worker = journal.clone();
    let worker = system.actor_of(Props::new(move || Worker {
      at_the_start: names.iter().map(|name| Brittle(name, of_worker.clone())).collect(),
      journal: of_worker.clone(),
      at_the_end: None,
    }));
    system.run_until_idle();
    Self { system, worker, journal }
  }

  fn brittle(&self, name: &'static str) -> Brittle {
    Brittle(name, self.journal.clone())
  }

  /// Returns what has happened since the last call.
  fn seen(&self) -> Vec<String> {
    mem::take(&mut *self.journal.lock().expect("no panic holds the journal"))
  }

  /// Sends `message` and an ordinary one behind it, and returns what has happened since the start.
  fn tell<M: Send + Sync + 'static>(&mut self, message: M) -> Vec<String> {
    self.worker.tell(message, self.worker.no_sender());
    self.worker.tell(Request::Next, self.worker.no_sender());
    self.system.run_until_idle();
    self.seen()
  }
}

#[test]
fn an_unhandled_message_that_panics_as_it_is_dropped_does_not_fail_the_actor() {
  let mut scene = Scene::start("discarded-unhandled");
  let seen = scene.tell(scene.brittle("one"));
  assert_eq!(seen, ["started", "dropped one", "error: the drop of one panics", "next"]);
}

#[test]
fn each_discarded_message_is_dropped_though_the_first_one_panics() {
  let mut scene = Scene::start("discarded-both");
  let seen = scene.tell(Request::Discard(vec![scene.brittle("one"), scene.brittle("two")]));
  let ends = ["dropped one", "error: the drop of one panics", "dropped two", "error: the drop of two panics"];
  assert_eq!(seen, [&["started"][..], &ends, &["next"]].concat());
}

#[test]
fn a_handled_message_and_a_discarded_one_that_both_panic_do_not_fail_the_actor() {
  let mut scene = Scene::start("discarded-and-handled");
  let of_keeper = scene.journal.clone();
  scene.worker = scene.system.actor_of(Props::new(move || Keeper(of_keeper.clone())));
  assert_eq!(scene.seen(), ["started"]);
  let seen = scene.tell(scene.brittle("the handled"));
  let handled = ["dropped the handled", "error: the drop of the handled panics"];
  let discarded = ["dropped the discarded", "error: the drop of the discarded panics"];
  assert_eq!(seen, [&handled[..], &discarded, &["next"]].concat());
}

#[test]
fn a_failure_of_the_actor_stays_one_failure_with_a_discarded_message() {
  let mut scene = Scene::start("discarded-failing");
  let seen = scene.tell(Request::DiscardAndFail(scene.brittle("one")));
  let count = |entry: &str| seen.iter().filter(|noted| noted.contains(entry)).count();
  assert_eq!(count("error: the drop of one panics"), 1, "{seen:?}");
  assert_eq!(count("the actor fails"), 1, "{seen:?}");
  // The default strategy restarts the actor once, for its own failure.
  assert_eq!(count("started"), 2, "{seen:?}");
  assert_eq!(seen.last().map(String::as_str), Some("next"), "{seen:?}");
}

#[test]
fn a_message_discarded_by_the_last_hook_of_the_actor_is_dropped() {
  let mut scene = Scene::start("discarded-at-the-end");
  let seen = scene.tell(Request::DiscardAtTheEnd(scene.brittle("one")));
  assert_eq!(seen, ["started", "stopped", "dropped one", "error: the drop of one panics"]);
}

/// Nobody has sent the actor a message yet, so the end of the hook is what drops them.
#[test]
fn the_messages_discarded_by_a_hook_are_dropped_as_it_returns() {
  let mut scene = Scene::start_with("discarded-at-the-start", &["one", "two"]);
  let ends = ["dropped one", "error: the drop of one panics", "dropped two", "error: the drop of two panics"];
  assert_eq!(scene.seen(), [&["started"][..], &ends].concat());
  assert_eq!(scene.tell(Request::Discard(Vec::new())), ["next"]);
}
