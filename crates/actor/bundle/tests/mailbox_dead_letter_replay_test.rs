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

//! Replays the mailbox dead letter routing traces on full and stopped mailboxes.

use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxDefinition, PushTimeout};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::{DeadLetter, DeadLetterSuppression, SuppressedDeadLetter},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  InitDropOverflow,
  InitDeferStopped,
  TellAccepted,
  TellOverflow,
  TellOverflowSuppressed,
  TellStopped,
  TellStoppedSuppressed,
  Drain,
  Stop,
}

#[derive(Deserialize)]
struct Step {
  action: Action,
  s: ModelState,
}

#[derive(Deserialize)]
struct ModelState {
  observed: Observation,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  handled: Vec<i64>,
  dead_letters: Vec<Publication>,
  stopped: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Publication {
  id: i64,
  on_sender: bool,
  suppressed: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  overflow_and_recovery_test: Vec<Step>,
  suppressed_overflow_and_recovery_test: Vec<Step>,
  tell_after_stop_test: Vec<Step>,
  suppressed_tell_after_stop_test: Vec<Step>,
  dropped_overflow_test: Vec<Step>,
  deferred_stopped_tell_test: Vec<Step>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("mailbox_dead_letter_routing_traces.json")).expect("decode the mailbox traces")
}

struct Sent {
  id: i64,
  thread: ThreadId,
}

struct SentSuppressed {
  id: i64,
  thread: ThreadId,
}

impl DeadLetterSuppression for SentSuppressed {}

struct RecordingActor(Arc<Mutex<Vec<i64>>>);

impl Actor for RecordingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(sent) = message.downcast_ref::<Sent>() {
      self.0.lock().unwrap().push(sent.id);
    } else if let Some(sent) = message.downcast_ref::<SentSuppressed>() {
      self.0.lock().unwrap().push(sent.id);
    };
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  target: ActorRef,
  sender: ActorRef,
  next_id: i64,
  handled: Arc<Mutex<Vec<i64>>>,
  dead_letters: Arc<Mutex<Vec<Publication>>>,
}

impl World {
  fn new() -> Self {
    let mut settings = DispatchSettings::new();
    settings.define_dispatcher("bounded", MailboxDefinition::bounded(2, 0).with_push_timeout(PushTimeout::ZERO));
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("MailboxDeadLetterReplay", Arc::new(ChannelBoundary::new()), setup);
    system.register_dead_letter_suppression::<SentSuppressed>();
    let handled = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&handled);
    let target = system.actor_of(Props::new(move || RecordingActor(Arc::clone(&record))).with_dispatcher("bounded"));
    let sender = system.function_ref("sender", |_: Option<&ActorRef>, _: Message| {});
    let dead_letters = subscribe(&mut system, &sender, &target);
    system.run_until_idle();
    Self { system, target, sender, next_id: 0, handled, dead_letters }
  }

  fn apply(&mut self, action: Action) {
    match action {
      | Action::Init | Action::InitDropOverflow | Action::InitDeferStopped => {},
      | Action::TellAccepted | Action::TellOverflow | Action::TellStopped => self.tell(false),
      | Action::TellOverflowSuppressed | Action::TellStoppedSuppressed => self.tell(true),
      | Action::Drain => self.system.run_until_idle(),
      | Action::Stop => {
        self.system.stop(&self.target);
        self.system.run_until_idle();
      },
    }
  }

  fn tell(&mut self, suppressed: bool) {
    let id = self.next_id;
    let target = &self.target;
    let sender = self.sender.clone();
    thread::scope(|scope| {
      scope
        .spawn(move || {
          if suppressed {
            target.tell(SentSuppressed { id, thread: thread::current().id() }, sender);
          } else {
            target.tell(Sent { id, thread: thread::current().id() }, sender);
          }
        })
        .join()
        .expect("the sending thread returns from tell");
    });
    self.next_id += 1;
  }

  fn observe(&self) -> Observation {
    Observation {
      handled: self.handled.lock().unwrap().clone(),
      dead_letters: self.dead_letters.lock().unwrap().clone(),
      stopped: self.system.is_actor_terminated(&self.target),
    }
  }
}

fn subscribe(system: &mut ActorSystem, sender: &ActorRef, target: &ActorRef) -> Arc<Mutex<Vec<Publication>>> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let sink = Arc::clone(&log);
  let sender = sender.clone();
  let target = target.clone();
  let dead_letters_ref = system.dead_letters();
  let collector = system.function_ref("dead-letter-collector", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      let Some(sent) = letter.message().downcast_ref::<Sent>() else { return };
      assert_eq!(letter.sender(), &sender);
      assert_eq!(letter.recipient(), &target);
      sink.lock().unwrap().push(Publication {
        id: sent.id,
        on_sender: thread::current().id() == sent.thread,
        suppressed: false,
      });
    } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
      let Some(sent) = letter.message().downcast_ref::<SentSuppressed>() else { return };
      assert_eq!(letter.sender(), &sender);
      assert_eq!(letter.recipient(), &dead_letters_ref);
      sink.lock().unwrap().push(Publication {
        id: sent.id,
        on_sender: thread::current().id() == sent.thread,
        suppressed: true,
      });
    }
  });
  let stream = system.event_stream();
  stream.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
  stream.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
  log
}

#[derive(Debug, PartialEq, Eq)]
struct Difference {
  action: Action,
  model: Observation,
  actor_system: Observation,
}

fn first_difference(trace: &[Step]) -> Result<(), Difference> {
  let mut world = World::new();
  for step in trace {
    world.apply(step.action);
    let actual = world.observe();
    if actual != step.s.observed {
      return Err(Difference { action: step.action, model: step.s.observed.clone(), actor_system: actual });
    }
  }
  Ok(())
}

#[test]
fn overflow_tells_match_quint() {
  assert_eq!(first_difference(&traces().overflow_and_recovery_test), Ok(()));
}

#[test]
fn suppressed_overflow_tells_match_quint() {
  assert_eq!(first_difference(&traces().suppressed_overflow_and_recovery_test), Ok(()));
}

#[test]
fn stopped_tells_match_quint() {
  assert_eq!(first_difference(&traces().tell_after_stop_test), Ok(()));
}

#[test]
fn suppressed_stopped_tells_match_quint() {
  assert_eq!(first_difference(&traces().suppressed_tell_after_stop_test), Ok(()));
}

fn assert_missing_publication(trace: &[Step], action: Action, id: i64, stopped: bool) {
  assert_eq!(
    first_difference(trace),
    Err(Difference {
      action,
      model: Observation { handled: Vec::new(), dead_letters: Vec::new(), stopped },
      actor_system: Observation {
        handled: Vec::new(),
        dead_letters: vec![Publication { id, on_sender: true, suppressed: false }],
        stopped,
      },
    })
  );
}

#[test]
fn replay_rejects_each_mutant_at_the_refused_tell() {
  let traces = traces();
  assert_missing_publication(&traces.dropped_overflow_test, Action::TellOverflow, 2, false);
  assert_missing_publication(&traces.deferred_stopped_tell_test, Action::TellStopped, 0, true);
}
