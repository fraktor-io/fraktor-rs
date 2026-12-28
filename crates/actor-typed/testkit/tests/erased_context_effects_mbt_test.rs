// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use std::{
  any::Any,
  collections::BTreeMap,
  panic::{catch_unwind, resume_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetter as ClassicLetter, SuppressedDeadLetter};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  eventstream::DeadLetter,
  internal::supervision::SupervisorSignal,
};
use fraktor_testkit_typed::behavior_test_kit::{effect::Effect, BehaviorTestKit, TestInbox};
use serde::Deserialize;

const TICK: Duration = Duration::from_millis(10);
const RESTART: SupervisorSignal = SupervisorSignal::ScheduledRestart { owner_id: 17 };
const RESET: SupervisorSignal = SupervisorSignal::ResetRestartCount { owner_id: 17, current: 2 };
type Events = Arc<Mutex<Vec<String>>>;

fn record(events: &Events, value: &str) {
  events.lock().unwrap().push(value.to_owned());
}

fn starting_child(events: &Events) {
  let target = TestInbox::<()>::new();
  let other = target.actor_ref().to_nothing();
  let watched = other.clone();
  let starting: Behavior<String> = Behaviors::setup(move |ctx| {
    let erased = ctx.as_erased_context().unwrap();
    erased.watch_ref_with_eq(&watched, Box::new(String::from("fallback")), |_, _| panic!("first registration"));
    Behaviors::ignore()
  });
  let spawned = TestInbox::<ActorRef<String>>::new();
  let child = spawned.actor_ref().clone();
  let mut parent = BehaviorTestKit::new(Behaviors::receive(move |ctx, ()| {
    child.tell(ctx.spawn(starting.clone(), "watcher"));
    Behaviors::same()
  }));
  parent.run(());
  let kit = parent.child_test_kit(&spawned.receive_message());
  for effect in kit.retrieve_all_effects() {
    match effect {
      | Effect::WatchedWith(target, message) if target == other => record(events, &message),
      | _ => record(events, "unexpectedEffect"),
    }
  }
}

#[derive(Clone)]
enum Command {
  Watch(ActorRef<()>),
  Redefine(ActorRef<()>),
  Notice(u8, &'static str, Events),
  Lose,
  Schedule,
  Stop,
}

fn same_notice(left: &(dyn Any + Send), right: &(dyn Any + Send)) -> bool {
  match (left.downcast_ref::<Command>(), right.downcast_ref::<Command>()) {
    | (Some(Command::Notice(a, _, events)), Some(Command::Notice(b, _, _))) if a == b => {
      record(events, "equal");
      true
    },
    | _ => false,
  }
}

/// Names a suppressed dead letter of a signal, which names dead letters as its
/// recipient (`ActorRef.scala:694-696`).
fn suppressed(letter: &SuppressedDeadLetter, dead_letters: &ClassicActorRef) -> Option<&'static str> {
  let signal = letter.message().downcast_ref::<SupervisorSignal>()?;
  Some(if letter.recipient() != dead_letters {
    "unexpectedRecipient"
  } else if *signal == RESTART {
    "deadRestart"
  } else if *signal == RESET {
    "deadReset"
  } else {
    "unexpectedSignal"
  })
}

fn watcher(events: Events) -> Behavior<Command> {
  Behaviors::receive(move |ctx, command| {
    let erased = ctx.as_erased_context().unwrap();
    match command {
      | Command::Watch(target) => {
        for label in ["first", "second"] {
          let notice = Command::Notice(1, label, events.clone());
          erased.watch_ref_with_eq(&target.to_nothing(), Box::new(notice), same_notice);
        }
      },
      | Command::Redefine(target) => {
        let notice = Command::Notice(2, "different", events.clone());
        let result = catch_unwind(AssertUnwindSafe(|| {
          erased.watch_ref_with_eq(&target.to_nothing(), Box::new(notice), same_notice);
        }));
        if let Err(error) = result {
          if error.downcast_ref::<String>().is_some_and(|text| text.contains("termination message was not overwritten"))
          {
            record(&events, "rejected");
          } else {
            resume_unwind(error);
          }
        }
      },
      | Command::Notice(_, label, _) => record(&events, label),
      | Command::Lose => {
        for payload in ["lost", "last"] {
          erased.send_to_dead_letters(Box::new(payload.to_owned()));
        }
      },
      | Command::Schedule => {
        let handle = erased.schedule_supervisor_signal(TICK * 2, RESTART);
        let reset = erased.schedule_supervisor_signal(TICK * 3, RESET);
        if !handle.is_cancelled() && !reset.is_cancelled() {
          record(&events, "armed");
        }
      },
      | Command::Stop => {
        let log = events.clone();
        return Behaviors::stopped_with_post_stop(move || record(&log, "stopped"));
      },
    }
    Behaviors::same()
  })
}

#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::SeqCst))
  }
}

struct World {
  system: ActorSystem<()>,
  watcher: ActorRef<Command>,
  target: ActorRef<()>,
  events: Events,
  clock: Arc<ManualClock>,
}

impl World {
  fn new() -> Self {
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32));
    let clock = Arc::new(ManualClock::default());
    let setup = setup.with_setup(ClockSetup::new(clock.clone()));
    let system = ActorSystem::with_setup(Behaviors::ignore(), "ErasedEffects", Arc::new(ChannelBoundary::new()), setup);
    let events = Events::default();
    let watcher = system.system_actor_of(watcher(events.clone()), "watcher").unwrap();
    let target = system.system_actor_of(Behaviors::receive_message(|()| Behaviors::stopped()), "target").unwrap();
    let recipient = watcher.classic_ref().unwrap();
    let log = events.clone();
    let weak = system.classic().downgrade();
    let dead_letters = system.classic().dead_letters();
    let listener = weak.function_ref("letters", move |_: Option<&ClassicActorRef>, msg: Message| {
      if let Some(letter) = msg.downcast_ref::<SuppressedDeadLetter>() {
        if let Some(event) = suppressed(letter, &dead_letters) {
          record(&log, event);
        }
        return;
      }
      let letter = msg.downcast_ref::<ClassicLetter>().unwrap();
      if letter.recipient() != &recipient {
        return;
      }
      if letter.message().is::<SupervisorSignal>() {
        record(&log, "reportedSignal");
      } else if letter.sender() == &dead_letters {
        let typed = DeadLetter::from_classic(letter.clone());
        record(&log, &typed.with_message::<String, _>(Clone::clone).unwrap_or_default());
      } else {
        record(&log, "unexpectedSender");
      }
    });
    for class in [EventClass::of::<ClassicLetter>(), EventClass::of::<SuppressedDeadLetter>()] {
      assert!(system.classic().event_stream().subscribe(Some(listener.clone()), class));
    }
    Self { system, watcher, target, events, clock }
  }

  fn apply(&self, action: &str) {
    match action {
      | "init" => {},
      | "startingChild" => starting_child(&self.events),
      | "watchEqual" => self.watcher.tell(Command::Watch(self.target.clone())),
      | "watchDifferent" => self.watcher.tell(Command::Redefine(self.target.clone())),
      | "stopTarget" => self.target.tell(()),
      | "sendToDeadLetters" => self.watcher.tell(Command::Lose),
      | "scheduleSupervisorSignal" => self.watcher.tell(Command::Schedule),
      | "stopWatcher" => {
        self.watcher.tell(Command::Stop);
        self.clock.0.store(10, Ordering::SeqCst);
      },
      | "advanceToDeadline" => self.clock.0.store(20, Ordering::SeqCst),
      | "advanceToReset" => self.clock.0.store(30, Ordering::SeqCst),
      | _ => panic!("unknown action {action}"),
    }
    let weak = self.system.classic().downgrade();
    weak.run_until_idle();
    while let TickOutcome::Advanced = self.system.classic().advance_scheduler_tick() {}
    weak.run_until_idle();
  }
}

impl Drop for World {
  fn drop(&mut self) {
    let _termination = self.system.terminate();
    self.system.classic().downgrade().run_until_idle();
  }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Row {
  action: String,
  events: Vec<String>,
}

#[derive(Debug, PartialEq)]
struct Difference {
  step: usize,
  action: String,
  expected: Vec<String>,
  observed: Vec<String>,
}

fn replay(trace: &str) -> Result<(), Difference> {
  let runs: BTreeMap<String, Vec<Row>> = serde_json::from_str(trace).unwrap();
  let rows = &runs["deferredRestartTest"];
  assert_eq!(rows.len(), 10);
  let world = World::new();
  for (step, row) in rows.iter().enumerate() {
    world.apply(&row.action);
    let observed = world.events.lock().unwrap().clone();
    if observed != row.events {
      return Err(Difference { step, action: row.action.clone(), expected: row.events.clone(), observed });
    }
  }
  Ok(())
}

#[test]
fn erased_effects_replay() {
  replay(include_str!("erased_context_effects_traces.json")).unwrap();
}

fn rejects(trace: &str, step: usize, action: &str, wrong: &str, actual: &str) {
  let difference = replay(trace).unwrap_err();
  assert_eq!((difference.step, difference.action.as_str()), (step, action));
  let index = difference.expected.iter().zip(&difference.observed).position(|(a, b)| a != b).unwrap();
  assert_eq!(difference.expected[index], wrong);
  assert_eq!(difference.observed[index], actual);
}

#[test]
fn rejects_overwrite() {
  rejects(include_str!("erased_context_effects_overwrite_traces.json"), 4, "stopTarget", "second", "first");
}

#[test]
fn rejects_discard() {
  rejects(include_str!("erased_context_effects_discard_traces.json"), 5, "sendToDeadLetters", "discarded", "lost");
}

#[test]
fn rejects_deliver() {
  rejects(
    include_str!("erased_context_effects_deliver_traces.json"),
    8,
    "advanceToDeadline",
    "restarted",
    "deadRestart",
  );
}
