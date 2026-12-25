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

//! Replays `specs/child_announcement.qnt` on a real [`ActorSystem`] (#102).
//!
//! Parent and child are on the calling-thread dispatcher, so the child runs
//! inside its start, where it stops its parent and itself as the action says
//! (`pre_start`), and the parent takes a system message at once unless it
//! handles a message. The actions are:
//!
//! - `turn`: the parent receives a message, stops itself when `stopsFirst`
//!   holds, and makes the child.
//! - `outside`: a test actor is made below the parent, which handles no
//!   message, as `TestActorRef` makes one below its supervisor.
//! - `overtake`: the mailbox of the parent closes while its entry stays in
//!   the table. A creation that passed its checks before the parent closed
//!   finds this, and the replay goes on with the creation from there.
//! - `stopParent`: the system stops the parent.
//!
//! After each action the replay reads whether the two mailboxes are closed,
//! the `now supervising` lines of the parent, and the `Supervise` among the
//! dead letters. A mailbox at rest is never closing, so `Stopping` and
//! `Starting` are not read.

use alloc::{format, string::ToString, vec};
use core::result;
use std::io;

use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::DebugSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::logging::{Debug, LogEvent};
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::{ActorError, SupervisorStrategy};
use crate::kernel::actor::test_support::ActorHandle;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers, SystemMessage};
use crate::kernel::event::EventClass;
use crate::kernel::executor::Executor;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_mutants, pick_bool, run_mbt, ChannelBoundary, TraceMutant};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/child_announcement_impl.qnt";
const SEED: &str = "0x102";
const SAMPLES: usize = 400;
const STEPS: usize = 3;
const CALLING_THREAD: &str = "calling-thread";

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Parent {
  Open,
  Closed,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Child {
  Unmade,
  Running,
  Ended,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Family {
  parent: Parent,
  child: Child,
  supervising: i64,
  dead: i64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ModelState {
  family: Family,
}

/// What a child does as it starts.
#[derive(Clone, Copy)]
struct Start {
  stops_parent: bool,
  stops_itself: bool,
}

impl Start {
  fn props(self) -> Props {
    Props::new(move || Starting(self)).with_dispatcher(CALLING_THREAD)
  }
}

struct Starting(Start);

impl Actor for Starting {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> result::Result<(), ActorError> {
    if self.0.stops_parent {
      context.stop(&context.parent());
    }
    if self.0.stops_itself {
      context.stop(&context.self_ref());
    }
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    Ok(())
  }
}

/// Asks the parent to make its child, after it stopped itself when
/// `stops_first` holds.
struct MakeChild {
  stops_first: bool,
  start: Start,
}

struct Maker {
  child: Arc<Mutex<Option<ActorRef>>>,
}

impl Actor for Maker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if let Some(MakeChild { stops_first, start }) = message.downcast_ref::<MakeChild>() {
      if *stops_first {
        context.stop(&context.self_ref());
      }
      let child = context.actor_of(start.props(), "child").expect("the parent makes its child");
      *self.child.lock() = Some(child);
    }
    Ok(())
  }
}

#[derive(Default)]
struct Seen {
  supervising: i64,
  dead: i64,
}

struct Replay {
  system: ActorSystem,
  parent: ActorRef,
  child: Arc<Mutex<Option<ActorRef>>>,
  seen: Arc<Mutex<Seen>>,
}

impl Replay {
  fn new(logs: bool) -> Self {
    let calling_thread = DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread };
    let setup = ActorSystemSetup::empty()
      .and(DebugSettings::defaults().with_lifecycle(logs))
      .and(Dispatchers::new(vec![calling_thread]));
    let mut system = ActorSystem::with_setup("ChildAnnouncement", Arc::new(ChannelBoundary::new()), setup);
    let child = Arc::new(Mutex::new(None));
    let made = Arc::clone(&child);
    let maker = Props::new(move || Maker { child: Arc::clone(&made) }).with_dispatcher(CALLING_THREAD);
    let parent = system.actor_of(maker);
    let seen = Arc::new(Mutex::new(Seen::default()));
    let (counts, source) = (Arc::clone(&seen), parent.path().to_string());
    let listener = system.function_ref("announcements", move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<Debug>() {
        if event.log_source() == source && event.message().is_some_and(|text| text.starts_with("now supervising ")) {
          counts.lock().supervising += 1;
        }
      } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        if matches!(letter.message().downcast_ref::<SystemMessage>(), Some(SystemMessage::Supervise { .. })) {
          counts.lock().dead += 1;
        }
      }
    });
    assert!(system.event_stream().subscribe(Some(listener.clone()), EventClass::of::<Debug>()));
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()));
    system.run_until_idle();
    Self { system, parent, child, seen }
  }

  fn turn(&mut self, stops_first: bool, start: Start) {
    self.parent.tell(MakeChild { stops_first, start }, self.parent.no_sender());
    self.system.run_until_idle();
  }

  fn outside(&mut self, start: Start) {
    let child = self.system.downgrade().try_spawn_test_actor(
      Some(&self.parent),
      start.props(),
      Some("child"),
      ActorHandle::new(),
    );
    *self.child.lock() = Some(child.expect("the test actor is made below the parent"));
    self.system.run_until_idle();
  }

  fn overtake(&mut self, start: Start) {
    let child = Executor::lend(self.system.executor_for_test(), |executor| {
      let mailbox = executor.mailbox_of(&self.parent).expect("the parent is in the table");
      drop(mailbox.close());
      executor.spawn_child(&self.parent, start.props(), None, SupervisorStrategy::default_strategy())
    });
    *self.child.lock() = Some(child);
    self.system.run_until_idle();
  }

  fn stop_parent(&mut self) {
    self.system.stop(&self.parent);
    self.system.run_until_idle();
  }

  fn family(&self) -> Family {
    let seen = self.seen.lock();
    let child = match self.child.lock().as_ref() {
      | None => Child::Unmade,
      | Some(child) if child.mailbox_is_closed() => Child::Ended,
      | Some(_) => Child::Running,
    };
    let parent = if self.parent.mailbox_is_closed() { Parent::Closed } else { Parent::Open };
    Family { parent, child, supervising: seen.supervising, dead: seen.dead }
  }
}

impl State<Replay> for ModelState {
  fn from_driver(replay: &Replay) -> Result<Self> {
    Ok(Self { family: replay.family() })
  }
}

impl ReplayDriver for Replay {
  type State = ModelState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let start = || -> Result<Start> {
      Ok(Start { stops_parent: pick_bool(step, "stopsParent")?, stops_itself: pick_bool(step, "stopsItself")? })
    };
    match step.action_taken() {
      | "init" => *self = Self::new(pick_bool(step, "logs")?),
      | "turn" => self.turn(pick_bool(step, "stopsFirst")?, start()?),
      | "outside" => self.outside(start()?),
      | "overtake" => self.overtake(start()?),
      | "stopParent" => self.stop_parent(),
      | action => return Err(io::Error::other(format!("unexpected action {action}")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

// The child ends inside the creation, so the notice of its end lies in the
// queue of the parent behind the parent's own `Terminate`.
#[test]
fn a_stopping_parent_takes_the_announcement_of_a_child_that_ends_as_it_starts() {
  for logs in [false, true] {
    let mut replay = Replay::new(logs);

    replay.turn(true, Start { stops_parent: false, stops_itself: true });

    let expected = Family { parent: Parent::Closed, child: Child::Ended, supervising: 0, dead: 0 };
    assert_eq!(replay.family(), expected, "debug.lifecycle {logs}");
  }
}

// The parent has closed by the time the start of the child is over.
#[test]
fn a_parent_that_its_child_closes_takes_the_announcement_before() {
  for logs in [false, true] {
    let mut replay = Replay::new(logs);

    replay.outside(Start { stops_parent: true, stops_itself: false });

    let expected = Family { parent: Parent::Closed, child: Child::Ended, supervising: i64::from(logs), dead: 0 };
    assert_eq!(replay.family(), expected, "debug.lifecycle {logs}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn child_announcement_matches_quint_spec() {
  run_mbt("child_announcement_matches_quint_spec", SPEC, None, SEED, SAMPLES, STEPS, Replay::new(false));
}

type Mutant = TraceMutant<'static, ModelState>;

// Negative controls. A model that announces the child after its start has the
// parent find `Supervise` behind its own stop, where it logs no line, or
// behind its own end, where `Supervise` is a dead letter. The real parent has
// taken it before. A model that tells no open parent misses the line of one
// that logs, and one that tells no closed parent misses the dead letter.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn child_announcement_rejects_each_mutant() {
  assert_rejects_mutants(
    "child_announcement_matches_quint_spec",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      Mutant {
        name: "announced-after-the-start",
        from: "start({ ...announce(s, everyone), kept: true }, stopsParent, stopsItself)",
        to: "announce(start({ ...s, kept: true }, stopsParent, stopsItself), everyone)",
        differs: |ModelState { family: model }, ModelState { family: rust }| {
          model.dead > rust.dead || model.supervising < rust.supervising
        },
      },
      Mutant {
        name: "logging-parent-not-told",
        from: "everyone or s.logs or s.parent == Closed",
        to: "everyone or s.parent == Closed",
        differs: |model, rust| model.family.supervising == 0 && rust.family.supervising == 1,
      },
      Mutant {
        name: "closed-parent-not-told",
        from: "everyone or s.logs or s.parent == Closed",
        to: "everyone or s.logs",
        differs: |model, rust| model.family.dead == 0 && rust.family.dead == 1,
      },
    ],
    || Replay::new(false),
  );
}
