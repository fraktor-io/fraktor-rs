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

//! A bounded mailbox with less room than messages have waited for the start of its actor. The
//! guardian hands them on one at a time, so none of them is refused
//! (`RepointableActorRef.scala:129-131,242-246`, #4035).

use std::{
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::DeadLetter,
    dispatch_settings::{DispatchSettings, MailboxDefinition, MailboxKind, PushTimeout},
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::{ActorError, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, INTERNAL_DISPATCHER_ID},
  event::EventClass,
  message::Message,
};
use fraktor_actor_port::ExecutionFailure;
use fraktor_testkit::{test_actor_ref::CALLING_THREAD_DISPATCHER_ID, test_kit_extension::TestTimeFactor};

const ROOM_FOR_ONE: &str = "room-for-one";
const LIMIT: Duration = Duration::from_secs(20);

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

/// Runs each task on the thread that hands it over.
struct AtOnce;

impl TaskExecutor for AtOnce {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }
}

/// Runs each task on a thread of its own.
struct OnAThread;

impl TaskExecutor for OnAThread {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    drop(thread::spawn(task));
    Ok(())
  }
}

/// Takes its time for each message.
struct Slow {
  takes: Duration,
  handled: Sender<Result<u32, u32>>,
}

impl Actor for Slow {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    thread::sleep(self.takes);
    if let Some(number) = message.downcast_ref::<u32>() {
      self.handled.send(Ok(*number)).unwrap();
    }
    Ok(())
  }
}

/// Keeps a parent in its turn until the test has sent everything.
struct Gate {
  reached: Sender<()>,
  may_go_on: Arc<Mutex<Receiver<()>>>,
}

impl Gate {
  fn pass(&self) {
    self.reached.send(()).unwrap();
    self.may_go_on.lock().unwrap().recv().unwrap();
  }
}

impl Actor for Gate {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.pass();
    Ok(())
  }
}

/// Who starts the actor.
#[derive(Clone, Copy, Debug)]
enum Parent {
  /// The user guardian, for `system.actorOf`.
  Guardian,
  /// An actor below which somebody else attaches the child.
  Actor,
}

struct Scene {
  parent: Parent,
  context: Arc<dyn TaskExecutor>,
  dispatcher: Option<&'static str>,
  push_timeout: PushTimeout,
  takes: Duration,
}

/// A system that runs on `context`, whose mailbox [`ROOM_FOR_ONE`] has `push_timeout`.
fn system_on(context: Arc<dyn TaskExecutor>, push_timeout: PushTimeout) -> ActorSystem {
  let mut settings = DispatchSettings::new();
  settings.define_mailbox(ROOM_FOR_ONE, MailboxDefinition::bounded(1, 1).with_push_timeout(push_timeout));
  settings.set_mailbox_kind(ROOM_FOR_ONE, MailboxKind::Bounded);
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty()
    .with_setup(settings)
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread))
    .with_setup(BootstrapSetup::new().with_default_execution_context(context));
  ActorSystem::with_setup("AttachedStartBounded", Arc::new(ChannelBoundary::new()), setup)
}

/// Creates the actor of `props` below `parent`, which cannot start it before `may_go_on`.
fn attach(system: &mut ActorSystem, parent: Parent, props: Props, may_go_on: Receiver<()>) -> ActorRef {
  let (reached, is_reached) = mpsc::channel();
  let may_go_on = Arc::new(Mutex::new(may_go_on));
  let gate = move || Gate { reached: reached.clone(), may_go_on: Arc::clone(&may_go_on) };
  let wait_for_gate = || is_reached.recv_timeout(dilated(LIMIT)).expect("the parent is in its turn");
  match parent {
    | Parent::Guardian => {
      // The constructor runs on the thread of the guardian.
      let holds_the_guardian = Props::new(move || {
        let gate = gate();
        gate.pass();
        gate
      });
      drop(system.actor_of(holds_the_guardian.with_dispatcher(CALLING_THREAD_DISPATCHER_ID)));
      wait_for_gate();
      system.actor_of(props)
    },
    | Parent::Actor => {
      // The execution context keeps a task that comes inside another one until that has ended.
      let parent = system.actor_of(Props::new(gate).with_dispatcher(INTERNAL_DISPATCHER_ID));
      parent.tell("stay in your turn", parent.no_sender());
      wait_for_gate();
      let strategy = SupervisorStrategy::default_strategy();
      system.downgrade().try_spawn_child(&parent, props, None, strategy).expect("the parent takes the child")
    },
  }
}

/// Starts an actor whose mailbox has room for one message, and for which `count` messages have
/// waited by then. Returns those that it handles, and those that go to the dead letters.
fn handled_after_the_start(scene: Scene, count: u32) -> (Vec<u32>, Vec<u32>) {
  let mut system = system_on(scene.context, scene.push_timeout);
  let (outcome, outcomes) = mpsc::channel();
  let dead = outcome.clone();
  let listener = system.function_ref("dead-letters", move |_sender, message| {
    let letter = message.downcast_ref::<DeadLetter>();
    if let Some(number) = letter.and_then(|letter| letter.message().downcast_ref::<u32>()) {
      dead.send(Err(*number)).unwrap();
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());

  let (all_sent, may_go_on) = mpsc::channel();
  let props = Props::new(move || Slow { takes: scene.takes, handled: outcome.clone() }).with_mailbox(ROOM_FOR_ONE);
  let props = match scene.dispatcher {
    | Some(dispatcher) => props.with_dispatcher(dispatcher),
    | None => props,
  };
  let actor = attach(&mut system, scene.parent, props, may_go_on);
  (1..=count).for_each(|number| actor.tell(number, actor.no_sender()));
  all_sent.send(()).unwrap();

  let (mut by_actor, mut dead) = (Vec::new(), Vec::new());
  for _ in 0..count {
    match outcomes.recv_timeout(dilated(LIMIT)).expect("each message ends somewhere") {
      | Ok(number) => by_actor.push(number),
      | Err(number) => dead.push(number),
    }
  }
  drop(actor);
  system.terminate_and_run();
  (by_actor, dead)
}

/// Each message is handled before the next one comes to the queue (`Mailbox.scala:584-592`).
#[test]
fn room_for_one_is_enough_when_each_task_runs_at_once() {
  for parent in [Parent::Guardian, Parent::Actor] {
    for dispatcher in [None, Some(CALLING_THREAD_DISPATCHER_ID)] {
      let (push_timeout, takes) = (PushTimeout::ZERO, Duration::ZERO);
      let scene = Scene { parent, context: Arc::new(AtOnce), dispatcher, push_timeout, takes };

      assert_eq!(handled_after_the_start(scene, 2), (vec![1, 2], vec![]), "{parent:?}, {dispatcher:?}");
    }
  }
}

/// The guardian waits for room as any sender does, until the push time-out of the mailbox runs
/// out (`Mailbox.scala:584-592`).
#[test]
fn the_guardian_waits_for_room_while_the_actor_runs_on_another_thread() {
  let takes = dilated(Duration::from_millis(20));
  let push_timeout = PushTimeout::Finite(dilated(Duration::from_secs(10)));
  for parent in [Parent::Guardian, Parent::Actor] {
    let scene = Scene { parent, context: Arc::new(OnAThread), dispatcher: None, push_timeout, takes };

    assert_eq!(handled_after_the_start(scene, 4), (vec![1, 2, 3, 4], vec![]), "{parent:?}");
  }
}
