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

//! Values of the user that wait in one container when an actor or a system ends, and that panic
//! when they are dropped (#3899). A second panic while the first one unwinds would abort the
//! process. So every case runs in a child process of this binary, whose end is part of the check.
//!
//! Pekko leaves such values to the garbage collector. No failure keeps the end of an actor from
//! its parent there (`dungeon/FaultHandling.scala:247-276`), and a failure while the queue is
//! cleaned up only keeps the messages behind it from the dead letters (`dispatch/Mailbox.scala:422-428`).

use std::any::Any;
use std::env;
use std::num::NonZeroUsize;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetter, DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::fsm::{Fsm, FsmState};
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::execution_context::SerializedSuspendableExecutionContext;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

mod support {
  mod no_catcher_boundary;

  pub(super) use no_catcher_boundary::NoCatcherBoundary;
}

use support::NoCatcherBoundary;

const IN_CHILD: &str = "FRAKTOR_LEFTOVER_DROP_CHILD";

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// A value of the user. Its drop tells its name and panics.
struct Held {
  name: &'static str,
  dropped: mpsc::Sender<&'static str>,
}

impl Held {
  fn pair(dropped: &mpsc::Sender<&'static str>) -> [Self; 2] {
    ["one", "two"].map(|name| Self { name, dropped: dropped.clone() })
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    self.dropped.send(self.name).expect("the test listens");
    panic!("{}", panic_of(self.name));
  }
}

/// Waits for two drops, and returns the names in the order of the alphabet.
fn two_drops(dropped: &mpsc::Receiver<&'static str>) -> [&'static str; 2] {
  let mut names = [(); 2].map(|()| dropped.recv_timeout(limit()).expect("a value goes"));
  names.sort_unstable();
  names
}

fn panic_of(name: &str) -> String {
  format!("the drop of {name} panics (expected)")
}

/// Where the target leaves its two values as it stops.
#[derive(Clone, Copy, Eq, PartialEq)]
enum Place {
  Mailbox,
  /// The same, each in a dead letter, with an ordinary message behind them.
  MailboxOfDeadLetters,
  /// The same, and `post_stop` panics.
  MailboxBehindFailingHook,
  /// The mailbox has no room for the stash that comes back.
  StashWithoutRoom,
  Replies,
  /// The target watches two actors, with a message of its own for the end of each.
  Watches,
}

struct Target {
  place: Place,
  dropped: mpsc::Sender<&'static str>,
}

impl Target {
  fn leave_values(&self, context: &mut ActorContext<'_>) {
    let own = context.self_ref();
    for held in Held::pair(&self.dropped) {
      match self.place {
        | Place::Replies => context.stop_and_reply_after_termination(context.system().dead_letters(), held),
        | Place::Watches => {
          let watched = context.actor_of(Props::new(|| Idle), held.name).expect("the name is free");
          context.watch_with_any(&watched, held).expect("it is a new watch");
        },
        | Place::MailboxOfDeadLetters => {
          own.tell(DeadLetter::new(held, own.no_sender(), own.clone()), own.no_sender());
        },
        | _ => own.tell(held, own.no_sender()),
      }
    }
    if self.place == Place::MailboxOfDeadLetters {
      own.tell("behind", own.no_sender());
    }
  }
}

impl Actor for Target {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(held) = message.downcast_ref::<Held>() {
      context.stash()?;
      if held.name == "two" {
        context.self_ref().tell("unstash", context.self_ref().no_sender());
      }
      return Ok(());
    }
    match message.downcast_ref::<&str>().copied() {
      | Some("leave") => self.leave_values(context),
      | Some("unstash") => {
        let own = context.self_ref();
        (0..2).for_each(|_| own.tell("filler", own.no_sender()));
        context.stop(&own);
        context.unstash_all();
      },
      | _ => {},
    }
    if self.place != Place::StashWithoutRoom {
      context.stop(&context.self_ref());
    }
    Ok(())
  }

  fn post_stop_with_context(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    assert!(self.place != Place::MailboxBehindFailingHook, "post_stop panics (expected)");
    Ok(())
  }
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Starts and watches the target, and tells the test of its end.
struct Parent {
  target: Props,
  told: mpsc::Sender<()>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let target = context.actor_of(self.target.clone(), "target")?;
    context.watch(&target)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() {
      self.told.send(()).expect("the test waits");
    } else if let Some(order) = message.downcast_ref::<&'static str>() {
      let target = context.child("target").expect("the target runs");
      target.tell(*order, target.no_sender());
    }
    Ok(())
  }
}

/// The listener for dead letters would take the values over, and drop each in a run of its own.
fn no_listener() -> ActorSystemSetup {
  ActorSystemSetup::empty().with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
}

fn system_with_pool() -> ActorSystem {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup = no_listener()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)));
  ActorSystem::with_setup("LeftoverDrop", Arc::new(ChannelBoundary::new()), setup)
}

struct Stage {
  system: ActorSystem,
  parent: ActorRef,
  dropped: mpsc::Receiver<&'static str>,
  told: mpsc::Receiver<()>,
}

impl Stage {
  fn on(mut system: ActorSystem, place: Place) -> Self {
    let ((own, dropped), (tell, told)) = (mpsc::channel(), mpsc::channel());
    let mut target = Props::new(move || Target { place, dropped: own.clone() });
    if place == Place::StashWithoutRoom {
      target = target.with_mailbox("bounded-capacity:2");
    }
    let parent = system.actor_of(Props::new(move || Parent { target: target.clone(), told: tell.clone() }));
    Self { system, parent, dropped, told }
  }

  /// The actors run on threads of a pool, whose fatal end would be the end of the process.
  fn with_pool(place: Place) -> Self {
    Self::on(system_with_pool(), place)
  }

  /// The actors run where the test drives them, and a panic goes to the test.
  fn without_catcher(place: Place) -> Self {
    let mut stage =
      Self::on(ActorSystem::with_setup("LeftoverDrop", Arc::new(NoCatcherBoundary::new()), no_listener()), place);
    stage.system.run_until_idle();
    stage
  }

  fn order(&self, order: &'static str) {
    self.parent.tell(order, self.parent.no_sender());
  }

  fn assert_the_target_has_ended(&self) {
    self.told.recv_timeout(limit()).expect("the parent hears of the end");
    assert_eq!(two_drops(&self.dropped), ["one", "two"], "each value goes once");
  }
}

/// Drives the system, which a panic leaves, and returns its text.
fn panic_of_the_run(system: &mut ActorSystem) -> String {
  let payload = catch_unwind(AssertUnwindSafe(|| system.run_until_idle())).expect_err("a panic leaves the run");
  let text = (payload.as_ref() as &dyn Any).downcast_ref::<String>().cloned();
  text.or_else(|| payload.downcast_ref::<&str>().map(ToString::to_string)).expect("the panic has a text")
}

#[test]
fn messages_in_the_mailbox_of_a_stopping_actor() {
  in_a_child_process("messages_in_the_mailbox_of_a_stopping_actor", || {
    let mut stage = Stage::with_pool(Place::Mailbox);
    stage.order("leave");
    stage.assert_the_target_has_ended();
    drop(stage.system.terminate_and_run());
  });
}

/// The mailbox of a stopped actor drops a dead letter (`dispatch/Mailboxes.scala:69-72`), which
/// cannot fail in Pekko, so the message behind it still becomes a dead letter of its own.
#[test]
fn dead_letters_in_the_mailbox_of_a_stopping_actor() {
  in_a_child_process("dead_letters_in_the_mailbox_of_a_stopping_actor", || {
    let mut stage = Stage::with_pool(Place::MailboxOfDeadLetters);
    let (tell, published) = mpsc::channel();
    let reader = stage.system.function_ref("reader", move |_: Option<&ActorRef>, message: Message| {
      let letter = message.downcast_ref::<DeadLetter>().expect("it has subscribed to nothing else");
      tell.send(letter.message().downcast_ref::<&str>().copied()).expect("the test listens");
    });
    assert!(stage.system.event_stream().subscribe(Some(reader), EventClass::of::<DeadLetter>()), "it is new");
    stage.order("leave");
    stage.assert_the_target_has_ended();
    assert_eq!(published.recv_timeout(limit()), Ok(Some("behind")), "only the last message is published");
    drop(stage.system.terminate_and_run());
  });
}

#[test]
fn messages_in_the_mailbox_without_a_catcher() {
  in_a_child_process("messages_in_the_mailbox_without_a_catcher", || {
    let mut stage = Stage::without_catcher(Place::Mailbox);
    stage.order("leave");
    assert_eq!(panic_of_the_run(&mut stage.system), panic_of("one"), "the first panic goes to the caller");
    stage.system.run_until_idle();
    stage.assert_the_target_has_ended();
  });
}

#[test]
fn messages_in_the_mailbox_behind_a_hook_that_unwinds() {
  in_a_child_process("messages_in_the_mailbox_behind_a_hook_that_unwinds", || {
    let mut stage = Stage::without_catcher(Place::MailboxBehindFailingHook);
    stage.order("leave");
    assert_eq!(panic_of_the_run(&mut stage.system), "post_stop panics (expected)");
    stage.system.run_until_idle();
    stage.assert_the_target_has_ended();
  });
}

#[test]
fn stashed_messages_that_find_no_room() {
  in_a_child_process("stashed_messages_that_find_no_room", || {
    let mut stage = Stage::with_pool(Place::StashWithoutRoom);
    stage.order("leave");
    stage.assert_the_target_has_ended();
    drop(stage.system.terminate_and_run());
  });
}

#[test]
fn replies_behind_the_end_of_an_actor() {
  in_a_child_process("replies_behind_the_end_of_an_actor", || {
    let mut stage = Stage::with_pool(Place::Replies);
    stage.order("leave");
    stage.assert_the_target_has_ended();
    drop(stage.system.terminate_and_run());
  });
}

#[test]
fn messages_for_the_ends_of_watched_actors() {
  in_a_child_process("messages_for_the_ends_of_watched_actors", || {
    let mut stage = Stage::with_pool(Place::Watches);
    stage.order("leave");
    stage.assert_the_target_has_ended();
    drop(stage.system.terminate_and_run());
  });
}

#[test]
fn tasks_of_a_scheduler_that_closes() {
  in_a_child_process("tasks_of_a_scheduler_that_closes", || {
    let (tell, dropped) = mpsc::channel();
    let mut system = ActorSystem::new("LeftoverDrop", Arc::new(ChannelBoundary::new()));
    let (scheduler, executor) = (system.scheduler(), system.execution_context());
    for held in Held::pair(&tell) {
      let task = FnSchedulerTask::new(move || {
        let _kept = &held;
      });
      scheduler.schedule_once(Duration::from_secs(3600), Arc::new(task), Arc::clone(&executor)).expect("it runs");
    }
    drop(scheduler);
    drop(catch_unwind(AssertUnwindSafe(|| drop(system.terminate_and_run()))));
    assert_eq!(two_drops(&dropped), ["one", "two"], "each task goes once");
    assert!(system.is_terminated(), "the system ends");
  });
}

/// A machine that answers with two values, as it stays or as it stops.
struct Machine {
  fsm: Fsm<(), ()>,
}

impl Machine {
  fn new(context: &ActorContext<'_>, dropped: mpsc::Sender<&'static str>) -> Self {
    let mut fsm = Fsm::new(context);
    fsm.start_with((), ());
    fsm.when((), move |_: &mut ActorContext<'_>, _: &_, event: &Message, _: &()| {
      let next = if event.is::<Stop>() { FsmState::stop() } else { FsmState::stay() };
      Ok(Some(Held::pair(&dropped).into_iter().fold(next, FsmState::replying)))
    });
    Self { fsm }
  }
}

struct Stop;

impl Actor for Machine {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.fsm.receive(context, message)
  }

  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.fsm.pre_start(context)
  }
}

/// The sender drops each reply as a part of its own call. The first panic fails the machine, as a
/// send that throws does in Pekko (`FSM.scala:875-892`).
#[test]
fn replies_of_a_state_machine() {
  in_a_child_process("replies_of_a_state_machine", || {
    let (tell, dropped) = mpsc::channel();
    let mut system = ActorSystem::with_setup("LeftoverDrop", Arc::new(ChannelBoundary::new()), no_listener());
    let machine = Props::with_context(move |context| Machine::new(context, tell.clone()));
    let taker = system.downgrade().function_ref("taker", |_, message| drop(message));
    for ending in [false, true] {
      let machine = system.actor_of(machine.clone());
      if ending {
        machine.tell(Stop, taker.clone());
      } else {
        machine.tell("stay", taker.clone());
      }
      system.run_until_idle();
      assert_eq!(two_drops(&dropped), ["one", "two"], "each reply goes once");
    }
  });
}

fn undriven() -> ActorSystem {
  ActorSystem::with_setup("LeftoverDrop", Arc::new(NoCatcherBoundary::new()), no_listener())
}

#[test]
fn callbacks_for_the_end_of_an_actor() {
  in_a_child_process("callbacks_for_the_end_of_an_actor", || {
    let (tell, dropped) = mpsc::channel();
    let mut system = ActorSystem::new("LeftoverDrop", Arc::new(ChannelBoundary::new()));
    for held in Held::pair(&tell) {
      system.downgrade().on_termination(move |_| {
        let _kept = &held;
      });
    }
    drop(catch_unwind(AssertUnwindSafe(|| drop(system.terminate_and_run()))));
    assert_eq!(two_drops(&dropped), ["one", "two"], "each callback goes once");
    assert!(system.is_terminated(), "the system ends");
  });
}

#[test]
fn callbacks_behind_one_that_unwinds() {
  in_a_child_process("callbacks_behind_one_that_unwinds", || {
    let (tell, dropped) = mpsc::channel();
    let mut system = undriven();
    for held in Held::pair(&tell) {
      let callback = move || drop(held);
      system.register_on_termination(callback).expect("the system runs");
    }
    system.terminate();
    drop(catch_unwind(AssertUnwindSafe(|| system.run_until_idle())));
    assert_eq!(two_drops(&dropped), ["one", "two"], "each callback goes once");
  });
}

struct Holder {
  _held: Held,
}

impl Actor for Holder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The first drop ends the orderly end of the system, and the other three go with its tables.
#[test]
fn actors_of_a_system_that_is_dropped() {
  in_a_child_process("actors_of_a_system_that_is_dropped", || {
    let (tell, dropped) = mpsc::channel();
    let mut system = undriven();
    for held in Held::pair(&tell).into_iter().chain(Held::pair(&tell)) {
      let slot = Mutex::new(Some(held));
      system.actor_of(Props::new(move || Holder { _held: slot.lock().expect("free").take().expect("one start") }));
    }
    system.run_until_idle();
    drop(catch_unwind(AssertUnwindSafe(|| drop(system))));
    drop(tell);
    let mut names: Vec<_> = dropped.iter().collect();
    names.sort_unstable();
    assert_eq!(names, ["one", "one", "two", "two"], "each actor goes once");
  });
}

#[test]
fn tasks_of_a_suspended_context() {
  in_a_child_process("tasks_of_a_suspended_context", || {
    let (tell, dropped) = mpsc::channel();
    let system = undriven();
    let context = SerializedSuspendableExecutionContext::new(NonZeroUsize::MIN, system.execution_context());
    context.suspend();
    for held in Held::pair(&tell) {
      context.execute(Box::new(move || drop(held))).expect("it waits");
    }
    drop(catch_unwind(AssertUnwindSafe(|| drop(context))));
    assert_eq!(two_drops(&dropped), ["one", "two"], "each task goes once");
  });
}

/// How many actors stop while they are sent messages, and how many each of two threads sends.
const ROUNDS: usize = 50;
const MESSAGES: usize = 20;

/// A message whose drop panics, unless an actor has handled it.
struct Brittle {
  is_handled: AtomicBool,
  dropped: mpsc::Sender<()>,
}

impl Brittle {
  fn new(dropped: &mpsc::Sender<()>) -> Self {
    Self { is_handled: AtomicBool::new(false), dropped: dropped.clone() }
  }
}

impl Drop for Brittle {
  fn drop(&mut self) {
    self.dropped.send(()).expect("the test listens");
    assert!(self.is_handled.load(Ordering::Acquire), "the drop of a message panics (expected)");
  }
}

struct Handler;

impl Actor for Handler {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(brittle) = message.downcast_ref::<Brittle>() {
      brittle.is_handled.store(true, Ordering::Release);
    }
    Ok(())
  }
}

/// Sends `target` messages by its reference, and as many to the dead letters in its name.
fn send_all(target: &ActorRef, dead_letters: &ActorRef, dropped: &mpsc::Sender<()>) {
  for _ in 0..MESSAGES {
    target.tell(Brittle::new(dropped), target.no_sender());
    let letter = DeadLetter::new(Brittle::new(dropped), dead_letters.clone(), target.clone());
    dead_letters.tell(letter, dead_letters.no_sender());
  }
}

/// A message finds the actor running, its mailbox closing, or nobody (#3953). Each one goes once, and
/// no panic leaves a sending thread or ends the process.
#[test]
fn messages_for_an_actor_that_stops_meanwhile() {
  in_a_child_process("messages_for_an_actor_that_stops_meanwhile", || {
    let mut system = system_with_pool();
    let (tell, dropped) = mpsc::channel();
    let dead_letters = system.dead_letters();
    for round in 0..ROUNDS {
      let target = system.actor_of(Props::new(|| Handler));
      thread::scope(|scope| {
        for _ in 0..2 {
          scope.spawn(|| send_all(&target, &dead_letters, &tell));
        }
        system.stop(&target);
      });
      for _ in 0..4 * MESSAGES {
        dropped.recv_timeout(limit()).unwrap_or_else(|_| panic!("a message of round {round} stays"));
      }
      assert!(dropped.try_recv().is_err(), "a message of round {round} goes twice");
    }
    drop(system.terminate_and_run());
  });
}
