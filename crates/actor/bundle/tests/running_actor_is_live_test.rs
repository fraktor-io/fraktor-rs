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

//! An actor has ended once its mailbox is closed, whatever it was doing
//! before (#2455; `isTerminated` of Apache Pekko v2.0.0,
//! `actor/dungeon/Dispatch.scala:71`).
//!
//! A pool thread takes the actor out of its mailbox for a whole run. Each test
//! stops such a run between two messages. There the actor is not in its
//! mailbox and handles no message, and it has not ended.

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{CoordinatedShutdownId, UnknownReason};
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{
  message_queue::{ClassifiedEnvelope, MessageQueue, MessageQueueFactory, UnboundedQueue},
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::ActorEventBus;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const POOL: &str = "running-actor-pool";
const STOPPING_MAILBOX: &str = "running-actor-mailbox";
const PATIENCE: Duration = Duration::from_secs(5);

fn patience() -> Duration {
  TestTimeFactor::from_env().dilated(PATIENCE)
}

/// Stops the next run that asks its queue for a message, until the test lets
/// it go on or is gone.
struct Stop {
  is_wanted: AtomicBool,
  reached: Mutex<mpsc::Sender<()>>,
  go_on: Mutex<mpsc::Receiver<()>>,
}

struct StoppingQueue {
  queue: UnboundedQueue,
  stop: Arc<Stop>,
}

impl MessageQueue for StoppingQueue {
  fn enqueue_classified(&self, envelope: ClassifiedEnvelope) -> Result<(), Envelope> {
    self.queue.enqueue_classified(envelope)
  }

  fn dequeue(&self) -> Option<Envelope> {
    if self.stop.is_wanted.swap(false, Ordering::SeqCst) {
      match self.stop.reached.lock().unwrap().send(()) {
        | Ok(()) | Err(_) => {},
      }
      match self.stop.go_on.lock().unwrap().recv() {
        | Ok(()) | Err(_) => {},
      }
    }
    self.queue.dequeue()
  }

  fn has_messages(&self) -> bool {
    self.queue.has_messages()
  }

  fn number_of_messages(&self) -> usize {
    self.queue.number_of_messages()
  }

  fn drain(&self) -> Vec<Envelope> {
    self.queue.drain()
  }

  fn closes_on_drain(&self) -> bool {
    self.queue.closes_on_drain()
  }
}

struct StoppingQueues(Arc<Stop>);

impl MessageQueueFactory for StoppingQueues {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::new(StoppingQueue { queue: UnboundedQueue::new(locks), stop: Arc::clone(&self.0) })
  }
}

struct Quiet;

impl Actor for Quiet {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// An actor on a pool thread whose run stands between two messages, in a
/// system whose other actors run on the test's thread.
struct Running {
  // Dropped first: the end of the system waits for the run.
  go_on: mpsc::Sender<()>,
  system: ActorSystem,
  actor: ActorRef,
}

impl Running {
  fn new(name: &str) -> Self {
    let (reached, is_there) = mpsc::channel();
    let (go_on, may_go_on) = mpsc::channel();
    let stop =
      Arc::new(Stop { is_wanted: AtomicBool::new(false), reached: Mutex::new(reached), go_on: Mutex::new(may_go_on) });
    let mut mailboxes = DispatchSettings::new();
    let queues = Arc::new(StoppingQueues(Arc::clone(&stop)));
    mailboxes.set_mailbox_kind(STOPPING_MAILBOX, MailboxKind::Custom(queues, MailboxSemantics::Unbounded));
    mailboxes.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let threads = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(Dispatchers::with_defaults().with_executor(POOL, threads, Throughput::new(5)))
      .with_setup(mailboxes);
    let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    let actor = system.actor_of(Props::new(|| Quiet).with_dispatcher(POOL).with_mailbox(STOPPING_MAILBOX));
    system.run_until_idle();
    stop.is_wanted.store(true, Ordering::SeqCst);
    actor.tell("next", actor.no_sender());
    is_there.recv_timeout(patience()).expect("the run asks for the next message");
    Self { go_on, system, actor }
  }

  /// Lets the run go on, stops the actor and waits for its end.
  fn end(&mut self) {
    self.go_on.send(()).expect("the run waits");
    self.system.stop(&self.actor);
    self.drive_until("the actor ends", |running| running.system.is_actor_terminated(&running.actor));
  }

  /// Drives the system until the pool thread has done what is wanted.
  fn drive_until(&mut self, wanted: &str, is_done: impl Fn(&Self) -> bool) {
    let deadline = Instant::now() + patience();
    while !is_done(self) {
      assert!(Instant::now() < deadline, "{wanted}");
      self.system.run_until_idle();
      thread::yield_now();
    }
  }
}

#[test]
fn a_system_says_that_an_actor_lives_between_two_messages() {
  let mut running = Running::new("RunningActorAsked");

  assert!(!running.actor.is_terminated());
  assert!(!running.system.is_actor_terminated(&running.actor));

  running.end();
  assert!(running.actor.is_terminated());
}

#[test]
fn another_actor_sees_that_an_actor_lives_between_two_messages() {
  struct Asks {
    about: ActorRef,
    answers: mpsc::Sender<bool>,
  }

  impl Actor for Asks {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.answers.send(context.is_terminated(&self.about)).unwrap();
      Ok(())
    }
  }

  let mut running = Running::new("RunningActorAskedByAnother");
  let (sent, answers) = mpsc::channel();
  let about = running.actor.clone();
  let asks = running.system.actor_of(Props::new(move || Asks { about: about.clone(), answers: sent.clone() }));
  let answer = |running: &mut Running| {
    asks.tell("ask", asks.no_sender());
    running.system.run_until_idle();
    answers.try_recv().expect("the actor has asked")
  };

  assert!(!answer(&mut running));

  running.end();
  assert!(answer(&mut running));
}

#[test]
fn a_path_leads_to_an_actor_between_two_messages() {
  let mut running = Running::new("RunningActorLookedUp");
  let path = running.actor.path();

  assert_eq!(running.system.resolve_actor_ref(&path), running.actor);

  running.end();
  running.drive_until("the path leaves the tree", |running| running.system.resolve_actor_ref(&path) != running.actor);
}

#[test]
fn an_event_bus_keeps_a_subscriber_between_two_messages() {
  let running = Running::new("RunningActorSubscribed");
  let classifier = running.system.dead_letters();
  let mut bus = ActorEventBus::new(running.system.downgrade(), running.system.event_stream(), "Running.Bus", false, {
    let classifier = classifier.clone();
    move |_: &u32| classifier.clone()
  });

  assert!(bus.subscribe(running.actor.clone(), classifier.clone()));
  assert!(!bus.subscribe(running.actor.clone(), classifier.clone()), "the subscriber is there already");
  assert!(bus.unsubscribe(&running.actor, &classifier));
}

#[test]
fn a_function_reference_hears_the_end_of_an_actor_and_nothing_before() {
  struct Watches {
    target: ActorRef,
    ends: Arc<AtomicUsize>,
  }

  impl Actor for Watches {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let ends = Arc::clone(&self.ends);
      let watcher = context.add_function_ref(move |_: Option<&ActorRef>, message: Message| {
        if message.is::<Terminated>() {
          ends.fetch_add(1, Ordering::SeqCst);
        }
      });
      context.function_ref_watch(&watcher, &self.target);
      Ok(())
    }
  }

  let mut running = Running::new("RunningActorWatched");
  let ends = Arc::new(AtomicUsize::new(0));
  let watches = running.system.actor_of(Props::new({
    let (target, ends) = (running.actor.clone(), Arc::clone(&ends));
    move || Watches { target: target.clone(), ends: Arc::clone(&ends) }
  }));
  watches.tell("watch", watches.no_sender());
  running.system.run_until_idle();

  assert_eq!(ends.load(Ordering::SeqCst), 0, "a live actor is told as ended");

  running.end();
  running.drive_until("the end is told", |_| ends.load(Ordering::SeqCst) == 1);
}

#[test]
fn the_coordinated_shutdown_waits_for_an_actor_between_two_messages() {
  let mut running = Running::new("RunningActorAwaited");
  let shutdown = running.system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  shutdown.add_actor_termination_task("before-service-unbind", "awaits", &running.actor, None).unwrap();
  let is_in_next_phase = Arc::new(AtomicBool::new(false));
  let next_phase = Arc::clone(&is_in_next_phase);
  shutdown
    .add_task("service-unbind", "follows", || async move {
      next_phase.store(true, Ordering::SeqCst);
      Ok(())
    })
    .unwrap();

  drop(shutdown.run(UnknownReason));
  running.system.run_until_idle();
  assert!(!is_in_next_phase.load(Ordering::SeqCst), "the shutdown goes on while the actor lives");

  running.end();
  running.drive_until("the shutdown goes on after the end of the actor", |_| is_in_next_phase.load(Ordering::SeqCst));
}

// These have no mailbox here, so their answers do not depend on a run (#2574).
#[test]
fn references_without_a_mailbox_keep_their_answers() {
  let mut system = ActorSystem::new("ReferencesAsked", Arc::new(ChannelBoundary::new()));
  let mut other = ActorSystem::new("AnotherSystemAsked", Arc::new(ChannelBoundary::new()));
  let elsewhere = other.actor_of(Props::new(|| Quiet));
  let function = system.function_ref("function", |_: Option<&ActorRef>, _: Message| {});
  let nobody = system.resolve_actor_ref(&function.path().with_child("nobody"));
  let system_guardian = system.resolve_actor_ref(&function.path().parent());
  let root_guardian = system.resolve_actor_ref(&system_guardian.path().parent());
  let user_guardian = system.resolve_actor_ref(&root_guardian.path().with_child("user"));

  assert!(system.is_actor_terminated(&nobody));
  assert!(!system.is_actor_terminated(&function));
  // Running guardians and a live actor of another system are not terminated (#2574).
  assert!(!elsewhere.is_terminated() && !system_guardian.is_terminated());
  assert!(!system.is_actor_terminated(&elsewhere));
  assert!(!system.is_actor_terminated(&root_guardian));
  assert!(!system.is_actor_terminated(&user_guardian));
  assert!(!system.is_actor_terminated(&system_guardian));

  // Once the other system's actor stops, is_actor_terminated answers true.
  other.stop(&elsewhere);
  other.run_until_idle();
  assert!(system.is_actor_terminated(&elsewhere));

  // Nothing can be below it, so it waits for nobody (#2508).
  system.stop(&function);
  assert!(system.is_actor_terminated(&function));

  // Once the system terminates, its guardians are terminated.
  system.terminate();
  system.run_until_idle();
  assert!(system.is_actor_terminated(&user_guardian));
  assert!(system.is_actor_terminated(&system_guardian));
  assert!(system.is_actor_terminated(&root_guardian));
  other.terminate();
}

#[test]
fn ask_reply_address_is_not_terminated_until_ask_ends() {
  struct HoldReply {
    sender_tx: Mutex<Option<mpsc::Sender<ActorRef>>>,
  }
  impl Actor for HoldReply {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      let sender = context.sender();
      if let Some(tx) = self.sender_tx.lock().unwrap().take() {
        drop(tx.send(sender));
      }
      Ok(())
    }
  }

  let mut system = ActorSystem::new("AskReplyLiveness", Arc::new(ChannelBoundary::new()));
  let (tx, rx) = mpsc::channel();
  let tx = Arc::new(Mutex::new(Some(tx)));
  let responder = system.actor_of(Props::new({
    let tx = Arc::clone(&tx);
    move || HoldReply { sender_tx: Mutex::new(tx.lock().unwrap().take()) }
  }));
  let handle = responder.ask("ping");
  system.run_until_idle();
  let reply_ref = rx.recv().expect("responder received ask sender");

  assert!(!system.is_actor_terminated(&reply_ref), "pending ask reply address must not be terminated");
  reply_ref.tell("pong", reply_ref.no_sender());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&reply_ref), "completed ask reply address must be terminated");
  drop(handle);
  system.terminate();
}

#[test]
fn actor_event_bus_keeps_cross_system_actor_and_own_guardian_until_terminated() {
  let mut system = ActorSystem::new("BusHome2574", Arc::new(ChannelBoundary::new()));
  let mut other = ActorSystem::new("BusOther2574", Arc::new(ChannelBoundary::new()));
  let received = Arc::new(AtomicUsize::new(0));
  let received_for_actor = Arc::clone(&received);
  let elsewhere = other.function_ref("elsewhere", move |_: Option<&ActorRef>, msg: Message| {
    if msg.is::<u32>() {
      received_for_actor.fetch_add(1, Ordering::SeqCst);
    }
  });
  let classifier = system.dead_letters();
  let mut bus = ActorEventBus::new(system.downgrade(), system.event_stream(), "CrossSystem.Bus", false, {
    let classifier = classifier.clone();
    move |_: &u32| classifier.clone()
  });

  assert!(bus.subscribe(elsewhere.clone(), classifier.clone()));
  assert!(!bus.subscribe(elsewhere, classifier.clone()), "cross-system subscriber must stay subscribed");
  bus.publish(&7_u32);
  other.run_until_idle();
  assert_eq!(received.load(Ordering::SeqCst), 1, "cross-system subscriber must receive published events");

  let top = system.actor_of(Props::new(|| Quiet));
  let user_guardian = system.resolve_actor_ref(&top.path().parent());
  assert!(bus.subscribe(user_guardian.clone(), classifier.clone()));
  assert!(!bus.subscribe(user_guardian.clone(), classifier.clone()), "own guardian must stay subscribed while running");

  system.terminate();
  system.run_until_idle();
  assert!(!bus.unsubscribe(&user_guardian, &classifier), "guardian must be unsubscribed once it terminates");
  other.terminate();
}

#[test]
fn coordinated_shutdown_termination_task_waits_for_own_guardian() {
  let mut system = ActorSystem::new("ShutdownGuardian2574", Arc::new(ChannelBoundary::new()));
  let top = system.actor_of(Props::new(|| Quiet));
  let user_guardian = system.resolve_actor_ref(&top.path().parent());
  let shutdown = system.register_extension(&CoordinatedShutdownId).expect("shutdown extension");
  shutdown.add_actor_termination_task("before-service-unbind", "wait-user-guardian", &user_guardian, None).unwrap();
  let reached_next_phase = Arc::new(AtomicBool::new(false));
  let next_flag = Arc::clone(&reached_next_phase);
  shutdown
    .add_task("service-unbind", "after-guardian", move || async move {
      next_flag.store(true, Ordering::SeqCst);
      Ok(())
    })
    .unwrap();

  drop(shutdown.run(UnknownReason));
  system.run_until_idle();
  assert!(
    !reached_next_phase.load(Ordering::SeqCst),
    "coordinated shutdown must wait for a running guardian rather than ending immediately"
  );
  system.terminate();
}
