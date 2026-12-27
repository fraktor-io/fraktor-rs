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

//! What a scheduler that the user supplies leaves to an executor (#2493).
//!
//! In Pekko v2.0.0 a cancel that comes after the task has been handed over is
//! too late and returns `false` (`actor/LightArrayRevolverScheduler.scala:403-424`),
//! so the actor still gets the `ReceiveTimeout`. The timeout of a
//! scatter-gather router completes its promise on the timer thread
//! (`pattern/AskSupport.scala:727-728`,
//! `routing/ScatterGatherFirstCompleted.scala:60`). The cases are not counted
//! in the ledger.

use std::mem;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::channel;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const DELAY: Duration = Duration::from_millis(100);
const LIMIT: Duration = Duration::from_secs(3);

/// Whether a task has been handed over or cancelled, whichever came first.
struct Taken(AtomicBool);

impl Cancellable for Taken {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::SeqCst)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::SeqCst)
  }
}

struct Booked {
  task: Arc<dyn SchedulerTask>,
  executor: Arc<dyn TaskExecutor>,
  taken: Arc<Taken>,
}

/// Keeps every task until the test hands it over.
#[derive(Default)]
struct HeldScheduler(Mutex<Vec<Booked>>);

impl HeldScheduler {
  /// Takes the tasks that nobody has cancelled, as the timer thread does.
  fn hand_over(&self) -> Vec<Booked> {
    let booked = mem::take(&mut *self.0.lock().unwrap());
    booked.into_iter().filter(|booked| booked.taken.cancel()).collect()
  }
}

impl Scheduler for HeldScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let taken = Arc::new(Taken(AtomicBool::new(false)));
    self.0.lock().unwrap().push(Booked { task, executor, taken: Arc::clone(&taken) });
    Ok(taken)
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    _interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    self.schedule_once(initial_delay, task, executor)
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

fn system(name: &str, setup: ActorSystemSetup) -> (ActorSystem, Arc<HeldScheduler>) {
  let held = Arc::new(HeldScheduler::default());
  let scheduler = Arc::clone(&held);
  let setup = setup.with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&scheduler) as Arc<dyn Scheduler>));
  (ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup), held)
}

/// A message that resets the receive timeout.
struct Touch;

/// Stops the actor that handles it.
struct StopNow;

/// Counts the receive timeouts it gets.
struct Idle(Arc<Mutex<usize>>);

impl Actor for Idle {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(DELAY));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      *self.0.lock().unwrap() += 1;
    } else if message.is::<StopNow>() {
      let this = context.self_ref();
      context.stop(&this);
    }
    Ok(())
  }
}

fn run(handed: Vec<Booked>) {
  for Booked { task, .. } in handed {
    task.run();
  }
}

/// `actor/ActorSystem.scala:1177-1185`: the system makes the scheduler that its
/// settings name, and no other. So the first number goes to the first thread that
/// anybody asks for.
#[test]
fn a_system_with_a_supplied_scheduler_has_no_thread_of_its_own_scheduler() {
  let (system, _held) = system("SuppliedSchedulerThreads", ActorSystemSetup::empty());
  let (sender, receiver) = channel();

  let task = move || sender.send(thread::current().name().map(String::from)).expect("the test waits for the name");
  system.thread_factory().new_thread(Box::new(task)).start().expect("the platform starts a thread");

  let name = receiver.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).expect("the thread runs the task");
  assert_eq!(name.as_deref(), Some("SuppliedSchedulerThreads-1"));
}

#[test]
fn a_message_after_the_hand_over_does_not_take_a_receive_timeout_back() {
  let (mut system, held) = system("SuppliedSchedulerReset", ActorSystemSetup::empty());
  let timeouts = Arc::new(Mutex::new(0));
  let counted = Arc::clone(&timeouts);
  let actor = system.actor_of(Props::new(move || Idle(Arc::clone(&counted))));
  system.run_until_idle();

  let handed = held.hand_over();
  assert_eq!(handed.len(), 1);
  actor.tell(Touch, system.dead_letters());
  system.run_until_idle();
  run(handed);
  system.run_until_idle();

  assert_eq!(*timeouts.lock().unwrap(), 1);
  // The message booked the timeout again, and that one comes on its own.
  run(held.hand_over());
  system.run_until_idle();
  assert_eq!(*timeouts.lock().unwrap(), 2);
}

#[test]
fn a_receive_timeout_handed_over_before_the_actor_stopped_goes_to_dead_letters() {
  let (mut system, held) = system("SuppliedSchedulerStop", ActorSystemSetup::empty());
  let actor = system.actor_of(Props::new(|| Idle(Arc::default())));
  let dead = Arc::new(Mutex::new(0));
  let counted = Arc::clone(&dead);
  let listener = system.function_ref("dead-timeouts", move |_, message| {
    if message.downcast_ref::<DeadLetter>().is_some_and(|dead| dead.message().is::<ReceiveTimeout>()) {
      *counted.lock().unwrap() += 1;
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  system.run_until_idle();

  let handed = held.hand_over();
  assert_eq!(handed.len(), 1);
  actor.tell(StopNow, system.dead_letters());
  system.run_until_idle();
  run(handed);
  system.run_until_idle();

  assert_eq!(*dead.lock().unwrap(), 1);
}

struct Silent;

impl Actor for Silent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn a_scatter_gather_timeout_completes_on_the_thread_of_the_scheduler() {
  let threads = ChannelBoundary::new().default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let (mut system, held) = system("SuppliedSchedulerScatter", setup);
  let router = RouterConfig::new(PoolKind::ScatterGatherFirstCompleted { within: DELAY }, 1);
  let pool = system.actor_of(Props::new(|| Silent).with_router(router));
  let (replies, replied) = channel();
  let replies = Mutex::new(replies);
  let asker = system.function_ref("asker", move |_, message| {
    let failed = message.is::<Status>();
    replies.lock().unwrap().send((failed, thread::current().id())).unwrap_or(());
  });
  pool.tell("work", asker);

  // The message is routed on the sender's own thread, or a little later.
  let limit = TestTimeFactor::from_env().dilated(LIMIT);
  let mut waited = Duration::ZERO;
  let mut handed = held.hand_over();
  while handed.is_empty() && waited < limit {
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
    waited += Duration::from_millis(5);
    handed = held.hand_over();
  }
  for Booked { task, executor, .. } in handed {
    executor.execute(Box::new(move || task.run())).expect("the executor takes the task");
  }

  assert_eq!(replied.recv_timeout(limit).expect("the timeout comes"), (true, thread::current().id()));
}
