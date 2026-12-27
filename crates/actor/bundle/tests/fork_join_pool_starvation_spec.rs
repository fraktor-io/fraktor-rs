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

//! Port of Pekko v2.0.0 `dispatch/ForkJoinPoolStarvationSpec.scala`.
//!
//! The original leaves its case pending on JDK 17 and later, whose own pool
//! starves (issue #31117). The case is about the dispatcher's executor, which
//! here is `ForkJoinExecutor` (#118), so it runs. A constructor has no
//! `context` here, so `SelfBusyActor` sends its first tick from `pre_start`.
//! Every actor also reports its thread, which shows that the first message of
//! each busy actor ran on a thread of its own, and that no actor ran outside the
//! pool.

use std::{
  collections::BTreeSet,
  num::NonZeroUsize,
  sync::{mpsc::channel, Arc, Condvar, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::{scaled_pool_size, ForkJoinExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dispatch_settings::{DispatchSettings, MailboxDefinition},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{Dispatchers, Throughput},
  message::Message,
};
use fraktor_testkit::{
  test_kit::{ReceiveWhile, TestKit},
  test_kit_extension::TestTimeFactor,
};

const DISPATCHER: &str = "actorhang.task-dispatcher";
const MAILBOX: &str = "org.apache.pekko.dispatch.SingleConsumerOnlyUnboundedMailbox";
const ITERATIONS: usize = 1000;
const LIMIT: Duration = Duration::from_secs(5);

fn spec_system() -> ActorSystem {
  let threads = NonZeroUsize::new(scaled_pool_size(2, 2.0, 2)).expect("two threads");
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DISPATCHER,
    Arc::new(ForkJoinExecutorFactory::new(threads)),
    Throughput::new(5),
  );
  let mailbox = DispatchSettings::builtin_mailbox_kind(MAILBOX).expect("mailbox-type").clone();
  let mut settings = DispatchSettings::new();
  settings.define_dispatcher(DISPATCHER, MailboxDefinition::default()).set_dispatcher_mailbox_kind(DISPATCHER, mailbox);
  ActorSystem::with_setup(
    "ForkJoinPoolStarvationSpec",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers).with_setup(settings),
  )
}

/// The names of the threads the actors ran on.
#[derive(Default)]
struct Threads {
  names: Mutex<BTreeSet<String>>,
  added: Condvar,
}

impl Threads {
  fn report(&self) -> String {
    let name = thread::current().name().unwrap_or_default().to_owned();
    self.names.lock().unwrap().insert(name.clone());
    self.added.notify_all();
    name
  }

  /// Waits until the actors have run on both threads. Returns whether they did
  /// in time.
  fn wait_for_both(&self) -> bool {
    let names = self.names.lock().unwrap();
    !self.added.wait_timeout_while(names, limit(), |names| names.len() < 2).unwrap().1.timed_out()
  }

  fn names(&self) -> BTreeSet<String> {
    self.names.lock().unwrap().clone()
  }
}

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(LIMIT)
}

/// How a busy actor got its first message.
#[derive(Clone, Debug)]
struct Started {
  thread: String,
  both_in_time: bool,
}

struct SelfBusyActor {
  threads: Arc<Threads>,
  test_actor: ActorRef,
  started: bool,
}

impl Actor for SelfBusyActor {
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    ctx.self_ref().tell("tick", ctx.self_ref());
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"tick") {
      if !self.started {
        self.started = true;
        let thread = self.threads.report();
        // Holds this thread until the other busy actor has one of its own.
        let both_in_time = self.threads.wait_for_both();
        self.test_actor.tell(Started { thread, both_in_time }, ctx.self_ref());
      }
      ctx.self_ref().tell("tick", ctx.self_ref());
    }
    Ok(())
  }
}

struct InnocentActor {
  threads: Arc<Threads>,
}

impl Actor for InnocentActor {
  fn receive(&mut self, ctx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"ping") {
      self.threads.report();
      ctx.sender().tell("All fine", ctx.self_ref());
    }
    Ok(())
  }
}

/// Checks that everything ran on the two threads of the dispatcher's pool. Their
/// numbers depend on the other threads of the system.
fn assert_only_pool_threads(threads: &Threads) {
  let names = threads.names();
  let prefix = format!("ForkJoinPoolStarvationSpec-{DISPATCHER}-");
  assert!(names.len() == 2 && names.iter().all(|name| name.starts_with(&prefix)), "other threads ran: {names:?}");
}

/// A system whose two busy actors hold both threads of the dispatcher.
fn busy_kit() -> (TestKit, Arc<Threads>) {
  let mut kit = TestKit::new(spec_system());
  let threads = Arc::new(Threads::default());
  let test_actor = kit.test_actor();
  for _ in 0..2 {
    let (threads, test_actor) = (Arc::clone(&threads), test_actor.clone());
    let busy = Props::new(move || SelfBusyActor {
      threads: Arc::clone(&threads),
      test_actor: test_actor.clone(),
      started: false,
    });
    kit.system_mut().actor_of(busy.with_dispatcher(DISPATCHER));
  }
  // An actor may wait for the whole limit before it reports.
  let two = ReceiveWhile::new().max(3 * LIMIT).messages(2);
  let started = kit.receive_while(two, |message| message.downcast_ref::<Started>().cloned());
  assert_eq!(started.len(), 2, "timed out: a busy actor never got its first message: {started:?}");
  let own_threads: BTreeSet<_> = started.iter().map(|report| &report.thread).collect();
  assert_eq!(own_threads.len(), 2, "timed out: the second thread did not wake, and one ran both actors: {started:?}");
  assert!(started.iter().all(|report| report.both_in_time), "timed out: the second thread woke late: {started:?}");
  assert_only_pool_threads(&threads);
  (kit, threads)
}

// PekkoForkJoinPool must: not starve tasks arriving from external dispatchers under high internal traffic
#[test]
fn not_starve_tasks_arriving_from_external_dispatchers_under_high_internal_traffic() {
  let (mut kit, threads) = busy_kit();
  let reported = Arc::clone(&threads);
  let innocent = Props::new(move || InnocentActor { threads: Arc::clone(&reported) }).with_dispatcher(DISPATCHER);
  let innocent = kit.system_mut().actor_of(innocent);

  let test_actor = kit.test_actor();
  for _ in 0..ITERATIONS {
    innocent.tell("ping", test_actor.clone());
    kit.expect_msg(&"All fine");
  }
  assert_only_pool_threads(&threads);
}

// Not in the original. A task handed to the dispatcher itself waits in the
// executor as the run of a mailbox does, behind the tickets the busy actors
// submit.
#[test]
fn not_starve_tasks_handed_to_the_dispatcher_under_high_internal_traffic() {
  let (kit, threads) = busy_kit();
  let context = kit.system().dispatcher_execution_context(DISPATCHER).expect("the dispatcher runs tasks");
  let (ran, received) = channel();

  for iteration in 0..ITERATIONS {
    let (threads, ran) = (Arc::clone(&threads), ran.clone());
    context
      .execute(Box::new(move || {
        threads.report();
        ran.send(iteration).unwrap();
      }))
      .expect("the executor takes the task");
    assert_eq!(received.recv_timeout(limit()), Ok(iteration), "the busy actors starve the task");
  }
  assert_only_pool_threads(&threads);
}
