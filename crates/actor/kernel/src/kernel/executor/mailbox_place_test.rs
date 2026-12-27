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

//! Where the mailbox of a new actor runs, and how much it handles in one run.

use super::pooled_ticket_test::{executor_set_up, executor_with, Counter, HeldPool};
use super::router_mailbox_selection_mbt_test::ThrowingQueues;
use super::*;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Actor;
use crate::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID,
  INTERNAL_DISPATCHER_ID,
};
use crate::kernel::tests::StdLockFactory;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::executor::ExecutorSettings;

const PINNED: &str = "pinned";
const THROWING: &str = "throwing";
const TIMED: &str = "timed";
const SENT: usize = 12;

fn executor_on(pool: &HeldPool) -> Arc<Executor> {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: PINNED.into(), kind: DispatcherKind::Pinned }])
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));
  executor_with("MailboxPlace", &Arc::new(ChannelBoundary::new()), dispatchers, Arc::new(StdLockFactory))
}

/// Returns how many of the messages an actor on `dispatcher` holds it handles
/// in its next run, which `run_next` starts.
fn handled_in_one_run(executor: &Executor, dispatcher: &str, run_next: impl Fn() -> bool) -> usize {
  handled_by_one_run(executor, dispatcher, |handled| Props::new(move || Counter(Arc::clone(&handled))), run_next)
}

/// The same for the actor of `props`, which counts its messages.
fn handled_by_one_run(
  executor: &Executor,
  dispatcher: &str,
  props: impl FnOnce(Arc<AtomicUsize>) -> Props,
  run_next: impl Fn() -> bool,
) -> usize {
  let handled = Arc::new(AtomicUsize::new(0));
  let props = props(Arc::clone(&handled)).with_dispatcher(dispatcher);
  let actor = executor.try_spawn_user(props, None).unwrap();
  while run_next() {}
  for _ in 0..SENT {
    actor.tell("message", actor.no_sender());
  }
  assert!(run_next(), "the messages start a run");
  handled.load(Ordering::SeqCst)
}

#[test]
fn a_run_handles_as_many_messages_as_the_dispatcher_allows() {
  let pool = HeldPool::default();
  let pooled = executor_on(&pool);
  for (dispatcher, expected) in
    [(DEFAULT_DISPATCHER_ID, 5), (INTERNAL_DISPATCHER_ID, 5), (DEFAULT_BLOCKING_IO_DISPATCHER_ID, 1), (PINNED, SENT)]
  {
    let handled = handled_in_one_run(&pooled, dispatcher, || pool.run_next());
    assert_eq!(handled, expected, "{dispatcher} on a pool");
    while pool.run_next() {}
  }

  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", "MailboxPlace")));
  let by_hand = Executor::new(root, Arc::new(ChannelBoundary::new()));
  for (dispatcher, expected) in
    [(DEFAULT_DISPATCHER_ID, 5), (INTERNAL_DISPATCHER_ID, 5), (DEFAULT_BLOCKING_IO_DISPATCHER_ID, 1)]
  {
    let run_next = || ManualExecutor::pop(&by_hand.manual).map(|task| run_popped_task(&by_hand, task)).is_some();
    assert_eq!(handled_in_one_run(&by_hand, dispatcher, run_next), expected, "{dispatcher} by hand");
    by_hand.run_until_idle();
  }
}

/// Counts messages, and moves the time on by three milliseconds with each of them.
struct Slow(Arc<AtomicUsize>, Arc<TickingClock>);

impl Actor for Slow {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    self.1 .0.fetch_add(3, Ordering::SeqCst);
    Ok(())
  }
}

#[derive(Default)]
struct TickingClock(AtomicUsize);

impl Clock for TickingClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::SeqCst) as u64)
  }
}

/// `PinnedDispatcher.scala:38`: a pinned dispatcher has no deadline, also when its section or the one of the
/// default dispatcher names one.
#[test]
fn a_deadline_ends_the_run_of_a_shared_dispatcher_but_not_of_a_pinned_one() {
  let pool = HeldPool::default();
  let clock = Arc::new(TickingClock::default());
  let deadline = ExecutorSettings::empty().with_throughput_deadline_time(Duration::from_millis(5));
  let handled = |table: Dispatchers, dispatcher: &str| {
    let table = table.with_executor_settings(DEFAULT_DISPATCHER_ID, deadline);
    let setup = ActorSystemSetup::empty().with_setup(table).with_setup(ClockSetup::new(clock.clone()));
    let boundary = Arc::new(ChannelBoundary::new());
    let executor = executor_set_up(None, "MailboxDeadline", &boundary, setup, Arc::new(StdLockFactory));
    let time = Arc::clone(&clock);
    let props = |handled| Props::new(move || Slow(Arc::clone(&handled), Arc::clone(&time)));
    let handled = handled_by_one_run(&executor, dispatcher, props, || pool.run_next());
    while pool.run_next() {}
    handled
  };
  let shared =
    || Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5));

  for (dispatcher, table) in [
    (DEFAULT_DISPATCHER_ID, shared()),
    (INTERNAL_DISPATCHER_ID, shared()),
    (TIMED, shared().with_executor(TIMED, Arc::new(pool.clone()), Throughput::new(5))),
  ] {
    // Three milliseconds after the first message, six after the second one.
    assert_eq!(handled(table, dispatcher), 2, "{dispatcher}");
  }
  for (dispatcher, table) in [
    (PINNED, shared().with_pinned(PINNED, Arc::new(pool.clone())).with_executor_settings(PINNED, deadline)),
    (DEFAULT_DISPATCHER_ID, Dispatchers::with_defaults().with_pinned(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()))),
  ] {
    assert_eq!(handled(table, dispatcher), SENT, "{dispatcher}, pinned");
  }
}

/// Two creations may both choose the mailbox of a dispatcher that has no
/// executor yet. The one built first makes it, and the other one shares it.
#[test]
fn creations_that_saw_no_executor_yet_share_the_one_made_first() {
  let executor = executor_on(&HeldPool::default());
  let props = Props::empty().with_dispatcher(DEFAULT_BLOCKING_IO_DISPATCHER_ID);
  let plans = [(); 2].map(|()| executor.plan_mailbox_of(&props));

  let slots = plans.map(|plan| match executor.build_mailbox(plan, false, false) {
    | Ok((_, mailbox)) => mailbox.pool_slot(),
    | Err(_) => panic!("an unbounded queue failed to build"),
  });

  assert!(slots[0].is_some(), "the dispatcher got no executor");
  assert_eq!(slots[0], slots[1], "each creation kept an executor of its own");
}

/// A child of a pinned dispatcher gets a dispatcher of its own before its queue
/// is built, so a queue that throws has to take the dispatcher with it.
#[test]
fn a_child_refused_for_its_queue_leaves_no_dispatcher_behind() {
  let pool = HeldPool::default();
  let executor = executor_on(&pool);
  let queues = MailboxKind::Custom(Arc::new(ThrowingQueues), MailboxSemantics::Unbounded);
  executor.inner.with(|s| {
    s.dispatch_settings.set_mailbox_kind(THROWING, queues);
  });
  let parent = executor.try_spawn_user(Props::empty(), None).unwrap();
  while pool.run_next() {}

  let props = Props::empty().with_dispatcher(PINNED).with_mailbox(THROWING);
  let dispatchers = || executor.manual.pool().expect("the pool is installed").dispatcher_count();
  let before = dispatchers();
  let refused = executor.spawn_named_child(&parent, props, "child");

  assert!(matches!(refused, Err(ActorCreationError::Configuration(_))), "{refused:?}");
  assert_eq!(dispatchers(), before, "the dispatcher of the refused child is still there");
}
