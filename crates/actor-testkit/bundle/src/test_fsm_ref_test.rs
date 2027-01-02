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

//! Tests of the test handle itself: the timer driver ends when the
//! machine it watches stops for good, not only when the handle is
//! dropped.

use core::num::NonZeroUsize;
use core::time::Duration;

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::Ordering;
use std::sync::{mpsc, Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{
  fsm::{Fsm, FsmState, FsmView, FSM_TIMER_MAX_DELAY},
  ActorContext,
};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::UserValue;

use crate::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use crate::test_kit_extension::{TestKitSettings, TestTimeFactor};

use super::TestFsmRef;

use core::num;
use fraktor_actor_kernel::kernel::dispatch;
use std::sync::atomic::AtomicUsize;
use std::thread;
use std::time::Instant;
const OVER_LIMIT_MESSAGE: &str =
  "Task scheduled with [21474836] seconds delay, which is too far in future, maximum delay is [21474835] seconds";

fn system_with_calling_thread(name: &str) -> ActorSystem {
  let setup = ActorSystemSetup::empty().and(Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_string(),
    kind: DispatcherKind::CallingThread,
  }]));
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn timer_fsm(context: &mut ActorContext<'_>) -> Fsm<i32, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, ());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &()| {
    Ok(Some(FsmState::stay()))
  });
  fsm.when_with_state_timeout(2, Some(FSM_TIMER_MAX_DELAY + Duration::from_nanos(1)), |_, _, _, _| {
    Ok(Some(FsmState::stay()))
  });
  fsm
}

#[test]
fn the_timer_driver_ends_when_the_machine_stops_for_good() {
  let mut system = system_with_calling_thread("TestFsmRefDriverStop");
  let fsm = TestFsmRef::new(&mut system, timer_fsm);
  let target = fsm.actor_ref();
  system.stop(&target);
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  while !fsm.stop_driver.load(Ordering::Relaxed) {
    assert!(std::time::Instant::now() < deadline, "the timer driver kept running after the machine stopped for good");
    system.downgrade().run_until_idle();
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(5)));
  }
  system.terminate();
}

type StateChange = (Option<i32>, Option<Duration>);
type SetStateResult = Result<Option<Duration>, String>;

fn drive_set_state(fsm: &TestFsmRef<i32, ()>, (state, delay): StateChange, after_ack: impl FnOnce()) -> SetStateResult {
  fsm.handle.set_state_on_caller(&fsm.system, state, None, delay, None, |acknowledged| {
    while !acknowledged() {
      assert!(fsm.system.run_one(), "the set_state probe was queued but never delivered");
    }
    after_ack();
  })
}

fn interleaved_results(initial: i32, first: StateChange, second: StateChange) -> [SetStateResult; 2] {
  let mut system = system_with_calling_thread("SetStateResults");
  let fsm = TestFsmRef::new(&mut system, move |context| {
    let mut machine = timer_fsm(context);
    machine.start_with(initial, ());
    machine
  });
  // Both moves use the same machine. The second request is acknowledged
  // before the first move, then applied before either result is examined.
  let mut first_result = None;
  let second_result = drive_set_state(&fsm, second, || {
    first_result = Some(drive_set_state(&fsm, first, || {}));
  });
  [first_result.expect("first move ran while the second request was outstanding"), second_result]
}

#[test]
fn an_over_limit_set_state_keeps_its_result_across_a_valid_call() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(1, (None, Some(over)), (Some(1), Some(Duration::from_millis(100)))),
    [Ok(Some(over)), Ok(None)]
  );
}

#[test]
fn a_valid_set_state_cannot_take_the_other_callers_over_limit_result() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(1, (None, Some(Duration::from_millis(100))), (Some(1), Some(over))),
    [Ok(None), Ok(Some(over))]
  );
}

#[test]
fn over_limit_default_keeps_its_result_across_a_normal_call() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(interleaved_results(1, (Some(2), None), (Some(1), None)), [Ok(Some(over)), Ok(None)]);
}

#[test]
fn normal_call_cannot_take_the_other_callers_over_limit_default() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(interleaved_results(1, (None, None), (Some(2), None)), [Ok(None), Ok(Some(over))]);
}

#[test]
fn missing_state_result_survives_a_later_registered_transition() {
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  assert_eq!(
    interleaved_results(9, (None, Some(over)), (Some(1), Some(Duration::from_millis(100)))),
    [Ok(None), Ok(None)]
  );
}

#[test]
fn unwinding_after_receive_discards_only_this_callers_result() {
  let mut system = system_with_calling_thread("UnwindSetState");
  let fsm = TestFsmRef::new(&mut system, timer_fsm);
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  for delay in [Some(over), None] {
    let panic = catch_unwind(AssertUnwindSafe(|| fsm.set_state(Some(2), None, delay))).expect_err("over-limit delay");
    assert_eq!(*panic.downcast::<String>().unwrap(), OVER_LIMIT_MESSAGE);
    assert_eq!(fsm.state_name(), 2);
    fsm.set_state(Some(1), None, None);
    assert_eq!(fsm.state_name(), 1);
  }
}

#[test]
fn a_stop_after_receive_preserves_the_callers_result() {
  let mut system = system_with_calling_thread("StoppedAfterSetState");
  let fsm = TestFsmRef::new(&mut system, timer_fsm);
  let over = FSM_TIMER_MAX_DELAY + Duration::from_nanos(1);
  let result = drive_set_state(&fsm, (None, Some(over)), || {});
  system.stop(&fsm.actor_ref());
  system.run_until_idle();
  assert!(system.is_actor_terminated(&fsm.actor_ref()));
  assert_eq!(result, Ok(Some(over)));
}

/// A machine that counts the events it handles in `seen`.
fn counting_fsm(context: &mut ActorContext<'_>, seen: Arc<AtomicUsize>) -> Fsm<i32, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, ());
  fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _data: &()| {
    seen.fetch_add(1, Ordering::SeqCst);
    Ok(Some(FsmState::stay()))
  });
  fsm
}

// Pekko's `TestFSMRef` is a `TestActorRef`, which puts a recipe that names no
// dispatcher on the calling-thread dispatcher (`TestActorRef.scala:58-78`): a
// `tell` is handled before it returns.
#[test]
fn a_machine_without_a_dispatcher_handles_a_tell_before_it_returns() {
  let mut system = system_with_calling_thread("TestFsmRefDefaultDispatcher");
  let seen = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&seen);
  let fsm = TestFsmRef::new(&mut system, move |context| counting_fsm(context, Arc::clone(&counted)));
  fsm.tell("event", system.dead_letters());
  assert_eq!(seen.load(Ordering::SeqCst), 1, "the calling-thread dispatcher handles the tell on the sender's thread");
  system.terminate();
}

// A recipe that names a dispatcher keeps it (`TestActorRef.scala:58-78`,
// `TestFSMRef.scala:44`): on the hand-driven default dispatcher, a `tell`
// waits for the system to run.
#[test]
fn a_machine_with_a_dispatcher_runs_on_it() {
  let mut system = system_with_calling_thread("TestFsmRefNamedDispatcher");
  let seen = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&seen);
  let fsm = TestFsmRef::with_dispatcher(
    &mut system,
    move |context| counting_fsm(context, Arc::clone(&counted)),
    dispatch::DEFAULT_DISPATCHER_ID,
  );
  fsm.tell("event", system.dead_letters());
  assert_eq!(seen.load(Ordering::SeqCst), 0, "the named dispatcher waits for the system to run");
  system.run_until_idle();
  assert_eq!(seen.load(Ordering::SeqCst), 1);
  system.terminate();
}

// The same recipe below a supervisor (`TestFSMRef.scala:44`): the machine is a
// child of the supervisor and keeps the dispatcher its recipe names.
#[test]
fn a_supervised_machine_with_a_dispatcher_runs_on_it_below_its_supervisor() {
  let mut system = system_with_calling_thread("TestFsmRefSupervisedDispatcher");
  let supervisor = TestFsmRef::new(&mut system, timer_fsm).actor_ref();
  let seen = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&seen);
  let fsm = TestFsmRef::with_supervisor_and_dispatcher(
    &mut system,
    move |context| counting_fsm(context, Arc::clone(&counted)),
    &supervisor,
    dispatch::DEFAULT_DISPATCHER_ID,
  );
  assert_eq!(fsm.supervisor(), supervisor);
  assert_eq!(fsm.actor_ref().path().parent(), supervisor.path());
  fsm.tell("event", system.dead_letters());
  assert_eq!(seen.load(Ordering::SeqCst), 0, "the named dispatcher waits for the system to run");
  system.run_until_idle();
  assert_eq!(seen.load(Ordering::SeqCst), 1);
  system.terminate();
}

// A machine on a dispatcher with its own threads starts there, not in a run
// of the system's driver: the constructor waits for that start, as Pekko's
// `underlyingActor` asks the actor while it has not started
// (`TestActorRef.scala:124-133`), instead of handing out a reference whose
// first read finds no state. The driver's `run_one` waits for a worker that
// holds the permit, so a stop of the wait before the start needs the driver
// to find nothing before any worker took the task; this test cannot force
// that order and guards the start through the pool as a whole.
#[test]
fn a_machine_on_a_pooled_dispatcher_starts_before_the_reference_is_handed_out() {
  use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
  use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Throughput, DEFAULT_DISPATCHER_ID};

  let pool = Arc::new(ThreadPoolExecutorFactory::new(num::NonZeroUsize::new(2).unwrap()));
  let dispatchers = Dispatchers::new(vec![DispatcherConfig {
    id: CALLING_THREAD_DISPATCHER_ID.to_string(),
    kind: DispatcherKind::CallingThread,
  }])
  .with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("TestFsmRefPooled", Arc::new(ChannelBoundary::new()), setup);
  let seen = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&seen);

  let fsm = TestFsmRef::with_dispatcher(
    &mut system,
    move |context| counting_fsm(context, Arc::clone(&counted)),
    DEFAULT_DISPATCHER_ID,
  );

  assert_eq!(fsm.state_name(), 1);
  system.terminate();
}

fn system_with_pooled_default_dispatcher(name: &str) -> ActorSystem {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let setup =
    ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))).with_setup(
      Dispatchers::new(vec![DispatcherConfig {
        id: CALLING_THREAD_DISPATCHER_ID.to_string(),
        kind: DispatcherKind::CallingThread,
      }])
      .with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5)),
    );
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn start_times_out_within_default_timeout_when_pooled_factory_blocks() {
  let mut system = system_with_pooled_default_dispatcher("TestFsmRefBlockedFactory");
  let settings = TestKitSettings::from_system(&system);
  let timeout = settings.dilated(Duration::from_millis(100));
  let entered_timeout = settings.dilated(Duration::from_secs(2));
  let done_timeout = timeout + settings.dilated(Duration::from_secs(1));
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let release_rx = Arc::new(Mutex::new(release_rx));

  let (done_tx, done_rx) = mpsc::channel();
  let handle = thread::spawn(move || {
    let outcome = catch_unwind(AssertUnwindSafe(|| {
      TestFsmRef::start_with_timeout(
        &mut system,
        UserValue::new(move |context: &mut ActorContext<'_>| {
          let _ = entered_tx.send(());
          let _ = release_rx.lock().expect("release lock").recv();
          timer_fsm(context)
        }),
        None,
        None,
        Some(DEFAULT_DISPATCHER_ID),
        timeout,
      )
    }));
    let message = outcome.err().map(|payload| {
      payload
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
        .unwrap_or_default()
    });
    let _ = done_tx.send(message);
    system
  });

  entered_rx.recv_timeout(entered_timeout).expect("factory must start on pool worker");
  let result = done_rx.recv_timeout(done_timeout);
  let _ = release_tx.send(());
  let system = handle.join().expect("starter thread must join after factory unblocks");
  system.terminate();

  let panic_message = result
    .expect("TestFsmRef::start did not return within DefaultTimeout while factory was blocked")
    .expect("TestFsmRef::start must panic when factory blocks past DefaultTimeout");
  assert!(panic_message.contains("did not start in time"), "unexpected panic message: {panic_message}");
}

#[test]
fn start_succeeds_on_pooled_dispatcher_when_factory_returns() {
  let mut system = system_with_pooled_default_dispatcher("TestFsmRefPooledStart");
  let fsm = TestFsmRef::with_dispatcher(&mut system, timer_fsm, DEFAULT_DISPATCHER_ID);
  assert_eq!(fsm.state_name(), 1);
  system.terminate();
}
