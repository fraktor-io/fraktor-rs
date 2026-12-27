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

//! Unit tests for [`Fsm`](super::Fsm) that read the machine's own record
//! through an [`FsmHandle`] the test attaches itself.
//!
//! #361: stopping the machine does not touch the state timer slot. Pekko's
//! `postStop` runs `terminate`, which cancels `timeoutFuture` without setting
//! it back to `None` (`FSM.scala:927-939`), so `isStateTimerActive`
//! (`FSM.scala:636`) stays true inside the stopped machine. `TestFSMRef`
//! cannot read it after the stop (every accessor throws), so these tests
//! read the handle directly (docs/design/issue-198-fsm-timing-actor-ref.md,
//! section 11.4).

use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use alloc::string::String;
use alloc::string::ToString;
use core::time::Duration;

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::fsm::Fsm;
use crate::kernel::actor::fsm::FsmState;
use crate::kernel::actor::fsm::FsmTimeout;
use crate::kernel::actor::fsm::FsmView;
use crate::kernel::actor::fsm::StateTimeout;
use crate::kernel::actor::test_support::fsm::{FsmHandle, FsmSyncProbe, SyncSetState, SyncSetStateReply};
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;
use crate::kernel::tests::UnwindCatcher;
use fraktor_actor_port::Clock;

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::sync::LockCell;
use crate::kernel::sync::Weak;
struct ManualClock(AtomicU64);

impl ManualClock {
  fn new() -> Self {
    Self(AtomicU64::new(Duration::from_secs(1).as_nanos() as u64))
  }

  fn advance(&self, by: Duration) {
    self.0.fetch_add(by.as_nanos() as u64, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// Runs `machine`, with `handle` attached, in a system on a manual clock.
fn start(
  name: &str,
  handle: &FsmHandle<u8, String>,
  machine: impl Fn(&mut ActorContext<'_>) -> Fsm<u8, String> + Send + Sync + 'static,
) -> (ActorSystem, Arc<ManualClock>, ActorRef) {
  let clock = Arc::new(ManualClock::new());
  let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
  let mut system =
    ActorSystem::with_setup_and_failure_catcher(name, Arc::new(ChannelBoundary::new()), setup, Arc::new(UnwindCatcher));
  let attached = handle.clone();
  let actor = system.actor_of(Props::with_context(move |context| {
    let mut fsm = machine(context);
    fsm.attach_handle(attached.clone());
    fsm
  }));
  system.run_until_idle();
  (system, clock, actor)
}

/// State 1 arms its own timeout of 60 s and stays on every event.
fn armed_machine(context: &mut ActorContext<'_>) -> Fsm<u8, String> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, String::new());
  fsm.when_with_state_timeout(
    1,
    Some(Duration::from_secs(60)),
    |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &String| Ok(Some(FsmState::stay())),
  );
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

/// State 1 has no timeout and goes to state 2 for 100 ms on `arm`. State
/// 2 has no timeout of its own and stays on everything, the state timeout
/// included, so the slot the timeout left behind is not armed again.
fn timed_out_machine(context: &mut ActorContext<'_>) -> Fsm<u8, String> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, String::new());
  fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &String| {
    if event.downcast_ref::<&'static str>() == Some(&"arm") {
      return Ok(Some(FsmState::goto(2).for_max(FsmTimeout::After(Duration::from_millis(100)))));
    }
    Ok(Some(FsmState::stay()))
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, _data: &String| {
    if event.is::<StateTimeout>() {
      return Ok(Some(FsmState::stay().using("timed-out".to_string())));
    }
    Ok(Some(FsmState::stay()))
  });
  fsm.initialize(context).expect("the machine enters its first state");
  fsm
}

#[test]
fn stopping_a_machine_with_its_state_timer_armed_keeps_the_slot() {
  let handle = FsmHandle::new();
  let (mut system, _clock, actor) = start("FsmStopKeepsSlot", &handle, armed_machine);
  assert!(handle.is_state_timer_active(), "the initial state did not arm its timeout");

  system.stop(&actor);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&actor), "the machine did not stop");
  assert!(handle.is_state_timer_active(), "the stop cleared the state timer slot");
}

// The shape of the Quint run `stopKeepsStateTimerSlotTest`: the state
// timeout is received, which leaves the slot set until the next ordinary
// message, and the machine is stopped in a state that arms nothing.
#[test]
fn stopping_a_machine_after_its_state_timeout_keeps_the_slot() {
  let handle = FsmHandle::new();
  let (mut system, clock, actor) = start("FsmStopAfterTimeoutKeepsSlot", &handle, timed_out_machine);
  actor.tell("arm", system.dead_letters());
  system.run_until_idle();
  clock.advance(Duration::from_millis(100));
  system.run_until_idle();
  assert_eq!(handle.state_data().as_deref(), Some("timed-out"), "the state timeout was not received");
  assert!(handle.is_state_timer_active(), "receiving the state timeout cleared the slot");

  system.stop(&actor);
  system.run_until_idle();

  assert!(system.is_actor_terminated(&actor), "the machine did not stop");
  assert!(handle.is_state_timer_active(), "the stop cleared the state timer slot");
}

#[test]
fn sync_probe_late_delivery_cannot_authorize_another_request_or_disturb_the_machine() {
  let handle = FsmHandle::new();
  let events = Arc::new(AtomicU64::new(0));
  let transitions = Arc::new(AtomicU64::new(0));
  let received = events.clone();
  let moved = transitions.clone();
  let (mut system, clock, actor) = start("LateSyncProbe", &handle, move |context: &mut ActorContext<'_>| {
    let mut machine = Fsm::new(context);
    machine.start_with(1, "before".to_string());
    let received = received.clone();
    machine.when_with_state_timeout(1, Some(Duration::from_millis(50)), move |_, _, event, _| {
      received.fetch_add(1, Ordering::Relaxed);
      assert!(event.is::<StateTimeout>());
      Ok(Some(FsmState::stay().using("fired".to_string())))
    });
    machine.when(2, |_, _, _, _| Ok(Some(FsmState::stay())));
    let moved = moved.clone();
    machine.on_transition(move |_, _, _| {
      moved.fetch_add(1, Ordering::Relaxed);
    });
    machine.initialize(context).expect("the machine enters its first state");
    machine
  });
  handle.set_actor_ref(actor);
  let weak = system.downgrade();
  let sequence = handle.send_sentinel();
  system.run_until_idle();
  let unchanged = || {
    assert_eq!(handle.state_name(), Some(1));
    assert_eq!(handle.state_data().as_deref(), Some("before"));
    assert!(handle.is_state_timer_active());
    assert_eq!(events.load(Ordering::Relaxed), 0);
    assert_eq!(transitions.load(Ordering::Relaxed), 1); // initialize
    assert_eq!(handle.processed_sequence(), sequence);
  };
  unchanged();
  clock.advance(Duration::from_millis(23)); // Restarting the timer here would move its deadline.
  let unacknowledged = "the machine did not acknowledge what was sent before this call";
  for consume_previous in [false, true] {
    let result = handle.set_state_on_caller(&weak, Some(2), Some("changed".to_string()), None, None, |ready| {
      assert!(!ready());
      if consume_previous {
        assert!(weak.run_one()); // Only the first call's probe has reached the FSM.
        assert!(!ready());
      }
    });
    assert_eq!(result.unwrap_err(), unacknowledged);
    unchanged();
  }
  assert!(system.run_one()); // The second call's probe also arrived too late.
  unchanged();
  clock.advance(Duration::from_millis(26));
  system.run_until_idle();
  unchanged();
  clock.advance(Duration::from_millis(1));
  system.run_until_idle();
  assert_eq!(events.load(Ordering::Relaxed), 1);
  assert_eq!(handle.state_data().as_deref(), Some("fired"));
  let result = handle.set_state_on_caller(&weak, Some(2), Some("after".to_string()), None, None, |ready| {
    assert!(weak.run_one());
    assert!(ready());
  });
  assert_eq!(result, Ok(None));
  assert_eq!(handle.state_name(), Some(2));
  assert_eq!(handle.state_data().as_deref(), Some("after"));
  assert_eq!(handle.processed_sequence(), sequence);
  assert_eq!(handle.send_sentinel(), sequence + 1);
}

type ReplyWitness = Weak<LockCell<SyncSetStateReply>>;

struct SyncReplyActor {
  witness: Arc<spin::Mutex<Option<ReplyWitness>>>,
  fail_after_write: bool,
}

impl Actor for SyncReplyActor {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(probe) = message.downcast_ref::<FsmSyncProbe>() {
      probe.acknowledge();
      return Ok(());
    }
    let request = message.downcast_ref::<SyncSetState<u8, String>>().unwrap();
    *self.witness.lock() = Some(Arc::downgrade(&request.reply));
    if self.fail_after_write {
      request.answer(SyncSetStateReply::Processed(Some(Duration::MAX)));
      panic!("failed after writing the reply");
    };
    Ok(())
  }
}

fn check_discarded_sync_reply(fail_after_write: bool, expected_error: &str) {
  let mut system =
    ActorSystem::with_failure_catcher("DiscardedSyncReply", Arc::new(ChannelBoundary::new()), Arc::new(UnwindCatcher));
  let witness = Arc::new(spin::Mutex::new(None));
  let watched = witness.clone();
  let actor = system.actor_of(Props::new(move || SyncReplyActor { witness: watched.clone(), fail_after_write }));
  system.run_until_idle();
  let handle = FsmHandle::<u8, String>::new();
  handle.set_actor_ref(actor);
  let weak = system.downgrade();
  let result = handle.set_state_on_caller(&weak, None, None, None, None, |ready| {
    assert!(weak.run_one());
    assert!(ready());
  });
  assert_eq!(result.unwrap_err(), expected_error);
  assert!(witness.lock().as_ref().expect("the actor received the private request").upgrade().is_none());
}

#[test]
fn sync_reply_completed_without_a_write_is_an_error() {
  check_discarded_sync_reply(false, "the machine did not carry out the synchronous set_state");
}

#[test]
fn sync_reply_written_before_failure_is_discarded() {
  check_discarded_sync_reply(true, "failed after writing the reply");
}
