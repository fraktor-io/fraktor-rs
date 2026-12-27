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

//! `TestFsmRef` reads while the machine waits for its parent's decision on
//! a failure.
//!
//! Pekko's `TestFSMRef.stateName`, `stateData`, `isTimerActive` and
//! `isStateTimerActive` read the field off `underlyingActor`
//! (`TestFSMRef.scala`), which returns the retained failed instance without
//! a turn of the parent (`TestActorRef.scala:124-131`): a failure suspends
//! the mailbox and sends `Failed` to the parent but keeps the actor field
//! (`FaultHandling.scala:215-233`). The failed instance still holds the
//! state from before the failing message, because a state function or a
//! transition handler that throws leaves `currentState` untouched
//! (`FSM.scala` `makeTransition`), and its named timers, because they are
//! cancelled only by `postStop` from `preRestart` after the decision. The
//! failing ordinary message has already cancelled the state timer
//! (`FSM.scala:850-852`).
//!
//! The parent is a started actor, because the guardian decides inline and
//! leaves no window.

use core::time::Duration;

use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{Directive, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::{
  fsm::{Fsm, FsmState, FsmStopReason, FsmView},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_fsm_ref::TestFsmRef;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SPEC_SYSTEM_NAME: &str = "TestFSMRefHeldDecision";

/// Long enough that no timer fires while a case runs.
const NEVER: Duration = Duration::from_secs(600);

#[derive(Clone, Debug, PartialEq)]
struct Data {
  generation: usize,
  label: &'static str,
}

/// Where the failing message makes the machine fail.
#[derive(Clone, Copy)]
enum FailIn {
  StateFunction,
  TransitionHandler,
}

fn failing_fsm(context: &mut ActorContext<'_>, generation: usize, raised: Arc<AtomicUsize>) -> Fsm<u8, Data> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, Data { generation, label: "initial" });
  fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, data: &Data| {
    if event.downcast_ref::<&str>() == Some(&"advance") {
      return Ok(Some(FsmState::goto(2).using(Data { generation: data.generation, label: "advanced" })));
    }
    Ok(Some(FsmState::stay()))
  });
  let state_raised = raised.clone();
  fsm.when(2, move |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, event: &Message, data: &Data| {
    match event.downcast_ref::<&str>() {
      | Some(&"fail-in-state") => {
        state_raised.fetch_add(1, Ordering::Relaxed);
        panic!("held decision in the state function");
      },
      | Some(&"fail-in-transition") => {
        Ok(Some(FsmState::goto(3).using(Data { generation: data.generation, label: "never entered" })))
      },
      | _ => Ok(Some(FsmState::stay())),
    }
  });
  fsm.when(3, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &Data| {
    Ok(Some(FsmState::stay()))
  });
  fsm.on_transition(move |_context: &mut ActorContext<'_>, from: &u8, to: &u8| {
    if (*from, *to) == (2, 3) {
      raised.fetch_add(1, Ordering::Relaxed);
      panic!("held decision in the transition handler");
    }
  });
  fsm
}

struct DecidingParent {
  decisions: Arc<AtomicUsize>,
  directive: Directive,
}

impl Actor for DecidingParent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    let (decisions, directive) = (self.decisions.clone(), self.directive);
    SupervisorStrategy::one_for_one(10)
      .with_decider(move |_, _| {
        decisions.fetch_add(1, Ordering::Relaxed);
        directive
      })
      .with_logging_enabled(false)
  }
}

struct HeldDecision {
  spec: FraktorSpec,
  decisions: Arc<AtomicUsize>,
  fsm: TestFsmRef<u8, Data>,
}

impl HeldDecision {
  /// Moves the machine to state 2, arms a named timer and the state
  /// timer, fails the machine once, and stops before its parent runs, so
  /// the parent's `Failed` is queued and the decider has not been called.
  fn new(directive: Directive, fail_in: FailIn) -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let decisions = Arc::new(AtomicUsize::new(0));
    let parent_decisions = decisions.clone();
    let parent =
      spec.system_mut().actor_of(Props::new(move || DecidingParent { decisions: parent_decisions.clone(), directive }));
    spec.system_mut().run_until_idle();
    let (generations, raised) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let machine_raised = raised.clone();
    let factory = move |context: &mut ActorContext<'_>| {
      failing_fsm(context, generations.fetch_add(1, Ordering::Relaxed) + 1, machine_raised.clone())
    };
    let fsm = TestFsmRef::with_supervisor(spec.system_mut(), factory, &parent);
    let dead_letters = spec.system().dead_letters();
    fsm.tell("advance", dead_letters.clone());
    fsm.start_single_timer("named", Message::new("tick"), NEVER);
    fsm.set_state(None, None, Some(NEVER));
    assert_eq!(
      (fsm.state_name(), fsm.state_data(), fsm.is_timer_active("named"), fsm.is_state_timer_active()),
      (2, Data { generation: 1, label: "advanced" }, true, true),
      "fixed input: the machine stands in state 2 with both timers armed"
    );
    let failing = match fail_in {
      | FailIn::StateFunction => "fail-in-state",
      | FailIn::TransitionHandler => "fail-in-transition",
    };
    fsm.tell(failing, dead_letters);
    assert_eq!(raised.load(Ordering::Relaxed), 1, "fixed input: the machine has failed");
    assert_eq!(decisions.load(Ordering::Relaxed), 0, "fixed input: the parent's decision is still pending");
    assert!(!spec.system().is_actor_terminated(&fsm.actor_ref()), "fixed input: the machine is suspended, not stopped");
    Self { spec, decisions, fsm }
  }

  fn decisions(&self) -> usize {
    self.decisions.load(Ordering::Relaxed)
  }
}

#[derive(Debug, PartialEq)]
struct Reads {
  state_name: u8,
  state_data: Data,
  named_timer: bool,
  state_timer: bool,
}

fn read(fsm: &TestFsmRef<u8, Data>) -> Result<Reads, String> {
  panic::catch_unwind(AssertUnwindSafe(|| Reads {
    state_name: fsm.state_name(),
    state_data: fsm.state_data(),
    named_timer: fsm.is_timer_active("named"),
    state_timer: fsm.is_state_timer_active(),
  }))
  .map_err(|error| panic_message(&error))
}

fn panic_message(payload: &Box<dyn Any + Send>) -> String {
  if let Some(text) = payload.downcast_ref::<String>() {
    return text.clone();
  }
  if let Some(text) = payload.downcast_ref::<&'static str>() {
    return (*text).to_string();
  }
  "non-string panic".to_string()
}

/// The failed instance as Pekko's `underlyingActor` returns it: the state
/// from before the failing message, the named timer still standing, the
/// state timer cancelled by the failing message.
fn failed_instance() -> Reads {
  Reads { state_name: 2, state_data: Data { generation: 1, label: "advanced" }, named_timer: true, state_timer: false }
}

fn check_held_read(fail_in: FailIn) {
  let mut world = HeldDecision::new(Directive::Restart, fail_in);
  let reads = read(&world.fsm);
  let decisions_after_read = world.decisions();
  assert_eq!(
    (reads, decisions_after_read),
    (Ok(failed_instance()), 0),
    "Pekko reads the failed instance and leaves the parent's decision pending"
  );
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1, "the parent's Failed was queued and is decided once the system runs");
  world.spec.terminate();
}

#[test]
fn held_read_after_a_state_function_failure_returns_the_failed_instance() {
  check_held_read(FailIn::StateFunction);
}

#[test]
fn held_read_after_a_transition_handler_failure_returns_the_failed_instance() {
  check_held_read(FailIn::TransitionHandler);
}

#[test]
fn read_after_a_restart_decision_returns_the_new_instance() {
  let mut world = HeldDecision::new(Directive::Restart, FailIn::StateFunction);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  assert_eq!(
    read(&world.fsm),
    Ok(Reads {
      state_name: 1,
      state_data: Data { generation: 2, label: "initial" },
      named_timer: false,
      state_timer: false,
    })
  );
  world.spec.terminate();
}

#[test]
fn read_after_a_stop_decision_reports_the_terminated_machine() {
  let mut world = HeldDecision::new(Directive::Stop, FailIn::StateFunction);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  assert!(world.spec.system().is_actor_terminated(&world.fsm.actor_ref()));
  let error = read(&world.fsm).expect_err("reading a stopped machine panics");
  assert!(error.contains("underlying actor is terminated"), "{error}");
  world.spec.terminate();
}

#[test]
fn read_after_a_resume_decision_keeps_the_failed_instance() {
  let mut world = HeldDecision::new(Directive::Resume, FailIn::StateFunction);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1);
  assert_eq!(read(&world.fsm), Ok(failed_instance()));
  world.spec.terminate();
}

// ---------------------------------------------------------------------------
// Item 1756: calls that act on the machine while the parent's decision is
// held. Pekko's `TestFSMRef.setState` applies the state on the retained
// instance (`fsm.applyState`, `TestFSMRef.scala:66-71`, `FSM.scala:874`), and
// `startSingleTimer` starts the timer on it (`fsm.startSingleTimer`,
// `TestFSMRef.scala:89-90`, `FSM.scala:593-605`). Neither needs a turn of the
// parent: the failed instance takes the call and the decision stays pending.
// A restart then replaces that instance, a resume keeps it, and a stop ends
// it.

/// A call made on the machine while the parent's decision is held.
#[derive(Clone, Copy)]
enum Control {
  /// `set_state(Some(1), None, None)`. State 1 registers no timeout, so no
  /// state timer is armed, and the data stays as it is.
  SetState,
  /// `start_single_timer("other", ..)`.
  StartSingleTimer,
  /// `cancel_timer("named")`.
  CancelTimer,
}

impl Control {
  fn apply(self, fsm: &TestFsmRef<u8, Data>) {
    match self {
      | Control::SetState => fsm.set_state(Some(1), None, None),
      | Control::StartSingleTimer => fsm.start_single_timer("other", Message::new("tick"), NEVER),
      | Control::CancelTimer => fsm.cancel_timer("named"),
    }
  }

  /// The failed instance after it has taken the call.
  fn held_instance(self) -> ControlReads {
    match self {
      | Control::SetState => ControlReads { reads: Reads { state_name: 1, ..failed_instance() }, other_timer: false },
      | Control::StartSingleTimer => ControlReads { reads: failed_instance(), other_timer: true },
      | Control::CancelTimer => {
        ControlReads { reads: Reads { named_timer: false, ..failed_instance() }, other_timer: false }
      },
    }
  }
}

#[derive(Debug, PartialEq)]
struct ControlReads {
  reads: Reads,
  other_timer: bool,
}

fn read_after_control(fsm: &TestFsmRef<u8, Data>) -> Result<ControlReads, String> {
  let reads = read(fsm)?;
  let other_timer =
    panic::catch_unwind(AssertUnwindSafe(|| fsm.is_timer_active("other"))).map_err(|error| panic_message(&error))?;
  Ok(ControlReads { reads, other_timer })
}

/// The instance a restart builds: its starting state, no timers.
fn restarted_instance() -> ControlReads {
  ControlReads {
    reads: Reads {
      state_name: 1,
      state_data: Data { generation: 2, label: "initial" },
      named_timer: false,
      state_timer: false,
    },
    other_timer: false,
  }
}

/// Makes `control` while the parent's decision is held and checks that the
/// failed instance took it and the decision is still pending.
fn held_control(control: Control, directive: Directive) -> HeldDecision {
  let world = HeldDecision::new(directive, FailIn::StateFunction);
  let applied =
    panic::catch_unwind(AssertUnwindSafe(|| control.apply(&world.fsm))).map_err(|error| panic_message(&error));
  let decisions_after_call = world.decisions();
  let reads = read_after_control(&world.fsm);
  assert_eq!(
    (applied, decisions_after_call, reads),
    (Ok(()), 0, Ok(control.held_instance())),
    "Pekko applies the call to the failed instance and leaves the parent's decision pending"
  );
  world
}

/// Lets the parent decide and reads the machine afterwards.
fn decide(mut world: HeldDecision) -> (usize, Result<ControlReads, String>) {
  world.spec.system_mut().run_until_idle();
  let after = (world.decisions(), read_after_control(&world.fsm));
  world.spec.terminate();
  after
}

fn check_restart_after(control: Control) {
  let world = held_control(control, Directive::Restart);
  assert_eq!(decide(world), (1, Ok(restarted_instance())), "the restart replaces the instance that took the call");
}

fn check_stop_after(control: Control) {
  let world = held_control(control, Directive::Stop);
  let (decisions, reads) = decide(world);
  assert_eq!(decisions, 1);
  let error = reads.expect_err("reading a stopped machine panics");
  assert!(error.contains("underlying actor is terminated"), "{error}");
}

fn check_resume_after(control: Control) {
  let world = held_control(control, Directive::Resume);
  assert_eq!(decide(world), (1, Ok(control.held_instance())), "the resume keeps the instance that took the call");
}

#[test]
fn set_state_while_held_leaves_the_decision_pending_and_a_restart_replaces_it() {
  check_restart_after(Control::SetState);
}

#[test]
fn set_state_while_held_leaves_the_decision_pending_and_a_stop_ends_it() {
  check_stop_after(Control::SetState);
}

#[test]
fn set_state_while_held_leaves_the_decision_pending_and_a_resume_keeps_it() {
  check_resume_after(Control::SetState);
}

#[test]
fn start_single_timer_while_held_leaves_the_decision_pending_and_a_restart_replaces_it() {
  check_restart_after(Control::StartSingleTimer);
}

#[test]
fn start_single_timer_while_held_leaves_the_decision_pending_and_a_stop_ends_it() {
  check_stop_after(Control::StartSingleTimer);
}

#[test]
fn start_single_timer_while_held_leaves_the_decision_pending_and_a_resume_keeps_it() {
  check_resume_after(Control::StartSingleTimer);
}

// `TestFSMRef.cancelTimer` removes the name on the retained instance as well
// (`fsm.cancelTimer`, `TestFSMRef.scala:95`, `FSM.scala:611-617`).

#[test]
fn cancel_timer_while_held_leaves_the_decision_pending_and_a_restart_replaces_it() {
  check_restart_after(Control::CancelTimer);
}

#[test]
fn cancel_timer_while_held_leaves_the_decision_pending_and_a_stop_ends_it() {
  check_stop_after(Control::CancelTimer);
}

#[test]
fn cancel_timer_while_held_leaves_the_decision_pending_and_a_resume_keeps_it() {
  check_resume_after(Control::CancelTimer);
}

// Controls: the same calls made after the parent has decided, so no
// decision is held. They hold before and after a fix of the held path.

/// Lets the parent decide, makes `control`, and reads the machine. The
/// decision count must stay 1 across the call.
fn control_after_decision(
  directive: Directive,
  control: Control,
  queued: Option<&'static str>,
) -> Result<ControlReads, String> {
  let mut world = HeldDecision::new(directive, FailIn::StateFunction);
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1, "fixed input: the parent has decided");
  if let Some(message) = queued {
    world.fsm.tell(message, world.spec.system().dead_letters());
  }
  let applied =
    panic::catch_unwind(AssertUnwindSafe(|| control.apply(&world.fsm))).map_err(|error| panic_message(&error));
  let reads = applied.and_then(|()| read_after_control(&world.fsm));
  assert_eq!(world.decisions(), 1, "a call with no held decision makes no decision");
  world.spec.terminate();
  reads
}

/// The restarted instance after it has processed the queued `advance`
/// and then taken the call.
fn advanced_restarted_instance(control: Control) -> ControlReads {
  let advanced = Data { generation: 2, label: "advanced" };
  match control {
    | Control::SetState => ControlReads {
      reads: Reads { state_name: 1, state_data: advanced, named_timer: false, state_timer: false },
      other_timer: false,
    },
    | Control::StartSingleTimer => ControlReads {
      reads: Reads { state_name: 2, state_data: advanced, named_timer: false, state_timer: false },
      other_timer: true,
    },
    // The restarted instance holds no named timer, so this pins only the
    // order, not the cancel.
    | Control::CancelTimer => ControlReads {
      reads: Reads { state_name: 2, state_data: advanced, named_timer: false, state_timer: false },
      other_timer: false,
    },
  }
}

fn check_control_on_a_running_machine(control: Control) {
  assert_eq!(
    control_after_decision(Directive::Restart, control, Some("advance")),
    Ok(advanced_restarted_instance(control)),
    "a running machine processes what was sent before the call, then takes it"
  );
}

fn check_control_on_a_resumed_machine(control: Control) {
  assert_eq!(
    control_after_decision(Directive::Resume, control, None),
    Ok(control.held_instance()),
    "a resumed machine is the failed instance, and it takes the call"
  );
}

fn check_control_on_a_stopped_machine(control: Control) {
  let error = control_after_decision(Directive::Stop, control, None).expect_err("a call on a stopped machine panics");
  assert!(error.contains("underlying actor is terminated"), "{error}");
}

#[test]
fn set_state_on_a_running_machine_follows_the_mailbox() {
  check_control_on_a_running_machine(Control::SetState);
}

#[test]
fn set_state_on_a_resumed_machine_applies_to_it() {
  check_control_on_a_resumed_machine(Control::SetState);
}

#[test]
fn set_state_on_a_stopped_machine_reports_the_terminated_machine() {
  check_control_on_a_stopped_machine(Control::SetState);
}

#[test]
fn start_single_timer_on_a_running_machine_follows_the_mailbox() {
  check_control_on_a_running_machine(Control::StartSingleTimer);
}

#[test]
fn start_single_timer_on_a_resumed_machine_applies_to_it() {
  check_control_on_a_resumed_machine(Control::StartSingleTimer);
}

#[test]
fn start_single_timer_on_a_stopped_machine_reports_the_terminated_machine() {
  check_control_on_a_stopped_machine(Control::StartSingleTimer);
}

#[test]
fn cancel_timer_on_a_running_machine_follows_the_mailbox() {
  check_control_on_a_running_machine(Control::CancelTimer);
}

#[test]
fn cancel_timer_on_a_resumed_machine_applies_to_it() {
  check_control_on_a_resumed_machine(Control::CancelTimer);
}

#[test]
fn cancel_timer_on_a_stopped_machine_reports_the_terminated_machine() {
  check_control_on_a_stopped_machine(Control::CancelTimer);
}

// A held `set_state` whose own move fails. Pekko's `setState` runs
// `applyState` on the caller's thread, not through the actor's invoke
// (`TestFSMRef.scala:66-71`), so the transition handler's exception reaches
// only the caller. `currentState` is assigned after `handleTransition`
// (`FSM.scala:893-899`), so the failed instance keeps its state. The mailbox
// is not suspended again and the parent gets no second `Failed`: its
// decision on the first failure stands, and a resume reopens the mailbox.

#[test]
fn a_failing_set_state_while_held_reaches_only_the_caller_and_a_resume_reopens_the_mailbox() {
  let mut world = HeldDecision::new(Directive::Resume, FailIn::StateFunction);
  let applied = panic::catch_unwind(AssertUnwindSafe(|| world.fsm.set_state(Some(3), None, None)))
    .map_err(|error| panic_message(&error));
  let decisions_after_call = world.decisions();
  assert!(
    applied.as_ref().is_err_and(|error| error.contains("held decision in the transition handler")),
    "Pekko throws the transition handler's failure to the caller: {applied:?}"
  );
  assert_eq!(
    (decisions_after_call, read(&world.fsm)),
    (0, Ok(failed_instance())),
    "the failing call leaves the failed instance as it was and the parent's decision pending"
  );
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 1, "the parent decides once, on the first failure only");
  assert_eq!(read(&world.fsm), Ok(failed_instance()), "the resume keeps the failed instance");
  world.fsm.tell("fail-in-state", world.spec.system().dead_letters());
  world.spec.system_mut().run_until_idle();
  assert_eq!(world.decisions(), 2, "the resumed mailbox processes the next message, which fails again");
  world.spec.terminate();
}

// A held `set_state` that names a stop reason. Pekko's `applyState` runs
// `terminate` on the failed instance and then `context.stop(self)`
// (`FSM.scala:874-883`). The parent keeps the child as known until it
// handles the child's `DeathWatchNotification`, and the `Failed` queued at
// the failure comes before it, so the decider still runs once
// (`FaultHandling.scala:305-325`); a restart then reaches only the dead
// child. Pekko's calling-thread dispatcher ends the machine before `setState`
// returns. Here it ends on the next run, as the cases without a held decision
// read it after settling (`test_fsm_ref_regression_test.rs`), so this case
// reads it after the run.

#[test]
fn set_state_with_stop_reason_while_held_stops_the_machine_and_the_parent_still_decides() {
  let mut world = HeldDecision::new(Directive::Restart, FailIn::StateFunction);
  let applied = panic::catch_unwind(AssertUnwindSafe(|| {
    world.fsm.set_state_with_stop_reason(None, None, None, Some(FsmStopReason::Normal))
  }))
  .map_err(|error| panic_message(&error));
  let decisions_after_call = world.decisions();
  assert_eq!(
    (applied, decisions_after_call),
    (Ok(()), 0),
    "Pekko applies the stop on the failed instance and leaves the parent's decision pending"
  );
  world.spec.system_mut().run_until_idle();
  let terminated = world.spec.system().is_actor_terminated(&world.fsm.actor_ref());
  assert_eq!(
    (terminated, world.decisions()),
    (true, 1),
    "the machine stays stopped and the parent still decides on the Failed it got first"
  );
  let error = read(&world.fsm).expect_err("reading a stopped machine panics");
  assert!(error.contains("underlying actor is terminated"), "{error}");
  world.spec.terminate();
}

// A sentinel sent while the decision is held stays queued in the suspended
// mailbox. `TestFsmRef::send_sentinel` promises that once
// `processed_sequence` reaches its number, the machine has processed it and
// everything sent before it, so a call made meanwhile must not move
// `processed_sequence` past it before the mailbox runs. The mailbox runs only
// after the parent's decision, so the number may read as reached only once
// the decider has been called.

fn check_queued_sentinel_order(control: Control) {
  let mut world = HeldDecision::new(Directive::Resume, FailIn::StateFunction);
  let queued = world.fsm.send_sentinel();
  let applied =
    panic::catch_unwind(AssertUnwindSafe(|| control.apply(&world.fsm))).map_err(|error| panic_message(&error));
  let acknowledged = world.fsm.processed_sequence() >= queued;
  let decisions = world.decisions();
  assert_eq!(applied, Ok(()), "fixed input: the call itself succeeds");
  assert_eq!((acknowledged, decisions), (false, 0), "the call leaves the sentinel and decision pending");
  world.spec.system_mut().run_until_idle();
  assert!(world.fsm.processed_sequence() >= queued, "the resumed mailbox processes the queued sentinel");
  world.spec.terminate();
}

#[test]
fn set_state_while_held_does_not_acknowledge_a_queued_sentinel() {
  check_queued_sentinel_order(Control::SetState);
}

#[test]
fn start_single_timer_while_held_does_not_acknowledge_a_queued_sentinel() {
  check_queued_sentinel_order(Control::StartSingleTimer);
}

#[test]
fn cancel_timer_while_held_does_not_acknowledge_a_queued_sentinel() {
  check_queued_sentinel_order(Control::CancelTimer);
}

// ---------------------------------------------------------------------------
// The decision on a failure is a stop or a restart that must wait for the
// machine's child. Pekko keeps the failed instance in the actor field until
// finishTerminate clears it or finishRecreate replaces it: clearActorFields
// clears only the current message and the behaviour stack
// (ActorCell.scala:737-745, dungeon/FaultHandling.scala:92-117, 247-286), and
// TestActorRef.underlyingActor returns that field while the mailbox is open
// (TestActorRef.scala:124-133). TestFSMRef's setState, startSingleTimer and
// cancelTimer act on it (TestFSMRef.scala:66-95). A restart has already run
// preRestart on it, whose postStop runs terminate(Shutdown): its named timers
// are gone (Actor.scala:627-633, FSM.scala:924-947), and a setState still
// moves it (makeTransition assigns currentState, FSM.scala:886-899).
//
// The wait exists in Pekko only while the child stops on another dispatcher.
// A child on the calling-thread dispatcher, which TestFsmRef gives its
// machines, stops inside the Terminate it gets, so its parent's stop or
// restart ends before the decision's run returns
// (CallingThreadDispatcher.scala:223-282): a call then finds the stopped
// machine, or the new instance.

/// Takes no message: the plain child a stop or a restart waits for, on
/// the default dispatcher, and the actor whose message marks a step.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// How the machine's child is run.
#[derive(Clone, Copy)]
enum ChildKind {
  /// On the default dispatcher: the stop or the restart waits for it.
  Plain,
  /// A `TestFsmRef` on the calling-thread dispatcher: Pekko stops it at once.
  CallingThread,
}

fn idle_fsm(context: &mut ActorContext<'_>) -> Fsm<u8, ()> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(0, ());
  fsm.when(0, |_context: &mut ActorContext<'_>, _view: &FsmView<u8>, _event: &Message, _data: &()| {
    Ok(Some(FsmState::stay()))
  });
  fsm
}

struct WaitingDecision {
  spec: FraktorSpec,
  decisions: Arc<AtomicUsize>,
  generations: Arc<AtomicUsize>,
  step_boundary: ActorRef,
  child: ActorRef,
  _calling_thread_child: Option<TestFsmRef<u8, ()>>,
  fsm: TestFsmRef<u8, Data>,
}

impl WaitingDecision {
  /// Builds the machine of [`HeldDecision`] with one child, fails it, lets
  /// the parent decide, and lets the machine take the decision. The
  /// child's dispatcher determines whether its stop finishes in that turn.
  fn new(directive: Directive, kind: ChildKind) -> Self {
    let mut world = Self::before_parent_decision(directive, kind);
    world.step();
    assert_eq!(world.decisions(), 1, "fixed input: the parent has decided");
    world
  }

  fn before_parent_decision(directive: Directive, kind: ChildKind) -> Self {
    let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
    let decisions = Arc::new(AtomicUsize::new(0));
    let parent_decisions = decisions.clone();
    let parent =
      spec.system_mut().actor_of(Props::new(move || DecidingParent { decisions: parent_decisions.clone(), directive }));
    let step_boundary = spec.system_mut().actor_of(Props::new(|| Idle));
    spec.system_mut().run_until_idle();
    let (generations, raised) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (machine_generations, machine_raised) = (generations.clone(), raised.clone());
    let factory = move |context: &mut ActorContext<'_>| {
      failing_fsm(context, machine_generations.fetch_add(1, Ordering::Relaxed) + 1, machine_raised.clone())
    };
    let fsm = TestFsmRef::with_supervisor(spec.system_mut(), factory, &parent);
    let (child, calling_thread_child) = match kind {
      | ChildKind::Plain => {
        let strategy = SupervisorStrategy::one_for_one(10).with_logging_enabled(false);
        (spec.system().downgrade().spawn_child(&fsm.actor_ref(), Props::new(|| Idle), Some("child"), strategy), None)
      },
      | ChildKind::CallingThread => {
        let child = TestFsmRef::with_supervisor(spec.system_mut(), idle_fsm, &fsm.actor_ref());
        (child.actor_ref(), Some(child))
      },
    };
    spec.system_mut().run_until_idle();
    let dead_letters = spec.system().dead_letters();
    fsm.tell("advance", dead_letters.clone());
    fsm.start_single_timer("named", Message::new("tick"), NEVER);
    fsm.set_state(None, None, Some(NEVER));
    fsm.tell("fail-in-state", dead_letters);
    assert_eq!(raised.load(Ordering::Relaxed), 1, "fixed input: the machine has failed");
    Self { spec, decisions, generations, step_boundary, child, _calling_thread_child: calling_thread_child, fsm }
  }

  /// Runs the system turns queued so far and stops at the idle actor's
  /// message: `run_one` skips system-only turns, so without this message
  /// it would also run the child's stop.
  fn step(&mut self) {
    self.step_boundary.tell((), self.spec.system().dead_letters());
    assert!(self.spec.system_mut().run_one(), "the idle actor takes the step message");
  }

  fn decisions(&self) -> usize {
    self.decisions.load(Ordering::Relaxed)
  }

  fn child_stopped(&self) -> bool {
    self.spec.system().is_actor_terminated(&self.child)
  }

  fn machine_stopped(&self) -> bool {
    self.spec.system().is_actor_terminated(&self.fsm.actor_ref())
  }
}

/// The instance a restart builds after it has taken `control`.
fn restarted_with(control: Control) -> ControlReads {
  let mut reads = restarted_instance();
  reads.other_timer = matches!(control, Control::StartSingleTimer);
  reads
}

/// What the retained instance shows after `control` while the decision
/// waits for the child: during a stop, the failed instance as it stood;
/// during a restart, the instance `preRestart` has terminated, its named
/// timer gone.
fn retained_after(directive: Directive, control: Control) -> ControlReads {
  let named_timer = !matches!(directive, Directive::Restart);
  let mut reads = control.held_instance();
  reads.reads.named_timer = named_timer && !matches!(control, Control::CancelTimer);
  reads
}

#[test]
fn direct_controls_leave_a_queued_restart_for_the_mailbox() {
  let mut world = WaitingDecision::before_parent_decision(Directive::Restart, ChildKind::CallingThread);
  assert_eq!(read(&world.fsm), Ok(failed_instance()));

  Control::SetState.apply(&world.fsm);
  assert_eq!(read_after_control(&world.fsm), Ok(Control::SetState.held_instance()));
  Control::StartSingleTimer.apply(&world.fsm);
  assert!(world.fsm.is_timer_active("other"));
  Control::CancelTimer.apply(&world.fsm);
  let reads = Reads { state_name: 1, named_timer: false, ..failed_instance() };
  assert_eq!(read_after_control(&world.fsm), Ok(ControlReads { reads, other_timer: true }));
  assert!(!world.child_stopped());
  assert_eq!(world.decisions(), 0);

  world.step();
  assert!(world.child_stopped());
  assert_eq!(world.decisions(), 1);
  assert_eq!(read_after_control(&world.fsm), Ok(restarted_instance()));
  world.spec.terminate();
}

/// A call while the decision waits for a child on the default dispatcher:
/// it takes effect on the retained instance and runs nothing, so the child
/// is still stopping. Once the wait ends, the stop has ended the machine
/// and the restart has replaced the instance.
fn check_call_while_waiting_for_a_plain_child(directive: Directive, control: Control) {
  let mut world = WaitingDecision::new(directive, ChildKind::Plain);
  let applied =
    panic::catch_unwind(AssertUnwindSafe(|| control.apply(&world.fsm))).map_err(|error| panic_message(&error));
  let child_stopped = world.child_stopped();
  let observed = read_after_control(&world.fsm);
  assert_eq!(
    (applied, child_stopped, world.decisions(), observed),
    (Ok(()), false, 1, Ok(retained_after(directive, control))),
    "Pekko applies the call to the retained instance without a turn of the child"
  );
  world.spec.system_mut().run_until_idle();
  assert!(world.child_stopped(), "fixed input: the child has stopped and the wait has ended");
  let again =
    panic::catch_unwind(AssertUnwindSafe(|| control.apply(&world.fsm))).map_err(|error| panic_message(&error));
  match directive {
    | Directive::Stop => {
      assert!(world.machine_stopped(), "the stop has ended the machine");
      let error = again.expect_err("a call after the stop panics");
      assert!(error.contains("underlying actor is terminated"), "{error}");
    },
    | _ => {
      assert_eq!(world.generations.load(Ordering::Relaxed), 2, "the restart has built the new instance");
      assert_eq!(
        (again, read_after_control(&world.fsm)),
        (Ok(()), Ok(restarted_with(control))),
        "after the restart the call takes effect on the new instance"
      );
    },
  }
  assert_eq!(world.decisions(), 1, "the parent decides once");
  world.spec.terminate();
}

#[test]
fn set_state_while_a_stop_waits_for_a_plain_child_moves_the_retained_instance() {
  check_call_while_waiting_for_a_plain_child(Directive::Stop, Control::SetState);
}

#[test]
fn start_single_timer_while_a_stop_waits_for_a_plain_child_starts_it_on_the_retained_instance() {
  check_call_while_waiting_for_a_plain_child(Directive::Stop, Control::StartSingleTimer);
}

#[test]
fn cancel_timer_while_a_stop_waits_for_a_plain_child_cancels_it_on_the_retained_instance() {
  check_call_while_waiting_for_a_plain_child(Directive::Stop, Control::CancelTimer);
}

#[test]
fn set_state_while_a_restart_waits_for_a_plain_child_moves_the_retained_instance() {
  check_call_while_waiting_for_a_plain_child(Directive::Restart, Control::SetState);
}

#[test]
fn start_single_timer_while_a_restart_waits_for_a_plain_child_starts_it_on_the_retained_instance() {
  check_call_while_waiting_for_a_plain_child(Directive::Restart, Control::StartSingleTimer);
}

#[test]
fn cancel_timer_while_a_restart_waits_for_a_plain_child_cancels_it_on_the_retained_instance() {
  check_call_while_waiting_for_a_plain_child(Directive::Restart, Control::CancelTimer);
}

#[test]
fn calls_during_restart_wait_leave_the_queued_child_termination_notice_pending() {
  let mut world = WaitingDecision::new(Directive::Restart, ChildKind::Plain);
  assert!(!world.child_stopped(), "the plain child has not stopped yet");
  assert_eq!(world.generations.load(Ordering::Relaxed), 1, "the machine waits for the child before finishRecreate");

  world.fsm.start_single_timer("other", Message::new("tick"), NEVER);
  assert_eq!(read_after_control(&world.fsm), Ok(retained_after(Directive::Restart, Control::StartSingleTimer)));
  world.fsm.cancel_timer("other");
  assert!(!world.fsm.is_timer_active("other"));
  world.fsm.set_state(Some(1), None, None);
  assert_eq!(read_after_control(&world.fsm), Ok(retained_after(Directive::Restart, Control::SetState)));
  assert!(!world.child_stopped(), "direct controls do not drive the child's stop");

  world.spec.system_mut().run_until_idle();
  assert!(world.child_stopped());
  assert_eq!(read_after_control(&world.fsm), Ok(restarted_instance()));
  world.spec.terminate();
}

/// A read while a restart waits for a child on the default dispatcher
/// returns the instance `preRestart` has terminated: the state and data
/// from before the failing message, no timers.
#[test]
fn read_while_a_restart_waits_for_a_plain_child_returns_the_retained_instance() {
  let mut world = WaitingDecision::new(Directive::Restart, ChildKind::Plain);
  assert_eq!(
    (read(&world.fsm), world.child_stopped()),
    (Ok(Reads { named_timer: false, ..failed_instance() }), false),
    "Pekko reads the instance it keeps until finishRecreate"
  );
  world.spec.terminate();
}

/// A call after the decision on a machine whose only child runs on the
/// calling-thread dispatcher: Pekko has already stopped the child and
/// ended the wait, so the call finds the stopped machine, or takes effect
/// on the new instance.
fn check_call_after_a_calling_thread_child_stopped(directive: Directive, control: Control) {
  let mut world = WaitingDecision::new(directive, ChildKind::CallingThread);
  assert!(world.child_stopped(), "Pekko has stopped the calling-thread child before the call");
  if matches!(directive, Directive::Stop) {
    assert!(world.machine_stopped(), "the machine has finished its stop before the call");
  } else {
    assert_eq!(read_after_control(&world.fsm), Ok(restarted_instance()), "the new instance is ready before the call");
  }
  let applied =
    panic::catch_unwind(AssertUnwindSafe(|| control.apply(&world.fsm))).map_err(|error| panic_message(&error));
  match directive {
    | Directive::Stop => {
      let error = applied.expect_err("Pekko finds the stopped machine");
      assert!(error.contains("underlying actor is terminated"), "{error}");
    },
    | _ => {
      assert_eq!(
        (applied, read_after_control(&world.fsm)),
        (Ok(()), Ok(restarted_with(control))),
        "Pekko takes the call on the new instance"
      );
      world.spec.system_mut().run_until_idle();
      assert_eq!(read_after_control(&world.fsm), Ok(restarted_with(control)), "the new instance keeps the call");
    },
  }
  assert_eq!(world.decisions(), 1, "the parent decides once");
  world.spec.terminate();
}

#[test]
fn set_state_after_a_stop_ended_with_a_calling_thread_child_reports_the_terminated_machine() {
  check_call_after_a_calling_thread_child_stopped(Directive::Stop, Control::SetState);
}

#[test]
fn start_single_timer_after_a_stop_ended_with_a_calling_thread_child_reports_the_terminated_machine() {
  check_call_after_a_calling_thread_child_stopped(Directive::Stop, Control::StartSingleTimer);
}

#[test]
fn cancel_timer_after_a_stop_ended_with_a_calling_thread_child_reports_the_terminated_machine() {
  check_call_after_a_calling_thread_child_stopped(Directive::Stop, Control::CancelTimer);
}

#[test]
fn set_state_after_a_restart_ended_with_a_calling_thread_child_applies_to_the_new_instance() {
  check_call_after_a_calling_thread_child_stopped(Directive::Restart, Control::SetState);
}

#[test]
fn start_single_timer_after_a_restart_ended_with_a_calling_thread_child_applies_to_the_new_instance() {
  check_call_after_a_calling_thread_child_stopped(Directive::Restart, Control::StartSingleTimer);
}

#[test]
fn cancel_timer_after_a_restart_ended_with_a_calling_thread_child_applies_to_the_new_instance() {
  check_call_after_a_calling_thread_child_stopped(Directive::Restart, Control::CancelTimer);
}
